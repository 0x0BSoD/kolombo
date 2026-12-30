//! A list for any resource type, CRDs included. Objects are read as untyped `DynamicObject`s, so
//! the columns are the ones every object has: name, a guessed status, age and labels.

use crate::resources::ResourceInfo;
use crate::table::{Printer, Table as PrintedTable};
use crate::{
    ARGO_HINTS, ARGO_HINTS_NS, CRONJOB_HINTS, CRONJOB_HINTS_NS, Details, FLUX_HINTS, FLUX_HINTS_NS,
    GENERIC_DETAILS_HINTS, GENERIC_DETAILS_HINTS_NS, GENERIC_HINTS, GENERIC_HINTS_NS, HOP_HINTS,
    HOP_HINTS_NS, Hints, INGRESS_HINTS, INGRESS_HINTS_NS, Item, ListKind, ListView, MetricsState,
    NODE_DETAILS_HINTS, NODE_HINTS, PodFilter, ROUTES_HINTS, ROUTES_HINTS_NS, SCALE_HINTS,
    SCALE_HINTS_NS, SCALE_ONLY_HINTS, SCALE_ONLY_HINTS_NS, SECRET_YAML_HINTS, SERVICE_HINTS,
    SERVICE_HINTS_NS, WORKLOAD_HINTS, WORKLOAD_HINTS_NS, YAML_HINTS, created_secs, created_text,
    field, labels_of, render_details, render_list, status_span, visible_items, watch,
    yaml_view::{Outcome, YamlView},
};
use crate::{
    ObjectExtra,
    events::{self, EventWatch},
};
use crate::{net_panes, nodes, panes};
use fuzzy_matcher::skim::SkimMatcherV2;
use k8s_openapi::api::core::v1::Pod;
use kube::{
    Api, Client, ResourceExt,
    core::{ApiResource, DynamicObject, GroupVersionKind},
    runtime::{reflector, reflector::Store, watcher},
};
use ratatui::style::Color;
use ratatui::{
    Frame,
    crossterm::event::{KeyCode, KeyEvent, KeyModifiers},
    layout::{Constraint, Rect},
    text::Span,
    widgets::{Block, Clear, Paragraph, TableState},
};
use std::{
    collections::{HashMap, HashSet},
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::task::JoinHandle;

/// What the main loop must do after a key.
pub enum Action {
    Close,
    Pods {
        scope: Option<String>,
        filter: PodFilter,
    }, // Enter on a node or workload: its pods
    Logs {
        scope: Option<String>,
        labels: String,
        title: String,
    }, // `l` on a workload or service: merged logs of its pods
    Save {
        name: String,
        text: String,
        decoded: bool,
    }, // `Ctrl+s` in the YAML pane
    Plugins {
        kind: String,
        namespace: String,
        name: String,
    }, // `!`
    History(crate::history::Workload), // `H`: revisions of a workload
    Tree(crate::tree_view::Source),    // Enter on an Argo CD Application: its resource tree
    Open {
        targets: Vec<net_panes::Target>,
        path: Vec<String>,
    }, // Enter on a Gateway, route...: the next list down
    Cordon(Vec<String>),
    Uncordon(Vec<String>),
    Drain(String), // opens the drain options popup
    Command,       // open the `:` picker
    PickNamespace, // open the namespace picker
    Copy(String),
    Delete(Vec<String>), // list keys
    PortForward(String), // list key of a Service: opens the ports popup
    Edit(String),
    Scale(String),                 // list key: ask for a replica count
    Restart(String),               // list key: ask to roll the pods
    Argo(String, ArgoOp),          // list key: refresh, sync or pause an Argo CD Application
    Flux(String, crate::flux::Op), // list key: reconcile, suspend or resume
    Trigger(String),               // list key: ask to run a CronJob now
    Suspend(String),               // list key: suspend or resume a CronJob
    Images {
        title: String,
        rows: Vec<(String, usize)>,
    }, // `i` on a node: images its pods run
}

#[derive(Clone, Copy)]
pub enum ArgoOp {
    Refresh,
    HardRefresh,
    Sync, // asks first
    TogglePause,
}

/// Hides every object that is not a child of the one we drilled down from. Done on our side because
/// the relations (parentRefs, backendRefs...) live in `spec`, which field selectors cannot reach.
#[derive(Clone)]
pub struct Filter {
    pub crumbs: Vec<String>, // the path that led here
    pub keep: net_panes::Keep,
}

fn flux_op(c: char) -> crate::flux::Op {
    match c {
        'r' => crate::flux::Op::Reconcile,
        _ => crate::flux::Op::ToggleSuspend,
    }
}

fn argo_op(c: char) -> ArgoOp {
    match c {
        'r' => ArgoOp::Refresh,
        'H' => ArgoOp::HardRefresh,
        'S' => ArgoOp::Sync,
        _ => ArgoOp::TogglePause,
    }
}

pub struct GenericView {
    pub info: ResourceInfo,
    pub scope: Option<String>, // namespace; None = all namespaces (or a cluster-scoped type)
    client: Client,
    resource: ApiResource,
    store: Store<DynamicObject>,
    pub watch: watch::Watch,
    usage: Option<Arc<Mutex<MetricsState>>>, // live node usage, only for the node list
    usage_task: Option<JoinHandle<()>>,
    pods: Option<Store<Pod>>, // every pod of the cluster, only to count them per node
    _pods_watch: Option<watch::Watch>,
    pub loading: u64, // Activity id of the "loading" spinner
    pub list: ListView,
    viewing: Option<String>,
    rt: tokio::runtime::Handle,
    events: Option<EventWatch>, // of the object in the details view
    printer: Option<Printer>,   // the server's columns, for a type without a pane
    yaml: Option<YamlView>,
    pub typing: bool,
    pub filter: Option<Filter>,     // set when this list is a drill-down
    pub forwarded: HashSet<String>, // list keys with a port forward, set by the main loop
}

impl Drop for GenericView {
    fn drop(&mut self) {
        if let Some(t) = &self.usage_task {
            t.abort();
        }
    }
}

/// Best-effort status for an object we know nothing about: `status.phase`, else the Ready-like
/// condition, else `status.state`. Empty when the type has no status at all.
pub fn dyn_status(o: &DynamicObject) -> String {
    let status = &o.data["status"];
    if let Some(p) = status["phase"].as_str() {
        return p.to_string();
    }
    let conditions = status["conditions"].as_array();
    let pick = conditions.and_then(|cs| {
        [
            "Ready",
            "Available",
            "Healthy",
            "Synced",
            "Established",
            "Succeeded",
        ]
        .iter()
        .find_map(|want| cs.iter().find(|c| c["type"].as_str() == Some(want)))
    });
    if let Some(c) = pick {
        let kind = c["type"].as_str().unwrap_or_default();
        return match c["status"].as_str() {
            Some("True") => kind.to_string(),
            Some("False") => format!("Not{kind}"),
            _ => "Unknown".to_string(),
        };
    }
    status["state"]
        .as_str()
        .map(String::from)
        .unwrap_or_default()
}

/// `nodes` = pod counts per node name when this is the node list.
fn dyn_item(
    o: &DynamicObject,
    all: bool,
    nodes: Option<&HashMap<String, usize>>,
    workload: Option<panes::Pane>,
) -> Item {
    Item {
        name: if all {
            format!("{}/{}", o.namespace().unwrap_or_default(), o.name_any())
        } else {
            o.name_any()
        },
        forwarded: false,
        on_node: workload
            .and_then(|w| panes::pinned_node(w, o))
            .unwrap_or_default(),
        status: match (nodes, workload) {
            (Some(_), _) => nodes::status(o),
            (_, Some(w)) => panes::status(w, o),
            _ => dyn_status(o),
        },
        created: created_secs(&o.metadata),
        labels: labels_of(&o.metadata, false),
        pod: None,
        extra: workload.map(|w| panes::cells(w, o)),
        selectable: Default::default(),
        node: nodes.map(|counts| nodes::cols(o, counts.get(&o.name_any()).copied().unwrap_or(0))),
    }
}

fn details_of(
    info: &ResourceInfo,
    o: &DynamicObject,
    usage: Option<&crate::Usage>,
    pods: usize,
) -> Details {
    if nodes::is_nodes(info) {
        return Details {
            meta: o.metadata.clone(),
            info: nodes::info_rows(o),
            pod: None,
            node: Some(nodes::extra(o, usage, pods)),
        };
    }
    if let Some(w) = panes::kind_of(info) {
        let mut rows = panes::info_rows(w, o);
        if let Some(ns) = o.namespace() {
            rows.insert(0, field("Namespace", Span::raw(ns)));
        }
        return Details {
            meta: o.metadata.clone(),
            info: rows,
            pod: None,
            node: None,
        };
    }
    let mut rows = vec![field(
        "Kind",
        Span::raw(format!("{} ({})", info.kind, info.api_version())),
    )];
    if let Some(ns) = o.namespace() {
        rows.push(field("Namespace", Span::raw(ns)));
    }
    let status = dyn_status(o);
    if !status.is_empty() {
        rows.push(field("Status", status_span(&status)));
    }
    rows.push(field("Created", Span::raw(created_text(&o.metadata))));
    rows.push(field(
        "UID",
        Span::raw(o.metadata.uid.clone().unwrap_or_default()),
    ));
    Details {
        meta: o.metadata.clone(),
        info: rows,
        pod: None,
        node: None,
    }
}

impl GenericView {
    pub fn open(
        rt: &tokio::runtime::Handle,
        client: &Client,
        info: ResourceInfo,
        scope: Option<String>,
        sort: crate::state::Sort,
        loading: u64,
    ) -> Self {
        let gvk = GroupVersionKind::gvk(&info.group, &info.version, &info.kind);
        let resource = ApiResource::from_gvk_with_plural(&gvk, &info.name);
        let scope = if info.namespaced { scope } else { None };
        let api: Api<DynamicObject> = match &scope {
            Some(ns) => Api::namespaced_with(client.clone(), ns, &resource),
            None => Api::all_with(client.clone(), &resource),
        };
        let writer = reflector::store::Writer::<DynamicObject>::new(resource.clone());
        let store = writer.as_reader();
        let watch = watch::spawn(rt, api, watcher::Config::default(), writer);
        let usage = nodes::is_nodes(&info).then(Arc::<Mutex<MetricsState>>::default);
        let usage_task = usage.clone().map(|shared| {
            let client = client.clone();
            rt.spawn(async move {
                loop {
                    let result = nodes::fetch_usage(&client).await;
                    {
                        let mut m = shared.lock().unwrap();
                        m.available = Some(result.is_ok());
                        m.usage = result.unwrap_or_default();
                    }
                    tokio::time::sleep(Duration::from_secs(crate::POLL_SECS)).await;
                }
            })
        });
        let (pods, pods_watch) = if nodes::is_nodes(&info) {
            let (store, writer) = reflector::store::<Pod>();
            let api = Api::<Pod>::all(client.clone());
            let watch = watch::spawn(rt, api, watcher::Config::default(), writer);
            (Some(store), Some(watch))
        } else {
            (None, None)
        };
        let printer =
            (panes::kind_of(&info).is_none() && !nodes::is_nodes(&info)).then(Printer::default);
        Self {
            info,
            scope,
            client: client.clone(),
            resource,
            store: store.clone(),
            watch,
            usage,
            usage_task,
            pods,
            _pods_watch: pods_watch,
            loading,
            list: ListView::sorted(sort),
            viewing: None,
            rt: rt.clone(),
            events: None,
            printer,
            yaml: None,
            typing: false,
            filter: None,
            forwarded: HashSet::new(),
        }
    }

    /// The Api for one list key: in an all-namespaces list the object's own namespace.
    pub fn api_for(&self, key: &str) -> Api<DynamicObject> {
        match key.split_once('/') {
            Some((ns, _)) => Api::namespaced_with(self.client.clone(), ns, &self.resource),
            None => match &self.scope {
                Some(ns) => Api::namespaced_with(self.client.clone(), ns, &self.resource),
                None => Api::all_with(self.client.clone(), &self.resource),
            },
        }
    }

    #[cfg(test)]
    pub fn has_columns(&self) -> bool {
        self.table().is_some()
    }

    #[cfg(test)]
    pub fn highlighted(&self) -> Option<String> {
        let items = self.items();
        let visible = visible_items(&items, &self.list, &SkimMatcherV2::default());
        let row = self.list.table.selected()?;
        visible.get(row).map(|i| i.name.clone())
    }

    pub fn store(&self) -> &Store<DynamicObject> {
        &self.store
    }

    /// One row per object; node rows carry their pod count.
    fn items(&self) -> Vec<Item> {
        let all = self.all();
        let counts = self
            .pods
            .as_ref()
            .map(nodes::pod_counts)
            .or_else(|| nodes::is_nodes(&self.info).then(HashMap::new));
        let keep = |o: &&Arc<DynamicObject>| self.filter.as_ref().is_none_or(|f| (f.keep)(o));
        let table = self.table();
        let select = crate::selector::is_selector(&self.list.query);
        self.store
            .state()
            .iter()
            .filter(keep)
            .map(|o| {
                let mut item = dyn_item(o, all, counts.as_ref(), panes::kind_of(&self.info));
                if let Some(t) = &table {
                    let (status, cells) = t.row(&o.namespace().unwrap_or_default(), &o.name_any());
                    item.extra = Some(cells.into_iter().map(|c| (c, Color::Reset)).collect());
                    if t.has_status {
                        item.status = status; // shown, sorted and searched as ours would be
                    }
                }
                if select {
                    item.selectable = o.labels().clone();
                }
                Item {
                    forwarded: self.forwarded.contains(&item.name),
                    ..item
                }
            })
            .collect()
    }

    /// The printer columns, once the server has sent some.
    fn table(&self) -> Option<Arc<PrintedTable>> {
        let table = self.printer.as_ref()?.table();
        (table.has_status || !table.titles.is_empty()).then_some(table)
    }

    fn all(&self) -> bool {
        self.info.namespaced && self.scope.is_none()
    }

    /// Where this list sits: the path that led here, or its namespace, then the type.
    pub(crate) fn base_crumbs(&self) -> Vec<String> {
        let mut c = match &self.filter {
            Some(f) => f.crumbs.clone(),
            None => self.scope.iter().cloned().collect(),
        };
        c.push(self.info.name.clone());
        c
    }

    pub fn crumbs(&self) -> Vec<String> {
        let mut c = self.base_crumbs();
        if let Some(n) = &self.viewing {
            c.push(n.clone());
            c.push("Details".into());
        }
        if let Some(y) = &self.yaml {
            c.push(y.name());
            c.push("YAML".into());
        }
        c
    }

    /// Namespace picker only on a plain list: a drill-down is pinned to what it came from.
    fn can_pick_namespace(&self) -> bool {
        self.info.namespaced && self.filter.is_none()
    }

    fn scalable(&self) -> bool {
        panes::kind_of(&self.info).is_some_and(panes::scalable)
    }

    /// `H`: the revisions of `key`, for the kinds that keep them.
    fn history(&self, key: &str) -> Option<Action> {
        let kind = crate::history::Kind::of(&self.info.kind).filter(|_| self.restartable())?;
        let o = crate::find_in(&self.store, key)?;
        Some(Action::History(crate::history::Workload {
            kind,
            namespace: o.namespace().unwrap_or_default(),
            name: o.name_any(),
        }))
    }

    fn plugins(&self, key: &str) -> Option<Action> {
        let o = crate::find_in(&self.store, key)?;
        Some(Action::Plugins {
            kind: self.info.name.clone(),
            namespace: o.namespace().unwrap_or_default(),
            name: o.name_any(),
        })
    }

    /// `T`: what hangs below `key`, for the kinds that have something below them.
    fn tree(&self, key: &str) -> Option<Action> {
        if !self.has_tree() {
            return None;
        }
        let o = crate::find_in(&self.store, key)?;
        Some(Action::Tree(crate::tree_view::Source::Object {
            kind: self.info.kind.clone(),
            ns: o.namespace().unwrap_or_default(),
            name: o.name_any(),
        }))
    }

    fn has_tree(&self) -> bool {
        use panes::Pane::*;
        matches!(
            panes::kind_of(&self.info),
            Some(
                ReplicationController
                    | Deployment
                    | StatefulSet
                    | DaemonSet
                    | ReplicaSet
                    | Job
                    | CronJob
                    | Service
                    | Ingress
            )
        )
    }

    fn is_service(&self) -> bool {
        panes::kind_of(&self.info) == Some(panes::Pane::Service)
    }

    fn is_argo_app(&self) -> bool {
        panes::kind_of(&self.info).is_some_and(panes::argo_app)
    }

    fn is_flux(&self) -> bool {
        crate::flux::serves(&self.info.group)
    }

    fn restartable(&self) -> bool {
        panes::kind_of(&self.info).is_some_and(panes::restartable)
    }

    fn is_cronjob(&self) -> bool {
        panes::kind_of(&self.info) == Some(panes::Pane::CronJob)
    }

    pub fn hints(&self) -> Hints {
        let ns = self.can_pick_namespace();
        let pane = panes::kind_of(&self.info);
        if let Some(y) = &self.yaml {
            if y.is_secret() {
                SECRET_YAML_HINTS
            } else {
                YAML_HINTS
            }
        } else if self.viewing.is_some() {
            if nodes::is_nodes(&self.info) {
                NODE_DETAILS_HINTS
            } else if ns {
                GENERIC_DETAILS_HINTS_NS
            } else {
                GENERIC_DETAILS_HINTS
            }
        } else if nodes::is_nodes(&self.info) {
            NODE_HINTS
        } else if self.is_argo_app() {
            if ns { ARGO_HINTS_NS } else { ARGO_HINTS }
        } else if self.is_flux() {
            if ns { FLUX_HINTS_NS } else { FLUX_HINTS }
        } else if self.scalable() && !self.restartable() {
            if ns {
                SCALE_ONLY_HINTS_NS
            } else {
                SCALE_ONLY_HINTS
            }
        } else if self.scalable() || self.restartable() {
            if ns { SCALE_HINTS_NS } else { SCALE_HINTS }
        } else if self.is_cronjob() {
            if ns { CRONJOB_HINTS_NS } else { CRONJOB_HINTS }
        } else if self.is_service() {
            if ns { SERVICE_HINTS_NS } else { SERVICE_HINTS }
        } else if pane.is_some_and(panes::has_pods) {
            if ns {
                WORKLOAD_HINTS_NS
            } else {
                WORKLOAD_HINTS
            }
        } else if pane.is_some_and(net_panes::has_routes) {
            if ns { ROUTES_HINTS_NS } else { ROUTES_HINTS }
        } else if pane == Some(panes::Pane::Ingress) {
            if ns { INGRESS_HINTS_NS } else { INGRESS_HINTS }
        } else if pane.is_some_and(net_panes::has_hop) {
            if ns { HOP_HINTS_NS } else { HOP_HINTS }
        } else if ns {
            GENERIC_HINTS_NS
        } else {
            GENERIC_HINTS
        }
    }

    pub fn render(&mut self, frame: &mut Frame, area: Rect, status: &str) {
        let items = self.items();
        self.list.waiting = !self.watch.listed();
        self.list.prune(&items);
        self.follow_events();
        if let Some(printer) = &mut self.printer
            && self.watch.listed()
        {
            let (rt, client, scope) = (&self.rt, &self.client, self.scope.as_deref());
            printer.follow(rt, client, &self.resource, scope, &self.store.state());
        }
        if let Some(y) = &mut self.yaml {
            y.render(frame, area, status);
            return;
        }
        if let Some(key) = &self.viewing {
            match crate::find_in(&self.store, key) {
                Some(o) => {
                    let usage = self
                        .usage
                        .as_ref()
                        .and_then(|u| u.lock().unwrap().usage.get(key).copied());
                    let pods = self
                        .pods
                        .as_ref()
                        .map_or(0, |p| nodes::pod_counts(p).get(key).copied().unwrap_or(0));
                    let extra = self.events.as_mut().map(|events| ObjectExtra {
                        conditions: events::conditions(&o),
                        events,
                    });
                    return render_details(
                        frame,
                        area,
                        &details_of(&self.info, &o, usage.as_ref(), pods),
                        &mut TableState::default(),
                        status,
                        extra,
                    );
                }
                None => self.viewing = None, // deleted while open
            }
        }
        let matcher = SkimMatcherV2::default();
        let visible = visible_items(&items, &self.list, &matcher);
        let snapshot = self.usage.as_ref().map(|u| u.lock().unwrap().clone());
        let table = self.table();
        let kind = match (snapshot.as_ref(), panes::kind_of(&self.info), &table) {
            (Some(m), ..) => ListKind::Nodes(m),
            (None, Some(w), _) => ListKind::Pane(w),
            (None, None, Some(t)) => ListKind::Printed(t),
            _ => ListKind::Namespaces,
        };
        render_list(
            frame,
            area,
            kind,
            &visible,
            items.len(),
            &mut self.list,
            status,
        );
        if self.typing {
            let popup = frame
                .area()
                .centered(Constraint::Percentage(50), Constraint::Length(3));
            frame.render_widget(Clear, popup);
            frame.render_widget(
                Paragraph::new(self.list.query.as_str()).block(Block::bordered().title(" Search ")),
                popup,
            );
            frame.set_cursor_position((
                popup.x + 1 + self.list.query.chars().count() as u16,
                popup.y + 1,
            ));
        }
    }

    /// Watch the events of the object whose details are open, and no other.
    fn follow_events(&mut self) {
        if self.events.as_ref().map(|e| &e.key) == self.viewing.as_ref() {
            return;
        }
        self.events = self.viewing.as_ref().and_then(|key| {
            let object = crate::find_in(&self.store, key)?;
            let (kind, group) = (&self.info.kind, &self.info.group);
            let key = key.clone();
            Some(EventWatch::open(
                &self.rt,
                &self.client,
                key,
                &object,
                kind,
                group,
            ))
        });
    }

    /// The key of the highlighted row, in the order the list shows.
    fn selected(&self) -> Option<String> {
        let items = self.items();
        let matcher = SkimMatcherV2::default();
        let visible = visible_items(&items, &self.list, &matcher);
        self.list
            .table
            .selected()
            .and_then(|i| visible.get(i))
            .map(|n| n.name.clone())
    }

    /// Bulk targets: the marked rows on screen, else the highlighted one.
    fn targets(&self, selected: Option<String>) -> Vec<String> {
        let items = self.items();
        let matcher = SkimMatcherV2::default();
        let visible = visible_items(&items, &self.list, &matcher);
        self.list.targets(selected, &visible)
    }

    pub fn handle_key(&mut self, key: KeyEvent) -> Option<Action> {
        let ctrl = key.modifiers.contains(KeyModifiers::CONTROL);
        if let Some(y) = &mut self.yaml {
            match y.handle_key(key) {
                Some(Outcome::Close) => self.yaml = None,
                Some(Outcome::Copy(t)) => return Some(Action::Copy(t)),
                Some(Outcome::Save {
                    name,
                    text,
                    decoded,
                }) => {
                    return Some(Action::Save {
                        name,
                        text,
                        decoded,
                    });
                }
                None => {}
            }
            return None;
        }
        let node = nodes::is_nodes(&self.info);
        if let Some(k) = self.viewing.clone() {
            if let Some(events) = &mut self.events {
                match key.code {
                    KeyCode::Char('j') | KeyCode::Down => {
                        events.scroll.select_next();
                        return None;
                    }
                    KeyCode::Char('k') | KeyCode::Up => {
                        events.scroll.select_previous();
                        return None;
                    }
                    _ => {}
                }
            }
            match key.code {
                KeyCode::Char('d') if ctrl => return Some(Action::Delete(vec![k])),
                KeyCode::Char('e') => return Some(Action::Edit(k)),
                KeyCode::Char('s') if self.scalable() => return Some(Action::Scale(k)),
                KeyCode::Char('R') if self.restartable() => return Some(Action::Restart(k)),
                KeyCode::Char(c @ ('r' | 'H' | 'S' | 'p')) if self.is_argo_app() => {
                    return Some(Action::Argo(k, argo_op(c)));
                }
                KeyCode::Char(c @ ('r' | 'S')) if self.is_flux() => {
                    return Some(Action::Flux(k, flux_op(c)));
                }
                KeyCode::Char('t') if self.is_cronjob() => return Some(Action::Trigger(k)),
                KeyCode::Char('S') if self.is_cronjob() => return Some(Action::Suspend(k)),
                KeyCode::Char('y') => self.open_yaml(&k),
                KeyCode::Char('!') => return self.plugins(&k),
                KeyCode::Char('T') => return self.tree(&k),
                KeyCode::Char('H') if self.restartable() => return self.history(&k),
                KeyCode::Char('i') if node => {
                    let on_node = |p: &&Arc<Pod>| {
                        p.spec.as_ref().and_then(|s| s.node_name.as_deref()) == Some(k.as_str())
                    };
                    let pods = self.pods.as_ref().map(|s| s.state()).unwrap_or_default();
                    return Some(Action::Images {
                        title: format!("Images on {k}"),
                        rows: crate::images::counts(pods.iter().filter(on_node).map(|p| &**p)),
                    });
                }
                KeyCode::Char('n') if ctrl && self.can_pick_namespace() => {
                    return Some(Action::PickNamespace);
                }
                KeyCode::Char('c') if node => return Some(Action::Cordon(vec![k])),
                KeyCode::Char('u') if node => return Some(Action::Uncordon(vec![k])),
                KeyCode::Char('C') if node => return Some(Action::Drain(k)),
                KeyCode::Char(':') => return Some(Action::Command),
                KeyCode::Esc | KeyCode::Char('q' | 'd') => self.viewing = None,
                _ => {}
            }
            return None;
        }
        if self.typing {
            match key.code {
                KeyCode::Char(c) if !ctrl => {
                    self.list.query.push(c);
                    self.list.table.select_first();
                }
                KeyCode::Backspace => {
                    self.list.query.pop();
                    self.list.table.select_first();
                }
                KeyCode::Enter => self.typing = false,
                KeyCode::Esc => {
                    self.list.query.clear();
                    self.typing = false;
                }
                _ => {}
            }
            return None;
        }
        let selected = self.selected();
        match key.code {
            KeyCode::Char('d') if ctrl => {
                let keys = self.targets(selected);
                return (!keys.is_empty()).then_some(Action::Delete(keys));
            }
            KeyCode::Char(' ') => {
                if let Some(k) = &selected {
                    self.list.toggle(k);
                    self.list.table.select_next();
                }
            }
            KeyCode::Char('a') if ctrl => {
                let items = self.items();
                let matcher = SkimMatcherV2::default();
                let keys: Vec<String> = visible_items(&items, &self.list, &matcher)
                    .iter()
                    .map(|i| i.name.clone())
                    .collect();
                self.list.marked.extend(keys);
            }
            KeyCode::Esc if !self.list.marked.is_empty() => self.list.marked.clear(),
            KeyCode::Char('f') if ctrl && self.is_service() => {
                return selected.map(Action::PortForward);
            }
            KeyCode::Char('n') if ctrl && self.can_pick_namespace() => {
                return Some(Action::PickNamespace);
            }
            KeyCode::Char('/') => self.typing = true,
            KeyCode::Char(':') => return Some(Action::Command),
            KeyCode::Char('>') => self.list.sort_col = self.list.sort_col.step(1),
            KeyCode::Char('<') => self.list.sort_col = self.list.sort_col.step(-1),
            KeyCode::Char('A') => self.list.ascending = !self.list.ascending,
            KeyCode::Enter if node => {
                return selected.map(|n| Action::Pods {
                    scope: None,
                    filter: PodFilter {
                        crumbs: self.path_to(&n),
                        fields: Some(format!("spec.nodeName={n}")),
                        labels: None,
                    },
                });
            }
            KeyCode::Enter if panes::kind_of(&self.info).is_some_and(panes::has_pods) => {
                if let Some(k) = selected {
                    match self.workload_pods(&k) {
                        Some(action) => return Some(action),
                        None => self.viewing = Some(k), // no usable selector: describe instead
                    }
                }
            }
            KeyCode::Enter if panes::kind_of(&self.info).is_some_and(net_panes::has_hop) => {
                if let Some(k) = selected {
                    match self.hop(&k, false) {
                        Some(action) => return Some(action),
                        None => self.viewing = Some(k),
                    }
                }
            }
            KeyCode::Char('r') if panes::kind_of(&self.info).is_some_and(net_panes::has_routes) => {
                return selected.and_then(|k| self.hop(&k, true));
            }
            KeyCode::Char('c') if node => {
                let keys = self.targets(selected);
                return (!keys.is_empty()).then_some(Action::Cordon(keys));
            }
            KeyCode::Char('u') if node => {
                let keys = self.targets(selected);
                return (!keys.is_empty()).then_some(Action::Uncordon(keys));
            }
            KeyCode::Char('C') if node => return selected.map(Action::Drain),
            KeyCode::Char('l') => return selected.and_then(|k| self.logs(&k)),
            KeyCode::Char('T') => return selected.and_then(|k| self.tree(&k)),
            KeyCode::Char('!') => return selected.and_then(|k| self.plugins(&k)),
            KeyCode::Char('H') if self.restartable() => {
                return selected.and_then(|k| self.history(&k));
            }
            KeyCode::Char('d') | KeyCode::Enter => self.viewing = selected,
            KeyCode::Char('y') => {
                if let Some(k) = selected {
                    self.open_yaml(&k);
                }
            }
            KeyCode::Char('e') => return selected.map(Action::Edit),
            KeyCode::Char('s') if self.scalable() => return selected.map(Action::Scale),
            KeyCode::Char('R') if self.restartable() => return selected.map(Action::Restart),
            KeyCode::Char(c @ ('r' | 'H' | 'S' | 'p')) if self.is_argo_app() => {
                return selected.map(|k| Action::Argo(k, argo_op(c)));
            }
            KeyCode::Char(c @ ('r' | 'S')) if self.is_flux() => {
                return selected.map(|k| Action::Flux(k, flux_op(c)));
            }
            KeyCode::Char('t') if self.is_cronjob() => return selected.map(Action::Trigger),
            KeyCode::Char('S') if self.is_cronjob() => return selected.map(Action::Suspend),
            KeyCode::Esc | KeyCode::Char('q') if self.list.query.is_empty() => {
                return Some(Action::Close);
            }
            KeyCode::Esc | KeyCode::Char('q') => self.list.query.clear(),
            KeyCode::Char('j') | KeyCode::Down => self.list.table.select_next(),
            KeyCode::Char('k') | KeyCode::Up => self.list.table.select_previous(),
            _ => {}
        }
        None
    }

    /// Crumbs for a list opened from `key` of this one.
    fn path_to(&self, key: &str) -> Vec<String> {
        let mut path = self.base_crumbs();
        path.push(key.to_string());
        path
    }

    /// The next list down from `key`: Enter, or `r` for the routes of a Gateway or ListenerSet.
    fn hop(&self, key: &str, routes: bool) -> Option<Action> {
        let w = panes::kind_of(&self.info)?;
        let o = crate::find_in(&self.store, key)?;
        let hop = if routes {
            net_panes::routes(w, &o)
        } else {
            net_panes::enter(w, &o)
        }?;
        let path = self.path_to(key);
        Some(match hop {
            net_panes::Hop::Open(targets) => Action::Open { targets, path },
            net_panes::Hop::Tree(src) => Action::Tree(src),
            net_panes::Hop::Pods(labels) => Action::Pods {
                scope: o.namespace(),
                filter: PodFilter {
                    crumbs: path,
                    fields: None,
                    labels,
                },
            },
        })
    }

    /// `l`: the logs of whatever Enter would list as pods.
    fn logs(&self, key: &str) -> Option<Action> {
        let action = if panes::kind_of(&self.info).is_some_and(panes::has_pods) {
            self.workload_pods(key)
        } else if panes::kind_of(&self.info).is_some_and(net_panes::has_hop) {
            self.hop(key, false)
        } else {
            None
        };
        match action? {
            Action::Pods { scope, filter } => Some(Action::Logs {
                scope,
                labels: filter.labels?,
                title: filter.crumbs.join("/"),
            }),
            _ => None,
        }
    }

    /// The pods a workload selects: its own namespace plus its `spec.selector`.
    fn workload_pods(&self, key: &str) -> Option<Action> {
        let o = crate::find_in(&self.store, key)?;
        let labels = Some(panes::label_selector(&o)).filter(|s| !s.is_empty())?;
        Some(Action::Pods {
            scope: o.namespace(),
            filter: PodFilter {
                crumbs: self.path_to(key),
                fields: None,
                labels: Some(labels),
            },
        })
    }

    fn open_yaml(&mut self, key: &str) {
        let value =
            crate::find_in(&self.store, key).and_then(|o| serde_yaml_ng::to_value(&*o).ok());
        let secret = self.info.group.is_empty() && self.info.name == "secrets";
        self.yaml = value.map(|v| {
            let name = key.to_string();
            if secret {
                YamlView::secret(name, v)
            } else {
                YamlView::new(name, v)
            }
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn object(json: &str) -> DynamicObject {
        serde_yaml_ng::from_str(json).unwrap()
    }

    #[test]
    fn status_is_guessed_from_phase_conditions_or_state() {
        let base = r#"{"apiVersion": "x/v1", "kind": "Thing", "metadata": {"name": "a", "namespace": "n"}"#;
        assert_eq!(
            dyn_status(&object(&format!(
                r#"{base}, "status": {{"phase": "Bound"}}}}"#
            ))),
            "Bound"
        );
        let ready = r#", "status": {"conditions": [{"type": "Other", "status": "False"}, {"type": "Ready", "status": "True"}]}}"#;
        assert_eq!(dyn_status(&object(&format!("{base}{ready}"))), "Ready");
        let not = r#", "status": {"conditions": [{"type": "Ready", "status": "False"}]}}"#;
        assert_eq!(dyn_status(&object(&format!("{base}{not}"))), "NotReady");
        assert_eq!(
            dyn_status(&object(&format!(
                r#"{base}, "status": {{"state": "Pending"}}}}"#
            ))),
            "Pending"
        );
        assert_eq!(dyn_status(&object(&format!("{base}}}"))), "");
    }

    #[test]
    fn all_namespaces_keys_carry_the_namespace() {
        let o = object(
            r#"{"apiVersion": "x/v1", "kind": "Thing", "metadata": {"name": "a", "namespace": "n"}}"#,
        );
        assert_eq!(dyn_item(&o, true, None, None).name, "n/a");
        assert_eq!(dyn_item(&o, false, None, None).name, "a");
    }
}
