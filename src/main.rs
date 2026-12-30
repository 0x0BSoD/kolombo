#[cfg(test)]
mod app_tests;
mod apply;
mod argo_panes;
mod batch_panes;
mod capi_panes;
mod config;
mod container_view;
mod core_panes;
mod dashboard;
mod drain;
mod events;
#[cfg(test)]
mod fake;
mod flux;
mod generic_view;
mod helm;
mod history;
mod images;
mod issues;
mod log_view;
mod net_panes;
mod nodes;
mod object_tree;
mod ops_panes;
mod panes;
mod port_forward;
mod resources;
mod sanitize;
mod save;
mod selector;
mod shell;
mod spinner;
mod state;
mod table;
mod theme;
mod tree_view;
mod views;
mod watch;
mod yaml_view;

use anyhow::Context as _;
use fuzzy_matcher::{FuzzyMatcher, skim::SkimMatcherV2};
use k8s_openapi::{
    api::core::v1::{Container, ContainerState, Event as KubeEvent, Namespace, Pod},
    apimachinery::pkg::apis::meta::v1::{ObjectMeta, Time},
    jiff,
    serde::{Serialize, de::DeserializeOwned},
};
use kube::core::SelectorExt;
use kube::{
    Api, Client, Resource, ResourceExt,
    api::{DeleteParams, ListParams, Patch, PatchParams, PostParams},
    core::{ApiResource, DynamicObject, GroupVersionKind},
    runtime::{reflector, reflector::Store, watcher},
};
use ratatui::{
    DefaultTerminal, Frame,
    crossterm::event::{self, Event, KeyCode, KeyEvent, KeyModifiers},
    layout::{Alignment, Constraint, Layout, Rect},
    style::{Color, Modifier, Style},
    text::{Line, Span},
    widgets::{
        Block, Cell, Clear, List, ListItem, ListState, Paragraph, Row, Table, TableState, Wrap,
    },
};
use std::{
    collections::{BTreeMap, HashMap, HashSet, VecDeque},
    fmt::Debug,
    hash::Hash,
    path::{Path, PathBuf},
    process::Command,
    sync::{
        Arc, Mutex, OnceLock,
        mpsc::{self, Sender},
    },
    time::{Duration, Instant},
};
use views::{Listing, View};
use yaml_view::{Outcome, YamlView};

/// Everything the generic helpers need from a Kubernetes resource type.
/// One name instead of a six-line `where` clause on every function.
/// Any object type the generic helpers (edit, delete, find) can work with. Typed ones like Pod have
/// `DynamicType = ()`; an untyped DynamicObject carries its ApiResource there instead.
trait Kind:
    Resource<DynamicType: Clone + Eq + Hash>
    + Clone
    + Debug
    + Serialize
    + DeserializeOwned
    + Send
    + Sync
    + 'static
{
}
impl<K> Kind for K where
    K: Resource<DynamicType: Clone + Eq + Hash>
        + Clone
        + Debug
        + Serialize
        + DeserializeOwned
        + Send
        + Sync
        + 'static
{
}

/// One row of a list, already boiled down from a Namespace or a Pod.
struct Item {
    name: String,
    forwarded: bool, // has a live port forward: marked next to the name
    on_node: String, // the node it runs on or is pinned to; empty when there is none
    status: String,
    created: i64,                         // unix seconds
    labels: Vec<(String, String)>,        // user labels only, sorted by key
    pod: Option<PodCols>,                 // pod-only columns; None for namespaces
    node: Option<nodes::NodeCols>,        // node-only columns
    extra: Option<Vec<(String, Color)>>,  // workload columns, in the order of `panes::columns`
    selectable: BTreeMap<String, String>, // every label; filled only for a selector search
}

/// True for `kubernetes.io/...` and `*.kubernetes.io/...` keys (system-managed).
fn is_system_label(key: &str) -> bool {
    key.split_once('/')
        .is_some_and(|(prefix, _)| prefix == "kubernetes.io" || prefix.ends_with(".kubernetes.io"))
}

/// User labels worth a pill. A namespace's `name` label just repeats its name, so it can be hidden.
fn labels_of(meta: &ObjectMeta, hide_name: bool) -> Vec<(String, String)> {
    meta.labels
        .iter()
        .flatten() // Option<BTreeMap> -> entries (BTreeMap is already key-sorted)
        .filter(|(k, _)| !is_system_label(k) && !(hide_name && *k == "name"))
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect()
}

fn created_secs(meta: &ObjectMeta) -> i64 {
    meta.creation_timestamp
        .as_ref()
        .map_or(0, |t| t.0.as_second())
}

fn ns_item(ns: &Namespace) -> Item {
    Item {
        name: ns.name_any(),
        forwarded: false,
        on_node: String::new(),
        status: ns
            .status
            .as_ref()
            .and_then(|s| s.phase.clone())
            .unwrap_or_default(),
        created: created_secs(&ns.metadata),
        labels: labels_of(&ns.metadata, true),
        pod: None,
        node: None,
        extra: None,
        selectable: Default::default(),
    }
}

/// What `kubectl get pods` would put in STATUS. `status.phase` alone says "Running" for a
/// crash-looping pod, so look at deletion and container states first.
/// shortcut: init containers (Init:0/1) are not looked at, add if you miss them.
fn pod_status(pod: &Pod) -> String {
    if pod.metadata.deletion_timestamp.is_some() {
        return "Terminating".into();
    }
    let Some(status) = &pod.status else {
        return String::new();
    };
    let containers: Vec<_> = status.container_statuses.iter().flatten().collect();
    // `?` inside a closure returns None from the closure, which find_map skips.
    let waiting = containers
        .iter()
        .find_map(|c| c.state.as_ref()?.waiting.as_ref()?.reason.clone());
    if let Some(reason) = waiting {
        return reason;
    }
    let failed = containers.iter().find_map(|c| {
        let t = c.state.as_ref()?.terminated.as_ref()?;
        if t.exit_code != 0 {
            t.reason.clone()
        } else {
            None
        }
    });
    failed.or_else(|| status.phase.clone()).unwrap_or_default()
}

/// (ready containers, total containers)
fn pod_ready(pod: &Pod) -> (usize, usize) {
    let total = pod.spec.as_ref().map_or(0, |s| s.containers.len());
    let ready = pod
        .status
        .as_ref()
        .and_then(|s| s.container_statuses.as_ref())
        .map_or(0, |cs| cs.iter().filter(|c| c.ready).count());
    (ready, total)
}

fn pod_restarts(pod: &Pod) -> i32 {
    pod.status
        .as_ref()
        .and_then(|s| s.container_statuses.as_ref())
        .map_or(0, |cs| cs.iter().map(|c| c.restart_count).sum())
}

/// The container kubectl would pick: the `default-container` annotation, else the first one.
fn default_container(pod: &Pod) -> Option<&Container> {
    let spec = pod.spec.as_ref()?;
    let wanted = pod
        .annotations()
        .get("kubectl.kubernetes.io/default-container");
    wanted
        .and_then(|n| spec.containers.iter().find(|c| &c.name == n))
        .or(spec.containers.first())
}

/// `registry.example.com/team/app:1.2` -> `team/app:1.2`, and a long digest cut short.
fn short_image(image: &str) -> String {
    let image = match image.split_once('/') {
        Some((host, rest)) if host.contains('.') || host.contains(':') || host == "localhost" => {
            rest
        }
        _ => image,
    };
    match image.split_once("@sha256:") {
        Some((name, digest)) => {
            let short: String = digest.chars().take(7).collect();
            format!("{name}@sha256:{short}")
        }
        None => image.to_string(),
    }
}

/// A Kubernetes quantity ("250m", "1.5", "128Mi", "1e3") as a plain number.
fn quantity(q: &str) -> Option<f64> {
    const UNITS: [(&str, f64); 15] = [
        ("Ki", 1024.0),
        ("Mi", 1048576.0),
        ("Gi", 1073741824.0),
        ("Ti", 1099511627776.0),
        ("Pi", 1125899906842624.0),
        ("Ei", 1152921504606846976.0),
        ("n", 1e-9),
        ("u", 1e-6),
        ("m", 1e-3),
        ("k", 1e3),
        ("M", 1e6),
        ("G", 1e9),
        ("T", 1e12),
        ("P", 1e15),
        ("E", 1e18),
    ];
    let (num, unit) = UNITS
        .iter()
        .find_map(|(suffix, unit)| q.strip_suffix(suffix).map(|n| (n, *unit)))
        .unwrap_or((q, 1.0));
    num.parse::<f64>().ok().map(|v| v * unit)
}

/// CPU quantity -> millicores.
fn parse_cpu(q: &str) -> Option<u64> {
    quantity(q).map(|cores| (cores * 1000.0).round() as u64)
}

/// Memory quantity -> bytes.
fn parse_mem(q: &str) -> Option<u64> {
    quantity(q).map(|bytes| bytes.round() as u64)
}

fn cpu_text(milli: Option<u64>) -> String {
    milli.map_or("-".into(), |m| format!("{m}m"))
}

const BAR_CELLS: usize = 6;

/// Braille meter: each cell holds 8 dots, so 6 cells give 48 steps. Scale is the limit,
/// else the request; with neither (or no metrics) only the dim track shows.
fn usage_bar(used: Option<u64>, req: Option<u64>, lim: Option<u64>) -> Line<'static> {
    const LEVELS: [char; 9] = ['⣀', '⡀', '⣀', '⣄', '⣤', '⣦', '⣶', '⣷', '⣿'];
    let track = Style::new().fg(crate::theme::DIM);
    let ratio = match (used, lim.or(req)) {
        (Some(u), Some(d)) if d > 0 => (u as f64 / d as f64).min(1.0),
        _ => return Line::from(Span::styled("⣀".repeat(BAR_CELLS), track)),
    };
    let color = if ratio >= 0.9 {
        Color::Red
    } else if ratio >= 0.7 {
        Color::Yellow
    } else {
        Color::Green
    };
    let dots = (ratio * (BAR_CELLS * 8) as f64).round() as usize;
    let spans = (0..BAR_CELLS).map(|i| {
        let n = dots.saturating_sub(i * 8).min(8);
        Span::styled(
            LEVELS[n].to_string(),
            if n == 0 {
                track
            } else {
                Style::new().fg(color)
            },
        )
    });
    Line::from(spans.collect::<Vec<_>>())
}

fn mem_text(bytes: Option<u64>) -> String {
    match bytes {
        None => "-".into(),
        Some(b) if b >= 1 << 30 => format!("{:.1}Gi", b as f64 / (1u64 << 30) as f64),
        Some(b) if b >= 1 << 20 => format!("{}Mi", b >> 20),
        Some(b) => format!("{}Ki", b >> 10),
    }
}

/// What the pod as a whole asks for, or may use, of one resource: its containers and sidecars
/// together, or more if an init container needs more while it runs. None when no container sets it.
/// One container without a limit leaves the pod without one.
fn sum_resource(pod: &Pod, limits: bool, key: &str, parse: fn(&str) -> Option<u64>) -> Option<u64> {
    let spec = pod.spec.as_ref()?;
    let amount = |c: &Container| {
        let r = c.resources.as_ref()?;
        let map = if limits { &r.limits } else { &r.requests }.as_ref()?;
        parse(&map.get(key)?.0)
    };
    // an init container that restarts forever is a sidecar: it stays
    let sidecar = |c: &Container| c.restart_policy.as_deref() == Some("Always");
    let mut total: Option<u64> = None;
    let mut unlimited = false;
    let mut peak = 0; // while the init containers run, one by one, next to the sidecars so far
    for c in spec.init_containers.iter().flatten() {
        let own = amount(c);
        if sidecar(c) {
            unlimited |= own.is_none();
            total = own.map(|n| n + total.unwrap_or(0)).or(total);
        } else {
            peak = peak.max(own.unwrap_or(0) + total.unwrap_or(0));
        }
    }
    for own in spec.containers.iter().map(amount) {
        unlimited |= own.is_none();
        total = own.map(|n| n + total.unwrap_or(0)).or(total);
    }
    if limits && unlimited {
        return None;
    }
    let total = (peak > 0).then_some(peak).max(total)?;
    let overhead = spec.overhead.as_ref().and_then(|o| parse(&o.get(key)?.0));
    Some(total + overhead.unwrap_or(0))
}

/// The pod-only columns of the list.
struct PodCols {
    ready: String,
    restarts: String,
    image: String,        // of the default container
    cpu_req: Option<u64>, // millicores, summed over containers
    cpu_lim: Option<u64>,
    mem_req: Option<u64>, // bytes
    mem_lim: Option<u64>,
}

fn pod_cols(pod: &Pod) -> PodCols {
    let (ready, total) = pod_ready(pod);
    PodCols {
        ready: format!("{ready}/{total}"),
        restarts: pod_restarts(pod).to_string(),
        image: default_container(pod)
            .and_then(|c| c.image.as_deref())
            .map(short_image)
            .unwrap_or_default(),
        cpu_req: sum_resource(pod, false, "cpu", parse_cpu),
        cpu_lim: sum_resource(pod, true, "cpu", parse_cpu),
        mem_req: sum_resource(pod, false, "memory", parse_mem),
        mem_lim: sum_resource(pod, true, "memory", parse_mem),
    }
}

/// The node the pod was scheduled to; None while it is waiting for one.
fn pod_node_name(pod: &Pod) -> Option<String> {
    let node = pod.spec.as_ref()?.node_name.clone()?;
    (!node.is_empty()).then_some(node)
}

/// `all` = the list spans namespaces, so the name alone is not unique: key and shown name are `ns/name`.
fn pod_item(pod: &Pod, all: bool) -> Item {
    Item {
        name: if all {
            format!("{}/{}", pod.namespace().unwrap_or_default(), pod.name_any())
        } else {
            pod.name_any()
        },
        forwarded: false,
        on_node: pod_node_name(pod).unwrap_or_default(),
        status: pod_status(pod),
        created: created_secs(&pod.metadata),
        labels: Vec::new(), // the pod list shows image and resources instead
        pod: Some(pod_cols(pod)),
        node: None,
        extra: None,
        selectable: Default::default(),
    }
}

/// Live usage of one pod, from metrics-server.
#[derive(Clone, Copy)]
struct Usage {
    cpu: u64, // millicores
    mem: u64, // bytes
}

/// What the background poller learned. `available` is None until the first answer.
#[derive(Clone, Default)]
struct MetricsState {
    available: Option<bool>,
    usage: HashMap<String, Usage>,
}

const POLL_SECS: u64 = 10;
const HISTORY: usize = 60; // samples kept per container: 10 minutes at one per 10s

/// Recent usage per (pod, container), oldest first. Kept apart from `MetricsState` because that
/// is cloned every frame and this is not.
type History = HashMap<(String, String), VecDeque<Usage>>;

/// Ask metrics-server (metrics.k8s.io) for every pod of a namespace: pod -> usage per container.
/// There are no typed structs for it in k8s-openapi, so read it as a dynamic object.
/// How long a poll waits for one answer. The client itself has no limit: watches and log streams
/// share it. Without one here, a request lost to a dropped VPN would stop the polling for good.
const ANSWER_LIMIT: Duration = Duration::from_secs(30);

async fn answered<T>(
    request: impl Future<Output = Result<T, kube::Error>>,
) -> Result<T, kube::Error> {
    match tokio::time::timeout(ANSWER_LIMIT, request).await {
        Ok(answer) => answer,
        Err(_) => {
            let why = format!("timed out: no answer in {}s", ANSWER_LIMIT.as_secs());
            Err(kube::Error::Service(why.into()))
        }
    }
}

/// List everything in pages, so that no single answer grows with the cluster: each page has the
/// time limit to itself, and the API server never has to build one huge response.
async fn list_all<T: Clone, F>(
    params: &ListParams,
    page: impl Fn(ListParams) -> F,
) -> Result<Vec<T>, kube::Error>
where
    F: Future<Output = Result<kube::api::ObjectList<T>, kube::Error>>,
{
    let mut params = params.clone();
    params.limit.get_or_insert(500);
    let mut items = Vec::new();
    loop {
        match answered(page(params.clone())).await {
            Ok(list) => {
                items.extend(list.items);
                match list.metadata.continue_.filter(|token| !token.is_empty()) {
                    Some(token) => params.continue_token = Some(token),
                    None => return Ok(items),
                }
            }
            // the snapshot behind the pages is gone: once more, in one piece
            Err(kube::Error::Api(e)) if e.code == 410 && params.continue_token.is_some() => {
                items.clear();
                params.continue_token = None;
                params.limit = None;
            }
            Err(e) => return Err(e),
        }
    }
}

async fn fetch_metrics(
    client: &Client,
    ns: Option<&str>,
) -> Result<HashMap<String, Vec<(String, Usage)>>, kube::Error> {
    let gvk = GroupVersionKind::gvk("metrics.k8s.io", "v1beta1", "PodMetrics");
    let resource = ApiResource::from_gvk_with_plural(&gvk, "pods");
    let api: Api<DynamicObject> = match ns {
        Some(ns) => Api::namespaced_with(client.clone(), ns, &resource),
        None => Api::all_with(client.clone(), &resource),
    };
    let list = answered(api.list(&ListParams::default())).await?;
    Ok(list
        .items
        .iter()
        .map(|o| {
            // Indexing a serde_json Value with a missing key gives Null, so no unwraps needed.
            let containers = o.data["containers"]
                .as_array()
                .into_iter()
                .flatten()
                .map(|c| {
                    let cpu = c["usage"]["cpu"].as_str().and_then(parse_cpu).unwrap_or(0);
                    let mem = c["usage"]["memory"]
                        .as_str()
                        .and_then(parse_mem)
                        .unwrap_or(0);
                    (
                        c["name"].as_str().unwrap_or_default().to_string(),
                        Usage { cpu, mem },
                    )
                })
                .collect();
            let key = if ns.is_some() {
                o.name_any()
            } else {
                format!("{}/{}", o.namespace().unwrap_or_default(), o.name_any())
            };
            (key, containers)
        })
        .collect())
}

fn status_color(s: &str) -> Color {
    match s {
        "Running" | "Active" | "Succeeded" | "Completed" | "Ready" | "Available" | "Healthy"
        | "Synced" | "Bound" | "Established" | "OK" | "Normal" | "Programmed" | "Accepted"
        | "Complete" | "Provisioned" => Color::Green,
        "Pending" | "Terminating" | "ContainerCreating" | "PodInitializing" | "Updating"
        | "Paused" | "Provisioning" | "ScalingUp" | "ScalingDown" | "Deleting" | "Released"
        | "Degraded" | "AtLimit" | "Warning" | "Suspended" => Color::Yellow,
        "ScaledToZero" | "NoNodes" => crate::theme::DIM,
        _ if s.starts_with("Init:") || s.contains("SchedulingDisabled") => Color::Yellow,
        _ => Color::Red,
    }
}

/// What the details pane shows: the metadata (labels/annotations tables) plus kind-specific info rows.
struct Details {
    meta: ObjectMeta,
    info: Vec<Line<'static>>,
    pod: Option<PodExtra>, // pods also show containers, conditions and events
    node: Option<nodes::NodeExtra>, // nodes show resource bars and conditions
}

struct ContainerRow {
    raw_name: String, // without the init: prefix
    init: bool,
    name: String,
    state: String,
    color: Color,
    ready: bool,
    restarts: i32,
    last: String,
    image: String,
}

struct CondRow {
    kind: String,
    ok: bool,
    age: String,
    reason: String,
}

struct EventRow {
    age: String,
    kind: String,
    reason: String,
    message: String,
}

struct PodExtra {
    containers: Vec<ContainerRow>,
    conditions: Vec<CondRow>,
    events: Vec<EventRow>, // newest first
}

fn ago(t: &Time) -> String {
    format_age(jiff::Timestamp::now().as_second() - t.0.as_second())
}

/// Init containers first, then the main ones, each joined with its status by name.
fn container_rows(pod: &Pod) -> Vec<ContainerRow> {
    let Some(spec) = &pod.spec else { return vec![] };
    let status = pod.status.as_ref();
    let init = spec.init_containers.iter().flatten().map(|c| (c, true));
    let main = spec.containers.iter().map(|c| (c, false));
    init.chain(main)
        .map(|(c, is_init)| {
            let list = if is_init {
                status.and_then(|s| s.init_container_statuses.as_ref())
            } else {
                status.and_then(|s| s.container_statuses.as_ref())
            };
            let cs = list.and_then(|l| l.iter().find(|s| s.name == c.name));
            let (state, color) = match cs.and_then(|s| s.state.as_ref()) {
                Some(ContainerState {
                    running: Some(r), ..
                }) => (
                    format!(
                        "Running {}",
                        r.started_at.as_ref().map_or(String::new(), ago)
                    ),
                    Color::Green,
                ),
                Some(ContainerState {
                    waiting: Some(w), ..
                }) => {
                    let reason = w.reason.clone().unwrap_or_else(|| "Waiting".into());
                    let color = status_color(&reason);
                    (reason, color)
                }
                Some(ContainerState {
                    terminated: Some(t),
                    ..
                }) => {
                    let reason = t.reason.clone().unwrap_or_else(|| "Terminated".into());
                    (
                        format!("{reason} ({})", t.exit_code),
                        if t.exit_code == 0 {
                            Color::Green
                        } else {
                            Color::Red
                        },
                    )
                }
                _ => ("-".into(), crate::theme::DIM),
            };
            let last = cs
                .and_then(|s| s.last_state.as_ref()?.terminated.as_ref())
                .map(|t| {
                    let when = t
                        .finished_at
                        .as_ref()
                        .map_or(String::new(), |t| format!(" {} ago", ago(t)));
                    format!(
                        "{} ({}){when}",
                        t.reason.clone().unwrap_or_default(),
                        t.exit_code
                    )
                })
                .unwrap_or_default();
            ContainerRow {
                raw_name: c.name.clone(),
                init: is_init,
                name: if is_init {
                    format!("init:{}", c.name)
                } else {
                    c.name.clone()
                },
                state,
                color,
                ready: cs.is_some_and(|s| s.ready),
                restarts: cs.map_or(0, |s| s.restart_count),
                last,
                image: short_image(c.image.as_deref().unwrap_or_default()),
            }
        })
        .collect()
}

fn condition_rows(pod: &Pod) -> Vec<CondRow> {
    pod.status
        .iter()
        .flat_map(|s| s.conditions.iter().flatten())
        .map(|c| CondRow {
            kind: c.type_.clone(),
            ok: c.status == "True",
            age: c.last_transition_time.as_ref().map_or(String::new(), ago),
            reason: c.reason.clone().unwrap_or_default(),
        })
        .collect()
}

/// When an event was last seen, and how often. A repeating one keeps both in its `series` when it
/// was written through the newer events API.
fn event_seen(e: &KubeEvent) -> (i64, i32) {
    let series = e.series.as_ref();
    let at = [
        e.last_timestamp.as_ref().map(|t| t.0.as_second()),
        series
            .and_then(|s| s.last_observed_time.as_ref())
            .map(|t| t.0.as_second()),
        e.event_time.as_ref().map(|t| t.0.as_second()),
    ];
    let at = at.into_iter().flatten().max();
    let count = e.count.max(series.and_then(|s| s.count)).unwrap_or(1);
    (at.unwrap_or_else(|| created_secs(&e.metadata)), count)
}

/// One event as a table row, with its time to sort by.
fn event_row(e: &KubeEvent) -> (i64, EventRow) {
    let (at, count) = event_seen(e);
    let count = match count {
        ..=1 => String::new(),
        n => format!(" (x{n})"),
    };
    let row = EventRow {
        age: format!(
            "{}{count}",
            format_age(jiff::Timestamp::now().as_second() - at)
        ),
        kind: e.type_.clone().unwrap_or_default(),
        reason: e.reason.clone().unwrap_or_default(),
        message: sanitize::clean(&e.message.clone().unwrap_or_default().replace('\n', " ")),
    };
    (at, row)
}

/// Events about this pod from the namespace's event informer, newest first.
fn pod_events(pod: &Pod, store: &Store<KubeEvent>) -> Vec<EventRow> {
    let (name, uid) = (pod.name_any(), pod.metadata.uid.as_deref());
    // the kubelet knows a static pod by another UID, kept in this annotation
    let static_uid = pod.annotations().get("kubernetes.io/config.mirror");
    let mut found: Vec<(i64, EventRow)> = store
        .state()
        .iter()
        .filter(|e| {
            e.involved_object.name.as_deref() == Some(&name)
                && (uid.is_none()
                    || e.involved_object.uid.as_deref() == uid
                    || (static_uid.is_some() && e.involved_object.uid.as_ref() == static_uid))
        })
        .map(|e| event_row(e))
        .collect();
    found.sort_by_key(|(at, _)| std::cmp::Reverse(*at));
    found.into_iter().map(|(_, r)| r).collect()
}

fn field(k: &str, v: Span<'static>) -> Line<'static> {
    Line::from(vec![
        Span::styled(format!("{k:<10}"), Style::new().fg(crate::theme::DIM)),
        v,
    ])
}

/// Errors often carry a raw JSON body (`... {"kind":"Status","message":"...","reason":"..."}`).
/// Replace it with `message (reason, code N)`; anything that is not such an object stays as is.
pub(crate) fn tidy_error(text: &str) -> String {
    use k8s_openapi::serde_json::{Deserializer, Value};
    let Some(at) = text.find('{') else {
        return text.to_string();
    };
    // Only the first JSON value: text after the closing brace must not defeat the parse.
    let Some(Ok(Value::Object(o))) = Deserializer::from_str(&text[at..])
        .into_iter::<Value>()
        .next()
    else {
        return text.to_string();
    };
    let Some(msg) = ["message", "error", "msg", "detail"]
        .iter()
        .find_map(|k| o.get(*k).and_then(Value::as_str))
    else {
        return text.to_string();
    };
    let mut extra = Vec::new();
    if let Some(r) = o.get("reason").and_then(Value::as_str) {
        extra.push(r.to_string());
    }
    if let Some(c) = o.get("code").and_then(Value::as_u64) {
        extra.push(format!("code {c}"));
    }
    let extra = if extra.is_empty() {
        String::new()
    } else {
        format!(" ({})", extra.join(", "))
    };
    format!("{}{msg}{extra}", &text[..at])
}

/// Words that mark a status text as a failure.
const FAILURE_WORDS: [&str; 16] = [
    "error",
    "failed",
    "cannot",
    "denied",
    "forbidden",
    "timed out",
    "timeout",
    "refused",
    "not found",
    "unauthorized",
    "conflict",
    "invalid",
    "unreachable",
    "not saved",
    "not evicted",
    "read-only",
];

fn is_failure(text: &str) -> bool {
    let low = text.to_lowercase();
    FAILURE_WORDS.iter().any(|w| low.contains(w))
}

/// How long a message stays on the bottom line.
fn notice_ttl(text: &str) -> Duration {
    Duration::from_secs(if is_failure(text) { 12 } else { 5 })
}

/// Bottom-line text of a list: red when it reports a failure, plain otherwise.
fn status_line(status: &str) -> Line<'static> {
    let status = sanitize::clean(&tidy_error(status));
    let style = if is_failure(&status) {
        Style::new().fg(Color::Red)
    } else {
        Style::new()
    };
    Line::styled(format!(" {status} "), style)
}

fn status_span(status: &str) -> Span<'static> {
    Span::styled(format!("● {status}"), Style::new().fg(status_color(status)))
}

fn created_text(meta: &ObjectMeta) -> String {
    meta.creation_timestamp.as_ref().map_or(String::new(), |t| {
        format!(
            "{} ({} ago)",
            t.0,
            format_age(jiff::Timestamp::now().as_second() - t.0.as_second())
        )
    })
}

fn ns_details(ns: &Namespace) -> Details {
    let status = ns
        .status
        .as_ref()
        .and_then(|s| s.phase.clone())
        .unwrap_or_default();
    Details {
        meta: ns.metadata.clone(),
        info: vec![
            field("Status", status_span(&status)),
            field("Created", Span::raw(created_text(&ns.metadata))),
            field(
                "UID",
                Span::raw(ns.metadata.uid.clone().unwrap_or_default()),
            ),
        ],
        pod: None,
        node: None,
    }
}

fn pod_details(pod: &Pod, events: &Store<KubeEvent>) -> Details {
    let cols = pod_cols(pod);
    let status = pod.status.as_ref();
    let spec = pod.spec.as_ref();
    let text = |v: Option<&String>| Span::raw(v.cloned().unwrap_or_default());
    let owner = pod
        .owner_references()
        .iter()
        .find(|o| o.controller == Some(true))
        .map_or(String::new(), |o| format!("{}/{}", o.kind, o.name));
    let ips = format!(
        "{} (host {})",
        status.and_then(|s| s.pod_ip.clone()).unwrap_or_default(),
        status.and_then(|s| s.host_ip.clone()).unwrap_or_default()
    );
    Details {
        meta: pod.metadata.clone(),
        info: vec![
            field("Status", status_span(&pod_status(pod))),
            field("Owner", Span::raw(owner)),
            field("Node", text(spec.and_then(|s| s.node_name.as_ref()))),
            field("IP", Span::raw(ips)),
            field("QoS", text(status.and_then(|s| s.qos_class.as_ref()))),
            field(
                "Account",
                text(spec.and_then(|s| s.service_account_name.as_ref())),
            ),
            field(
                "CPU",
                Span::raw(format!(
                    "req {}  limit {}",
                    cpu_text(cols.cpu_req),
                    cpu_text(cols.cpu_lim)
                )),
            ),
            field(
                "Memory",
                Span::raw(format!(
                    "req {}  limit {}",
                    mem_text(cols.mem_req),
                    mem_text(cols.mem_lim)
                )),
            ),
            field("Created", Span::raw(created_text(&pod.metadata))),
        ],
        pod: Some(PodExtra {
            containers: container_rows(pod),
            conditions: condition_rows(pod),
            events: pod_events(pod, events),
        }),
        node: None,
    }
}

/// Key/value table for a labels/annotations map, with a count in the title.
/// At most `limit` rows (the last one becomes "+N more"); the huge last-applied annotation is skipped.
fn map_table<'a>(
    title: &str,
    map: &'a Option<BTreeMap<String, String>>,
    limit: usize,
) -> Table<'a> {
    let dim = Style::new().fg(crate::theme::DIM);
    let mut rows: Vec<Row> = map
        .iter()
        .flatten()
        .filter(|(k, _)| k.as_str() != "kubectl.kubernetes.io/last-applied-configuration")
        .map(|(k, v)| {
            Row::new([
                Cell::from(k.as_str()).style(Style::new().fg(Color::Cyan)),
                Cell::from(v.as_str()),
            ])
        })
        .collect();
    let count = rows.len();
    if count > limit {
        rows.truncate(limit.saturating_sub(1));
        rows.push(Row::new([Cell::from(format!(
            "… +{} more",
            count + 1 - limit
        ))
        .style(dim)]));
    }
    if rows.is_empty() {
        rows.push(Row::new([Cell::from("<none>").style(dim)]));
    }
    Table::new(rows, [Constraint::Percentage(40), Constraint::Fill(1)])
        .header(
            Row::new(["KEY", "VALUE"])
                .style(Style::new().add_modifier(Modifier::BOLD).fg(Color::Yellow)),
        )
        .block(
            Block::bordered()
                .border_style(dim)
                .title(format!(" {title} ({count}) ")),
        )
}

/// What the header shows about the connection.
struct HeaderInfo {
    context: String,
    version: Arc<OnceLock<String>>, // filled by a background task; None until the API answers
}

const NO_CONTEXT: &str = "unknown";

/// Name of the current kubeconfig context.
fn current_context() -> String {
    kube::config::Kubeconfig::read()
        .ok()
        .and_then(|c| c.current_context)
        .unwrap_or_else(|| NO_CONTEXT.into())
}

type Hints = &'static [(&'static str, &'static str)];

const TREE_HINTS: Hints = &[
    ("j/k", "move"),
    ("g/G", "top/bottom"),
    ("Space", "fold"),
    (":", "resource"),
    ("Esc/q", "back"),
];
const HELM_HINTS: Hints = &[
    ("Enter", "resource tree"),
    ("H", "history"),
    ("y", "values"),
    ("j/k", "move"),
    (":", "resource"),
    ("Esc/q", "dashboard"),
];
const HISTORY_HINTS: Hints = &[("Enter", "roll back"), ("j/k", "move"), ("Esc/q", "back")];
const APPLY_HINTS: Hints = &[
    ("Enter", "apply"),
    ("F", "force"),
    ("j/k", "scroll"),
    ("Esc/q", "back"),
];
const ISSUE_HINTS: Hints = &[
    ("Enter", "open"),
    ("j/k", "move"),
    (":", "resource"),
    ("Esc/q", "back"),
];
const PF_HINTS: Hints = &[
    ("j/k", "move"),
    ("^d", "stop forward"),
    ("y", "copy address"),
    (":", "resource"),
    ("Esc/q", "back"),
];
const SERVICE_HINTS: Hints = &[
    ("Enter", "pods"),
    ("l", "logs"),
    ("^f", "port forward"),
    ("T", "tree"),
    ("d", "describe"),
    ("/", "search"),
    (":", "resource"),
    ("e", "edit"),
    ("y", "yaml"),
    ("!", "plugins"),
    ("Space", "select"),
    ("^d", "delete"),
    ("< >", "sort column"),
    ("A", "asc/desc"),
    ("Esc", "back"),
];
const SERVICE_HINTS_NS: Hints = &[
    ("Enter", "pods"),
    ("l", "logs"),
    ("^f", "port forward"),
    ("^n", "namespace"),
    ("T", "tree"),
    ("d", "describe"),
    ("/", "search"),
    (":", "resource"),
    ("e", "edit"),
    ("y", "yaml"),
    ("!", "plugins"),
    ("Space", "select"),
    ("^d", "delete"),
    ("< >", "sort column"),
    ("A", "asc/desc"),
    ("Esc", "back"),
];
const DASHBOARD_HINTS: Hints = &[
    ("j/k", "select event"),
    ("i", "images"),
    (":", "resource"),
    ("q", "quit"),
];

const LIST_HINTS: Hints = &[
    ("!", "plugins"),
    ("Enter", "pods"),
    ("/", "search"),
    (":", "resource"),
    ("d", "describe"),
    ("e", "edit"),
    ("y", "yaml"),
    ("^n", "new"),
    ("Space", "select"),
    ("^d", "delete"),
    ("< >", "sort column"),
    ("A", "asc/desc"),
    ("q", "quit"),
];
// No ^n for pods: a pod can't be made from a name alone.
const POD_HINTS: Hints = &[
    ("!", "plugins"),
    ("/", "search"),
    ("Enter", "logs"),
    ("^f", "port forward"),
    ("f", "node"),
    ("^n", "namespace"),
    (":", "resource"),
    ("d", "describe"),
    ("e", "edit"),
    ("y", "yaml"),
    ("^s", "shell"),
    ("D", "debug"),
    ("Space", "select"),
    ("^d", "delete"),
    ("< >", "sort column"),
    ("A", "asc/desc"),
    ("Esc/q", "back"),
];
const DETAILS_HINTS: Hints = &[
    ("!", "plugins"),
    ("e", "edit"),
    ("y", "yaml"),
    ("^n", "new"),
    ("^d", "delete"),
    ("Esc", "back"),
];
const POD_DETAILS_HINTS: Hints = &[
    ("!", "plugins"),
    ("^f", "port forward"),
    ("f", "node"),
    ("j/k", "select"),
    ("Enter", "container"),
    ("l", "logs"),
    ("e", "edit"),
    ("y", "yaml"),
    ("^s", "shell"),
    ("D", "debug"),
    ("^d", "delete"),
    ("Esc", "back"),
];
const CONTAINER_HINTS: Hints = &[
    ("j/k", "scroll env"),
    ("l", "logs"),
    ("y", "yaml"),
    ("^s", "shell"),
    ("D", "debug"),
    ("Esc", "back"),
];
const LOG_HINTS: Hints = &[
    ("^s", "save"),
    ("/", "search"),
    ("n/N", "next/prev match"),
    ("m", "matches only"),
    ("p", "previous"),
    ("1/2/3/0", "1m/5m/15m/all"),
    ("s", "autoscroll"),
    ("w", "wrap"),
    ("f", "fullscreen"),
    ("j/k", "scroll"),
    ("g/G", "top/end"),
    ("h/l", "pan"),
    ("Esc", "back"),
];
const NODE_HINTS: Hints = &[
    ("Enter", "pods on node"),
    ("c", "cordon"),
    ("u", "uncordon"),
    ("C", "drain"),
    ("d", "describe"),
    ("/", "search"),
    (":", "resource"),
    ("e", "edit"),
    ("y", "yaml"),
    ("!", "plugins"),
    ("Space", "select"),
    ("^d", "delete"),
    ("< >", "sort column"),
    ("A", "asc/desc"),
    ("Esc", "back"),
];
const NODE_DETAILS_HINTS: Hints = &[
    ("i", "images"),
    ("c", "cordon"),
    ("u", "uncordon"),
    ("C", "drain"),
    (":", "resource"),
    ("e", "edit"),
    ("y", "yaml"),
    ("^d", "delete"),
    ("Esc", "back"),
];
// The `_NS` variants are for namespaced types: they also list the namespace picker.
const CRONJOB_HINTS_NS: Hints = &[
    ("Enter", "jobs"),
    ("t", "run now"),
    ("S", "suspend/resume"),
    ("^n", "namespace"),
    ("T", "tree"),
    ("d", "describe"),
    ("/", "search"),
    (":", "resource"),
    ("e", "edit"),
    ("y", "yaml"),
    ("!", "plugins"),
    ("^d", "delete"),
    ("Esc", "back"),
];
const CRONJOB_HINTS: Hints = &[
    ("Enter", "jobs"),
    ("t", "run now"),
    ("S", "suspend/resume"),
    ("T", "tree"),
    ("d", "describe"),
    ("/", "search"),
    (":", "resource"),
    ("e", "edit"),
    ("y", "yaml"),
    ("!", "plugins"),
    ("^d", "delete"),
    ("Esc", "back"),
];
const WORKLOAD_HINTS_NS: Hints = &[
    ("Enter", "pods"),
    ("l", "logs"),
    ("^n", "namespace"),
    ("T", "tree"),
    ("d", "describe"),
    ("/", "search"),
    (":", "resource"),
    ("e", "edit"),
    ("y", "yaml"),
    ("!", "plugins"),
    ("Space", "select"),
    ("^d", "delete"),
    ("< >", "sort column"),
    ("A", "asc/desc"),
    ("Esc", "back"),
];
const GENERIC_HINTS_NS: Hints = &[
    ("Enter", "describe"),
    ("^n", "namespace"),
    ("/", "search"),
    (":", "resource"),
    ("e", "edit"),
    ("y", "yaml"),
    ("Space", "select"),
    ("^d", "delete"),
    ("< >", "sort column"),
    ("A", "asc/desc"),
    ("Esc/q", "back"),
];
const GENERIC_DETAILS_HINTS_NS: Hints = &[
    ("^n", "namespace"),
    (":", "resource"),
    ("e", "edit"),
    ("y", "yaml"),
    ("^d", "delete"),
    ("Esc", "back"),
];
const WORKLOAD_HINTS: Hints = &[
    ("Enter", "pods"),
    ("l", "logs"),
    ("T", "tree"),
    ("d", "describe"),
    ("/", "search"),
    (":", "resource"),
    ("e", "edit"),
    ("y", "yaml"),
    ("!", "plugins"),
    ("Space", "select"),
    ("^d", "delete"),
    ("< >", "sort column"),
    ("A", "asc/desc"),
    ("Esc", "back"),
];
// Workloads that can be scaled and/or restarted (a key for a thing the kind lacks just says so).
const SCALE_HINTS_NS: Hints = &[
    ("Enter", "pods"),
    ("l", "logs"),
    ("s", "scale"),
    ("R", "restart"),
    ("^n", "namespace"),
    ("T", "tree"),
    ("H", "history"),
    ("d", "describe"),
    ("/", "search"),
    (":", "resource"),
    ("e", "edit"),
    ("y", "yaml"),
    ("!", "plugins"),
    ("Space", "select"),
    ("^d", "delete"),
    ("< >", "sort column"),
    ("A", "asc/desc"),
    ("Esc", "back"),
];
const SCALE_ONLY_HINTS_NS: Hints = &[
    ("Enter", "pods"),
    ("l", "logs"),
    ("s", "scale"),
    ("^n", "namespace"),
    ("T", "tree"),
    ("d", "describe"),
    ("/", "search"),
    (":", "resource"),
    ("e", "edit"),
    ("y", "yaml"),
    ("!", "plugins"),
    ("Space", "select"),
    ("^d", "delete"),
    ("< >", "sort column"),
    ("A", "asc/desc"),
    ("Esc", "back"),
];
const SCALE_HINTS: Hints = &[
    ("Enter", "pods"),
    ("l", "logs"),
    ("s", "scale"),
    ("R", "restart"),
    ("T", "tree"),
    ("H", "history"),
    ("d", "describe"),
    ("/", "search"),
    (":", "resource"),
    ("e", "edit"),
    ("y", "yaml"),
    ("!", "plugins"),
    ("Space", "select"),
    ("^d", "delete"),
    ("< >", "sort column"),
    ("A", "asc/desc"),
    ("Esc", "back"),
];
const SCALE_ONLY_HINTS: Hints = &[
    ("Enter", "pods"),
    ("l", "logs"),
    ("s", "scale"),
    ("T", "tree"),
    ("d", "describe"),
    ("/", "search"),
    (":", "resource"),
    ("e", "edit"),
    ("y", "yaml"),
    ("!", "plugins"),
    ("Space", "select"),
    ("^d", "delete"),
    ("< >", "sort column"),
    ("A", "asc/desc"),
    ("Esc", "back"),
];
const FLUX_HINTS_NS: Hints = &[
    ("r", "reconcile"),
    ("S", "suspend/resume"),
    ("^n", "namespace"),
    ("d", "describe"),
    ("/", "search"),
    (":", "resource"),
    ("e", "edit"),
    ("y", "yaml"),
    ("!", "plugins"),
    ("^d", "delete"),
    ("Esc", "back"),
];
const FLUX_HINTS: Hints = &[
    ("r", "reconcile"),
    ("S", "suspend/resume"),
    ("d", "describe"),
    ("/", "search"),
    (":", "resource"),
    ("e", "edit"),
    ("y", "yaml"),
    ("!", "plugins"),
    ("^d", "delete"),
    ("Esc", "back"),
];
// Argo CD Applications: Enter walks to the resource tree.
const ARGO_HINTS_NS: Hints = &[
    ("Enter", "open next"),
    ("r", "refresh"),
    ("H", "hard refresh"),
    ("S", "sync"),
    ("p", "pause/resume auto-sync"),
    ("^n", "namespace"),
    ("d", "describe"),
    ("/", "search"),
    (":", "resource"),
    ("e", "edit"),
    ("y", "yaml"),
    ("!", "plugins"),
    ("Space", "select"),
    ("^d", "delete"),
    ("< >", "sort column"),
    ("A", "asc/desc"),
    ("Esc", "back"),
];
const ARGO_HINTS: Hints = &[
    ("Enter", "open next"),
    ("r", "refresh"),
    ("H", "hard refresh"),
    ("S", "sync"),
    ("p", "pause/resume auto-sync"),
    ("d", "describe"),
    ("/", "search"),
    (":", "resource"),
    ("e", "edit"),
    ("y", "yaml"),
    ("!", "plugins"),
    ("Space", "select"),
    ("^d", "delete"),
    ("< >", "sort column"),
    ("A", "asc/desc"),
    ("Esc", "back"),
];
// Types with a next level down (Gateway API, Ingress...): Enter walks the hierarchy.
const HOP_HINTS_NS: Hints = &[
    ("Enter", "open next"),
    ("^n", "namespace"),
    ("d", "describe"),
    ("/", "search"),
    (":", "resource"),
    ("e", "edit"),
    ("y", "yaml"),
    ("!", "plugins"),
    ("Space", "select"),
    ("^d", "delete"),
    ("< >", "sort column"),
    ("A", "asc/desc"),
    ("Esc", "back"),
];
const INGRESS_HINTS_NS: Hints = &[
    ("Enter", "open next"),
    ("^n", "namespace"),
    ("T", "tree"),
    ("d", "describe"),
    ("/", "search"),
    (":", "resource"),
    ("e", "edit"),
    ("y", "yaml"),
    ("!", "plugins"),
    ("Space", "select"),
    ("^d", "delete"),
    ("< >", "sort column"),
    ("A", "asc/desc"),
    ("Esc", "back"),
];
const HOP_HINTS: Hints = &[
    ("Enter", "open next"),
    ("d", "describe"),
    ("/", "search"),
    (":", "resource"),
    ("e", "edit"),
    ("y", "yaml"),
    ("!", "plugins"),
    ("Space", "select"),
    ("^d", "delete"),
    ("< >", "sort column"),
    ("A", "asc/desc"),
    ("Esc", "back"),
];
const INGRESS_HINTS: Hints = &[
    ("Enter", "open next"),
    ("T", "tree"),
    ("d", "describe"),
    ("/", "search"),
    (":", "resource"),
    ("e", "edit"),
    ("y", "yaml"),
    ("!", "plugins"),
    ("Space", "select"),
    ("^d", "delete"),
    ("< >", "sort column"),
    ("A", "asc/desc"),
    ("Esc", "back"),
];
const ROUTES_HINTS_NS: Hints = &[
    ("Enter", "open next"),
    ("r", "related"),
    ("^n", "namespace"),
    ("d", "describe"),
    ("/", "search"),
    (":", "resource"),
    ("e", "edit"),
    ("y", "yaml"),
    ("!", "plugins"),
    ("Space", "select"),
    ("^d", "delete"),
    ("< >", "sort column"),
    ("A", "asc/desc"),
    ("Esc", "back"),
];
const ROUTES_HINTS: Hints = &[
    ("Enter", "open next"),
    ("r", "related"),
    ("d", "describe"),
    ("/", "search"),
    (":", "resource"),
    ("e", "edit"),
    ("y", "yaml"),
    ("!", "plugins"),
    ("Space", "select"),
    ("^d", "delete"),
    ("< >", "sort column"),
    ("A", "asc/desc"),
    ("Esc", "back"),
];
const GENERIC_HINTS: Hints = &[
    ("Enter", "describe"),
    ("/", "search"),
    (":", "resource"),
    ("e", "edit"),
    ("y", "yaml"),
    ("Space", "select"),
    ("^d", "delete"),
    ("< >", "sort column"),
    ("A", "asc/desc"),
    ("Esc/q", "back"),
];
const GENERIC_DETAILS_HINTS: Hints = &[
    (":", "resource"),
    ("e", "edit"),
    ("y", "yaml"),
    ("^d", "delete"),
    ("Esc", "back"),
];
const SECRET_YAML_HINTS: Hints = &[
    ("^s", "save"),
    ("x", "decode"),
    ("j/k", "move"),
    ("Space", "fold"),
    ("v", "select"),
    ("y", "copy"),
    ("Y", "copy all"),
    ("s", "service fields"),
    ("Esc", "back"),
];
const YAML_HINTS: Hints = &[
    ("^s", "save"),
    ("j/k", "move"),
    ("g/G", "top/bottom"),
    ("^d/^u", "page"),
    ("Space", "fold"),
    ("v", "select"),
    ("y", "copy"),
    ("Y", "copy all"),
    ("s", "service fields"),
    ("Esc", "back"),
];
const HEADER_HEIGHT: u16 = 2;

/// Fixed top bar on every screen: connection info and breadcrumbs. Keys live behind `?`.
fn render_header(frame: &mut Frame, area: Rect, info: &HeaderInfo, crumbs: &[String]) {
    let [bar, trail] = Layout::vertical([Constraint::Length(1), Constraint::Length(1)]).areas(area);
    let bold = Style::new().add_modifier(Modifier::BOLD);
    let dim = Style::new().fg(crate::theme::DIM);
    let bar_style = Style::new().bg(Color::Rgb(49, 50, 68));
    let label = bar_style.fg(crate::theme::DIM);
    let value = bar_style.fg(Color::White).add_modifier(Modifier::BOLD);

    frame.render_widget(Block::new().style(bar_style), bar);
    let version = info.version.get().map_or("…", String::as_str);
    let left = Line::from(vec![
        Span::styled(" KOLOMBO ", bold.bg(Color::Cyan).fg(Color::Black)),
        // before the context: a long name must not push it off the screen
        Span::styled(
            if readonly() { " READ-ONLY " } else { "" },
            bold.bg(Color::Yellow).fg(Color::Black),
        ),
        Span::styled("  context ", label),
        Span::styled(info.context.clone(), value),
    ]);
    let right = Line::from(vec![
        Span::styled("k8s ", label),
        Span::styled(
            version,
            bar_style.fg(Color::Green).add_modifier(Modifier::BOLD),
        ),
        Span::styled(" ", bar_style),
    ])
    .right_aligned();
    frame.render_widget(Paragraph::new(left), bar);
    frame.render_widget(Paragraph::new(right), bar);

    let mut trail_spans = vec![Span::raw(" ")];
    for (i, c) in crumbs.iter().enumerate() {
        if i > 0 {
            trail_spans.push(Span::styled(" // ", dim));
        }
        let style = if i + 1 == crumbs.len() {
            bold.fg(Color::Cyan)
        } else {
            dim
        };
        trail_spans.push(Span::styled(c.clone(), style));
    }
    frame.render_widget(Paragraph::new(Line::from(trail_spans)), trail);

    let help = Line::from(vec![
        Span::styled("^x ", bold.fg(Color::Yellow)),
        Span::styled("context  ", dim),
        Span::styled("? ", bold.fg(Color::Yellow)),
        Span::styled("help ", dim),
    ])
    .right_aligned();
    frame.render_widget(Paragraph::new(help), trail);
}

/// What a generic object's details show besides its own fields.
struct ObjectExtra<'a> {
    conditions: Vec<events::Condition>,
    events: &'a mut events::EventWatch,
}

/// Details pane. Namespaces: info + labels + annotations. Pods: info and conditions on top,
/// containers, events, and small labels/annotations tables at the bottom.
fn render_details(
    frame: &mut Frame,
    area: Rect,
    d: &Details,
    sel: &mut TableState,
    message: &str,
    object: Option<ObjectExtra>,
) {
    let dim = Style::new().fg(crate::theme::DIM);
    let head = Style::new().add_modifier(Modifier::BOLD).fg(Color::Yellow);
    let outer = Block::bordered()
        .title(" Details ")
        .title_bottom(format!(" {message} "));
    let inner = outer.inner(area);
    frame.render_widget(outer, area);
    let info_box =
        Paragraph::new(d.info.clone()).block(Block::bordered().border_style(dim).title(" Info "));

    if let Some(n) = &d.node {
        let [top, conds, events, meta] = Layout::vertical([
            Constraint::Length(d.info.len().max(6) as u16 + 2),
            Constraint::Length(n.conditions.len() as u16 + 3),
            Constraint::Fill(1),
            Constraint::Length(7),
        ])
        .areas(inner);
        let [info, res] =
            Layout::horizontal([Constraint::Percentage(55), Constraint::Fill(1)]).areas(top);
        frame.render_widget(info_box, info);
        let res_box = Block::bordered().border_style(dim).title(" Resources ");
        let res_inner = res_box.inner(res);
        frame.render_widget(res_box, res);
        let rows = Layout::vertical([Constraint::Length(2); 3]).split(res_inner);
        for (bar, at) in n.bars.iter().zip(rows.iter()) {
            let color = if bar.ratio >= 0.9 {
                Color::Red
            } else if bar.ratio >= 0.7 {
                Color::Yellow
            } else {
                Color::Green
            };
            dashboard::meter(frame, *at, bar.label, &bar.detail, bar.ratio, 0.0, color);
        }
        let cond_rows = n.conditions.iter().map(|c| {
            let mark = if c.ok {
                Span::styled("✓", Style::new().fg(Color::Green))
            } else {
                Span::styled("✗", Style::new().fg(Color::Red))
            };
            Row::new([
                Cell::from(Line::from(vec![mark, Span::raw(format!(" {}", c.kind))])),
                Cell::from(c.age.clone()),
                Cell::from(c.reason.clone()),
            ])
        });
        frame.render_widget(
            Table::new(
                cond_rows,
                [
                    Constraint::Length(22),
                    Constraint::Length(6),
                    Constraint::Fill(1),
                ],
            )
            .header(Row::new(["CONDITION", "AGE", "REASON"]).style(head))
            .block(Block::bordered().border_style(dim).title(" Conditions ")),
            conds,
        );
        if let Some(o) = object {
            o.events.render(frame, events);
        }
        let [labels, annotations] =
            Layout::horizontal([Constraint::Percentage(50), Constraint::Fill(1)]).areas(meta);
        frame.render_widget(map_table("Labels", &d.meta.labels, 4), labels);
        frame.render_widget(
            map_table("Annotations", &d.meta.annotations, 4),
            annotations,
        );
        return;
    }

    if let (None, Some(o)) = (&d.pod, object) {
        let conditions = match o.conditions.len() {
            0 => 0,
            n => n.min(8) as u16 + 3,
        };
        let [info, conds, events, meta] = Layout::vertical([
            Constraint::Length(d.info.len() as u16 + 2),
            Constraint::Length(conditions),
            Constraint::Min(6),
            Constraint::Length(6),
        ])
        .areas(inner);
        frame.render_widget(info_box, info);
        if conditions > 0 {
            events::render_conditions(frame, conds, &o.conditions);
        }
        o.events.render(frame, events);
        let [labels, annotations] =
            Layout::horizontal([Constraint::Percentage(50), Constraint::Fill(1)]).areas(meta);
        frame.render_widget(map_table("Labels", &d.meta.labels, 3), labels);
        frame.render_widget(
            map_table("Annotations", &d.meta.annotations, 3),
            annotations,
        );
        return;
    }

    let Some(x) = &d.pod else {
        let [info, labels, annotations] = Layout::vertical([
            Constraint::Length(d.info.len() as u16 + 2),
            Constraint::Fill(1),
            Constraint::Fill(1),
        ])
        .areas(inner);
        frame.render_widget(info_box, info);
        frame.render_widget(map_table("Labels", &d.meta.labels, usize::MAX), labels);
        frame.render_widget(
            map_table("Annotations", &d.meta.annotations, usize::MAX),
            annotations,
        );
        return;
    };

    let [top, containers, events, meta] = Layout::vertical([
        Constraint::Length(d.info.len().max(x.conditions.len() + 1) as u16 + 2),
        Constraint::Length(x.containers.len() as u16 + 3),
        Constraint::Fill(1),
        Constraint::Length(6),
    ])
    .areas(inner);
    let [info, conds] =
        Layout::horizontal([Constraint::Percentage(55), Constraint::Fill(1)]).areas(top);
    frame.render_widget(info_box, info);

    let cond_rows = x.conditions.iter().map(|c| {
        let mark = if c.ok {
            Span::styled("✓", Style::new().fg(Color::Green))
        } else {
            Span::styled("✗", Style::new().fg(Color::Red))
        };
        Row::new([
            Cell::from(Line::from(vec![mark, Span::raw(format!(" {}", c.kind))])),
            Cell::from(c.age.clone()),
            Cell::from(c.reason.clone()),
        ])
    });
    frame.render_widget(
        Table::new(
            cond_rows,
            [
                Constraint::Length(20),
                Constraint::Length(6),
                Constraint::Fill(1),
            ],
        )
        .header(Row::new(["CONDITION", "AGE", "REASON"]).style(head))
        .block(Block::bordered().border_style(dim).title(" Conditions ")),
        conds,
    );

    let container_rows: Vec<Row> = x
        .containers
        .iter()
        .map(|c| {
            let ready = if c.ready {
                Span::styled("✓", Style::new().fg(Color::Green))
            } else {
                Span::styled("✗", Style::new().fg(Color::Red))
            };
            Row::new([
                Cell::from(c.name.clone()),
                Cell::from(c.state.clone()).style(Style::new().fg(c.color)),
                Cell::from(ready),
                Cell::from(c.restarts.to_string()),
                Cell::from(c.last.clone()),
                Cell::from(c.image.clone()),
            ])
        })
        .collect();
    frame.render_stateful_widget(
        Table::new(
            container_rows,
            [
                Constraint::Fill(2),
                Constraint::Length(24),
                Constraint::Length(5),
                Constraint::Length(8),
                Constraint::Fill(2),
                Constraint::Fill(3),
            ],
        )
        .header(Row::new(["NAME", "STATE", "READY", "RESTARTS", "LAST STATE", "IMAGE"]).style(head))
        .row_highlight_style(Style::new().add_modifier(Modifier::REVERSED))
        .block(
            Block::bordered()
                .border_style(dim)
                .title(format!(" Containers ({}) ", x.containers.len())),
        ),
        containers,
        sel,
    );

    let mut event_rows: Vec<Row> = x
        .events
        .iter()
        .map(|e| {
            let color = if e.kind == "Warning" {
                Color::Red
            } else {
                Color::Reset
            };
            Row::new([
                Cell::from(e.age.clone()),
                Cell::from(e.kind.clone()),
                Cell::from(e.reason.clone()),
                Cell::from(e.message.clone()),
            ])
            .style(Style::new().fg(color))
        })
        .collect();
    if event_rows.is_empty() {
        event_rows.push(Row::new([Cell::from("<none>").style(dim)]));
    }
    frame.render_widget(
        Table::new(
            event_rows,
            [
                Constraint::Length(12),
                Constraint::Length(8),
                Constraint::Length(20),
                Constraint::Fill(1),
            ],
        )
        .header(Row::new(["AGE", "TYPE", "REASON", "MESSAGE"]).style(head))
        .block(
            Block::bordered()
                .border_style(dim)
                .title(format!(" Events ({}) ", x.events.len())),
        ),
        events,
    );

    let [labels, annotations] =
        Layout::horizontal([Constraint::Percentage(50), Constraint::Fill(1)]).areas(meta);
    frame.render_widget(map_table("Labels", &d.meta.labels, 3), labels);
    frame.render_widget(
        map_table("Annotations", &d.meta.annotations, 3),
        annotations,
    );
}

/// One label as `prefix/key=value`: no background blocks, so long lists stay calm. The key name takes
/// a color hashed from the key (same key, same color), the prefix and `=` are dim, the value is neutral.
fn pill(key: &str, value: &str) -> Vec<Span<'static>> {
    let color = theme::hashed(key);
    let dim = Style::new().fg(theme::DIM);
    let (prefix, name) = key.rsplit_once('/').map_or(("", key), |(p, n)| (p, n));
    let mut spans = Vec::with_capacity(4);
    if !prefix.is_empty() {
        spans.push(Span::styled(format!("{prefix}/"), dim));
    }
    spans.push(Span::styled(name.to_string(), Style::new().fg(color)));
    spans.push(Span::styled("=", dim));
    spans.push(Span::styled(
        value.to_string(),
        Style::new().fg(Color::Gray),
    ));
    spans
}

#[derive(Clone, Copy, PartialEq, Debug, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "lowercase")]
enum Column {
    Name,
    Status,
    Age,
}

impl Column {
    const ALL: [Column; 3] = [Column::Name, Column::Status, Column::Age];

    /// Step through ALL with wrap-around. `delta` is +1 or -1.
    fn step(self, delta: isize) -> Column {
        let i = Column::ALL.iter().position(|&c| c == self).unwrap() as isize;
        Column::ALL[(i + delta).rem_euclid(Column::ALL.len() as isize) as usize]
    }
}

/// Cursor, search and sort of one list. Each level (namespaces, pods) keeps its own,
/// so a search typed for pods never filters namespaces and the namespace cursor survives a trip down.
struct ListView {
    waiting: bool, // no full list from the API yet
    table: TableState,
    query: String,
    sort_col: Column,
    ascending: bool,
    marked: HashSet<String>, // list keys picked with Space; bulk actions apply to these
    shown: Vec<String>, // keys of the rows on screen, top to bottom: what a key press refers to
    shown_by: Option<(String, Column, bool)>, // the query and sort that gave `shown`
}

impl ListView {
    fn sorted(sort: state::Sort) -> Self {
        Self {
            waiting: false,
            table: TableState::default().with_selected(Some(0)),
            query: String::new(),
            sort_col: sort.column,
            ascending: sort.ascending,
            marked: HashSet::new(),
            shown: Vec::new(),
            shown_by: None,
        }
    }

    /// Space: mark the key, or unmark it when it already is.
    fn toggle(&mut self, key: &str) {
        if !self.marked.remove(key) {
            self.marked.insert(key.to_string());
        }
    }

    /// A list first drawn empty loses its highlight: put it back once there are rows.
    fn ensure_selected(&mut self, rows: usize) {
        if rows > 0 && self.table.selected().is_none() {
            self.table.select_first();
        }
    }

    /// Take in the rows about to be drawn. The highlight stays on its object when rows move around
    /// it; a new search or sort order keeps the position instead.
    fn show(&mut self, keys: Vec<String>) {
        let by = Some((self.query.clone(), self.sort_col, self.ascending));
        let at = self.table.selected().unwrap_or(0);
        let followed = (self.shown_by == by)
            .then(|| self.highlighted())
            .flatten()
            .and_then(|key| keys.iter().position(|k| *k == key));
        let last = keys.len().checked_sub(1);
        self.table
            .select(last.map(|last| followed.unwrap_or(at).min(last)));
        self.shown = keys;
        self.shown_by = by;
    }

    /// The key of the highlighted row, as last drawn. Moving past the end stays on the last row.
    fn highlighted(&self) -> Option<String> {
        let last = self.shown.len().checked_sub(1)?;
        Some(self.shown[self.table.selected()?.min(last)].clone())
    }

    /// Drop marks of objects that are gone from the list.
    fn prune(&mut self, items: &[Item]) {
        if !self.marked.is_empty() {
            let present: HashSet<&str> = items.iter().map(|i| i.name.as_str()).collect();
            self.marked.retain(|k| present.contains(k.as_str()));
        }
    }

    /// What a bulk action applies to: the marked keys that are on screen (sorted), else the
    /// highlighted one. Marks hidden by the search filter are never acted on unseen.
    fn targets(&self, highlighted: Option<String>) -> Vec<String> {
        if self.marked.is_empty() {
            return highlighted.into_iter().collect();
        }
        let mut keys: Vec<String> = self
            .shown
            .iter()
            .filter(|k| self.marked.contains(*k))
            .cloned()
            .collect();
        keys.sort();
        keys
    }
}

/// The pod list of one namespace: its own informer, torn down when you go back.
struct PodLevel {
    scope: Option<String>,     // namespace, or None for all namespaces
    filter: Option<PodFilter>, // set when opened from a node or a workload
    client: Client,
    api: Api<Pod>,
    store: Store<Pod>,
    watch: watch::Watch,
    loading: u64,                           // Activity id of the "loading pods" spinner
    metrics: Arc<Mutex<Arc<MetricsState>>>, // swapped whole by `metrics_task`; a frame clones a pointer
    metrics_task: tokio::task::JoinHandle<()>,
    history: Arc<Mutex<History>>, // written by `metrics_task`, read by the container pane
    events: Store<KubeEvent>,     // pod events of the namespace, for the details view
    _events_watch: watch::Watch,
}

impl PodLevel {
    /// Api for the object behind a list key: in the all-namespaces list that is its own namespace.
    fn api_for(&self, key: &str) -> Api<Pod> {
        match key.split_once('/') {
            Some((ns, _)) if self.scope.is_none() => Api::namespaced(self.client.clone(), ns),
            _ => self.api.clone(),
        }
    }
}

impl Drop for PodLevel {
    fn drop(&mut self) {
        // Dropping a JoinHandle only detaches the task; without abort the watch would run forever.
        self.metrics_task.abort();
    }
}

fn open_pods(
    client: &Client,
    rt: &tokio::runtime::Handle,
    tx: &Sender<Done>,
    activity: &mut Activity,
    scope: Option<String>,
    filter: Option<PodFilter>, // only pods the filter selects
) -> PodLevel {
    let api: Api<Pod> = match &scope {
        Some(ns) => Api::namespaced(client.clone(), ns),
        None => Api::all(client.clone()),
    };
    let events_api: Api<KubeEvent> = match &scope {
        Some(ns) => Api::namespaced(client.clone(), ns),
        None => Api::all(client.clone()),
    };
    let (store, writer) = reflector::store();
    let mut config = watcher::Config::default();
    if let Some(f) = &filter {
        // both filters are applied by the API server
        if let Some(fields) = &f.fields {
            config = config.fields(fields);
        }
        if let Some(labels) = &f.labels {
            config = config.labels(labels);
        }
    }
    let mut watch = watch::spawn(rt, api.clone(), config, writer);
    // Second informer: only events about pods (server-side field selector).
    let (events, event_writer) = reflector::store();
    let events_watch = watch::spawn(
        rt,
        events_api,
        watcher::Config::default().fields("involvedObject.kind=Pod"),
        event_writer,
    );
    let loading = activity.start(match &filter {
        Some(f) => format!("loading pods of {}", f.crumbs.join("/")),
        None => format!(
            "loading pods in {}",
            scope.as_deref().unwrap_or("all namespaces")
        ),
    });
    stop_spinner_when_settled(rt, tx, &mut watch, loading);
    // metrics-server only samples every ~15-60s, so poll slowly. Errors mean "not available".
    let metrics: Arc<Mutex<Arc<MetricsState>>> = Arc::default();
    let history: Arc<Mutex<History>> = Arc::default();
    let metrics_task = {
        let (client, ns, metrics, history) = (
            client.clone(),
            scope.clone(),
            metrics.clone(),
            history.clone(),
        );
        rt.spawn(async move {
            loop {
                let result = fetch_metrics(&client, ns.as_deref()).await;
                if let Ok(pods) = &result {
                    let mut h = history.lock().unwrap();
                    for (pod, containers) in pods {
                        for (name, u) in containers {
                            let samples = h.entry((pod.clone(), name.clone())).or_default();
                            if samples.len() == HISTORY {
                                samples.pop_front();
                            }
                            samples.push_back(*u);
                        }
                    }
                    // Forget pods and containers that are gone, or the map only ever grows.
                    h.retain(|(pod, name), _| {
                        pods.get(pod)
                            .is_some_and(|cs| cs.iter().any(|(n, _)| n == name))
                    });
                }
                {
                    // The lock is released at the end of this block, before the sleep.
                    let available = Some(result.is_ok());
                    let usage = result
                        .unwrap_or_default()
                        .into_iter()
                        .map(|(pod, cs)| {
                            let total =
                                cs.iter().fold(Usage { cpu: 0, mem: 0 }, |a, (_, u)| Usage {
                                    cpu: a.cpu + u.cpu,
                                    mem: a.mem + u.mem,
                                });
                            (pod, total)
                        })
                        .collect();
                    *metrics.lock().unwrap() = Arc::new(MetricsState { available, usage });
                }
                tokio::time::sleep(Duration::from_secs(POLL_SECS)).await;
            }
        })
    };
    PodLevel {
        scope,
        filter,
        client: client.clone(),
        api,
        store,
        watch,
        loading,
        metrics,
        metrics_task,
        history,
        events,
        _events_watch: events_watch,
    }
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // Fetch before entering the TUI so errors print on a normal terminal.
    let state_path = state::default_path();
    let (mut state, mut notice) = state::State::load(state_path.as_deref());
    let (namespace, resource) = parse_args(std::env::args().skip(1))?;
    debug(|| format!("kolombo {}", env!("CARGO_PKG_VERSION")));
    if DEBUG.load(std::sync::atomic::Ordering::Relaxed) {
        debug_kubeconfig();
    }
    let mut session = connect(None).await?;
    if DEBUG.load(std::sync::atomic::Ordering::Relaxed) {
        debug(|| "requesting server version (10s limit)".into());
        let probe = session.client.apiserver_version();
        match tokio::time::timeout(Duration::from_secs(10), probe).await {
            Ok(Ok(v)) => debug(|| format!("server version: {}", v.git_version)),
            Ok(Err(e)) => {
                let e = anyhow::Error::from(e);
                debug(|| format!("server version failed: {e:#}"));
            }
            Err(_) => debug(|| "server version: no answer in 10s".into()),
        }
    }
    let in_namespace = namespace.is_some();
    if let Some(ns) = namespace {
        state.namespace = Some(ns);
        if resource.is_none() {
            let pods = resources::find(&resources::builtin(), "", "pods");
            state.resource = pods.unwrap_or_default();
            state.open = state::Level::Resource;
        }
    }
    if let Some(query) = resource {
        debug(|| "discovering resource types".into());
        let mut types = resources::discover(&session.client).await;
        debug(|| match types.len() {
            0 => "discovery failed, using the built-in list".into(),
            n => format!("discovered {n} resource types"),
        });
        if types.is_empty() {
            types = resources::builtin(); // discovery failed; `po`, `ns` and friends still work
        }
        let (config, _) = config::Config::load(config_path().as_deref());
        let query = config.expand(&query).to_string();
        let info = resources::matches(&types, &query, &SkimMatcherV2::default())
            .into_iter()
            .next()
            .ok_or_else(|| anyhow::anyhow!("unknown resource type: {query}"))?;
        match info.target() {
            // both need something that only the running UI has
            resources::Target::Apply | resources::Target::PortForwards => {
                anyhow::bail!(
                    "{0} cannot be opened at startup: type :{0} in the UI",
                    info.name
                )
            }
            // everywhere, not in the namespace of the last run
            resources::Target::Issues if !in_namespace => state.namespace = None,
            _ => {}
        }
        state.open = match info.target() {
            resources::Target::Dashboard => state::Level::Dashboard,
            resources::Target::Namespaces => state::Level::Namespaces,
            _ => state::Level::Resource,
        };
        state.resource = info;
    }
    debug(|| "starting the UI".into());
    // Printing over the TUI would corrupt it, and context switches call `connect` again.
    DEBUG.store(false, std::sync::atomic::Ordering::Relaxed);
    let rt = tokio::runtime::Handle::current();
    // run() enters raw mode + alternate screen (fullscreen) and restores on exit/panic.
    // The TUI loop is blocking, so it runs on a blocking thread; there it may call rt.block_on.
    tokio::task::spawn_blocking(move || {
        ratatui::run(|terminal| {
            // Outlives the sessions: a drain started before a context switch keeps running.
            let mut ops = Ops::new();
            loop {
                let notice_now = std::mem::take(&mut notice);
                let exit = run_app(
                    terminal,
                    &session.store,
                    &mut session.watch,
                    &mut ops,
                    &session.api,
                    &session.client,
                    &rt,
                    &session.info,
                    state.clone(),
                    state_path.as_deref(),
                    notice_now,
                    &session.resource_types,
                )?;
                match exit {
                    Exit::Quit => return Ok::<(), std::io::Error>(()),
                    Exit::Switch {
                        context,
                        session: next,
                        types,
                        state: last,
                    } => {
                        state = last;
                        session = *next; // dropping the old session stops its background tasks
                        state.namespace = None; // that namespace may not exist over there
                        notice = format!("switched to context {context}");
                        // The open CRD may not exist over there: fall back to the dashboard.
                        // (empty = discovery failed; keep the view and let it report its own error)
                        let r = &state.resource;
                        if state.open == state::Level::Resource
                            && matches!(r.target(), resources::Target::Generic)
                            && !types.is_empty()
                            && !types.iter().any(|t| {
                                (&t.group, &t.version, &t.name) == (&r.group, &r.version, &r.name)
                            })
                        {
                            notice = format!(
                                "switched to context {context}: {} not found there",
                                r.name
                            );
                            state.open = state::Level::Dashboard;
                        }
                    }
                }
            }
        })
    })
    .await??;
    Ok(())
}

/// Set by `--readonly`: every action that changes the cluster is refused.
#[cfg(not(test))]
static READONLY: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
// one flag per test thread, or a test of read-only mode would refuse another test's changes
#[cfg(test)]
thread_local! {
    static READONLY: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

fn set_readonly(on: bool) {
    #[cfg(not(test))]
    READONLY.store(on, std::sync::atomic::Ordering::Relaxed);
    #[cfg(test)]
    READONLY.set(on);
}

fn readonly() -> bool {
    #[cfg(not(test))]
    return READONLY.load(std::sync::atomic::Ordering::Relaxed);
    #[cfg(test)]
    return READONLY.get();
}

/// Set by `--debug`: startup steps go to stderr. Cleared before the TUI takes the terminal.
static DEBUG: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

fn debug(text: impl FnOnce() -> String) {
    static START: OnceLock<Instant> = OnceLock::new();
    if DEBUG.load(std::sync::atomic::Ordering::Relaxed) {
        let start = START.get_or_init(Instant::now);
        eprintln!("[{:8.3}s] {}", start.elapsed().as_secs_f64(), text());
    }
}

/// What the current context points at. Never prints exec args, env or tokens.
fn debug_kubeconfig() {
    let config = match kube::config::Kubeconfig::read() {
        Ok(c) => c,
        Err(e) => return debug(|| format!("kubeconfig: {e}")),
    };
    let current = config.current_context.as_deref().unwrap_or(NO_CONTEXT);
    debug(|| format!("context: {current}"));
    let context = config
        .contexts
        .iter()
        .find(|c| c.name == current)
        .and_then(|c| c.context.as_ref());
    let user = context.and_then(|c| c.user.as_deref());
    let exec = config
        .auth_infos
        .iter()
        .find(|a| Some(a.name.as_str()) == user)
        .and_then(|a| a.auth_info.as_ref())
        .and_then(|a| a.exec.as_ref())
        .and_then(|e| e.command.as_deref());
    if let Some(command) = exec {
        debug(|| format!("auth: exec plugin `{command}` (it may wait for a login)"));
    }
}

fn config_path() -> Option<std::path::PathBuf> {
    Some(state::default_path()?.with_file_name("config.yaml"))
}

/// `[--readonly] [--debug] [-n|--namespace NAME] [RESOURCE]`
fn parse_args(
    args: impl Iterator<Item = String>,
) -> anyhow::Result<(Option<String>, Option<String>)> {
    let (mut namespace, mut resource) = (None, None);
    let mut args = args;
    while let Some(a) = args.next() {
        if a == "-n" || a == "--namespace" {
            namespace = Some(
                args.next()
                    .ok_or_else(|| anyhow::anyhow!("{a} needs a value"))?,
            );
        } else if let Some(v) = a.strip_prefix("--namespace=") {
            namespace = Some(v.to_string());
        } else if a == "--readonly" || a == "--read-only" {
            set_readonly(true);
        } else if a == "--debug" {
            DEBUG.store(true, std::sync::atomic::Ordering::Relaxed);
        } else if a.starts_with('-') {
            anyhow::bail!(
                "unknown option: {a}\nusage: kolombo [--readonly] [--debug] [-n NAMESPACE] [RESOURCE]"
            );
        } else if resource.replace(a).is_some() {
            anyhow::bail!(
                "only one resource argument is allowed\nusage: kolombo [--readonly] [--debug] [-n NAMESPACE] [RESOURCE]"
            );
        }
    }
    Ok((namespace, resource))
}

/// How `run_app` ended.
#[allow(clippy::large_enum_variant)] // one value, lives for the whole run
enum Exit {
    Quit,
    Switch {
        context: String,
        session: Box<Session>,
        types: Vec<resources::ResourceInfo>, // what the new cluster serves
        state: state::State,
    }, // Ctrl+x: another kubeconfig context answered
}

/// A context being connected to while the current one stays usable.
struct Switching {
    context: String,
    task: tokio::task::JoinHandle<anyhow::Result<Connected>>,
    loading: u64, // Activity id of the spinner
}

type Connected = (Session, Vec<resources::ResourceInfo>);

/// Everything tied to one cluster connection. Dropping it stops its background tasks.
struct Session {
    client: Client,
    api: Api<Namespace>,
    store: Store<Namespace>,
    watch: watch::Watch,
    info: HeaderInfo,
    resource_types: Arc<resources::Catalog>,
    tasks: Vec<tokio::task::JoinHandle<()>>,
}

impl Drop for Session {
    fn drop(&mut self) {
        for t in &self.tasks {
            t.abort();
        }
    }
}

/// `config` with an auth plugin that may not use the terminal; None when that changes nothing.
fn without_prompts(config: &kube::Config) -> Option<kube::Config> {
    use kube::config::ExecInteractiveMode::Never;
    let mut config = config.clone();
    let exec = config.auth_info.exec.as_mut()?;
    if exec.interactive_mode == Some(Never) {
        return None;
    }
    exec.interactive_mode = Some(Never);
    Some(config)
}

/// Creating a client runs the auth plugin and waits for it, so it gets a thread of its own: one
/// that hangs then blocks neither the other tasks nor quitting.
async fn build_client(config: kube::Config) -> anyhow::Result<Client> {
    let (tx, rx) = tokio::sync::oneshot::channel();
    let rt = tokio::runtime::Handle::current();
    std::thread::spawn(move || {
        let _runtime = rt.enter();
        let _ = tx.send(Client::try_from(config));
    });
    Ok(rx.await??)
}

/// Connect to the named kubeconfig context, or to the current one.
async fn connect(context: Option<&str>) -> anyhow::Result<Session> {
    let (client, name) = match context {
        None => {
            debug(|| "reading config".into());
            let config = kube::Config::infer().await?;
            debug(|| format!("server: {}", config.cluster_url));
            debug(|| {
                "creating client (runs the auth plugin, if any, possibly several times)".into()
            });
            let quiet = without_prompts(&config);
            let mut client = build_client(config).await?;
            debug(|| "client created".into());
            // The login above could ask questions. Later token refreshes must not: the UI has the
            // terminal by then. If the plugin cannot do without, keep the client that works.
            if let Some(quiet) = quiet {
                let limit = Duration::from_secs(10);
                match tokio::time::timeout(limit, build_client(quiet)).await {
                    Ok(Ok(c)) => client = c,
                    _ => debug(|| "the auth plugin needs the terminal, even to refresh".into()),
                }
            }
            (client, current_context())
        }
        Some(c) => {
            let options = kube::config::KubeConfigOptions {
                context: Some(c.to_string()),
                ..Default::default()
            };
            // the UI is on the terminal: a plugin that asks for something there would garble it
            let config = kube::Config::from_kubeconfig(&options).await?;
            let config = without_prompts(&config).unwrap_or(config);
            (build_client(config).await?, c.to_string())
        }
    };
    let api: Api<Namespace> = Api::all(client.clone());
    let info = HeaderInfo {
        context: name,
        version: Arc::new(OnceLock::new()),
    };
    let mut tasks = Vec::new();
    {
        // Ask for the server version in the background so an unreachable cluster can't block startup.
        let (version, client) = (info.version.clone(), client.clone());
        tasks.push(tokio::spawn(async move {
            // the header shows "…" until there is an answer, however late the VPN comes up
            loop {
                if let Ok(info) = answered(client.apiserver_version()).await {
                    let _ = version.set(info.git_version);
                    break;
                }
                tokio::time::sleep(Duration::from_secs(POLL_SECS)).await;
            }
        }));
    }
    // Informer: the watcher streams events, the reflector mirrors them into `store`.
    let (store, writer) = reflector::store();
    let watch = watch::spawn(
        &tokio::runtime::Handle::current(),
        api.clone(),
        watcher::Config::default(),
        writer,
    );
    // Resource types come from API discovery in the background; `:` works with a short built-in list until then.
    let resource_types: Arc<resources::Catalog> = Arc::default();
    {
        let (client, catalog) = (client.clone(), resource_types.clone());
        tasks.push(tokio::spawn(async move {
            catalog.discover_first(&client).await
        }));
    }
    Ok(Session {
        client,
        api,
        store,
        watch,
        info,
        resource_types,
        tasks,
    })
}

/// Context names from the kubeconfig, sorted.
fn context_names() -> Vec<String> {
    let mut names: Vec<String> = kube::config::Kubeconfig::read()
        .map(|c| c.contexts.into_iter().map(|c| c.name).collect())
        .unwrap_or_default();
    names.sort();
    names
}

/// Best fuzzy match first; everything (in order) for an empty query.
fn context_matches(names: &[String], query: &str) -> Vec<String> {
    let matcher = SkimMatcherV2::default();
    let mut scored: Vec<(i64, &String)> = names
        .iter()
        .filter_map(|n| {
            Some((
                if query.is_empty() {
                    0
                } else {
                    matcher.fuzzy_match(n, query)?
                },
                n,
            ))
        })
        .collect();
    scored.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| a.1.cmp(b.1)));
    scored.into_iter().map(|(_, n)| n.clone()).collect()
}

async fn patch_message(
    api: Api<DynamicObject>,
    name: String,
    patch: k8s_openapi::serde_json::Value,
    done: String,
) -> String {
    match api
        .patch(&name, &PatchParams::default(), &Patch::Merge(patch))
        .await
    {
        Ok(_) => done,
        Err(e) => format!("{name}: update failed: {e}"),
    }
}

fn jobs_api(client: &Client, ns: &str) -> Api<DynamicObject> {
    let gvk = GroupVersionKind::gvk("batch", "v1", "Job");
    let resource = ApiResource::from_gvk_with_plural(&gvk, "jobs");
    Api::namespaced_with(client.clone(), ns, &resource)
}

async fn create_job(api: Api<DynamicObject>, job: k8s_openapi::serde_json::Value) -> String {
    let job: DynamicObject = match k8s_openapi::serde_json::from_value(job) {
        Ok(job) => job,
        Err(e) => return format!("create failed: {e}"),
    };
    let name = job.name_any();
    match api.create(&PostParams::default(), &job).await {
        Ok(_) => format!("job {name} created"),
        Err(e) => format!("{name}: create failed: {e}"),
    }
}

/// A popup that grabs all keys until closed.
enum Modal {
    Quit {
        forwards: usize,  // live port forwards that quitting would stop
        ops: Vec<String>, // cluster changes it would cut off half done
    },
    Delete {
        names: Vec<String>, // list keys
        kind: String,
        yes: bool,
    }, // `yes` = which button is focused
    New(String), // name typed so far
    Help(Hints), // key list of the current pane
    Containers {
        pod: String,
        names: Vec<String>,
        sel: usize,
        shell: bool, // picking for a shell instead of logs
    }, // container picker; for logs, row 0 = all
    Namespaces {
        query: String,
        sel: usize,
        current: Option<String>,
    }, // namespace picker; row 0 = all namespaces
    Drain {
        node: String,
        opts: drain::DrainOpts,
        focus: usize,
        yes: bool,
    }, // focus 0..=3 = checkboxes, 4 = buttons
    Command {
        query: String,
        sel: usize,
    }, // `:` resource picker
    Scale {
        key: String,
        kind: String,
        input: String,
    }, // replica count typed so far
    Restart {
        key: String,
        kind: String,
        yes: bool,
    },
    ArgoSync {
        key: String,
        yes: bool,
    },
    Trigger {
        key: String,
        yes: bool,
    }, // run a CronJob now
    Rollback {
        of: history::Workload,
        to: history::Revision,
        yes: bool,
    },
    Debug {
        pod: String,
        containers: Vec<String>,
        sel: usize, // the container to debug
        image: String,
    },
    ApplyFile(String), // the path being typed
    Apply {
        objects: usize,
        force: bool,
        yes: bool,
    },
    Plugins {
        object: config::Object,
        plugins: Vec<config::Plugin>,
        sel: usize,
    },
    HelmRollback {
        namespace: String,
        name: String,
        revision: u32,
        yes: bool,
    },
    Notice(String), // stays until dismissed
    Contexts {
        query: String,
        sel: usize,
        names: Vec<String>,
        current: String,
    }, // Ctrl+x
    Images {
        title: String,
        rows: Vec<(String, usize)>,
        sel: usize,
    }, // `i`: image, pods running it
    PortForward(port_forward::Dialog), // Ctrl+f
}

/// A list of any resource type; the spinner stops when its first full list has arrived.
fn open_generic(
    client: &Client,
    rt: &tokio::runtime::Handle,
    tx: &Sender<Done>,
    activity: &mut Activity,
    info: resources::ResourceInfo,
    scope: Option<String>,
    sort: state::Sort,
) -> generic_view::GenericView {
    let loading = activity.start(format!("loading {}", info.name));
    let mut view = generic_view::GenericView::open(rt, client, info, scope, sort, loading);
    stop_spinner_when_settled(rt, tx, &mut view.watch, loading);
    view
}

fn container_names(pod: &Pod) -> Vec<String> {
    pod.spec
        .iter()
        .flat_map(|s| s.containers.iter().map(|c| c.name.clone()))
        .collect()
}

/// Log view of one pod: just `only`, or every container when None.
fn open_logs(
    pods: Option<&PodLevel>,
    rt: &tokio::runtime::Handle,
    name: String,
    only: Option<String>,
) -> Option<log_view::LogView> {
    let p = pods?;
    let containers = match only {
        Some(c) => vec![c],
        None => container_names(&*find_in(&p.store, &name)?),
    };
    (!containers.is_empty())
        .then(|| log_view::LogView::new(p.api_for(&name), rt.clone(), name, containers))
}

/// Shell into `container` of the pod at list key `key`; what went wrong goes to `message`.
fn open_shell(
    terminal: &mut DefaultTerminal,
    context: &str,
    pods: Option<&PodLevel>,
    key: &str,
    container: &str,
    message: &mut String,
) {
    let Some(pod) = pods.and_then(|p| find_in(&p.store, key)) else {
        return;
    };
    let target = shell::Target {
        context: (context != NO_CONTEXT).then_some(context),
        namespace: &pod.namespace().unwrap_or_default(),
        pod: &pod.name_any(),
        container,
    };
    if let Err(e) = shell::open(terminal, &target) {
        *message = format!("shell failed: {e}");
    }
}

/// `text` cut into rows of at most `width` terminal columns, at least one row. CJK letters and
/// emoji take two columns each.
fn cut_rows(text: &str, width: usize) -> Vec<String> {
    let mut rows = vec![String::new()];
    let mut used = 0;
    for c in text.chars() {
        let w = unicode_width::UnicodeWidthChar::width(c).unwrap_or(0);
        if used + w > width && used > 0 {
            rows.push(String::new());
            used = 0;
        }
        rows.last_mut().unwrap().push(c);
        used += w;
    }
    rows
}

/// A yes/no popup. The question is shown whole: its end is what tells two pods apart.
fn render_confirm(
    frame: &mut Frame,
    title: &str,
    question: String,
    note: &str,
    yes: bool,
    border: Color,
) {
    let width = frame.area().width * 55 / 100;
    let mut text: Vec<Line> = cut_rows(&question, width.saturating_sub(2).max(1) as usize)
        .into_iter()
        .map(Line::from)
        .collect();
    let button = |label: &str, focused: bool| {
        let style = if focused {
            Style::new().add_modifier(Modifier::REVERSED)
        } else {
            Style::new()
        };
        Span::styled(format!(" {label} "), style)
    };
    text.push(Line::styled(
        note.to_string(),
        Style::new().fg(crate::theme::DIM),
    ));
    if !note.is_empty() {
        text.push(Line::raw(""));
    }
    text.push(Line::from(vec![
        button("Yes", yes),
        Span::raw("   "),
        button("No", !yes),
    ]));
    let height = Constraint::Length(text.len() as u16 + 2);
    let area = frame.area().centered(Constraint::Length(width), height);
    frame.render_widget(Clear, area);
    frame.render_widget(
        Paragraph::new(text).centered().block(
            Block::bordered()
                .border_style(Style::new().fg(border))
                .title(title.to_string()),
        ),
        area,
    );
}

fn render_modal(
    frame: &mut Frame,
    modal: &Modal,
    ns_matches: &[String],
    res_matches: &[resources::ResourceInfo],
) {
    match modal {
        Modal::PortForward(dialog) => dialog.render(frame),
        Modal::Debug {
            pod,
            containers,
            sel,
            image,
        } => {
            let area = frame
                .area()
                .centered(Constraint::Percentage(60), Constraint::Length(7));
            frame.render_widget(Clear, area);
            let target = containers.get(*sel).map_or("", String::as_str);
            let lines = vec![
                Line::from(format!("Image: {image}▏")),
                Line::from(format!("Target container: {target}  (↑/↓)")),
                Line::raw(""),
                Line::styled(
                    "It cannot be removed again until the pod is deleted.",
                    Style::new().fg(Color::Yellow),
                ),
                Line::styled("Enter adds it, Esc cancels.", Style::new().fg(theme::DIM)),
            ];
            let block = Block::bordered().title(format!(" Debug {pod} "));
            frame.render_widget(Paragraph::new(lines).block(block), area);
        }
        Modal::Delete { names, kind, yes } => render_confirm(
            frame,
            " Delete (y/n, Enter) ",
            match names.as_slice() {
                [name] => format!("Delete {kind} \"{name}\"?"),
                _ => format!("Delete {} {kind}?", names.len()),
            },
            "",
            *yes,
            Color::Red,
        ),
        Modal::Help(hints) => {
            let area = frame.area().centered(
                Constraint::Length(40),
                Constraint::Length(hints.len() as u16 + 2),
            );
            frame.render_widget(Clear, area);
            let lines: Vec<Line> = hints
                .iter()
                .map(|(k, d)| {
                    Line::from(vec![
                        Span::styled(
                            format!(" {k:<7}"),
                            Style::new().fg(Color::Yellow).add_modifier(Modifier::BOLD),
                        ),
                        Span::styled(*d, Style::new().fg(Color::Gray)),
                    ])
                })
                .collect();
            frame.render_widget(
                Paragraph::new(lines).block(Block::bordered().title(" Keys (any key closes) ")),
                area,
            );
        }
        Modal::Images { title, rows, sel } => {
            let height = (rows.len() as u16 + 2).clamp(3, frame.area().height.saturating_sub(4));
            let area = frame
                .area()
                .centered(Constraint::Percentage(80), Constraint::Length(height));
            frame.render_widget(Clear, area);
            let items: Vec<ListItem> = rows
                .iter()
                .map(|(image, n)| {
                    ListItem::new(Line::from(vec![
                        Span::styled(format!("{n:>4}  "), Style::new().fg(Color::Yellow)),
                        Span::raw(image.clone()),
                    ]))
                })
                .collect();
            let total: usize = rows.iter().map(|r| r.1).sum();
            let mut state = ListState::default().with_selected(Some(*sel));
            frame.render_stateful_widget(
                List::new(items)
                    .highlight_style(Style::new().add_modifier(Modifier::REVERSED))
                    .block(Block::bordered().title(format!(
                        " {title}: {} images, {total} pod refs (Esc) ",
                        rows.len()
                    ))),
                area,
                &mut state,
            );
        }
        Modal::Containers {
            names, sel, shell, ..
        } => {
            let area = frame.area().centered(
                Constraint::Length(44),
                Constraint::Length((names.len() + usize::from(!shell)) as u16 + 2),
            );
            frame.render_widget(Clear, area);
            let rows: Vec<Line> = (!shell)
                .then(|| "all containers".to_string())
                .into_iter()
                .chain(names.iter().cloned())
                .map(Line::from)
                .collect();
            let items: Vec<ListItem> = rows.into_iter().map(ListItem::new).collect();
            let mut state = ListState::default().with_selected(Some(*sel));
            frame.render_stateful_widget(
                List::new(items)
                    .highlight_style(Style::new().add_modifier(Modifier::REVERSED))
                    .block(Block::bordered().title(if *shell {
                        " Shell into (Enter, Esc) "
                    } else {
                        " Logs of (Enter, Esc) "
                    })),
                area,
                &mut state,
            );
        }
        Modal::Drain {
            node,
            opts,
            focus,
            yes,
        } => {
            let area = frame
                .area()
                .centered(Constraint::Length(62), Constraint::Length(9));
            frame.render_widget(Clear, area);
            let boxes = [
                (
                    opts.ignore_daemonsets,
                    "Ignore DaemonSets",
                    "their pods are left running",
                ),
                (
                    opts.force,
                    "Force",
                    "also pods no controller would recreate",
                ),
                (
                    opts.disable_eviction,
                    "Disable eviction",
                    "delete directly, ignore disruption budgets",
                ),
                (
                    opts.delete_emptydir,
                    "Delete emptyDir data",
                    "pods using emptyDir lose that data",
                ),
            ];
            let mut lines: Vec<Line> = boxes
                .iter()
                .enumerate()
                .map(|(i, (on, label, hint))| {
                    let row = if *focus == i {
                        Style::new().add_modifier(Modifier::REVERSED)
                    } else {
                        Style::new()
                    };
                    Line::from(vec![
                        Span::styled(
                            format!(" [{}] {label:<21}", if *on { "x" } else { " " }),
                            row,
                        ),
                        Span::styled(format!(" {hint}"), Style::new().fg(crate::theme::DIM)),
                    ])
                })
                .collect();
            lines.push(Line::raw(""));
            let button = |label: &str, active: bool| {
                let style = if active && *focus == 4 {
                    Style::new().add_modifier(Modifier::REVERSED)
                } else if active {
                    Style::new().add_modifier(Modifier::BOLD)
                } else {
                    Style::new()
                };
                Span::styled(format!(" {label} "), style)
            };
            lines.push(
                Line::from(vec![
                    button("Yes", *yes),
                    Span::raw("   "),
                    button("No", !*yes),
                ])
                .centered(),
            );
            frame.render_widget(
                Paragraph::new(lines).block(
                    Block::bordered()
                        .border_style(Style::new().fg(Color::Red))
                        .title(format!(" Drain {node}? (Space toggles, y/n) ")),
                ),
                area,
            );
        }
        Modal::Command { query, sel } => {
            // Same box as the search popup, with the matching resource types listed under it.
            let rows = res_matches.len().min(8) as u16;
            let list_h = if rows > 0 { rows + 2 } else { 0 };
            let area = frame
                .area()
                .centered(Constraint::Percentage(50), Constraint::Length(3 + list_h));
            frame.render_widget(Clear, area);
            let [input, list] =
                Layout::vertical([Constraint::Length(3), Constraint::Length(list_h)]).areas(area);
            frame.render_widget(
                Paragraph::new(query.as_str()).block(Block::bordered().title(" Resource ")),
                input,
            );
            let dim = Style::new().fg(crate::theme::DIM);
            // Widths come from all matches, not the visible ones, so columns stay put while scrolling.
            let width = |text: fn(&resources::ResourceInfo) -> String| {
                let longest = res_matches.iter().map(|r| text(r).chars().count()).max();
                Constraint::Length(longest.unwrap_or(0) as u16)
            };
            let widths = [
                width(|r| r.name.clone()),
                width(|r| r.aliases()),
                Constraint::Fill(1),
            ];
            let rows = res_matches.iter().map(|r| {
                let group = if r.group.is_empty() {
                    r.version.clone()
                } else {
                    format!("{}/{}", r.group, r.version)
                };
                Row::new([
                    Cell::from(r.name.clone()).style(Style::new().add_modifier(Modifier::BOLD)),
                    Cell::from(r.aliases()).style(dim),
                    Cell::from(group).style(dim),
                ])
            });
            let mut state = TableState::default()
                .with_selected(Some((*sel).min(res_matches.len().saturating_sub(1))));
            if list_h > 0 {
                frame.render_stateful_widget(
                    Table::new(rows, widths)
                        .column_spacing(2)
                        .row_highlight_style(Style::new().add_modifier(Modifier::REVERSED))
                        .block(Block::bordered().border_style(dim)),
                    list,
                    &mut state,
                );
            }
            frame.set_cursor_position((input.x + 1 + query.chars().count() as u16, input.y + 1));
        }
        Modal::Namespaces {
            query,
            sel,
            current,
        } => {
            let height = (ns_matches.len() as u16 + 4)
                .min(frame.area().height * 7 / 10)
                .max(5);
            let area = frame
                .area()
                .centered(Constraint::Length(50), Constraint::Length(height));
            frame.render_widget(Clear, area);
            let block = Block::bordered().title(" Namespace (Enter, Esc) ");
            let inner = block.inner(area);
            frame.render_widget(block, area);
            let [input, list] =
                Layout::vertical([Constraint::Length(1), Constraint::Fill(1)]).areas(inner);
            frame.render_widget(
                Paragraph::new(Line::from(vec![
                    Span::styled("> ", Style::new().fg(Color::Yellow)),
                    Span::raw(query.as_str()),
                ])),
                input,
            );
            let mark = |on: bool| if on { " ●" } else { "" };
            let mut items = vec![ListItem::new(Line::from(vec![
                Span::styled(
                    "all namespaces",
                    Style::new().fg(Color::Cyan).add_modifier(Modifier::BOLD),
                ),
                Span::raw(mark(current.is_none())),
            ]))];
            items.extend(ns_matches.iter().map(|n| {
                ListItem::new(format!(
                    "{n}{}",
                    mark(current.as_deref() == Some(n.as_str()))
                ))
            }));
            let mut state = ListState::default().with_selected(Some((*sel).min(ns_matches.len())));
            frame.render_stateful_widget(
                List::new(items).highlight_style(Style::new().add_modifier(Modifier::REVERSED)),
                list,
                &mut state,
            );
            frame.set_cursor_position((input.x + 2 + query.chars().count() as u16, input.y));
        }
        Modal::Scale { key, kind, input } => {
            // whole, however long the name is
            let mut lines: Vec<Line> = cut_rows(&format!("Scale {kind} \"{key}\""), 44)
                .into_iter()
                .map(Line::from)
                .collect();
            lines.push(Line::raw(""));
            lines.push(Line::from(vec![
                Span::styled("replicas: ", Style::new().fg(crate::theme::DIM)),
                Span::raw(input.as_str()),
            ]));
            let rows = lines.len() as u16;
            let area = frame
                .area()
                .centered(Constraint::Length(46), Constraint::Length(rows + 2));
            frame.render_widget(Clear, area);
            frame.render_widget(
                Paragraph::new(lines).block(Block::bordered().title(" Scale (↑↓ ±1, Enter, Esc) ")),
                area,
            );
            frame.set_cursor_position((
                area.x + 1 + 10 + input.chars().count() as u16,
                area.y + rows,
            ));
        }
        Modal::Quit { forwards, ops } => {
            let mut text = Vec::new();
            if !ops.is_empty() {
                text.push(Line::from("Still running, would stop half done:"));
                text.extend(ops.iter().take(4).map(|o| Line::from(format!("  {o}"))));
                if ops.len() > 4 {
                    text.push(Line::from(format!("  +{} more", ops.len() - 4)));
                }
            }
            if *forwards > 0 {
                text.push(Line::from(format!(
                    "{forwards} port forward{} running.",
                    if *forwards == 1 { "" } else { "s" }
                )));
            }
            let area = frame.area().centered(
                Constraint::Percentage(60),
                Constraint::Length(text.len() as u16 + 2),
            );
            frame.render_widget(Clear, area);
            frame.render_widget(
                Paragraph::new(text).centered().block(
                    Block::bordered()
                        .border_style(Style::new().fg(Color::Yellow))
                        .title(" Quit? (y/n) "),
                ),
                area,
            );
        }
        Modal::Restart { key, kind, yes } => {
            let area = frame
                .area()
                .centered(Constraint::Percentage(55), Constraint::Length(6));
            frame.render_widget(Clear, area);
            let button = |label: &str, focused: bool| {
                let style = if focused {
                    Style::new().add_modifier(Modifier::REVERSED)
                } else {
                    Style::new()
                };
                Span::styled(format!(" {label} "), style)
            };
            let text = vec![
                Line::from(format!("Restart {kind} \"{key}\"?")),
                Line::from(Span::styled(
                    "its pods are replaced, a few at a time",
                    Style::new().fg(crate::theme::DIM),
                )),
                Line::raw(""),
                Line::from(vec![
                    button("Yes", *yes),
                    Span::raw("   "),
                    button("No", !*yes),
                ]),
            ];
            frame.render_widget(
                Paragraph::new(text).centered().block(
                    Block::bordered()
                        .border_style(Style::new().fg(Color::Yellow))
                        .title(" Restart (y/n, Enter) "),
                ),
                area,
            );
        }
        Modal::ArgoSync { key, yes } => render_confirm(
            frame,
            " Sync (y/n, Enter) ",
            format!("Sync Application \"{key}\"?"),
            "applies the target revision to the cluster",
            *yes,
            Color::Yellow,
        ),
        Modal::Notice(text) => {
            let text = sanitize::clean(&tidy_error(text));
            let width = (frame.area().width * 8 / 10).max(20);
            // rows the wrapped text needs, one spare for breaks at word boundaries, two for the border
            let rows = text.chars().count() as u16 / width.saturating_sub(2) + 4;
            let paragraph = Paragraph::new(text).wrap(Wrap { trim: false }).block(
                Block::bordered()
                    .border_style(Style::new().fg(Color::Red))
                    .title(" Edit not saved (Enter, Esc) "),
            );
            let height = rows.min(frame.area().height);
            let area = frame
                .area()
                .centered(Constraint::Length(width), Constraint::Length(height));
            frame.render_widget(Clear, area);
            frame.render_widget(paragraph, area);
        }
        Modal::Plugins {
            object,
            plugins,
            sel,
        } => {
            let height = plugins.len().min(12) as u16 + 2;
            let area = frame
                .area()
                .centered(Constraint::Percentage(50), Constraint::Length(height));
            frame.render_widget(Clear, area);
            let rows = plugins
                .iter()
                .map(|p| ListItem::new(format!("{}  ({})", p.name, p.command)));
            let list = List::new(rows)
                .block(Block::bordered().title(format!(" Run on {} ", object.name)))
                .highlight_style(Style::new().add_modifier(Modifier::REVERSED));
            let mut state = ratatui::widgets::ListState::default().with_selected(Some(*sel));
            frame.render_stateful_widget(list, area, &mut state);
        }
        Modal::ApplyFile(path) => {
            let area = frame
                .area()
                .centered(Constraint::Percentage(70), Constraint::Length(3));
            frame.render_widget(Clear, area);
            frame.render_widget(
                Paragraph::new(path.as_str()).block(
                    Block::bordered().title(" YAML file to apply (Enter preview, Esc cancel) "),
                ),
                area,
            );
            frame.set_cursor_position((area.x + 1 + path.chars().count() as u16, area.y + 1));
        }
        Modal::Apply {
            objects,
            force,
            yes,
        } => render_confirm(
            frame,
            " Apply (y/n, Enter) ",
            format!("Apply {objects} object(s) to the cluster?"),
            if *force {
                "fields owned by others are taken over"
            } else {
                "server-side apply, as previewed"
            },
            *yes,
            Color::Yellow,
        ),
        Modal::HelmRollback {
            namespace,
            name,
            revision,
            yes,
        } => render_confirm(
            frame,
            " Roll back (y/n, Enter) ",
            sanitize::clean(&format!(
                "Roll release {namespace}/{name} back to revision {revision}?"
            )),
            "runs `helm rollback`, hooks included",
            *yes,
            Color::Yellow,
        ),
        Modal::Rollback { of, to, yes } => render_confirm(
            frame,
            " Roll back (y/n, Enter) ",
            format!(
                "Roll {}/{} back to revision {}?",
                of.namespace, of.name, to.number
            ),
            &format!("images: {}", to.images),
            *yes,
            Color::Yellow,
        ),
        Modal::Trigger { key, yes } => render_confirm(
            frame,
            " Run now (y/n, Enter) ",
            format!("Run CronJob \"{key}\" now?"),
            "creates a Job from its template",
            *yes,
            Color::Yellow,
        ),
        Modal::Contexts {
            query,
            sel,
            names,
            current,
        } => {
            let found = context_matches(names, query);
            let height = (found.len() as u16 + 4)
                .min(frame.area().height * 7 / 10)
                .max(5);
            let area = frame
                .area()
                .centered(Constraint::Length(60), Constraint::Length(height));
            frame.render_widget(Clear, area);
            let block = Block::bordered().title(" Context (Enter, Esc) ");
            let inner = block.inner(area);
            frame.render_widget(block, area);
            let [input, list] =
                Layout::vertical([Constraint::Length(1), Constraint::Fill(1)]).areas(inner);
            frame.render_widget(
                Paragraph::new(Line::from(vec![
                    Span::styled("> ", Style::new().fg(Color::Yellow)),
                    Span::raw(query.as_str()),
                ])),
                input,
            );
            let items: Vec<ListItem> = found
                .iter()
                .map(|n| ListItem::new(format!("{n}{}", if n == current { " ●" } else { "" })))
                .collect();
            let mut state =
                ListState::default().with_selected(Some((*sel).min(found.len().saturating_sub(1))));
            frame.render_stateful_widget(
                List::new(items).highlight_style(Style::new().add_modifier(Modifier::REVERSED)),
                list,
                &mut state,
            );
            frame.set_cursor_position((input.x + 2 + query.chars().count() as u16, input.y));
        }
        Modal::New(input) => {
            let area = frame
                .area()
                .centered(Constraint::Percentage(50), Constraint::Length(3));
            frame.render_widget(Clear, area);
            frame.render_widget(
                Paragraph::new(input.as_str())
                    .block(Block::bordered().title(" New namespace (Enter create, Esc cancel) ")),
                area,
            );
            frame.set_cursor_position((area.x + 1 + input.chars().count() as u16, area.y + 1));
        }
    }
}

async fn delete_obj<K: Kind>(api: &Api<K>, name: &str) -> String {
    // as kubectl does: left to the server, a Job's pods would be orphaned instead of deleted
    match api.delete(name, &DeleteParams::background()).await {
        Ok(_) => format!("{name} deleting"), // namespaces go Terminating first, pods have a grace period
        Err(e) => format!("delete failed: {e}"),
    }
}

/// Replace an object with what was written, as it was written: a field the server does not know is
/// an error, where it would be dropped without a word by default.
async fn replace_strictly<K: Kind>(
    api: &Api<K>,
    name: &str,
    obj: &k8s_openapi::serde_json::Value,
) -> anyhow::Result<()> {
    let body = k8s_openapi::serde_json::to_vec(obj)?;
    let request = kube::core::Request::new(api.resource_url());
    let mut request = request.replace(name, &PostParams::default(), body)?;
    // PostParams has no such option
    let url = request.uri().to_string();
    let url = url.trim_end_matches(['?', '&']);
    let sep = if url.contains('?') { "&" } else { "?" };
    *request.uri_mut() = format!("{url}{sep}fieldValidation=Strict").parse()?;
    let client = api.clone().into_client();
    client.request::<DynamicObject>(request).await?;
    Ok(())
}

/// Save the edit kept in `file`; the file goes only once the cluster has it.
async fn replace_obj<K: Kind>(
    api: &Api<K>,
    name: &str,
    obj: &k8s_openapi::serde_json::Value,
    file: &Path,
) -> String {
    match replace_strictly(api, name, obj).await {
        Ok(_) => {
            let _ = std::fs::remove_file(file);
            format!("{name} updated")
        }
        Err(e) => format!("update failed, {KEPT}{}: {e}", file.display()),
    }
}

async fn create_ns(api: &Api<Namespace>, name: &str) -> String {
    let mut ns = Namespace::default();
    ns.metadata.name = Some(name.to_string());
    match api.create(&PostParams::default(), &ns).await {
        Ok(_) => format!("{name} created"),
        Err(e) => format!("create failed: {e}"),
    }
}

/// A background operation finished. `id` matches the Activity entry.
struct Done {
    id: u64,
    message: Option<String>,
}

/// Operations currently in flight; the newest label is shown in the corner.
#[derive(Default)]
struct Activity {
    items: Vec<InFlight>,
    next: u64,
    ops_started: u64, // counts `start_op`, so the loop can drop a message that would hide its spinner
}

struct InFlight {
    id: u64,
    label: String,
    mutates: bool, // changes the cluster: quitting would cut it off half done
}

/// Marks the messages that name a kept edit file.
const KEPT: &str = "your edit is in ";

/// The channel and the list of what is running.
struct Ops {
    tx: Sender<Done>,
    rx: mpsc::Receiver<Done>,
    activity: Activity,
    notices: Vec<String>, // to show in a popup as soon as no other one is open
}

impl Ops {
    fn new() -> Self {
        let (tx, rx) = mpsc::channel();
        Self {
            tx,
            rx,
            activity: Activity::default(),
            notices: Vec::new(),
        }
    }
}

fn stop_spinner_when_settled(
    rt: &tokio::runtime::Handle,
    tx: &Sender<Done>,
    watch: &mut watch::Watch,
    id: u64,
) {
    let (settled, tx) = (watch.settled(), tx.clone());
    rt.spawn(async move {
        if let Some(settled) = settled {
            let _ = settled.await; // Err: the watch was closed first. Either way, stop the spinner.
        }
        let _ = tx.send(Done { id, message: None });
    });
}

impl Activity {
    fn start(&mut self, label: String) -> u64 {
        self.next += 1;
        self.items.push(InFlight {
            id: self.next,
            label,
            mutates: false,
        });
        self.next
    }

    /// `start` for something that changes the cluster.
    fn start_op(&mut self, label: String) -> u64 {
        let id = self.start(label);
        if let Some(op) = self.items.last_mut() {
            op.mutates = true;
        }
        self.ops_started += 1;
        id
    }

    /// Labels of the running operations that change the cluster.
    fn mutating(&self) -> Vec<String> {
        let ops = self.items.iter().filter(|a| a.mutates);
        ops.map(|a| a.label.clone()).collect()
    }

    fn finish(&mut self, id: u64) {
        self.items.retain(|a| a.id != id);
    }

    /// "[=   ] deleting foo +1" while busy, else None. `tick` advances the animation.
    fn status(&self, tick: usize) -> Option<String> {
        const BAR: [&str; 6] = ["[=   ]", "[ =  ]", "[  = ]", "[   =]", "[  = ]", "[ =  ]"];
        let label = &self.items.last()?.label;
        let more = if self.items.len() > 1 {
            format!(" +{}", self.items.len() - 1)
        } else {
            String::new()
        };
        Some(format!("{} {label}{more}", BAR[tick % BAR.len()]))
    }
}

/// Run `fut` on the tokio runtime; the TUI loop hears about the result through `tx`.
fn spawn_op(
    rt: &tokio::runtime::Handle,
    tx: &Sender<Done>,
    activity: &mut Activity,
    label: String,
    fut: impl Future<Output = String> + Send + 'static,
) {
    if readonly() {
        // The future is dropped unpolled, so nothing reaches the cluster. This is the one choke
        // point for delete, create, scale, restart, edit-save, cordon, drain and rollback.
        let _ = tx.send(Done {
            id: u64::MAX, // matches no Activity entry
            message: Some(format!("read-only mode: not done: {label}")),
        });
        return;
    }
    let id = activity.start_op(label);
    let tx = tx.clone();
    rt.spawn(async move {
        let message = fut.await;
        let _ = tx.send(Done {
            id,
            message: Some(message),
        });
    });
}

/// Put text on the system clipboard. The handle is kept so X11 can still serve the paste.
fn copy(clipboard: &mut Option<arboard::Clipboard>, text: &str) -> anyhow::Result<()> {
    if clipboard.is_none() {
        *clipboard = Some(arboard::Clipboard::new()?);
    }
    clipboard.as_mut().unwrap().set_text(text)?;
    Ok(())
}

/// Open the object as YAML in $EDITOR and parse the result.
/// Returns the edited object and the file holding it, or None when nothing changed.
/// A file with changes is never deleted here: on any failure the error says where it is.
fn edit_obj<K: Kind>(
    terminal: &mut DefaultTerminal,
    obj: &K,
) -> anyhow::Result<Option<(String, k8s_openapi::serde_json::Value, PathBuf)>> {
    let name = obj.name_any();
    let mut copy = obj.clone();
    copy.meta_mut().managed_fields = None; // noise, kubectl hides it too
    let before = serde_yaml_ng::to_string(&copy)?;
    // Secrets may be edited, so the file must be private and must never follow a planted symlink:
    // mode 0600 and O_EXCL, under a name nobody can predict.
    let nonce = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos());
    let path = std::env::temp_dir().join(format!(
        "kolombo-{}-{nonce}-{name}.yaml",
        std::process::id()
    ));
    {
        use std::io::Write;
        use std::os::unix::fs::OpenOptionsExt;
        let mut file = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&path)?;
        if let Err(e) = file.write_all(before.as_bytes()) {
            let _ = std::fs::remove_file(&path);
            return Err(e.into());
        }
    }

    let editor = std::env::var("EDITOR").unwrap_or_else(|_| "vi".into());
    let mut parts = editor.split_whitespace(); // EDITOR may carry args, e.g. "code -w"
    let prog = parts.next().unwrap_or("vi");
    ratatui::restore(); // give the terminal back to the editor
    let status = Command::new(prog).args(parts).arg(&path).status();
    *terminal = ratatui::init(); // and take it again
    let status = match status {
        Ok(status) => status,
        Err(e) => {
            let _ = std::fs::remove_file(&path);
            return Err(e.into());
        }
    };
    let failed = (!status.success()).then(|| format!("editor exited with {status}"));
    // not as an object of ours: that would drop a mistyped field before the server can refuse it
    let Some(after) = edited::<serde_yaml_ng::Value>(&path, &before, failed)? else {
        return Ok(None);
    };
    let obj = apply::plain(after).map_err(|e| anyhow::anyhow!("{KEPT}{}: {e}", path.display()))?;
    Ok(Some((name, obj, path)))
}

/// What the editor left behind. An unchanged file is removed, a changed one stays on disk.
fn edited<K: DeserializeOwned>(
    path: &Path,
    before: &str,
    failed: Option<String>,
) -> anyhow::Result<Option<K>> {
    let after = std::fs::read_to_string(path);
    if after.as_ref().is_ok_and(|a| a == before) {
        let _ = std::fs::remove_file(path);
        return match failed {
            Some(why) => Err(anyhow::anyhow!(why)),
            None => Ok(None),
        };
    }
    let kept = format!("{KEPT}{}", path.display());
    let after = after.context(kept.clone())?;
    if let Some(why) = failed {
        anyhow::bail!("{kept}: {why}");
    }
    serde_yaml_ng::from_str(&after).map(Some).context(kept)
}

/// Edit `name` from `store` in $EDITOR, then save it in the background.
#[allow(clippy::too_many_arguments)]
fn edit_flow<K: Kind>(
    terminal: &mut DefaultTerminal,
    rt: &tokio::runtime::Handle,
    tx: &Sender<Done>,
    activity: &mut Activity,
    api: &Api<K>,
    store: &Store<K>,
    name: &str,
    message: &mut String,
) {
    let Some(obj) = find_in(store, name) else {
        return;
    };
    if readonly() {
        // before the editor: spawn_op would only refuse after the user has done the work
        *message = format!("read-only mode: not done: editing {name}");
        return;
    }
    match edit_obj(terminal, &*obj) {
        Ok(Some((name, edited, file))) => {
            let api = api.clone();
            let label = format!("updating {name}");
            spawn_op(rt, tx, activity, label, async move {
                replace_obj(&api, &name, &edited, &file).await
            });
        }
        Ok(None) => *message = "no changes".into(),
        Err(e) => *message = format!("edit failed: {e:#}"),
    }
}

fn find_in<K: Kind>(store: &Store<K>, name: &str) -> Option<Arc<K>> {
    // A key with a '/' is `namespace/name` (all-namespaces pod list); names themselves never contain one.
    let (ns, name) = match name.split_once('/') {
        Some((ns, n)) => (Some(ns), n),
        None => (None, name),
    };
    store.state().into_iter().find(|o| {
        o.meta().name.as_deref() == Some(name)
            && (ns.is_none() || o.meta().namespace.as_deref() == ns)
    })
}

/// `visible_items` as positions in `items`, for a snapshot that outlives the borrow.
fn visible_order(items: &[Item], list: &ListView, matcher: &SkimMatcherV2) -> Vec<usize> {
    let position: HashMap<&str, usize> = items
        .iter()
        .enumerate()
        .map(|(i, item)| (item.name.as_str(), i))
        .collect();
    let visible = visible_items(items, list, matcher);
    visible.iter().map(|v| position[v.name.as_str()]).collect()
}

/// What a list shows: filtered by the query, or sorted by the chosen column when there is none.
fn visible_items<'a>(items: &'a [Item], list: &ListView, matcher: &SkimMatcherV2) -> Vec<&'a Item> {
    let mut visible = filter(items, &list.query, matcher);
    // With a text query, fuzzy rank wins; otherwise apply the chosen sort.
    if list.query.is_empty() || selector::is_selector(&list.query) {
        visible.sort_by(|a, b| {
            let order = match list.sort_col {
                Column::Name => a.name.cmp(&b.name),
                Column::Status => a.status.cmp(&b.status),
                Column::Age => b.created.cmp(&a.created), // newer = younger = "smaller" age
            };
            let order = if list.ascending {
                order
            } else {
                order.reverse()
            };
            // the store has no order of its own: without this, equal rows would trade places
            order.then_with(|| a.name.cmp(&b.name))
        });
    }
    visible
}

/// Items matching `query`: fuzzy name hits first (best score on top), then rows where another
/// column contains it. Empty query keeps original order.
fn filter<'a>(items: &'a [Item], query: &str, matcher: &SkimMatcherV2) -> Vec<&'a Item> {
    if query.is_empty() {
        return items.iter().collect();
    }
    if selector::is_selector(query) {
        // nothing while it is invalid: showing everything would let bulk actions hit everything
        return selector::parse(query).map_or_else(Vec::new, |s| {
            items.iter().filter(|i| s.matches(&i.selectable)).collect()
        });
    }
    let needle = query.to_lowercase();
    let mut scored: Vec<(Option<i64>, &Item)> = items
        .iter()
        .filter_map(|n| match matcher.fuzzy_match(&n.name, query) {
            Some(score) => Some((Some(score), n)),
            None => column_contains(n, &needle).then_some((None, n)),
        })
        .collect();
    // highest score first, None (column hits) last
    scored.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| a.1.name.cmp(&b.1.name)));
    scored.into_iter().map(|(_, n)| n).collect()
}

/// Substring, not fuzzy: fuzzy would match `10.1` against `10.0.0.15`. `needle` is lowercase.
fn column_contains(item: &Item, needle: &str) -> bool {
    let node = item
        .node
        .iter()
        .flat_map(|n| [&n.roles, &n.ip, &n.version, &n.os]);
    let image = item.pod.iter().map(|p| &p.image);
    let extra = item.extra.iter().flatten().map(|(text, _)| text);
    [&item.status, &item.on_node]
        .into_iter()
        .chain(node)
        .chain(image)
        .chain(extra)
        .any(|v| v.to_lowercase().contains(needle))
}

/// kubectl-style age: biggest unit only (5d, 3h, 12m, 40s).
fn format_age(secs: i64) -> String {
    match secs.max(0) {
        s if s >= 86_400 => format!("{}d", s / 86_400),
        s if s >= 3_600 => format!("{}h", s / 3_600),
        s if s >= 60 => format!("{}m", s / 60),
        s => format!("{s}s"),
    }
}

/// The table for either level. Pods get READY and RESTARTS columns on top of the shared ones.
/// What narrows a pod list: where it came from (for the breadcrumb) and the API server's selectors.
#[derive(Clone, Debug)]
struct PodFilter {
    crumbs: Vec<String>,
    fields: Option<String>, // e.g. spec.nodeName=n1
    labels: Option<String>, // e.g. app=web
}

impl PodFilter {
    /// The pods of a node are of every namespace; those of a workload are of its own, so picking
    /// another one means all its pods.
    fn any_namespace(&self) -> bool {
        let fields = self.fields.as_deref().unwrap_or_default();
        self.labels.is_none() && fields.starts_with("spec.nodeName=")
    }
}

/// Which column set `render_list` draws; pods and nodes also carry live usage.
enum ListKind<'a> {
    Namespaces,
    Pods(&'a MetricsState),
    Nodes(&'a MetricsState),
    Pane(panes::Pane),
    /// The server's printer columns, for a type without a pane.
    Printed(&'a table::Table),
}

fn count_text(n: Option<u64>) -> String {
    n.map_or("-".into(), |n| n.to_string())
}

/// Gauge plus numbers: `⣿⣿⣀⣀⣀⣀ 340m/3920m`.
fn gauge(used: Option<u64>, alloc: Option<u64>, text: fn(Option<u64>) -> String) -> Line<'static> {
    let mut line = usage_bar(used, None, alloc);
    line.spans.push(Span::styled(
        format!(" {}/{}", text(used), text(alloc)),
        Style::new().fg(Color::Gray),
    ));
    line
}

/// Width of the NODE column, or None when no row has a node or the other columns need the room.
fn node_column(
    visible: &[&Item],
    others: impl Iterator<Item = Constraint>,
    room: u16,
) -> Option<u16> {
    const MAX: usize = 40;
    const PER_FILL: u16 = 8; // what a column that takes the rest keeps, per share
    let longest = visible.iter().map(|n| n.on_node.chars().count()).max()?;
    if longest == 0 {
        return None;
    }
    let width = longest.clamp("NODE".len(), MAX) as u16;
    let taken: u16 = others
        .map(|c| match c {
            Constraint::Length(w) | Constraint::Min(w) => w + 1, // and the gap after it
            Constraint::Fill(share) => share * PER_FILL + 1,
            _ => 1,
        })
        .sum();
    (taken + width + 2 <= room).then_some(width) // 2 = the border
}

fn render_list(
    frame: &mut Frame,
    area: Rect,
    kind: ListKind,
    visible: &[&Item],
    total: usize,
    list: &mut ListView,
    status: &str,
) {
    list.ensure_selected(visible.len());
    let (pods, nodes, metrics) = match kind {
        ListKind::Namespaces | ListKind::Pane(_) | ListKind::Printed(_) => (false, false, None),
        ListKind::Pods(m) => (true, false, Some(m)),
        ListKind::Nodes(m) => (false, true, Some(m)),
    };
    let now = jiff::Timestamp::now().as_second();
    let labels_cell = |n: &Item| {
        let mut spans = Vec::new();
        for (i, (k, v)) in n.labels.iter().enumerate() {
            if i > 0 {
                spans.push(Span::styled("  ·  ", Style::new().fg(theme::DIM)));
            }
            spans.extend(pill(k, v));
        }
        Cell::from(Line::from(spans))
    };
    let status_cell =
        |n: &Item| Cell::from(n.status.clone()).style(Style::new().fg(status_color(&n.status)));

    let marked = &list.marked;
    let name_cell = |n: &Item| {
        let mut spans = Vec::new();
        if marked.contains(&n.name) {
            spans.push(Span::styled(
                "● ",
                Style::new().fg(Color::Cyan).add_modifier(Modifier::BOLD),
            ));
        }
        spans.push(Span::raw(n.name.clone()));
        if n.forwarded {
            spans.push(Span::styled(
                " ⇄",
                Style::new().fg(Color::Cyan).add_modifier(Modifier::BOLD),
            ));
        }
        Cell::from(Line::from(spans))
    };

    // (title, which sort column it is, width)
    // columns of its own between STATUS and AGE: a pane's, or the server's
    let middle: Option<Vec<(&str, Constraint)>> = match &kind {
        ListKind::Pane(w) => Some(panes::columns(*w)),
        ListKind::Printed(t) => Some(
            t.titles
                .iter()
                .zip(&t.widths)
                .map(|(title, width)| (title.as_str(), Constraint::Length(*width)))
                .collect(),
        ),
        _ => None,
    };
    let workload = middle.is_some();
    let columns: Vec<(&str, Option<Column>, Constraint)> = if let Some(middle) = middle {
        // the server's columns can be wide: the name must not be what gives way
        let name = match kind {
            ListKind::Printed(_) => Constraint::Min(30),
            _ => Constraint::Fill(2),
        };
        let mut c = vec![
            ("NAME", Some(Column::Name), name),
            ("STATUS", Some(Column::Status), Constraint::Length(14)),
        ];
        c.extend(middle.into_iter().map(|(t, w)| (t, None, w)));
        c.push(("AGE", Some(Column::Age), Constraint::Length(5)));
        c
    } else if nodes {
        vec![
            ("NAME", Some(Column::Name), Constraint::Fill(2)),
            ("STATUS", Some(Column::Status), Constraint::Length(22)),
            ("ROLES", None, Constraint::Length(16)),
            ("CPU used/alloc", None, Constraint::Length(21)),
            ("MEM used/alloc", None, Constraint::Length(22)),
            ("PODS", None, Constraint::Length(15)),
            ("VERSION", None, Constraint::Length(14)),
            ("IP", None, Constraint::Length(15)),
            ("OS IMAGE", None, Constraint::Fill(2)),
            ("AGE", Some(Column::Age), Constraint::Length(5)),
        ]
    } else if pods {
        vec![
            ("NAME", Some(Column::Name), Constraint::Fill(3)),
            ("READY", None, Constraint::Length(6)),
            ("STATUS", Some(Column::Status), Constraint::Length(17)),
            ("RESTARTS", None, Constraint::Length(8)),
            ("CPU", None, Constraint::Length(BAR_CELLS as u16)),
            ("REQ", None, Constraint::Length(6)),
            ("LIM", None, Constraint::Length(6)),
            ("MEM", None, Constraint::Length(BAR_CELLS as u16)),
            ("REQ", None, Constraint::Length(7)),
            ("LIM", None, Constraint::Length(7)),
            ("IMAGE", None, Constraint::Fill(3)),
            ("AGE", Some(Column::Age), Constraint::Length(5)),
        ]
    } else {
        vec![
            ("NAME", Some(Column::Name), Constraint::Fill(1)),
            ("STATUS", Some(Column::Status), Constraint::Length(12)),
            ("AGE", Some(Column::Age), Constraint::Length(6)),
            ("LABELS", None, Constraint::Fill(2)),
        ]
    };
    // A STATUS column that says nothing for any row (ConfigMaps, most CRDs...) is left out.
    let status_at = columns.iter().position(|c| c.0 == "STATUS");
    let hide_status = status_at.filter(|_| visible.iter().all(|n| n.status.is_empty()));
    // `node` goes before AGE, the last column of every list that has nodes
    fn mk<'a>(mut cells: Vec<Cell<'a>>, hide: Option<usize>, node: Option<Cell<'a>>) -> Row<'a> {
        if let Some(i) = hide {
            cells.remove(i);
        }
        if let Some(node) = node {
            cells.insert(cells.len() - 1, node);
        }
        Row::new(cells)
    }
    let mut columns: Vec<_> = columns
        .into_iter()
        .enumerate()
        .filter(|(i, _)| Some(*i) != hide_status)
        .map(|(_, c)| c)
        .collect();
    let node_width = node_column(visible, columns.iter().map(|c| c.2), area.width);
    if let Some(width) = node_width {
        let node = ("NODE", None, Constraint::Length(width));
        columns.insert(columns.len() - 1, node);
    }
    let rows = visible.iter().map(|n| {
        let age_text = format_age(now - n.created);
        let age = Cell::from(age_text.clone()).style(Style::new().fg(theme::age(&age_text)));
        let node = node_width.map(|_| Cell::from(n.on_node.clone()));
        if let (Some(extra), true) = (&n.extra, workload) {
            let mut cells = vec![name_cell(n), status_cell(n)];
            let titles = columns.iter().filter(|c| c.1.is_none()).map(|c| c.0);
            cells.extend(extra.iter().zip(titles).map(|((t, c), title)| {
                let c = if *c == Color::Reset {
                    theme::auto(title, t)
                } else {
                    *c
                };
                Cell::from(t.clone()).style(Style::new().fg(c))
            }));
            cells.push(age);
            return mk(cells, hide_status, node);
        }
        match (&n.pod, &n.node, metrics) {
            (_, Some(nc), Some(m)) => {
                let u = m.usage.get(&n.name);
                mk(
                    vec![
                        name_cell(n),
                        status_cell(n),
                        Cell::from(nc.roles.clone()),
                        Cell::from(gauge(u.map(|u| u.cpu), nc.cpu_alloc, cpu_text)),
                        Cell::from(gauge(u.map(|u| u.mem), nc.mem_alloc, mem_text)),
                        Cell::from(gauge(nc.pods.map(|p| p as u64), nc.pods_alloc, count_text)),
                        Cell::from(nc.version.clone()),
                        Cell::from(nc.ip.clone()),
                        Cell::from(nc.os.clone()),
                        age,
                    ],
                    hide_status,
                    node,
                )
            }
            (Some(p), _, Some(m)) => {
                let u = m.usage.get(&n.name);
                mk(
                    vec![
                        name_cell(n),
                        Cell::from(p.ready.clone()).style(Style::new().fg(
                            match p.ready.split_once('/').and_then(|(r, t)| {
                                Some((r.parse::<u64>().ok()?, t.parse::<u64>().ok()?))
                            }) {
                                Some((r, t)) => panes::ratio(r, t),
                                None => Color::Reset,
                            },
                        )),
                        status_cell(n),
                        Cell::from(p.restarts.clone()).style(Style::new().fg(
                            match p.restarts.parse::<u64>() {
                                Ok(0) | Err(_) => theme::DIM,
                                Ok(1..=4) => Color::Yellow,
                                Ok(_) => Color::Red,
                            },
                        )),
                        Cell::from(usage_bar(u.map(|u| u.cpu), p.cpu_req, p.cpu_lim)),
                        Cell::from(cpu_text(p.cpu_req)),
                        Cell::from(cpu_text(p.cpu_lim)),
                        Cell::from(usage_bar(u.map(|u| u.mem), p.mem_req, p.mem_lim)),
                        Cell::from(mem_text(p.mem_req)),
                        Cell::from(mem_text(p.mem_lim)),
                        Cell::from(p.image.clone()),
                        age,
                    ],
                    hide_status,
                    node,
                )
            }
            _ => mk(
                vec![name_cell(n), status_cell(n), age, labels_cell(n)],
                hide_status,
                node,
            ),
        }
    });
    let header = Row::new(columns.iter().map(|(title, col, _)| match col {
        Some(c) if *c == list.sort_col && list.query.is_empty() => {
            format!("{title} {}", if list.ascending { "▲" } else { "▼" })
        }
        _ => title.to_string(),
    }))
    .style(Style::new().add_modifier(Modifier::BOLD));
    let widths: Vec<Constraint> = columns.iter().map(|(_, _, w)| *w).collect();
    // Pod lists say whether live usage is coming from metrics-server.
    let metrics_tag = match metrics.map(|m| m.available) {
        Some(Some(true)) => Some(Span::styled(" metrics ✓ ", Style::new().fg(Color::Green))),
        Some(Some(false)) => Some(Span::styled(
            " metrics n/a ",
            Style::new().fg(crate::theme::DIM),
        )),
        Some(None) => Some(Span::styled(
            " metrics … ",
            Style::new().fg(crate::theme::DIM),
        )),
        None => None,
    };
    let mut block = Block::bordered()
        .title(format!(
            " {}/{}{} ",
            visible.len(),
            total,
            if list.query.is_empty() {
                String::new()
            } else {
                format!(" · /{}", list.query)
            }
        ))
        .title_bottom(status_line(status));
    if !list.marked.is_empty() {
        block = block.title_bottom(
            Line::from(Span::styled(
                format!(" {} selected ", list.marked.len()),
                Style::new().fg(Color::Cyan).add_modifier(Modifier::BOLD),
            ))
            .right_aligned(),
        );
    }
    if let Some(tag) = metrics_tag {
        block = block.title(Line::from(tag).right_aligned());
    }
    let table = Table::new(rows, widths)
        .header(header)
        .block(block)
        .row_highlight_style(Style::new().add_modifier(Modifier::REVERSED));
    frame.render_stateful_widget(table, area, &mut list.table);
    // without a full list, "nothing here" would be a guess: the status line says why
    if visible.is_empty() && !list.waiting {
        let text = if list.query.is_empty() {
            "nothing here - Ctrl+n changes namespace".to_string()
        } else {
            if selector::is_selector(&list.query) && selector::parse(&list.query).is_none() {
                "not a valid selector yet, such as -l app=web,tier!=db".to_string()
            } else {
                format!("no match for \"{}\" - Esc clears the search", list.query)
            }
        };
        let inner = Block::bordered().inner(area);
        if inner.height > 3 {
            // below the header row
            frame.render_widget(
                Paragraph::new(text)
                    .alignment(Alignment::Center)
                    .style(Style::new().fg(crate::theme::DIM)),
                Rect {
                    y: inner.y + 2,
                    height: 1,
                    ..inner
                },
            );
        }
    }
}

/// One line under every screen: the keys of this pane, and the port forwards that are running.
fn render_footer(frame: &mut Frame, area: Rect, hints: Hints, forwards: &[port_forward::Forward]) {
    let dim = Style::new().fg(crate::theme::DIM);
    let (count, failing) = port_forward::summary(forwards);
    let badge = (count > 0).then(|| {
        let color = if failing { Color::Red } else { Color::Cyan };
        Span::styled(format!(" ⇄ {count} "), Style::new().fg(color))
    });
    let badge_width = badge.as_ref().map_or(0, |b| b.width());
    let room = usize::from(area.width).saturating_sub(badge_width + 1);
    // as many hints as fit, then "? help" for the rest
    let mut spans = vec![Span::styled(" ", dim)];
    let mut used = 1;
    for (key, what) in hints.iter().chain(&[("?", "help")]) {
        let part = format!("{key} {what}  ");
        let width = part.chars().count();
        if used + width > room {
            break;
        }
        used += width;
        spans.push(Span::styled(
            format!("{key} "),
            Style::new().add_modifier(Modifier::BOLD),
        ));
        spans.push(Span::styled(format!("{what}  "), dim));
    }
    frame.render_widget(Paragraph::new(Line::from(spans)), area);
    if let Some(b) = badge {
        frame.render_widget(Paragraph::new(Line::from(b)).right_aligned(), area);
    }
}

const MIN_WIDTH: u16 = 80;
const MIN_HEIGHT: u16 = 20;

fn too_small(area: Rect) -> bool {
    area.width < MIN_WIDTH || area.height < MIN_HEIGHT
}

/// Below this the tables and dialogs clip or overlap, so say so instead of drawing a mess.
fn render_too_small(frame: &mut Frame, area: Rect) {
    let text = format!(
        "Terminal too small: {}x{}\nneeds at least {MIN_WIDTH}x{MIN_HEIGHT}",
        area.width, area.height
    );
    frame.render_widget(
        Paragraph::new(text)
            .alignment(Alignment::Center)
            .style(Style::new().fg(Color::Yellow)),
        area.centered_vertically(Constraint::Length(2)),
    );
}

/// What the loop, which owns the terminal, has to do for the app.
enum Flow {
    Exit(Exit),
    /// Edit the object at list key: `$EDITOR` needs the terminal.
    Edit(EditTarget, String),
    Shell {
        pod: String,
        container: String,
    },
    Debug {
        pod: String,
        container: String,
        image: String,
    },
    Plugin(Vec<String>), // program and arguments
}

/// Which store the object to edit is in.
enum EditTarget {
    Generic,
    Pod,
    Namespace,
}

/// What one frame shows: everything derived from the caches, rebuilt before each draw.
struct Snapshot {
    items: Vec<Item>,
    order: Vec<usize>, // indexes into `items` of the rows shown, in order
    selected: Option<String>,
    details: Option<Details>,
    cdetails: Option<container_view::ContainerDetails>,
    samples: Option<Vec<Usage>>,
    metrics: Option<Arc<MetricsState>>,
    ns_matches: Vec<String>,
    res_matches: Vec<resources::ResourceInfo>,
    hints: Hints,
    crumbs: Vec<String>,
    kind: String,
    status: String,
    in_pods: bool,
    animating: bool,
}

impl Snapshot {
    fn visible(&self) -> Vec<&Item> {
        self.order.iter().map(|&i| &self.items[i]).collect()
    }
}

/// The whole UI state of one connection, apart from the terminal.
struct App<'a> {
    matcher: SkimMatcherV2,
    store: &'a Store<Namespace>,
    ns_watch: &'a mut watch::Watch,
    api: &'a Api<Namespace>,
    client: &'a Client,
    rt: &'a tokio::runtime::Handle,
    info: &'a HeaderInfo,
    state_path: Option<&'a std::path::Path>,
    resource_types: &'a Arc<resources::Catalog>,
    tx: &'a Sender<Done>,
    rx: &'a mpsc::Receiver<Done>,
    activity: &'a mut Activity,
    notices: &'a mut Vec<String>,
    pods_info: resources::ResourceInfo,
    stack: Vec<View>, // what is open, the namespace list at the bottom; see `views`
    ops_seen: u64,
    started: Instant,
    modal: Option<Modal>,                  // delete/new/help popup, when open
    forwards: Vec<port_forward::Forward>,  // live port forwards
    clipboard: Option<arboard::Clipboard>, // created on first copy, kept alive
    message: String, // result of the last action; expires after a few seconds, see `notice_ttl`
    failures: Vec<String>, // of the operations started last: a success of the same batch must not hide them
    message_seen: String,  // to notice when `message` changed
    message_at: Instant,   // when it appeared
    state: state::State,
    saved: state::State, // what the file holds right now
    switching: Option<Switching>,
    save_dir: Option<std::path::PathBuf>, // where `Ctrl+s` writes
    config: config::Config,
}

impl<'a> App<'a> {
    #[allow(clippy::too_many_arguments)]
    fn new(
        store: &'a Store<Namespace>,
        ns_watch: &'a mut watch::Watch,
        ops: &'a mut Ops,
        api: &'a Api<Namespace>,
        client: &'a Client,
        rt: &'a tokio::runtime::Handle,
        info: &'a HeaderInfo,
        state: state::State,
        state_path: Option<&'a std::path::Path>,
        notice: String,
        resource_types: &'a Arc<resources::Catalog>,
    ) -> Self {
        let Ops {
            tx,
            rx,
            activity,
            notices,
        } = ops;
        let (config, warning) = config::Config::load(config_path().as_deref());
        let notice = if notice.is_empty() { warning } else { notice };
        // Spinners of the previous session are gone with it; operations are still running.
        activity.items.retain(|a| a.mutates);
        if !ns_watch.listed() {
            let loading = activity.start("loading namespaces".into());
            stop_spinner_when_settled(rt, tx, ns_watch, loading);
        }
        let pods_info = resources::builtin()
            .into_iter()
            .find(|r| r.name == "pods")
            .unwrap_or_default();
        let mut app = Self {
            matcher: SkimMatcherV2::default(),
            store,
            ns_watch,
            api,
            client,
            rt,
            info,
            state_path,
            resource_types,
            tx,
            rx,
            ops_seen: activity.ops_started,
            activity,
            notices,
            pods_info,
            stack: vec![Listing::view(None, state.sort.namespaces)],
            started: Instant::now(),
            modal: None,
            forwards: Vec::new(),
            clipboard: None,
            message: notice,
            message_seen: String::new(),
            failures: Vec::new(),
            message_at: Instant::now(),
            saved: state.clone(),
            state,
            switching: None,
            save_dir: save::dir(),
            config,
        };
        app.reopen();
        app
    }

    /// Reopen where the last run stopped.
    fn reopen(&mut self) {
        let (client, rt, tx) = (self.client, self.rt, self.tx);
        let remembered = self.state.resource.clone();
        if self.state.open == state::Level::Dashboard {
            let dashboard = dashboard::Dashboard::open(rt, client);
            self.stack.push(View::Dashboard(dashboard));
        } else if self.state.open == state::Level::Resource
            && !remembered.version.is_empty()
            && !remembered.kind.is_empty()
        {
            match remembered.target() {
                resources::Target::Pods => {
                    let pods = open_pods(
                        client,
                        rt,
                        tx,
                        self.activity,
                        self.state.namespace.clone(),
                        None,
                    );
                    let list = Listing::view(Some(pods), self.state.sort.resource);
                    self.stack.push(list);
                }
                resources::Target::Helm => {
                    let ns = self.state.namespace.as_deref();
                    let helm = helm::HelmView::open(rt, client, ns);
                    self.stack.push(View::Helm(helm));
                }
                resources::Target::Issues => {
                    let issues = issues::Issues::open(rt, client, self.state.namespace.clone());
                    self.stack.push(View::Issues(Box::new(issues)));
                }
                resources::Target::Namespaces
                | resources::Target::Dashboard
                | resources::Target::Apply
                | resources::Target::PortForwards => {}
                resources::Target::Generic => {
                    let view = open_generic(
                        client,
                        rt,
                        tx,
                        self.activity,
                        remembered,
                        self.state.namespace.clone(),
                        self.state.sort.resource,
                    );
                    self.stack.push(View::Generic(Box::new(view)));
                }
            }
        }
    }

    /// Connect to `context` in the background; the UI keeps running on the current one.
    fn switch_to(&mut self, context: String) {
        self.cancel_switch();
        let loading = self
            .activity
            .start(format!("connecting to {context} (Esc cancels)"));
        let name = context.clone();
        let task = self.rt.spawn(async move {
            let session = connect(Some(&name)).await?;
            // whatever list is open when the answer comes may not exist there
            let types = resources::discover(&session.client).await;
            Ok((session, types))
        });
        self.message.clear(); // or it would hide the spinner
        self.switching = Some(Switching {
            context,
            task,
            loading,
        });
    }

    fn cancel_switch(&mut self) -> bool {
        let Some(switching) = self.switching.take() else {
            return false;
        };
        switching.task.abort();
        self.activity.finish(switching.loading);
        true
    }

    /// Keys are search text right now, not commands.
    fn typing_anywhere(&self) -> bool {
        match self.stack.last() {
            Some(View::Listing(l)) => l.typing,
            Some(View::Generic(g)) => g.typing,
            Some(View::Logs(l)) => l.typing(),
            _ => false,
        }
    }

    /// The exit to take once the other context has answered.
    fn switched(&mut self) -> Option<Exit> {
        // Never swap clusters under a popup or half-typed text: the next keys would land there.
        if self.modal.is_some() || self.typing_anywhere() {
            return None;
        }
        let done = self.switching.take_if(|s| s.task.is_finished())?;
        self.activity.finish(done.loading);
        let context = done.context;
        match self.rt.block_on(done.task) {
            Ok(Ok((session, types))) => Some(Exit::Switch {
                context,
                session: Box::new(session),
                types,
                state: self.state.clone(),
            }),
            Ok(Err(e)) => {
                self.message = format!("cannot switch to {context}: {e:#}");
                None
            }
            Err(e) => {
                self.message = format!("cannot switch to {context}: {e}");
                None
            }
        }
    }

    /// Write logs or YAML to a file and say where.
    fn save(&mut self, name: &str, extension: &str, text: &str, decoded: bool) {
        let written = match &self.save_dir {
            Some(dir) => save::write(dir, name, extension, text),
            None => Err(std::io::Error::other("no home directory")),
        };
        self.message = match written {
            Ok(path) if decoded => format!(
                "saved to {} - it holds the decoded secret values",
                path.display()
            ),
            Ok(path) => format!("saved to {}", path.display()),
            Err(e) => format!("save failed: {e}"),
        };
    }

    /// `D`: ask for the image of a debug container, next to `container` or one of the pod's.
    fn ask_debug(&mut self, pod: String, container: Option<String>) {
        if readonly() {
            self.message = "read-only mode: debugging is disabled".into();
            return;
        }
        let Some(object) = views::pods(&self.stack).and_then(|p| find_in(&p.store, &pod)) else {
            return;
        };
        let containers = container_names(&object);
        let wanted = container.or_else(|| default_container(&object).map(|c| c.name.clone()));
        let sel = wanted
            .and_then(|w| containers.iter().position(|c| *c == w))
            .unwrap_or(0);
        self.modal = Some(Modal::Debug {
            pod,
            containers,
            sel,
            image: "busybox".into(),
        });
    }

    /// Read the file and show what applying it would change.
    fn open_apply(&mut self, path: &str) {
        let namespace = match views::level(&self.stack) {
            View::Generic(g) => g.scope.clone(),
            View::Listing(l) => l.pods.as_ref().and_then(|p| p.scope.clone()),
            View::Issues(i) => i.scope.clone(),
            _ => None,
        };
        match apply::ApplyView::open(self.rt, self.client, path.trim(), namespace) {
            Ok(view) => self.stack.push(View::Apply(Box::new(view))),
            Err(e) => self.message = format!("cannot apply {path}: {e}"),
        }
    }

    /// `!`: the configured commands for this kind of object.
    fn ask_plugins(&mut self, kind: &str, namespace: String, name: String) {
        if readonly() {
            self.message = "read-only mode: plugins are disabled".into();
            return;
        }
        let plugins = self.config.plugins_for(kind);
        if plugins.is_empty() {
            self.message = format!("no plugin for {kind} in config.yaml");
            return;
        }
        let context = &self.info.context;
        self.modal = Some(Modal::Plugins {
            object: config::Object {
                context: (context != NO_CONTEXT).then(|| context.clone()),
                kind: kind.to_string(),
                namespace,
                name,
            },
            plugins,
            sel: 0,
        });
    }

    /// Open the `:` popup.
    fn command(&mut self) {
        self.modal = Some(Modal::Command {
            query: String::new(),
            sel: 0,
        });
    }

    /// Switch to the list of `resource`, as picked with `:`. `highlighted` is the namespace under
    /// the cursor, the scope when no list that has one is open.
    fn go_to(&mut self, resource: resources::ResourceInfo, highlighted: Option<String>) {
        let (client, rt, tx) = (self.client, self.rt, self.tx);
        if let Some(View::PortForwards(_)) = self.stack.last() {
            let below = self.stack.len() - 1;
            views::truncate(&mut self.stack, self.activity, below);
        }
        // the namespace to keep: the open list's, else the highlighted one
        let listed_scope = match views::level(&self.stack) {
            View::Generic(g) => Some(g.scope.clone()),
            View::Issues(i) => Some(i.scope.clone()),
            View::Listing(l) => l.pods.as_ref().map(|p| p.scope.clone()),
            _ => None,
        };
        // these hide the namespace list, so its highlight means nothing to the user
        let covered = self
            .stack
            .iter()
            .any(|v| matches!(v, View::Dashboard(_) | View::Helm(_)));
        let scope = listed_scope.clone().unwrap_or_else(|| match covered {
            true => self.state.namespace.clone(),
            false => highlighted,
        });
        let target = resource.target();
        // problems are looked for everywhere, unless a list of one namespace is open
        let watched_scope = listed_scope.flatten();
        // an unfiltered pod list is kept as it is; a node's or workload's pods are not "the pods"
        let keep = match self.stack.get(1) {
            Some(View::Listing(l)) if target == resources::Target::Pods => {
                l.pods.as_ref().is_some_and(|p| p.filter.is_none())
            }
            _ => false,
        };
        views::truncate(&mut self.stack, self.activity, if keep { 2 } else { 1 });
        let view = match target {
            resources::Target::Pods if !keep => {
                let pods = open_pods(client, rt, tx, self.activity, scope, None);
                Some(Listing::view(Some(pods), self.state.sort.resource))
            }
            resources::Target::Dashboard => {
                Some(View::Dashboard(dashboard::Dashboard::open(rt, client)))
            }
            resources::Target::Helm => Some(View::Helm(helm::HelmView::open(
                rt,
                client,
                self.state.namespace.as_deref(),
            ))),
            resources::Target::Issues => Some(View::Issues(Box::new(issues::Issues::open(
                rt,
                client,
                watched_scope,
            )))),
            resources::Target::Generic => Some(View::Generic(Box::new(open_generic(
                client,
                rt,
                tx,
                self.activity,
                resource,
                scope,
                self.state.sort.resource,
            )))),
            resources::Target::Pods
            | resources::Target::Apply // opened by the `:` popup itself
            | resources::Target::Namespaces
            | resources::Target::PortForwards => None,
        };
        self.stack.extend(view);
    }

    /// Show the object of a problem: a pod in the pod list, the rest in its type's list, with
    /// only that object in it.
    fn open_problem(&mut self, problem: issues::Problem) {
        let (client, rt, tx) = (self.client, self.rt, self.tx);
        let crumbs = vec!["issues".to_string(), problem.name.clone()];
        if problem.plural == "pods" && problem.group.is_empty() {
            let filter = PodFilter {
                crumbs,
                fields: Some(format!("metadata.name={}", problem.name)),
                labels: None,
            };
            let ns = problem.namespace;
            let pods = open_pods(client, rt, tx, self.activity, ns, Some(filter));
            let list = Listing::view(Some(pods), self.state.sort.resource);
            self.stack.push(list);
            return;
        }
        let types = self.resource_types.get();
        let Some(info) = resources::find(&types, problem.group, problem.plural) else {
            self.message =
                "this cluster does not serve that resource type (or discovery is still loading)"
                    .into();
            return;
        };
        self.open_only(info, problem.namespace, problem.name, crumbs);
    }

    /// `f` on a pod: the node list with only the pod's node in it.
    fn open_node_of(&mut self, key: &str) {
        let listing = views::listing(&self.stack);
        let Some(pod) = listing.pods.as_ref().and_then(|p| find_in(&p.store, key)) else {
            return;
        };
        let Some(node) = pod_node_name(&pod) else {
            self.message = format!("{key} is not scheduled to a node yet");
            return;
        };
        let mut crumbs = views::list_crumbs(listing);
        crumbs.remove(0); // "Namespaces": every path starts with it
        crumbs.push(key.to_string());
        if let Some(info) = resources::find(&resources::builtin(), "", "nodes") {
            self.open_only(info, None, node, crumbs);
        }
    }

    /// The list of one type with a single object in it, on top of the open view.
    fn open_only(
        &mut self,
        info: resources::ResourceInfo,
        ns: Option<String>,
        name: String,
        crumbs: Vec<String>,
    ) {
        let (client, rt, tx) = (self.client, self.rt, self.tx);
        let sort = self.state.sort.resource;
        let mut view = open_generic(client, rt, tx, self.activity, info, ns, sort);
        view.filter = Some(generic_view::Filter {
            crumbs,
            keep: Arc::new(move |o| o.name_any() == name),
        });
        self.stack.push(View::Generic(Box::new(view)));
    }

    /// Leave, but ask first while quitting would cut something off.
    fn quit(&mut self) -> Option<Flow> {
        let ops = self.activity.mutating();
        if (self.forwards.is_empty() && ops.is_empty())
            || matches!(self.modal, Some(Modal::Quit { .. }))
        {
            return Some(Flow::Exit(Exit::Quit));
        }
        self.modal = Some(Modal::Quit {
            forwards: self.forwards.len(),
            ops,
        });
        None
    }

    /// Take in finished operations and new cluster data, ahead of a frame and the next key.
    fn tick(&mut self) -> Snapshot {
        let (client, rt, store, resource_types, state_path, rx) = (
            self.client,
            self.rt,
            self.store,
            self.resource_types,
            self.state_path,
            self.rx,
        );
        if self.activity.ops_started != self.ops_seen {
            self.ops_seen = self.activity.ops_started;
            self.message.clear(); // the new operation's spinner matters more than an old result
            self.failures.clear();
        }
        while let Ok(done) = rx.try_recv() {
            self.activity.finish(done.id);
            match done.message {
                Some(m) if m.contains(KEPT) => self.notices.push(m),
                Some(m) => {
                    if is_failure(&m) {
                        self.failures.push(m.clone());
                    }
                    self.message = match self.failures.as_slice() {
                        [] => m,
                        [only] => only.clone(),
                        all => format!("{} failed: {}", all.len(), all.join("; ")),
                    };
                }
                None => {}
            }
        }
        if self.message.contains(KEPT) {
            self.notices.push(std::mem::take(&mut self.message)); // too long to read on the status line
        }
        // while text is typed, the next Enter or Esc would close it unread
        if self.modal.is_none() && !self.typing_anywhere() {
            self.modal = self.notices.pop().map(Modal::Notice);
        }
        // Busy status wins over the last message; tick moves every 120ms.
        let tick = (self.started.elapsed().as_millis() / 120) as usize;
        let busy = self.activity.status(tick);
        let animating = busy.is_some();
        // A message lives for a few seconds, errors longer.
        if self.message != self.message_seen {
            self.message_seen.clone_from(&self.message);
            self.message_at = Instant::now();
        } else if !self.message.is_empty() && self.message_at.elapsed() > notice_ttl(&self.message)
        {
            self.message.clear();
            self.message_seen.clear();
        }
        // A fresh result first, then what is running, then what is wrong with the list on screen.
        let watched = views::watched(&self.stack, self.ns_watch);
        let listed = watched.is_none_or(watch::Watch::listed);
        let status = if !self.message.is_empty() {
            sanitize::clean(&tidy_error(&self.message))
        } else if let Some(busy) = busy {
            busy
        } else {
            watched
                .and_then(watch::Watch::error)
                .map(|e| sanitize::clean(&tidy_error(&format!("watch error: {e}"))))
                .unwrap_or_default()
        };
        // Mirror what is on screen into `state`; write the file only when something changed.
        if let Some(View::Listing(namespaces)) = self.stack.first() {
            self.state.sort.namespaces = state::Sort::of(&namespaces.list);
        }
        // (a node's or workload's pod list is a detour from its list; it is not remembered)
        match views::level(&self.stack) {
            View::Generic(g) if g.filter.is_none() => {
                self.state.sort.resource = state::Sort::of(&g.list);
                self.state.resource = g.info.clone();
                self.state.namespace = g.scope.clone();
            }
            View::Listing(l) => {
                if let Some(p) = l.pods.as_ref().filter(|p| p.filter.is_none()) {
                    self.state.sort.resource = state::Sort::of(&l.list);
                    self.state.resource = self.pods_info.clone();
                    self.state.namespace = p.scope.clone();
                }
            }
            _ => {}
        }
        let dashboard = self.stack.iter().any(|v| matches!(v, View::Dashboard(_)));
        self.state.open = if dashboard {
            state::Level::Dashboard
        } else if views::generic(&self.stack).is_some() || views::pods(&self.stack).is_some() {
            state::Level::Resource
        } else {
            state::Level::Namespaces
        };
        if self.state != self.saved {
            if let Some(path) = state_path
                && let Err(e) = self.state.save(path)
            {
                self.message = format!("state not saved: {e}");
            }
            self.saved = self.state.clone(); // also after a failure, so it is not retried every frame
        }
        let in_pods = views::pods(&self.stack).is_some();
        let kind: String = match views::generic(&self.stack) {
            Some(g) => g.info.kind.to_lowercase(),
            None if in_pods => "pod".into(),
            None => "namespace".into(),
        };

        // Snapshot of the active level's informer cache; changes as watch events arrive.
        let level = views::listing(&self.stack);
        // every label, only when the search asks about labels
        let select = selector::is_selector(&level.list.query);
        let items: Vec<Item> = match &level.pods {
            Some(p) => {
                let marks = port_forward::marked(
                    &self.forwards,
                    port_forward::Kind::Pod,
                    p.scope.as_deref(),
                );
                p.store
                    .state()
                    .iter()
                    .map(|o| {
                        let item = pod_item(o, p.scope.is_none());
                        Item {
                            forwarded: marks.contains(&item.name),
                            selectable: if select {
                                o.labels().clone()
                            } else {
                                Default::default()
                            },
                            ..item
                        }
                    })
                    .collect()
            }
            None => store
                .state()
                .iter()
                .map(|o| Item {
                    selectable: if select {
                        o.labels().clone()
                    } else {
                        Default::default()
                    },
                    ..ns_item(o)
                })
                .collect(),
        };
        // Copy of the latest usage numbers (cloned so the lock isn't held while drawing).
        let metrics: Option<Arc<MetricsState>> = level
            .pods
            .as_ref()
            .map(|p| Arc::clone(&p.metrics.lock().unwrap()));
        // Rows of the open namespace picker, best fuzzy match first. "all namespaces" is not in here:
        // it is always row 0, whatever is typed.
        let ns_matches: Vec<String> = match &self.modal {
            Some(Modal::Namespaces { query, .. }) => {
                let mut scored: Vec<(i64, String)> = store
                    .state()
                    .iter()
                    .filter_map(|n| {
                        let name = n.name_any();
                        let score = if query.is_empty() {
                            0
                        } else {
                            self.matcher.fuzzy_match(&name, query)?
                        };
                        Some((score, name))
                    })
                    .collect();
                scored.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| a.1.cmp(&b.1)));
                scored.into_iter().map(|(_, n)| n).collect()
            }
            _ => vec![],
        };
        if matches!(self.modal, Some(Modal::Command { .. })) {
            resource_types.refresh(rt, client);
        }
        let res_matches: Vec<resources::ResourceInfo> = match &self.modal {
            Some(Modal::Command { query, .. }) => {
                let query = self.config.expand(query);
                resources::matches(&resource_types.get(), query, &self.matcher)
            }
            _ => vec![],
        };
        if let Some(g) = views::generic_mut(&mut self.stack) {
            g.forwarded = match panes::kind_of(&g.info) {
                Some(panes::Pane::Service) => port_forward::marked(
                    &self.forwards,
                    port_forward::Kind::Service,
                    g.scope.as_deref(),
                ),
                _ => Default::default(),
            };
        }
        let level = views::listing_mut(&mut self.stack);
        level.list.waiting = !listed;
        level.list.prune(&items);
        let order = visible_order(&items, &level.list, &self.matcher);
        let keys = order.iter().map(|&i| items[i].name.clone()).collect();
        level.list.show(keys);
        let selected = level.list.highlighted();

        // Details are looked up live each frame; if the object vanished, go back to the list.
        let details: Option<Details> = level.viewing.as_ref().and_then(|n| match &level.pods {
            Some(p) => find_in(&p.store, n).map(|o| pod_details(&o, &p.events)),
            None => find_in(store, n).map(|o| ns_details(&o)),
        });
        if details.is_none() {
            level.viewing = None;
        }
        let cdetails = match (&level.cview, &level.viewing, &level.pods) {
            (Some((c, init)), Some(v), Some(p)) => {
                find_in(&p.store, v).and_then(|o| container_view::build(&o, c, *init))
            }
            _ => None,
        };
        if cdetails.is_none() {
            level.cview = None;
        }
        // Usage history of the open container; None when metrics-server has nothing for it.
        let samples: Option<Vec<Usage>> = match (&level.cview, &level.viewing, &level.pods) {
            (Some((c, _)), Some(v), Some(p)) => p
                .history
                .lock()
                .unwrap()
                .get(&(v.clone(), c.clone()))
                .map(|d| d.iter().copied().collect()),
            _ => None,
        };

        let crumbs = views::crumbs(&self.stack);
        let hints = views::hints(&self.stack);

        Snapshot {
            items,
            order,
            selected,
            details,
            cdetails,
            samples,
            metrics,
            ns_matches,
            res_matches,
            hints,
            crumbs,
            kind,
            status,
            in_pods,
            animating,
        }
    }

    fn draw(&mut self, frame: &mut Frame, snap: &Snapshot) {
        let info = self.info;
        let Snapshot {
            items,
            details,
            cdetails,
            samples,
            metrics,
            ns_matches,
            res_matches,
            hints,
            crumbs,
            status,
            ..
        } = snap;
        let visible = snap.visible();
        if too_small(frame.area()) {
            render_too_small(frame, frame.area());
            return;
        }
        let [head, body, foot] = Layout::vertical([
            Constraint::Length(HEADER_HEIGHT),
            Constraint::Fill(1),
            Constraint::Length(1),
        ])
        .areas(frame.area());
        // Bare text over the whole screen, so a terminal selection copies only log text.
        if let Some(View::Logs(l)) = self.stack.last_mut()
            && l.is_full()
        {
            l.render(frame, frame.area(), status);
            // it takes the keys, so it must be seen
            if let Some(m) = &self.modal {
                render_modal(frame, m, ns_matches, res_matches);
            }
            return;
        }
        render_header(frame, head, info, crumbs);
        render_footer(frame, foot, hints, &self.forwards);
        match self.stack.last_mut() {
            Some(View::PortForwards(table)) => {
                port_forward::render(frame, body, &self.forwards, table, status)
            }
            Some(View::Yaml(v)) => v.render(frame, body, status),
            Some(View::Logs(l)) => l.render(frame, body, status),
            Some(View::Tree(t)) => t.render(frame, body, status),
            Some(View::Helm(h)) => h.render(frame, body, status),
            Some(View::Dashboard(d)) => d.render(frame, body, info, status),
            Some(View::Apply(a)) => a.render(frame, body, status),
            Some(View::History(h)) => h.render(frame, body, status),
            Some(View::Issues(i)) => i.render(frame, body, status),
            Some(View::Generic(g)) => g.render(frame, body, status),
            Some(View::Listing(l)) => {
                if let Some(cd) = &cdetails {
                    container_view::render(
                        frame,
                        body,
                        cd,
                        samples.as_deref(),
                        &mut l.env_sel,
                        status,
                    );
                } else if let Some(d) = &details {
                    render_details(frame, body, d, &mut l.container_sel, status, None);
                } else {
                    let kind = metrics
                        .as_deref()
                        .map_or(ListKind::Namespaces, ListKind::Pods);
                    render_list(
                        frame,
                        body,
                        kind,
                        &visible,
                        items.len(),
                        &mut l.list,
                        status,
                    );
                }
            }
            None => {}
        }
        if let Some(m) = &self.modal {
            render_modal(frame, m, ns_matches, res_matches);
        }
        if let Some(View::Listing(l)) = self.stack.last()
            && l.typing
            && details.is_none()
        {
            // Floating box: 50% wide, 3 rows tall, centered.
            let popup = frame
                .area()
                .centered(Constraint::Percentage(50), Constraint::Length(3));
            frame.render_widget(Clear, popup); // wipe what's underneath
            frame.render_widget(
                Paragraph::new(l.list.query.as_str()).block(Block::bordered().title(" Search ")),
                popup,
            );
            // +1 skips the border; cursor sits after the typed text.
            frame.set_cursor_position((
                popup.x + 1 + l.list.query.chars().count() as u16,
                popup.y + 1,
            ));
        }
    }

    fn key(&mut self, key: KeyEvent, snap: &Snapshot) -> Option<Flow> {
        let (client, rt, store, api, info, resource_types, tx) = (
            self.client,
            self.rt,
            self.store,
            self.api,
            self.info,
            self.resource_types,
            self.tx,
        );
        let Snapshot {
            selected,
            details,
            cdetails,
            ns_matches,
            res_matches,
            hints,
            kind,
            in_pods,
            ..
        } = snap;
        let (hints, in_pods) = (*hints, *in_pods);
        let visible = snap.visible();
        let ctrl = key.modifiers.contains(KeyModifiers::CONTROL);
        if key.code == KeyCode::Esc && self.modal.is_none() && self.cancel_switch() {
            self.message = "context switch cancelled".into();
            return None;
        }
        if ctrl && key.code == KeyCode::Char('c') {
            return self.quit(); // from anywhere, popups included
        }
        if let Some(m) = self.modal.take() {
            // take() empties `modal`; we put a popup back only if it stays open.
            self.modal = match m {
                Modal::Delete { names, kind, yes } => match key.code {
                    code if code == KeyCode::Char('y') || (code == KeyCode::Enter && yes) => {
                        for name in &names {
                            let label = format!("deleting {name}");
                            let real = name.rsplit('/').next().unwrap_or(name).to_string(); // key -> real name
                            match (views::generic(&self.stack), views::pods(&self.stack)) {
                                (Some(g), _) => {
                                    let api = g.api_for(name);
                                    spawn_op(rt, tx, self.activity, label, async move {
                                        delete_obj(&api, &real).await
                                    });
                                }
                                (None, Some(p)) => {
                                    let api = p.api_for(name);
                                    spawn_op(rt, tx, self.activity, label, async move {
                                        delete_obj(&api, &real).await
                                    });
                                }
                                (None, None) => {
                                    let (api, name) = (api.clone(), name.clone());
                                    spawn_op(rt, tx, self.activity, label, async move {
                                        delete_obj(&api, &name).await
                                    });
                                }
                            }
                        }
                        // the marks of what was just deleted are spent
                        let marked = match views::generic_mut(&mut self.stack) {
                            Some(g) => &mut g.list.marked,
                            None => &mut views::listing_mut(&mut self.stack).list.marked,
                        };
                        marked.retain(|k| !names.contains(k));
                        views::listing_mut(&mut self.stack).viewing = None;
                        None
                    }
                    KeyCode::Char('n') | KeyCode::Enter | KeyCode::Esc => None,
                    KeyCode::Left | KeyCode::Right | KeyCode::Tab | KeyCode::Char('h' | 'l') => {
                        Some(Modal::Delete {
                            names,
                            kind,
                            yes: !yes,
                        })
                    }
                    _ => Some(Modal::Delete { names, kind, yes }),
                },
                Modal::Scale {
                    key: k,
                    kind: kd,
                    mut input,
                } => {
                    match key.code {
                        KeyCode::Enter => match (input.parse::<u32>(), views::generic(&self.stack))
                        {
                            (Ok(n), Some(g)) => {
                                let (api, real) = (
                                    g.api_for(&k),
                                    k.rsplit('/').next().unwrap_or(&k).to_string(),
                                );
                                let done = format!("{real} scaled to {n}");
                                spawn_op(
                                    rt,
                                    tx,
                                    self.activity,
                                    format!("scaling {real}"),
                                    async move {
                                        patch_message(
                                        api,
                                        real,
                                        k8s_openapi::serde_json::json!({"spec": {"replicas": n}}),
                                        done,
                                    )
                                    .await
                                    },
                                );
                                None
                            }
                            _ => Some(Modal::Scale {
                                key: k,
                                kind: kd,
                                input,
                            }), // not a number yet
                        },
                        KeyCode::Esc => None,
                        KeyCode::Up => Some(Modal::Scale {
                            key: k,
                            kind: kd,
                            input: input
                                .parse::<u32>()
                                .map_or(0, |n| n.saturating_add(1))
                                .to_string(),
                        }),
                        KeyCode::Down => Some(Modal::Scale {
                            key: k,
                            kind: kd,
                            input: input
                                .parse::<u32>()
                                .map_or(0, |n| n.saturating_sub(1))
                                .to_string(),
                        }),
                        KeyCode::Char(c) if c.is_ascii_digit() && input.len() < 6 => {
                            input.push(c);
                            Some(Modal::Scale {
                                key: k,
                                kind: kd,
                                input,
                            })
                        }
                        KeyCode::Backspace => {
                            input.pop();
                            Some(Modal::Scale {
                                key: k,
                                kind: kd,
                                input,
                            })
                        }
                        _ => Some(Modal::Scale {
                            key: k,
                            kind: kd,
                            input,
                        }),
                    }
                }
                Modal::Quit { forwards, ops } => match key.code {
                    KeyCode::Char('y') => return Some(Flow::Exit(Exit::Quit)),
                    KeyCode::Char('n') | KeyCode::Esc | KeyCode::Enter => None,
                    _ => Some(Modal::Quit { forwards, ops }),
                },
                Modal::Restart {
                    key: k,
                    kind: kd,
                    yes,
                } => match key.code {
                    code if code == KeyCode::Char('y') || (code == KeyCode::Enter && yes) => {
                        if let Some(g) = views::generic(&self.stack) {
                            let (api, real) = (
                                g.api_for(&k),
                                k.rsplit('/').next().unwrap_or(&k).to_string(),
                            );
                            let stamp = k8s_openapi::jiff::Timestamp::now().to_string();
                            // what `kubectl rollout restart` does: a new annotation changes the template, so the controller rolls the pods
                            let patch = k8s_openapi::serde_json::json!({"spec": {"template": {"metadata": {"annotations": {"kubectl.kubernetes.io/restartedAt": stamp}}}}});
                            let done = format!("{real} restarting");
                            spawn_op(
                                rt,
                                tx,
                                self.activity,
                                format!("restarting {real}"),
                                async move { patch_message(api, real, patch, done).await },
                            );
                        }
                        None
                    }
                    KeyCode::Char('n') | KeyCode::Enter | KeyCode::Esc => None,
                    KeyCode::Left | KeyCode::Right | KeyCode::Tab | KeyCode::Char('h' | 'l') => {
                        Some(Modal::Restart {
                            key: k,
                            kind: kd,
                            yes: !yes,
                        })
                    }
                    _ => Some(Modal::Restart {
                        key: k,
                        kind: kd,
                        yes,
                    }),
                },
                Modal::ArgoSync { key: k, yes } => match key.code {
                    code if code == KeyCode::Char('y') || (code == KeyCode::Enter && yes) => {
                        if let Some(g) = views::generic(&self.stack) {
                            let real = k.rsplit('/').next().unwrap_or(&k).to_string();
                            match find_in(g.store(), &k).map(|o| argo_panes::sync_patch(&o)) {
                                Some(Ok(patch)) => {
                                    let api = g.api_for(&k);
                                    let done = format!("{real} sync started");
                                    spawn_op(
                                        rt,
                                        tx,
                                        self.activity,
                                        format!("syncing {real}"),
                                        async move { patch_message(api, real, patch, done).await },
                                    );
                                }
                                Some(Err(e)) => self.message = format!("{real}: {e}"),
                                None => {}
                            }
                        }
                        None
                    }
                    KeyCode::Char('n') | KeyCode::Enter | KeyCode::Esc => None,
                    KeyCode::Left | KeyCode::Right | KeyCode::Tab | KeyCode::Char('h' | 'l') => {
                        Some(Modal::ArgoSync { key: k, yes: !yes })
                    }
                    _ => Some(Modal::ArgoSync { key: k, yes }),
                },
                Modal::Debug {
                    pod,
                    containers,
                    mut sel,
                    mut image,
                } => {
                    match key.code {
                        KeyCode::Esc => return None,
                        KeyCode::Enter if !image.is_empty() => {
                            let container = containers.get(sel).cloned()?;
                            return Some(Flow::Debug {
                                pod,
                                container,
                                image,
                            });
                        }
                        KeyCode::Up => sel = sel.saturating_sub(1),
                        KeyCode::Down | KeyCode::Tab => {
                            sel = (sel + 1).min(containers.len().saturating_sub(1))
                        }
                        KeyCode::Backspace => {
                            image.pop();
                        }
                        // no image reference has spaces
                        KeyCode::Char(c) if !ctrl && !c.is_whitespace() => image.push(c),
                        _ => {}
                    }
                    Some(Modal::Debug {
                        pod,
                        containers,
                        sel,
                        image,
                    })
                }
                Modal::Plugins {
                    object,
                    plugins,
                    mut sel,
                } => {
                    match key.code {
                        KeyCode::Esc | KeyCode::Char('q') => return None,
                        KeyCode::Enter => {
                            match plugins.get(sel)?.argv(&object) {
                                Ok(argv) => return Some(Flow::Plugin(argv)),
                                Err(e) => self.message = format!("not run: {e}"),
                            }
                            return None;
                        }
                        KeyCode::Char('k') | KeyCode::Up => sel = sel.saturating_sub(1),
                        KeyCode::Char('j') | KeyCode::Down => {
                            sel = (sel + 1).min(plugins.len().saturating_sub(1))
                        }
                        _ => {}
                    }
                    Some(Modal::Plugins {
                        object,
                        plugins,
                        sel,
                    })
                }
                Modal::HelmRollback {
                    namespace,
                    name,
                    revision,
                    yes,
                } => match key.code {
                    code if code == KeyCode::Char('y') || (code == KeyCode::Enter && yes) => {
                        if let Some(View::Helm(view)) = self.stack.last_mut() {
                            view.close_history();
                        }
                        let context = &self.info.context;
                        let context = (context != NO_CONTEXT).then(|| context.clone());
                        let label = format!("rolling back {name}");
                        let work = helm::rollback(context, namespace, name, revision);
                        spawn_op(rt, tx, self.activity, label, work);
                        None
                    }
                    KeyCode::Char('n') | KeyCode::Enter | KeyCode::Esc => None,
                    KeyCode::Left | KeyCode::Right | KeyCode::Tab | KeyCode::Char('h' | 'l') => {
                        Some(Modal::HelmRollback {
                            namespace,
                            name,
                            revision,
                            yes: !yes,
                        })
                    }
                    _ => Some(Modal::HelmRollback {
                        namespace,
                        name,
                        revision,
                        yes,
                    }),
                },
                Modal::ApplyFile(mut path) => match key.code {
                    KeyCode::Enter if !path.is_empty() => {
                        self.open_apply(&path);
                        None
                    }
                    KeyCode::Esc => None,
                    KeyCode::Char(c) if !ctrl => {
                        path.push(c);
                        Some(Modal::ApplyFile(path))
                    }
                    KeyCode::Backspace => {
                        path.pop();
                        Some(Modal::ApplyFile(path))
                    }
                    _ => Some(Modal::ApplyFile(path)),
                },
                Modal::Apply {
                    objects,
                    force,
                    yes,
                } => match key.code {
                    code if code == KeyCode::Char('y') || (code == KeyCode::Enter && yes) => {
                        if let Some(View::Apply(view)) = self.stack.last_mut() {
                            let work = view.start();
                            let label = format!("applying {}", view.file);
                            spawn_op(rt, tx, self.activity, label, work);
                        }
                        None
                    }
                    KeyCode::Char('n') | KeyCode::Enter | KeyCode::Esc => None,
                    KeyCode::Left | KeyCode::Right | KeyCode::Tab | KeyCode::Char('h' | 'l') => {
                        Some(Modal::Apply {
                            objects,
                            force,
                            yes: !yes,
                        })
                    }
                    _ => Some(Modal::Apply {
                        objects,
                        force,
                        yes,
                    }),
                },
                Modal::Notice(text) => match key.code {
                    KeyCode::Enter | KeyCode::Esc | KeyCode::Char('q') => None,
                    _ => Some(Modal::Notice(text)),
                },
                Modal::Trigger { key: k, yes } => match key.code {
                    code if code == KeyCode::Char('y') || (code == KeyCode::Enter && yes) => {
                        let seconds = jiff::Timestamp::now().as_second().unsigned_abs();
                        if let Some(g) = views::generic(&self.stack)
                            && let Some(cj) = find_in(g.store(), &k)
                        {
                            match batch_panes::manual_job(&cj, seconds) {
                                Ok(job) => {
                                    let ns = cj.namespace().unwrap_or_default();
                                    let api = jobs_api(client, &ns);
                                    let name = job["metadata"]["name"].as_str().unwrap_or_default();
                                    let label = format!("creating job {name}");
                                    spawn_op(rt, tx, self.activity, label, create_job(api, job));
                                }
                                Err(e) => self.message = format!("{k}: {e}"),
                            }
                        }
                        None
                    }
                    KeyCode::Char('n') | KeyCode::Enter | KeyCode::Esc => None,
                    KeyCode::Left | KeyCode::Right | KeyCode::Tab | KeyCode::Char('h' | 'l') => {
                        Some(Modal::Trigger { key: k, yes: !yes })
                    }
                    _ => Some(Modal::Trigger { key: k, yes }),
                },
                Modal::Rollback { of, to, yes } => match key.code {
                    code if code == KeyCode::Char('y') || (code == KeyCode::Enter && yes) => {
                        let label = format!("rolling back {}", of.name);
                        let work = history::rollback(client.clone(), of, to);
                        spawn_op(rt, tx, self.activity, label, work);
                        None
                    }
                    KeyCode::Char('n') | KeyCode::Enter | KeyCode::Esc => None,
                    KeyCode::Left | KeyCode::Right | KeyCode::Tab | KeyCode::Char('h' | 'l') => {
                        Some(Modal::Rollback { of, to, yes: !yes })
                    }
                    _ => Some(Modal::Rollback { of, to, yes }),
                },
                Modal::Contexts {
                    mut query,
                    sel,
                    names,
                    current,
                } => {
                    let found = context_matches(&names, &query);
                    let sel = sel.min(found.len().saturating_sub(1));
                    match key.code {
                        KeyCode::Enter => match found.get(sel) {
                            Some(c) if *c != current => {
                                self.switch_to(c.clone());
                                None
                            }
                            _ => None,
                        },
                        KeyCode::Esc => None,
                        KeyCode::Down | KeyCode::Tab => Some(Modal::Contexts {
                            query,
                            sel: (sel + 1).min(found.len().saturating_sub(1)),
                            names,
                            current,
                        }),
                        KeyCode::Up | KeyCode::BackTab => Some(Modal::Contexts {
                            query,
                            sel: sel.saturating_sub(1),
                            names,
                            current,
                        }),
                        KeyCode::Char('j' | 'n') if ctrl => Some(Modal::Contexts {
                            query,
                            sel: (sel + 1).min(found.len().saturating_sub(1)),
                            names,
                            current,
                        }),
                        KeyCode::Char('k' | 'p') if ctrl => Some(Modal::Contexts {
                            query,
                            sel: sel.saturating_sub(1),
                            names,
                            current,
                        }),
                        KeyCode::Char(c) if !ctrl => {
                            query.push(c);
                            Some(Modal::Contexts {
                                query,
                                sel: 0,
                                names,
                                current,
                            })
                        }
                        KeyCode::Backspace => {
                            query.pop();
                            Some(Modal::Contexts {
                                query,
                                sel: 0,
                                names,
                                current,
                            })
                        }
                        _ => Some(Modal::Contexts {
                            query,
                            sel,
                            names,
                            current,
                        }),
                    }
                }
                Modal::Help(_) => None, // any key closes it
                Modal::PortForward(mut dialog) => match dialog.handle_key(key.code) {
                    port_forward::Choice::Stay => Some(Modal::PortForward(dialog)),
                    port_forward::Choice::Cancel => None,
                    port_forward::Choice::Start { local, remote } => {
                        match port_forward::Forward::start(
                            rt,
                            client,
                            dialog.target.clone(),
                            local,
                            remote,
                        ) {
                            Ok(f) => {
                                self.message =
                                    format!("forwarding {} (:pf to manage)", f.describe());
                                self.forwards.push(f);
                                None
                            }
                            Err(e) => {
                                dialog.error = format!("cannot listen on {local}: {e}");
                                if e.kind() == std::io::ErrorKind::AddrInUse
                                    && let Some(free) = port_forward::free_port_after(local)
                                {
                                    dialog.error.push_str(&format!(" - {free} is free"));
                                }
                                Some(Modal::PortForward(dialog))
                            }
                        }
                    }
                },
                Modal::Images { title, rows, sel } => match key.code {
                    KeyCode::Esc | KeyCode::Char('q' | 'i') => None,
                    KeyCode::Char('j') | KeyCode::Down => Some(Modal::Images {
                        sel: (sel + 1).min(rows.len().saturating_sub(1)),
                        title,
                        rows,
                    }),
                    KeyCode::Char('k') | KeyCode::Up => Some(Modal::Images {
                        sel: sel.saturating_sub(1),
                        title,
                        rows,
                    }),
                    _ => Some(Modal::Images { title, rows, sel }),
                },
                Modal::Namespaces {
                    mut query,
                    sel,
                    current,
                } => {
                    let sel = sel.min(ns_matches.len());
                    match key.code {
                        KeyCode::Enter => {
                            // row 0 = all namespaces, then the matches
                            let target = match sel.checked_sub(1) {
                                None => Some(None),
                                Some(i) => ns_matches.get(i).map(|n| Some(n.clone())),
                            };
                            if let Some(scope) = target.filter(|t| *t != current) {
                                // the same list in the new namespace; what is below it stays
                                let info = views::generic(&self.stack).map(|g| g.info.clone());
                                let filter =
                                    views::pods(&self.stack).and_then(|p| p.filter.clone());
                                let filter = filter.filter(PodFilter::any_namespace);
                                let below = self.stack.len() - 1;
                                views::truncate(&mut self.stack, self.activity, below);
                                let view = match info {
                                    Some(info) => {
                                        let sort = self.state.sort.resource;
                                        View::Generic(Box::new(open_generic(
                                            client,
                                            rt,
                                            tx,
                                            self.activity,
                                            info,
                                            scope,
                                            sort,
                                        )))
                                    }
                                    None => {
                                        let pods =
                                            open_pods(client, rt, tx, self.activity, scope, filter);
                                        Listing::view(Some(pods), self.state.sort.resource)
                                    }
                                };
                                self.stack.push(view);
                            }
                            None
                        }
                        KeyCode::Esc => None,
                        KeyCode::Down | KeyCode::Tab => Some(Modal::Namespaces {
                            query,
                            sel: (sel + 1).min(ns_matches.len()),
                            current,
                        }),
                        KeyCode::Up | KeyCode::BackTab => Some(Modal::Namespaces {
                            query,
                            sel: sel.saturating_sub(1),
                            current,
                        }),
                        KeyCode::Char('j' | 'n') if ctrl => Some(Modal::Namespaces {
                            query,
                            sel: (sel + 1).min(ns_matches.len()),
                            current,
                        }),
                        KeyCode::Char('k' | 'p') if ctrl => Some(Modal::Namespaces {
                            query,
                            sel: sel.saturating_sub(1),
                            current,
                        }),
                        KeyCode::Char(c) if !ctrl => {
                            query.push(c);
                            Some(Modal::Namespaces {
                                query,
                                sel: 1,
                                current,
                            }) // best match preselected
                        }
                        KeyCode::Backspace => {
                            query.pop();
                            Some(Modal::Namespaces {
                                sel: usize::from(!query.is_empty()),
                                query,
                                current,
                            })
                        }
                        _ => Some(Modal::Namespaces {
                            query,
                            sel,
                            current,
                        }),
                    }
                }
                Modal::Drain {
                    node,
                    mut opts,
                    focus,
                    yes,
                } => {
                    let (mut run, mut close) = (false, false);
                    let toggle = |opts: &mut drain::DrainOpts, i: usize| match i {
                        0 => opts.ignore_daemonsets = !opts.ignore_daemonsets,
                        1 => opts.force = !opts.force,
                        2 => opts.disable_eviction = !opts.disable_eviction,
                        3 => opts.delete_emptydir = !opts.delete_emptydir,
                        _ => {}
                    };
                    let (mut focus, mut yes) = (focus, yes);
                    match key.code {
                        KeyCode::Char('y') => run = true,
                        KeyCode::Esc | KeyCode::Char('n') => close = true,
                        KeyCode::Down | KeyCode::Tab | KeyCode::Char('j') => {
                            focus = (focus + 1).min(4)
                        }
                        KeyCode::Up | KeyCode::BackTab | KeyCode::Char('k') => {
                            focus = focus.saturating_sub(1)
                        }
                        KeyCode::Char(' ') => toggle(&mut opts, focus),
                        KeyCode::Left | KeyCode::Right | KeyCode::Char('h' | 'l') if focus == 4 => {
                            yes = !yes
                        }
                        KeyCode::Enter if focus < 4 => toggle(&mut opts, focus),
                        KeyCode::Enter if yes => run = true,
                        KeyCode::Enter => close = true, // "No" focused
                        _ => {}
                    }
                    if run {
                        let (client, label) = (client.clone(), format!("draining {node}"));
                        spawn_op(
                            rt,
                            tx,
                            self.activity,
                            label,
                            drain::drain(client, node, opts),
                        );
                        None
                    } else if close {
                        None
                    } else {
                        Some(Modal::Drain {
                            node,
                            opts,
                            focus,
                            yes,
                        })
                    }
                }
                Modal::Command { mut query, sel } => {
                    let sel = sel.min(res_matches.len().saturating_sub(1));
                    match key.code {
                        KeyCode::Enter => {
                            match res_matches.get(sel) {
                                None => {
                                    self.message = format!("no resource type matches \"{query}\"")
                                }
                                // an overlay: what is underneath stays as it was
                                Some(r) if r.target() == resources::Target::PortForwards => {
                                    if !matches!(self.stack.last(), Some(View::PortForwards(_))) {
                                        self.stack.push(View::PortForwards(TableState::default()));
                                    }
                                }
                                Some(r) if r.target() == resources::Target::Apply => {
                                    if readonly() {
                                        self.message = "read-only mode: apply is disabled".into();
                                    } else {
                                        self.modal = Some(Modal::ApplyFile(String::new()));
                                        return None; // or the `:` popup's closing would drop it
                                    }
                                }
                                Some(r) => self.go_to(r.clone(), selected.clone()),
                            }
                            None
                        }
                        KeyCode::Esc => None,
                        KeyCode::Down | KeyCode::Tab => Some(Modal::Command {
                            query,
                            sel: (sel + 1).min(res_matches.len().saturating_sub(1)),
                        }),
                        KeyCode::Up | KeyCode::BackTab => Some(Modal::Command {
                            query,
                            sel: sel.saturating_sub(1),
                        }),
                        KeyCode::Char(c) if !ctrl => {
                            query.push(c);
                            Some(Modal::Command { query, sel: 0 })
                        }
                        KeyCode::Backspace => {
                            query.pop();
                            Some(Modal::Command { query, sel: 0 })
                        }
                        _ => Some(Modal::Command { query, sel }),
                    }
                }
                Modal::Containers {
                    pod,
                    names,
                    sel,
                    shell,
                } => match key.code {
                    KeyCode::Enter => {
                        if shell {
                            if let Some(c) = names.get(sel) {
                                return Some(Flow::Shell {
                                    pod,
                                    container: c.clone(),
                                });
                            }
                        } else {
                            let only = sel.checked_sub(1).map(|i| names[i].clone());
                            let logs = open_logs(views::pods(&self.stack), rt, pod, only);
                            self.stack.extend(logs.map(|l| View::Logs(Box::new(l))));
                        }
                        None
                    }
                    KeyCode::Esc | KeyCode::Char('q') => None,
                    KeyCode::Char('j') | KeyCode::Down => Some(Modal::Containers {
                        sel: (sel + 1).min(names.len() - usize::from(shell)),
                        pod,
                        names,
                        shell,
                    }),
                    KeyCode::Char('k') | KeyCode::Up => Some(Modal::Containers {
                        sel: sel.saturating_sub(1),
                        pod,
                        names,
                        shell,
                    }),
                    _ => Some(Modal::Containers {
                        pod,
                        names,
                        sel,
                        shell,
                    }),
                },
                Modal::New(mut input) => match key.code {
                    KeyCode::Enter if !input.is_empty() => {
                        let api = api.clone();
                        let label = format!("creating {input}");
                        spawn_op(rt, tx, self.activity, label, async move {
                            create_ns(&api, &input).await
                        });
                        None
                    }
                    KeyCode::Esc => None,
                    KeyCode::Char(c) if !ctrl => {
                        input.push(c);
                        Some(Modal::New(input))
                    }
                    KeyCode::Backspace => {
                        input.pop();
                        Some(Modal::New(input))
                    }
                    _ => Some(Modal::New(input)),
                },
            };
            return None;
        }
        let typing_anywhere = self.typing_anywhere();
        if ctrl && key.code == KeyCode::Char('x') && !typing_anywhere {
            self.modal = Some(Modal::Contexts {
                query: String::new(),
                sel: 0,
                names: context_names(),
                current: info.context.clone(),
            });
            return None;
        }
        if key.code == KeyCode::Char('?') && !typing_anywhere {
            self.modal = Some(Modal::Help(hints));
            return None;
        }
        let below = self.stack.len() - 1; // what is left after closing the top view
        match self.stack.last_mut() {
            Some(View::PortForwards(table)) => {
                match key.code {
                    KeyCode::Char('d') if ctrl => {
                        if let Some(i) = table.selected().filter(|i| *i < self.forwards.len()) {
                            let gone = self.forwards.remove(i); // dropping it stops it
                            self.message = format!("stopped {}", gone.describe());
                        }
                    }
                    KeyCode::Char('y') => {
                        if let Some(f) = table.selected().and_then(|i| self.forwards.get(i)) {
                            let url = format!("127.0.0.1:{}", f.local);
                            self.message = match copy(&mut self.clipboard, &url) {
                                Ok(()) => format!("copied {url}"),
                                Err(e) => format!("copy failed: {e:#}"),
                            };
                        }
                    }
                    KeyCode::Char('j') | KeyCode::Down => table.select_next(),
                    KeyCode::Char('k') | KeyCode::Up => table.select_previous(),
                    KeyCode::Char(':') => self.command(),
                    KeyCode::Esc | KeyCode::Char('q') => {
                        views::truncate(&mut self.stack, self.activity, below)
                    }
                    _ => {}
                }
                return None;
            }
            Some(View::Yaml(v)) => {
                match v.handle_key(key) {
                    Some(Outcome::Close) => views::truncate(&mut self.stack, self.activity, below),
                    Some(Outcome::Copy(text)) => {
                        self.message = match copy(&mut self.clipboard, &text) {
                            Ok(()) => format!("copied {} lines", text.lines().count()),
                            Err(e) => format!("copy failed: {e:#}"),
                        };
                    }
                    Some(Outcome::Save {
                        name,
                        text,
                        decoded,
                    }) => self.save(&name, "yaml", &text, decoded),
                    None => {}
                }
                return None;
            }
            Some(View::Logs(l)) => {
                if ctrl && key.code == KeyCode::Char('s') && !l.typing() {
                    let (name, text) = (l.title().to_string(), l.text());
                    self.save(&name, "log", &text, false);
                    return None;
                }
                if l.handle_key(key) {
                    views::truncate(&mut self.stack, self.activity, below);
                }
                return None;
            }
            Some(View::Tree(t)) => {
                match t.handle_key(key) {
                    Some(tree_view::Act::Close) => {
                        views::truncate(&mut self.stack, self.activity, below)
                    }
                    Some(tree_view::Act::Command) => self.command(),
                    None => {}
                }
                return None;
            }
            Some(View::Helm(h)) => {
                match h.handle_key(key) {
                    Some(helm::Act::Close) => {
                        views::truncate(&mut self.stack, self.activity, 1);
                        let dashboard = dashboard::Dashboard::open(rt, client);
                        self.stack.push(View::Dashboard(dashboard));
                    }
                    Some(helm::Act::Command) => self.command(),
                    Some(helm::Act::Rollback {
                        namespace,
                        name,
                        revision,
                    }) => {
                        if readonly() {
                            self.message = "read-only mode: rollback is disabled".into();
                        } else {
                            self.modal = Some(Modal::HelmRollback {
                                namespace,
                                name,
                                revision,
                                yes: false,
                            });
                        }
                    }
                    Some(helm::Act::Tree(src)) => {
                        let tree = tree_view::TreeView::open(rt, client, src);
                        self.stack.push(View::Tree(tree));
                    }
                    Some(helm::Act::Values(name, json)) => {
                        let empty = json.as_object().is_none_or(|m| m.is_empty());
                        match serde_yaml_ng::to_value(&json) {
                            Ok(v) if !empty => self.stack.push(View::Yaml(YamlView::new(name, v))),
                            _ => {
                                self.message =
                                    "no user-supplied values (chart defaults only)".into()
                            }
                        }
                    }
                    None => {}
                }
                return None;
            }
            Some(View::Issues(i)) => {
                match i.handle_key(key) {
                    Some(issues::Act::Close) => {
                        views::truncate(&mut self.stack, self.activity, below)
                    }
                    Some(issues::Act::Command) => self.command(),
                    Some(issues::Act::Open(problem)) => self.open_problem(problem),
                    None => {}
                }
                return None;
            }
            Some(View::History(h)) => {
                match h.handle_key(key) {
                    Some(history::Act::Close) => {
                        views::truncate(&mut self.stack, self.activity, below)
                    }
                    Some(history::Act::Rollback(of, to)) => {
                        self.modal = Some(Modal::Rollback { of, to, yes: false })
                    }
                    None => {}
                }
                return None;
            }
            Some(View::Apply(a)) => {
                match a.handle_key(key) {
                    Some(apply::Act::Close) => {
                        views::truncate(&mut self.stack, self.activity, below)
                    }
                    Some(apply::Act::Confirm { changes, force }) => {
                        self.modal = Some(Modal::Apply {
                            objects: changes,
                            force,
                            yes: false,
                        })
                    }
                    None => {}
                }
                return None;
            }
            Some(View::Dashboard(d)) => {
                match key.code {
                    KeyCode::Char('q') | KeyCode::Esc => return self.quit(),
                    KeyCode::Char('j') | KeyCode::Down => d.step(1),
                    KeyCode::Char('k') | KeyCode::Up => d.step(-1),
                    KeyCode::Char(':') => self.command(),
                    KeyCode::Char('i') => {
                        self.modal = Some(Modal::Images {
                            title: "Cluster images".into(),
                            rows: d.images(),
                            sel: 0,
                        })
                    }
                    _ => {}
                }
                return None;
            }
            _ => {}
        }
        if let Some(View::Generic(view)) = self.stack.last_mut() {
            let action = view.handle_key(key);
            match action {
                None => {}
                // one level up: the list this one was a drill-down from, else the namespaces
                Some(generic_view::Action::Close) => {
                    views::truncate(&mut self.stack, self.activity, below)
                }
                Some(generic_view::Action::Open { targets, path }) => {
                    let types = resource_types.get();
                    let found = targets.iter().find_map(|t| {
                        let info = resources::find(&types, t.group, t.plural)?;
                        Some((info, t.keep.clone()))
                    });
                    if let Some((info, _)) = &found {
                        let served = |t: &net_panes::Target| {
                            resources::find(&types, t.group, t.plural).is_some()
                        };
                        let more = net_panes::other_routes(&targets, &info.name, served);
                        if !more.is_empty() {
                            self.message = format!("may also have routes in {}", more.join(", "));
                        }
                    }
                    match found {
                        Some((info, keep)) => {
                            let mut view = open_generic(client, rt, tx, self.activity, info, None, self.state.sort.resource);
                            view.filter = Some(generic_view::Filter { crumbs: path, keep });
                            self.stack.push(View::Generic(Box::new(view)));
                        }
                        None => self.message = "this cluster does not serve that resource type (or discovery is still loading)".into(),
                    }
                }
                Some(generic_view::Action::PortForward(key)) => {
                    if let Some(o) =
                        views::generic(&self.stack).and_then(|g| find_in(g.store(), &key))
                    {
                        let target = port_forward::Target {
                            kind: port_forward::Kind::Service,
                            ns: o.namespace().unwrap_or_default(),
                            name: o.name_any(),
                        };
                        let port = o.data["spec"]["ports"]
                            .as_array()
                            .into_iter()
                            .flatten()
                            .find(|p| p["protocol"].as_str() != Some("UDP"))
                            .and_then(|p| u16::try_from(p["port"].as_u64()?).ok());
                        self.modal =
                            Some(Modal::PortForward(port_forward::Dialog::new(target, port)));
                    }
                }
                Some(generic_view::Action::Logs {
                    scope,
                    labels,
                    title,
                }) => {
                    let logs =
                        log_view::LogView::group(client.clone(), rt.clone(), scope, labels, title);
                    self.stack.push(View::Logs(Box::new(logs)));
                }
                Some(generic_view::Action::Tree(src)) => {
                    let tree = tree_view::TreeView::open(rt, client, src);
                    self.stack.push(View::Tree(tree));
                }
                Some(generic_view::Action::Images { title, rows }) => {
                    self.modal = Some(Modal::Images {
                        title,
                        rows,
                        sel: 0,
                    })
                }
                Some(generic_view::Action::Cordon(nodes)) => {
                    for node in nodes {
                        let (client, label) = (client.clone(), format!("cordoning {node}"));
                        spawn_op(rt, tx, self.activity, label, async move {
                            drain::cordon_message(&client, &node, true).await
                        });
                    }
                }
                Some(generic_view::Action::Uncordon(nodes)) => {
                    for node in nodes {
                        let (client, label) = (client.clone(), format!("uncordoning {node}"));
                        spawn_op(rt, tx, self.activity, label, async move {
                            drain::cordon_message(&client, &node, false).await
                        });
                    }
                }
                Some(generic_view::Action::Drain(node)) => {
                    self.modal = Some(Modal::Drain {
                        node,
                        opts: drain::DrainOpts::default(),
                        focus: 4,
                        yes: false,
                    });
                }

                Some(generic_view::Action::Pods { scope, filter }) => {
                    let pods = open_pods(client, rt, tx, self.activity, scope, Some(filter));
                    let list = Listing::view(Some(pods), self.state.sort.resource);
                    self.stack.push(list);
                }
                Some(generic_view::Action::PickNamespace) => {
                    let current = views::generic(&self.stack).and_then(|g| g.scope.clone());
                    self.modal = Some(Modal::Namespaces {
                        query: String::new(),
                        sel: 0,
                        current,
                    });
                }
                Some(generic_view::Action::Command) => self.command(),
                Some(generic_view::Action::Copy(text)) => {
                    self.message = match copy(&mut self.clipboard, &text) {
                        Ok(()) => format!("copied {} lines", text.lines().count()),
                        Err(e) => format!("copy failed: {e:#}"),
                    };
                }
                Some(generic_view::Action::Scale(key)) => {
                    let current = views::generic(&self.stack)
                        .and_then(|g| find_in(g.store(), &key))
                        .and_then(|o| o.data["spec"]["replicas"].as_u64())
                        .unwrap_or(1);
                    self.modal = Some(Modal::Scale {
                        key,
                        kind: kind.clone(),
                        input: current.to_string(),
                    });
                }
                Some(generic_view::Action::Restart(key)) => {
                    self.modal = Some(Modal::Restart {
                        key,
                        kind: kind.clone(),
                        yes: false,
                    })
                }
                Some(generic_view::Action::Trigger(key)) => {
                    self.modal = Some(Modal::Trigger { key, yes: false });
                }
                Some(generic_view::Action::Save {
                    name,
                    text,
                    decoded,
                }) => self.save(&name, "yaml", &text, decoded),
                Some(generic_view::Action::Plugins {
                    kind,
                    namespace,
                    name,
                }) => self.ask_plugins(&kind, namespace, name),
                Some(generic_view::Action::History(of)) => {
                    let history = history::History::open(rt, client, of);
                    self.stack.push(View::History(Box::new(history)));
                }
                Some(generic_view::Action::Suspend(key)) => {
                    if let Some(g) = views::generic(&self.stack)
                        && let Some(cj) = find_in(g.store(), &key)
                    {
                        let suspend = cj.data["spec"]["suspend"] != true;
                        let (api, real) = (g.api_for(&key), cj.name_any());
                        let patch = k8s_openapi::serde_json::json!({"spec": {"suspend": suspend}});
                        let (verb, done) = if suspend {
                            ("suspending", "suspended")
                        } else {
                            ("resuming", "resumed")
                        };
                        let done = format!("{real} {done}");
                        spawn_op(
                            rt,
                            tx,
                            self.activity,
                            format!("{verb} {real}"),
                            async move { patch_message(api, real, patch, done).await },
                        );
                    }
                }
                Some(generic_view::Action::Argo(key, op)) => {
                    use generic_view::ArgoOp;
                    let real = key.rsplit('/').next().unwrap_or(&key).to_string();
                    if let (ArgoOp::Sync, Some(_)) = (op, views::generic(&self.stack)) {
                        self.modal = Some(Modal::ArgoSync { key, yes: false });
                    } else if let Some(g) = views::generic(&self.stack) {
                        let app = find_in(g.store(), &key);
                        let job = match (op, app) {
                            (ArgoOp::Refresh | ArgoOp::HardRefresh, _) => Ok((
                                argo_panes::refresh_patch(matches!(op, ArgoOp::HardRefresh)),
                                "refresh requested",
                            )),
                            (_, Some(o)) => argo_panes::pause_patch(&o),
                            (_, None) => Err("not found"),
                        };
                        match job {
                            Ok((patch, msg)) => {
                                let api = g.api_for(&key);
                                let done = format!("{real}: {msg}");
                                spawn_op(
                                    rt,
                                    tx,
                                    self.activity,
                                    format!("argo {real}"),
                                    async move { patch_message(api, real, patch, done).await },
                                );
                            }
                            Err(e) => self.message = format!("{real}: {e}"),
                        }
                    }
                }
                Some(generic_view::Action::Flux(key, op)) => {
                    let real = key.rsplit('/').next().unwrap_or(&key).to_string();
                    if let Some(g) = views::generic(&self.stack)
                        && let Some(object) = find_in(g.store(), &key)
                    {
                        let api = g.api_for(&key);
                        let label = format!("flux {real}");
                        let work = flux::run(api, real, op, (*object).clone());
                        spawn_op(rt, tx, self.activity, label, work);
                    }
                }
                Some(generic_view::Action::Delete(names)) => {
                    self.modal = Some(Modal::Delete {
                        names,
                        kind: kind.clone(),
                        yes: false,
                    })
                }
                Some(generic_view::Action::Edit(name)) => {
                    return Some(Flow::Edit(EditTarget::Generic, name));
                }
            }
            return None;
        }
        let mut logs_target: Option<(String, Option<String>)> = None; // (pod, only this container)
        let mut edit_target: Option<String> = None;
        let mut yaml_target: Option<String> = None;
        let mut enter_pods: Option<String> = None;
        let mut go_back = false;
        let mut forward_target: Option<String> = None;
        let mut node_target: Option<String> = None; // the pod whose node to show
        let mut shell_target: Option<(String, Option<String>)> = None; // (pod, this container)
        let mut quit = false;
        let mut debug_target: Option<(String, Option<String>)> = None; // (pod, this container)
        let mut plugin_target: Option<String> = None; // the highlighted row's key
        let mut open_dashboard = false;
        let mut open_yaml: Option<YamlView> = None;
        let Some(View::Listing(level)) = self.stack.last_mut() else {
            return None;
        };
        // Ctrl+e must not be taken for e
        if ctrl && !level.typing && matches!(key.code, KeyCode::Char(c) if !"dansf".contains(c)) {
            return None;
        }
        let list = &mut level.list;
        if level.cview.is_some() {
            match key.code {
                KeyCode::Esc | KeyCode::Char('q') => level.cview = None,
                KeyCode::Char('j') | KeyCode::Down => level.env_sel.select_next(),
                KeyCode::Char('k') | KeyCode::Up => level.env_sel.select_previous(),
                KeyCode::Char('l') => {
                    logs_target = level
                        .viewing
                        .clone()
                        .zip(level.cview.clone())
                        .map(|(pod, (c, _))| (pod, Some(c)));
                }
                KeyCode::Char('s') if ctrl => {
                    shell_target = level
                        .viewing
                        .clone()
                        .zip(level.cview.clone())
                        .map(|(pod, (c, _))| (pod, Some(c)));
                }
                KeyCode::Char('D') => {
                    debug_target = level
                        .viewing
                        .clone()
                        .zip(level.cview.clone())
                        .map(|(pod, (c, _))| (pod, Some(c)));
                }
                KeyCode::Char('g') => level.env_sel.select_first(),
                KeyCode::Char('G') => level.env_sel.select_last(),
                KeyCode::Char('y') => {
                    if let (Some(cd), Some(pod), Some((c, _))) =
                        (&cdetails, &level.viewing, &level.cview)
                    {
                        open_yaml = Some(YamlView::new(format!("{pod}/{c}"), cd.yaml.clone()));
                    }
                }
                _ => {}
            }
        } else if level.viewing.is_some() {
            match key.code {
                KeyCode::Char('j') | KeyCode::Down if in_pods => level.container_sel.select_next(),
                KeyCode::Char('k') | KeyCode::Up if in_pods => {
                    level.container_sel.select_previous()
                }
                KeyCode::Enter if in_pods => {
                    let rows = details
                        .as_ref()
                        .and_then(|d| d.pod.as_ref())
                        .map(|x| &x.containers);
                    let i = level.container_sel.selected().unwrap_or(0);
                    // select_next can run past the end; the table clamps it only when drawing.
                    if let Some(r) = rows.and_then(|r| r.get(i.min(r.len().saturating_sub(1)))) {
                        level.cview = Some((r.raw_name.clone(), r.init));
                        level.env_sel = TableState::default();
                    }
                }
                KeyCode::Char('s') if ctrl && in_pods => {
                    let rows = details
                        .as_ref()
                        .and_then(|d| d.pod.as_ref())
                        .map(|x| &x.containers);
                    let i = level.container_sel.selected().unwrap_or(0);
                    let container = rows
                        .and_then(|r| r.get(i.min(r.len().saturating_sub(1))))
                        .map(|r| r.raw_name.clone());
                    shell_target = level
                        .viewing
                        .clone()
                        .zip(container)
                        .map(|(p, c)| (p, Some(c)));
                }
                KeyCode::Char('d') if ctrl => {
                    self.modal = level.viewing.clone().map(|name| Modal::Delete {
                        names: vec![name],
                        kind: kind.clone(),
                        yes: false,
                    });
                }
                KeyCode::Char('n') if ctrl && !in_pods => {
                    self.modal = Some(Modal::New(String::new()))
                }
                KeyCode::Esc | KeyCode::Char('q' | 'd') => level.viewing = None,
                KeyCode::Char('e') => edit_target = level.viewing.clone(),
                KeyCode::Char('l') if in_pods => {
                    logs_target = level.viewing.clone().map(|p| (p, None))
                }
                KeyCode::Char('f') if ctrl && in_pods => forward_target = level.viewing.clone(),
                KeyCode::Char('f') if in_pods && !ctrl => node_target = level.viewing.clone(),
                KeyCode::Char('D') if in_pods => {
                    debug_target = level.viewing.clone().map(|p| (p, None));
                }
                KeyCode::Char('!') => plugin_target = level.viewing.clone(),
                KeyCode::Char('y') => yaml_target = level.viewing.clone(),
                _ => {}
            }
        } else if level.typing {
            match key.code {
                KeyCode::Char(c) if !ctrl => {
                    list.query.push(c);
                    list.table.select_first();
                }
                KeyCode::Backspace => {
                    list.query.pop();
                    list.table.select_first();
                }
                KeyCode::Enter => level.typing = false, // keep filter, go back to navigating
                KeyCode::Esc => {
                    list.query.clear();
                    level.typing = false;
                }
                _ => {}
            }
        } else {
            match key.code {
                KeyCode::Char('d') if ctrl => {
                    let names = list.targets(selected.clone());
                    self.modal = (!names.is_empty()).then(|| Modal::Delete {
                        names,
                        kind: kind.clone(),
                        yes: false,
                    });
                }
                KeyCode::Char(' ') => {
                    if let Some(k) = &selected {
                        list.toggle(k);
                        list.table.select_next();
                    }
                }
                KeyCode::Char('a') if ctrl => {
                    list.marked.extend(visible.iter().map(|i| i.name.clone()));
                }
                KeyCode::Esc if !list.marked.is_empty() => list.marked.clear(),
                KeyCode::Char('n') if ctrl && !in_pods => {
                    self.modal = Some(Modal::New(String::new()))
                }
                KeyCode::Char('n') if ctrl => {
                    let current = level.pods.as_ref().and_then(|p| p.scope.clone());
                    self.modal = Some(Modal::Namespaces {
                        query: String::new(),
                        sel: 0,
                        current,
                    });
                }
                KeyCode::Char('f') if ctrl && in_pods => forward_target = selected.clone(),
                KeyCode::Char('f') if in_pods && !ctrl => node_target = selected.clone(),
                KeyCode::Char('D') if in_pods => {
                    debug_target = selected.clone().map(|p| (p, None));
                }
                KeyCode::Char('!') => plugin_target = selected.clone(),
                KeyCode::Char('s') if ctrl && in_pods => {
                    shell_target = selected.clone().map(|p| (p, None));
                }
                KeyCode::Char('/') => level.typing = true,
                KeyCode::Char(':') => {
                    self.modal = Some(Modal::Command {
                        query: String::new(),
                        sel: 0,
                    })
                }
                KeyCode::Char('>') => list.sort_col = list.sort_col.step(1),
                KeyCode::Char('<') => list.sort_col = list.sort_col.step(-1),
                KeyCode::Char('A') => list.ascending = !list.ascending,
                KeyCode::Char('d') => {
                    level.viewing = selected.clone();
                    level.container_sel.select_first();
                }
                KeyCode::Char('y') => yaml_target = selected.clone(),
                KeyCode::Char('e') => edit_target = selected.clone(),
                KeyCode::Char('l') if in_pods => logs_target = selected.clone().map(|p| (p, None)),
                KeyCode::Enter if !in_pods => enter_pods = selected.clone(),
                KeyCode::Enter => {
                    // one container: straight to its logs; several: ask which
                    let names = level
                        .pods
                        .as_ref()
                        .and_then(|p| find_in(&p.store, selected.as_deref()?))
                        .map(|o| container_names(&o))
                        .unwrap_or_default();
                    match (selected.clone(), names.len()) {
                        (Some(pod), 1) => logs_target = Some((pod, None)),
                        (Some(pod), n) if n > 1 => {
                            self.modal = Some(Modal::Containers {
                                pod,
                                names,
                                sel: 0,
                                shell: false,
                            })
                        }
                        _ => {}
                    }
                }
                KeyCode::Char('q') if in_pods => go_back = true,
                KeyCode::Char('q') => quit = true,
                KeyCode::Esc if list.query.is_empty() => {
                    if in_pods {
                        go_back = true;
                    } else {
                        open_dashboard = true; // the root screen
                    }
                }
                KeyCode::Esc => list.query.clear(), // first Esc drops the filter
                KeyCode::Char('j') | KeyCode::Down => list.table.select_next(),
                KeyCode::Char('k') | KeyCode::Up => list.table.select_previous(),
                _ => {}
            }
        }

        self.stack.extend(open_yaml.map(View::Yaml));
        if let Some((pod, container)) = debug_target {
            self.ask_debug(pod, container);
        }
        if let Some(key) = plugin_target {
            match views::pods(&self.stack) {
                Some(pods) => {
                    if let Some(pod) = find_in(&pods.store, &key) {
                        let (ns, name) = (pod.namespace().unwrap_or_default(), pod.name_any());
                        self.ask_plugins("pods", ns, name);
                    }
                }
                None => self.ask_plugins("namespaces", String::new(), key),
            }
        }
        if quit {
            return self.quit();
        }
        if open_dashboard {
            let dashboard = dashboard::Dashboard::open(rt, client);
            self.stack.push(View::Dashboard(dashboard));
        }
        let level = views::pods(&self.stack);
        let forward_pod = forward_target.and_then(|n| find_in(&level?.store, &n));
        if let Some(o) = forward_pod {
            let target = port_forward::Target {
                kind: port_forward::Kind::Pod,
                ns: o.namespace().unwrap_or_default(),
                name: o.name_any(),
            };
            let dialog = port_forward::Dialog::new(target, port_forward::pod_port(&o));
            self.modal = Some(Modal::PortForward(dialog));
        }
        if let Some(key) = node_target {
            self.open_node_of(&key);
        }
        if let Some((name, only)) = logs_target {
            let logs = open_logs(views::pods(&self.stack), rt, name, only);
            self.stack.extend(logs.map(|l| View::Logs(Box::new(l))));
        }
        if let Some((pod, container)) = shell_target.filter(|_| {
            let blocked = readonly();
            if blocked {
                self.message = "read-only mode: shell is disabled".into();
            }
            !blocked
        }) {
            let names = match container {
                Some(c) => vec![c],
                None => views::pods(&self.stack)
                    .and_then(|p| find_in(&p.store, &pod))
                    .map(|o| container_names(&o))
                    .unwrap_or_default(),
            };
            match names.as_slice() {
                [] => {}
                [c] => {
                    let container = c.clone();
                    return Some(Flow::Shell { pod, container });
                }
                _ => {
                    self.modal = Some(Modal::Containers {
                        pod,
                        names,
                        sel: 0,
                        shell: true,
                    })
                }
            }
        }
        if go_back {
            // back to the list we came from
            let below = self.stack.len() - 1;
            views::truncate(&mut self.stack, self.activity, below);
        }
        if let Some(ns) = enter_pods {
            let pods = open_pods(client, rt, tx, self.activity, Some(ns), None);
            let list = Listing::view(Some(pods), self.state.sort.resource);
            self.stack.push(list);
        }
        if let Some(name) = yaml_target {
            let value = match views::pods(&self.stack) {
                Some(p) => find_in(&p.store, &name).and_then(|o| serde_yaml_ng::to_value(&*o).ok()),
                None => find_in(store, &name).and_then(|o| serde_yaml_ng::to_value(&*o).ok()),
            };
            self.stack
                .extend(value.map(|v| View::Yaml(YamlView::new(name, v))));
        }
        if let Some(name) = edit_target.filter(|_| {
            let blocked = readonly();
            if blocked {
                self.message = "read-only mode: editing is disabled".into();
            }
            !blocked
        }) {
            let target = match views::pods(&self.stack) {
                Some(_) => EditTarget::Pod,
                None => EditTarget::Namespace,
            };
            return Some(Flow::Edit(target, name));
        }
        None
    }
}

/// Run the UI of one connection until the user quits or picks another context.
#[allow(clippy::too_many_arguments)]
fn run_app(
    terminal: &mut DefaultTerminal,
    store: &Store<Namespace>,
    ns_watch: &mut watch::Watch,
    ops: &mut Ops,
    api: &Api<Namespace>,
    client: &Client,
    rt: &tokio::runtime::Handle,
    info: &HeaderInfo,
    state: state::State,
    state_path: Option<&std::path::Path>,
    notice: String,
    resource_types: &Arc<resources::Catalog>,
) -> std::io::Result<Exit> {
    let mut app = App::new(
        store,
        ns_watch,
        ops,
        api,
        client,
        rt,
        info,
        state,
        state_path,
        notice,
        resource_types,
    );
    loop {
        if let Some(exit) = app.switched() {
            return Ok(exit);
        }
        let snap = app.tick();
        terminal.draw(|frame| app.draw(frame, &snap))?;
        // Wait up to 250ms for a key; on timeout loop again so the UI redraws with fresh data.
        // 80ms keeps the loading wheel smooth; idle, 250ms is plenty for new data and costs a third of the redraws.
        let wait = if snap.animating { 80 } else { 250 };
        if !event::poll(Duration::from_millis(wait))? {
            continue;
        }
        let Event::Key(key) = event::read()? else {
            continue;
        };
        match app.key(key, &snap) {
            None => {}
            Some(Flow::Exit(exit)) => return Ok(exit),
            Some(Flow::Shell { pod, container }) => app.shell(terminal, &pod, &container),
            Some(Flow::Debug {
                pod,
                container,
                image,
            }) => app.debug(terminal, &pod, &container, &image),
            Some(Flow::Plugin(argv)) => {
                if let Err(e) = config::run(terminal, &argv) {
                    app.message = format!("plugin failed: {e}");
                }
            }
            Some(Flow::Edit(target, name)) => app.edit(terminal, target, &name),
        }
    }
}

impl App<'_> {
    fn shell(&mut self, terminal: &mut DefaultTerminal, pod: &str, container: &str) {
        let context = &self.info.context;
        open_shell(
            terminal,
            context,
            views::pods(&self.stack),
            pod,
            container,
            &mut self.message,
        );
    }

    fn debug(&mut self, terminal: &mut DefaultTerminal, key: &str, container: &str, image: &str) {
        // the popup is not opened in read-only mode; this is the second lock on the same door
        if readonly() {
            return;
        }
        let Some(pod) = views::pods(&self.stack).and_then(|p| find_in(&p.store, key)) else {
            return;
        };
        let context = &self.info.context;
        let target = shell::Target {
            context: (context != NO_CONTEXT).then_some(context),
            namespace: &pod.namespace().unwrap_or_default(),
            pod: &pod.name_any(),
            container,
        };
        if let Err(e) = shell::debug(terminal, &target, image) {
            self.message = format!("debug failed: {e}");
        }
    }

    fn edit(&mut self, terminal: &mut DefaultTerminal, target: EditTarget, name: &str) {
        let (rt, tx) = (self.rt, self.tx);
        match (
            target,
            views::generic(&self.stack),
            views::pods(&self.stack),
        ) {
            (EditTarget::Generic, Some(g), _) => edit_flow(
                terminal,
                rt,
                tx,
                self.activity,
                &g.api_for(name),
                g.store(),
                name,
                &mut self.message,
            ),
            (EditTarget::Pod, _, Some(p)) => edit_flow(
                terminal,
                rt,
                tx,
                self.activity,
                &p.api_for(name),
                &p.store,
                name,
                &mut self.message,
            ),
            (EditTarget::Namespace, _, _) => edit_flow(
                terminal,
                rt,
                tx,
                self.activity,
                self.api,
                self.store,
                name,
                &mut self.message,
            ),
            _ => {}
        }
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn tidy_error_unwraps_json_bodies_only() {
        assert_eq!(
            super::tidy_error(
                r#"ApiError: {"kind":"Status","message":"pods is forbidden","reason":"Forbidden","code":403}"#
            ),
            "ApiError: pods is forbidden (Forbidden, code 403)"
        );
        assert_eq!(super::tidy_error("plain failure"), "plain failure");
        assert_eq!(super::tidy_error(r#"x {"a":1}"#), r#"x {"a":1}"#);
        assert_eq!(super::tidy_error("broken {json"), "broken {json");
    }

    use super::*;
    use k8s_openapi::api::core::v1::{
        ContainerState, ContainerStateWaiting, ContainerStatus, PodStatus,
    };
    use k8s_openapi::apimachinery::pkg::apis::meta::v1::Time;

    fn pod_with(phase: &str, waiting: Option<&str>) -> Pod {
        let state = waiting.map(|r| ContainerState {
            waiting: Some(ContainerStateWaiting {
                reason: Some(r.into()),
                ..Default::default()
            }),
            ..Default::default()
        });
        Pod {
            status: Some(PodStatus {
                phase: Some(phase.into()),
                container_statuses: Some(vec![ContainerStatus {
                    state,
                    ..Default::default()
                }]),
                ..Default::default()
            }),
            ..Default::default()
        }
    }

    #[test]
    fn parses_namespace_and_resource() {
        let p = |a: &[&str]| parse_args(a.iter().map(|s| s.to_string()));
        assert_eq!(
            p(&["-n", "kube-system", "po"]).unwrap(),
            (Some("kube-system".into()), Some("po".into()))
        );
        assert_eq!(
            p(&["svc", "--namespace=x"]).unwrap(),
            (Some("x".into()), Some("svc".into()))
        );
        assert_eq!(p(&[]).unwrap(), (None, None));
        assert!(p(&["-n"]).is_err());
        assert!(p(&["a", "b"]).is_err());
        assert!(p(&["--bogus"]).is_err());
    }

    #[test]
    fn pod_status_prefers_container_reason_over_phase() {
        assert_eq!(pod_status(&pod_with("Running", None)), "Running");
        assert_eq!(
            pod_status(&pod_with("Running", Some("CrashLoopBackOff"))),
            "CrashLoopBackOff"
        );

        let mut p = pod_with("Running", None);
        p.metadata.deletion_timestamp = Some(Time(jiff::Timestamp::now()));
        assert_eq!(pod_status(&p), "Terminating");
    }

    #[test]
    fn bar_fills_by_limit_then_request() {
        let text = |l: Line| {
            l.spans
                .iter()
                .map(|s| s.content.to_string())
                .collect::<String>()
        };
        assert_eq!(text(usage_bar(Some(500), None, Some(500))), "⣿⣿⣿⣿⣿⣿");
        assert_eq!(text(usage_bar(Some(250), Some(100), Some(500))), "⣿⣿⣿⣀⣀⣀");
        assert_eq!(text(usage_bar(None, Some(1), Some(1))), "⣀⣀⣀⣀⣀⣀");
        assert_eq!(text(usage_bar(Some(5), None, None)), "⣀⣀⣀⣀⣀⣀");
    }

    #[test]
    fn container_rows_show_state_and_last_termination() {
        let pod: Pod = serde_yaml_ng::from_str(
            r#"{
            "metadata": {"name": "p"},
            "spec": {"containers": [{"name": "app", "image": "reg.io/team/app:1"}]},
            "status": {"containerStatuses": [{
                "name": "app", "ready": false, "restartCount": 4, "image": "x", "imageID": "x",
                "state": {"waiting": {"reason": "CrashLoopBackOff"}},
                "lastState": {"terminated": {"exitCode": 137, "reason": "OOMKilled"}}
            }]}
        }"#,
        )
        .unwrap();
        let rows = container_rows(&pod);
        assert_eq!(rows[0].state, "CrashLoopBackOff");
        assert_eq!(rows[0].last, "OOMKilled (137)");
        assert_eq!(
            (rows[0].restarts, rows[0].image.as_str()),
            (4, "team/app:1")
        );
    }

    #[test]
    fn container_view_collects_spec_fields() {
        let pod: Pod = serde_yaml_ng::from_str(r#"{
            "metadata": {"name": "p"},
            "spec": {"containers": [{
                "name": "app", "image": "reg.io/app:1", "command": ["sh", "-c"], "args": ["echo hi there"],
                "env": [{"name": "A", "value": "1"}, {"name": "S", "valueFrom": {"secretKeyRef": {"name": "db", "key": "pw"}}}],
                "ports": [{"containerPort": 8080}],
                "resources": {"requests": {"memory": "64Mi", "cpu": "100m"}, "limits": {"memory": "128Mi"}},
                "livenessProbe": {"httpGet": {"path": "/h", "port": 8080}}
            }]}
        }"#)
        .unwrap();
        let d = container_view::build(&pod, "app", false).unwrap();
        assert!(container_view::build(&pod, "nope", false).is_none());
        assert_eq!(d.yaml["name"].as_str(), Some("app"));
        d.assert_basics();
    }

    #[tokio::test]
    async fn an_auth_plugin_is_kept_off_the_terminal() {
        use kube::config::ExecInteractiveMode;
        let mut config = kube::Config::new("https://127.0.0.1:1".parse().unwrap());
        assert!(without_prompts(&config).is_none());
        // answers only when it was told not to interact
        let script = r#"case "$KUBERNETES_EXEC_INFO" in *'"interactive":false'*) echo '{"apiVersion": "client.authentication.k8s.io/v1", "kind": "ExecCredential", "status": {"token": "t"}}';; *) exit 1;; esac"#;
        let exec = format!(
            "{{apiVersion: client.authentication.k8s.io/v1, command: sh, args: [-c, {}]}}",
            k8s_openapi::serde_json::to_string(script).unwrap()
        );
        config.auth_info.exec = Some(serde_yaml_ng::from_str(&exec).unwrap());
        let quiet = without_prompts(&config).unwrap();
        let mode = &quiet.auth_info.exec.as_ref().unwrap().interactive_mode;
        assert!(*mode == Some(ExecInteractiveMode::Never));
        assert!(without_prompts(&quiet).is_none());
        build_client(quiet).await.unwrap();
    }

    #[test]
    fn digests_are_cut_short_whatever_they_hold() {
        let long = short_image("ghcr.io/a/b@sha256:0123456789abcdef");
        assert_eq!(long, "a/b@sha256:0123456");
        assert_eq!(short_image("a@sha256:éééééééééé"), "a@sha256:ééééééé");
        assert_eq!(short_image("a@sha256:01"), "a@sha256:01");
    }

    #[test]
    fn find_in_accepts_plain_names_and_namespaced_keys() {
        let pod = |ns: &str| {
            let mut p = Pod::default();
            p.metadata.name = Some("web".into());
            p.metadata.namespace = Some(ns.into());
            p
        };
        let (store, mut writer) = reflector::store::<Pod>();
        writer.apply_watcher_event(&watcher::Event::Apply(pod("a")));
        writer.apply_watcher_event(&watcher::Event::Apply(pod("b")));
        assert_eq!(
            find_in(&store, "b/web").unwrap().namespace().as_deref(),
            Some("b")
        );
        assert!(find_in(&store, "c/web").is_none());
        assert!(find_in(&store, "web").is_some());
        assert_eq!(pod_item(&pod("a"), true).name, "a/web");
        assert_eq!(pod_item(&pod("a"), false).name, "web");
    }

    #[test]
    fn pods_show_their_node_only_when_there_is_room() {
        use ratatui::{Terminal, backend::TestBackend};
        let pod = |node: Option<&str>| {
            let mut p = Pod::default();
            p.metadata.name = Some("web".into());
            p.spec.get_or_insert_default().node_name = node.map(String::from);
            pod_item(&p, false)
        };
        let header_and_row = |item: &Item, width: u16| {
            let m = MetricsState::default();
            let mut term = Terminal::new(TestBackend::new(width, 6)).unwrap();
            let mut list = ListView::sorted(state::Sort::default());
            term.draw(|f| render_list(f, f.area(), ListKind::Pods(&m), &[item], 1, &mut list, ""))
                .unwrap();
            let buffer = term.backend().buffer();
            let line = |y| {
                (0..width)
                    .map(|x| buffer[(x, y)].symbol())
                    .collect::<String>()
            };
            (line(1), line(2))
        };
        let column = |line: &str, what: &str| line.find(what).map(|i| line[..i].chars().count());

        let placed = pod(Some("worker-1"));
        let (header, row) = header_and_row(&placed, 200);
        assert!(column(&header, "NODE").is_some(), "{header}");
        assert_eq!(column(&header, "NODE"), column(&row, "worker-1"), "{row}");
        assert!(!header_and_row(&placed, 100).0.contains("NODE"));
        assert!(!header_and_row(&pod(None), 200).0.contains("NODE"));
        assert!(column_contains(&placed, "worker-1"));
    }

    #[test]
    fn node_list_shows_gauges_roles_and_addresses() {
        use ratatui::{Terminal, backend::TestBackend};
        let item = Item {
            selectable: Default::default(),
            forwarded: false,
            on_node: String::new(),
            name: "n1".into(),
            status: "Ready".into(),
            created: 0,
            labels: vec![],
            pod: None,
            extra: None,
            node: Some(nodes::NodeCols {
                roles: "control-plane".into(),
                version: "v1.30.2".into(),
                ip: "10.0.0.5".into(),
                os: "Ubuntu 24.04".into(),
                cpu_alloc: Some(4000),
                mem_alloc: Some(8 << 30),
                pods: Some(55),
                pods_alloc: Some(110),
            }),
        };
        let mut m = MetricsState {
            available: Some(true),
            ..Default::default()
        };
        m.usage.insert(
            "n1".into(),
            Usage {
                cpu: 2000,
                mem: 2 << 30,
            },
        );
        let mut term = Terminal::new(TestBackend::new(200, 6)).unwrap();
        let mut list = ListView::sorted(state::Sort::default());
        term.draw(|f| render_list(f, f.area(), ListKind::Nodes(&m), &[&item], 1, &mut list, ""))
            .unwrap();
        let text: String = term
            .backend()
            .buffer()
            .content()
            .iter()
            .map(|c| c.symbol())
            .collect();
        for want in [
            "ROLES",
            "control-plane",
            "2000m/4000m",
            "2.0Gi/8.0Gi",
            "55/110",
            "10.0.0.5",
            "v1.30.2",
            "Ubuntu 24.04",
            "⣿",
        ] {
            assert!(text.contains(want), "missing {want}");
        }
    }

    #[test]
    fn drain_popup_shows_the_four_options_and_their_state() {
        use ratatui::{Terminal, backend::TestBackend};
        let modal = Modal::Drain {
            node: "n1".into(),
            opts: drain::DrainOpts::default(),
            focus: 4,
            yes: false,
        };
        let mut term = Terminal::new(TestBackend::new(100, 20)).unwrap();
        term.draw(|f| render_modal(f, &modal, &[], &[])).unwrap();
        let text: String = term
            .backend()
            .buffer()
            .content()
            .iter()
            .map(|c| c.symbol())
            .collect();
        for want in [
            "Drain n1?",
            "[x] Ignore DaemonSets",
            "[ ] Force",
            "[ ] Disable eviction",
            "[ ] Delete emptyDir data",
            "Yes",
            "No",
        ] {
            assert!(text.contains(want), "missing {want}");
        }
    }

    #[test]
    fn workload_list_uses_the_kind_specific_columns() {
        use ratatui::{Terminal, backend::TestBackend};
        let item = Item {
            selectable: Default::default(),
            forwarded: false,
            on_node: String::new(),
            name: "web".into(),
            status: "Available".into(),
            created: 0,
            labels: vec![],
            pod: None,
            node: None,
            extra: Some(vec![
                ("3/3".into(), Color::Green),
                ("3".into(), Color::Reset),
                ("3".into(), Color::Green),
                ("RollingUpdate".into(), Color::Reset),
                ("web:1".into(), Color::Reset),
            ]),
        };
        let mut term = Terminal::new(TestBackend::new(140, 6)).unwrap();
        let mut list = ListView::sorted(state::Sort::default());
        term.draw(|f| {
            render_list(
                f,
                f.area(),
                ListKind::Pane(panes::Pane::Deployment),
                &[&item],
                1,
                &mut list,
                "",
            )
        })
        .unwrap();
        let text: String = term
            .backend()
            .buffer()
            .content()
            .iter()
            .map(|c| c.symbol())
            .collect();
        for want in [
            "UP-TO-DATE",
            "AVAILABLE",
            "STRATEGY",
            "IMAGES",
            "Available",
            "3/3",
            "RollingUpdate",
            "web:1",
        ] {
            assert!(text.contains(want), "missing {want}");
        }
    }

    #[test]
    fn status_column_is_hidden_when_no_row_has_one() {
        use ratatui::{Terminal, backend::TestBackend};
        let item = |status: &str| Item {
            selectable: Default::default(),
            forwarded: false,
            on_node: String::new(),
            name: "cm".into(),
            status: status.into(),
            created: 0,
            labels: vec![],
            pod: None,
            node: None,
            extra: Some(vec![
                ("2".into(), Color::Reset),
                ("a, b".into(), Color::Reset),
            ]),
        };
        let draw = |status: &str| {
            let it = item(status);
            let mut term = Terminal::new(TestBackend::new(80, 5)).unwrap();
            let mut list = ListView::sorted(state::Sort::default());
            term.draw(|f| {
                render_list(
                    f,
                    f.area(),
                    ListKind::Pane(panes::Pane::ConfigMap),
                    &[&it],
                    1,
                    &mut list,
                    "",
                )
            })
            .unwrap();
            term.backend()
                .buffer()
                .content()
                .iter()
                .map(|c| c.symbol())
                .collect::<String>()
        };
        let (without, with) = (draw(""), draw("Ready"));
        assert!(
            !without.contains("STATUS") && without.contains("KEYS") && without.contains("a, b")
        );
        assert!(with.contains("STATUS") && with.contains("Ready") && with.contains("a, b"));
    }

    #[test]
    fn quantities_parse_and_format() {
        assert_eq!(parse_cpu("250m"), Some(250));
        assert_eq!(parse_cpu("1"), Some(1000));
        assert_eq!(parse_cpu("0.5"), Some(500));
        assert_eq!(parse_cpu("2500000n"), Some(3)); // metrics-server reports nanocores
        assert_eq!(parse_mem("128Mi"), Some(128 << 20));
        assert_eq!(parse_mem("1G"), Some(1_000_000_000));
        assert_eq!(parse_mem("2048"), Some(2048));
        assert_eq!(parse_mem("abc"), None);
        assert_eq!(mem_text(Some(1536 << 20)), "1.5Gi");
        assert_eq!(mem_text(Some(64 << 20)), "64Mi");
        assert_eq!(cpu_text(None), "-");
        assert_eq!(short_image("registry.io:5000/team/app:1.2"), "team/app:1.2");
        assert_eq!(short_image("nginx:1.25"), "nginx:1.25");
    }

    #[test]
    fn context_picker_filters_fuzzily_and_lists_all_when_empty() {
        let names: Vec<String> = ["prod-eu", "staging", "prod-us"]
            .iter()
            .map(|s| s.to_string())
            .collect();
        assert_eq!(
            context_matches(&names, ""),
            ["prod-eu", "prod-us", "staging"]
        );
        assert_eq!(context_matches(&names, "stg"), ["staging"]);
        assert_eq!(context_matches(&names, "prod").len(), 2);
        assert!(context_matches(&names, "zzz").is_empty());
    }

    #[test]
    fn search_covers_columns_but_ranks_name_hits_first() {
        let item = |name: &str, status: &str, extra: &str| Item {
            selectable: Default::default(),
            forwarded: false,
            on_node: String::new(),
            name: name.into(),
            status: status.into(),
            created: 0,
            labels: vec![],
            pod: None,
            node: None,
            extra: Some(vec![(extra.into(), Color::Reset)]),
        };
        let items = [
            item("web", "Active", "shop.example.com"),
            item("db", "Pending", "10.0.0.15"),
            item("shop", "Active", "-"),
        ];
        let m = SkimMatcherV2::default();
        let found = |q: &str| -> Vec<&str> {
            filter(&items, q, &m)
                .iter()
                .map(|i| i.name.as_str())
                .collect()
        };
        assert_eq!(found("shop"), ["shop", "web"]); // name before host
        assert_eq!(found("pend"), ["db"]); // status, any case
        assert_eq!(found("0.0.15"), ["db"]);
        assert!(found("10.1").is_empty()); // columns are not fuzzy

        let mut node = item("n1", "Ready", "");
        node.node = Some(nodes::NodeCols {
            roles: "control-plane".into(),
            version: "v1.30.2".into(),
            ip: "10.0.0.5".into(),
            os: "Ubuntu".into(),
            cpu_alloc: None,
            mem_alloc: None,
            pods: Some(0),
            pods_alloc: None,
        });
        for q in ["control", "0.0.5"] {
            assert_eq!(filter(std::slice::from_ref(&node), q, &m).len(), 1, "{q}");
        }
    }

    #[test]
    fn resource_selector_aligns_its_columns() {
        use ratatui::{Terminal, backend::TestBackend};
        let res = |name: &str, short: &str| resources::ResourceInfo {
            name: name.into(),
            short_names: vec![short.into()],
            version: "v1".into(),
            ..Default::default()
        };
        let modal = Modal::Command {
            query: String::new(),
            sel: 0,
        };
        let types = [res("pods", "po"), res("deployments", "deploy")];
        let mut term = Terminal::new(TestBackend::new(100, 12)).unwrap();
        term.draw(|f| render_modal(f, &modal, &[], &types)).unwrap();
        let lines: Vec<String> = term
            .backend()
            .buffer()
            .content()
            .chunks(100)
            .map(|row| row.iter().map(|c| c.symbol()).collect())
            .collect();
        let column = |want: &str| {
            lines
                .iter()
                .find_map(|l| l.find(want).map(|i| l[..i].chars().count()))
                .unwrap_or_else(|| panic!("missing {want}"))
        };
        assert_eq!(column("po  "), column("deploy "));
        let v1: Vec<usize> = lines
            .iter()
            .filter_map(|l| l.find("v1").map(|i| l[..i].chars().count()))
            .collect();
        assert_eq!(v1.len(), 2);
        assert_eq!(v1[0], v1[1]);
    }

    #[test]
    fn scale_and_restart_apply_to_the_right_kinds() {
        use panes::Pane::*;
        assert!(
            [Deployment, ReplicaSet, StatefulSet, ReplicationController]
                .iter()
                .all(|w| panes::scalable(*w))
        );
        assert!(!panes::scalable(DaemonSet) && !panes::scalable(Job));
        assert!(
            [Deployment, StatefulSet, DaemonSet]
                .iter()
                .all(|w| panes::restartable(*w))
        );
        assert!(!panes::restartable(ReplicaSet) && !panes::restartable(Service));
    }

    fn item(name: &str, status: &str, created: i64) -> Item {
        Item {
            selectable: Default::default(),
            name: name.into(),
            forwarded: false,
            on_node: String::new(),
            status: status.into(),
            created,
            labels: vec![],
            pod: None,
            node: None,
            extra: None,
        }
    }

    fn names(v: &[&Item]) -> Vec<String> {
        v.iter().map(|i| i.name.clone()).collect()
    }

    fn list(sort_col: Column, ascending: bool, query: &str) -> ListView {
        ListView {
            waiting: false,
            table: TableState::default(),
            query: query.into(),
            sort_col,
            ascending,
            marked: HashSet::new(),
            shown: Vec::new(),
            shown_by: None,
        }
    }

    #[test]
    fn marks_toggle_prune_and_pick_bulk_targets() {
        let mut l = list(Column::Name, true, "");
        let show = |keys: &[&str]| keys.iter().map(|k| k.to_string()).collect::<Vec<_>>();
        l.shown = show(&["a", "b", "c"]);
        // nothing marked: the highlighted row, or nothing at all
        assert_eq!(l.targets(Some("a".into())), ["a"]);
        assert!(l.targets(None).is_empty());
        l.toggle("b");
        l.toggle("a");
        l.toggle("c");
        l.toggle("c"); // second Space unmarks
        assert_eq!(l.targets(Some("z".into())), ["a", "b"]); // marks win, sorted
        // "a" is filtered out: it is not acted on unseen; all hidden = no-op
        l.shown = show(&["b", "c"]);
        assert_eq!(l.targets(Some("z".into())), ["b"]);
        l.shown = show(&["c"]);
        assert!(l.targets(Some("z".into())).is_empty());
        l.shown = show(&["a", "b", "c"]);
        // "b" left the cluster
        l.prune(&[item("a", "Running", 1), item("c", "Running", 1)]);
        assert_eq!(l.targets(None), ["a"]);
        l.marked.clear();
        assert_eq!(l.targets(Some("z".into())), ["z"]);
    }

    #[test]
    fn the_highlight_stays_on_its_object() {
        let keys = |s: &str| s.split(' ').map(String::from).collect::<Vec<_>>();
        let mut l = list(Column::Status, true, "");
        l.show(keys("b c d"));
        l.table.select(Some(1));
        l.show(keys("a b c d")); // a row appeared above
        assert_eq!(l.highlighted().as_deref(), Some("c"));
        l.table.select_next(); // pressed on "a b c d", drawn after another change
        l.show(keys("d c b a"));
        assert_eq!(l.highlighted().as_deref(), Some("d"));
        l.table.select_last();
        assert_eq!(l.highlighted().as_deref(), Some("a")); // before it is drawn again
        l.show(keys("d c b")); // gone: the nearest row
        assert_eq!(l.highlighted().as_deref(), Some("b"));
        l.query = "x".into();
        l.table.select_first();
        l.show(keys("c d")); // a new search starts at its best match
        assert_eq!(l.highlighted().as_deref(), Some("c"));
        l.show(Vec::new());
        assert_eq!(l.highlighted(), None);
    }

    #[test]
    fn sorts_by_every_column_in_both_directions() {
        let items = [
            item("b", "Running", 200),
            item("c", "Pending", 100),
            item("a", "Running", 300),
        ];
        let m = SkimMatcherV2::default();
        let order = |col, asc| names(&visible_items(&items, &list(col, asc, ""), &m));
        assert_eq!(order(Column::Name, true), ["a", "b", "c"]);
        assert_eq!(order(Column::Name, false), ["c", "b", "a"]);
        assert_eq!(order(Column::Status, true), ["c", "a", "b"]); // Pending < Running, then by name
        assert_eq!(order(Column::Status, false), ["a", "b", "c"]);
        // Age ascending = youngest first = newest creation time first
        assert_eq!(order(Column::Age, true), ["a", "b", "c"]);
        assert_eq!(order(Column::Age, false), ["c", "b", "a"]);
    }

    #[test]
    fn a_query_overrides_the_sort() {
        let items = [
            item("web-2", "Running", 1),
            item("web-10", "Running", 2),
            item("db", "Running", 3),
        ];
        let m = SkimMatcherV2::default();
        let asc = names(&visible_items(&items, &list(Column::Name, true, "web"), &m));
        let desc = names(&visible_items(
            &items,
            &list(Column::Name, false, "web"),
            &m,
        ));
        assert_eq!(asc, desc, "direction must not matter while searching");
        assert!(!asc.contains(&"db".to_string()));
    }

    #[test]
    fn tidy_error_cases() {
        let t = super::tidy_error;
        assert_eq!(t(""), "");
        assert_eq!(
            t(r#"{"message":"boom"}"#),
            "boom",
            "bare JSON body without reason or code"
        );
        assert_eq!(
            t(r#"x {"error":"denied","code":403} trailing"#),
            "x denied (code 403)",
            "text after the JSON must not defeat the parse"
        );
        assert_eq!(
            t(r#"x {"message": 5}"#),
            r#"x {"message": 5}"#,
            "non-string message"
        );
        assert_eq!(
            t("a {\"message\":\"cut"),
            "a {\"message\":\"cut",
            "truncated body"
        );
        assert_eq!(t("line1\nline2"), "line1\nline2");
    }

    #[test]
    fn failures_are_recognised_beyond_the_first_five_words() {
        for bad in [
            "n1: 2 of 5 pods not evicted: x",
            "request timed out",
            "connection refused",
            "pods not found",
            "Unauthorized",
            "state not saved: x",
        ] {
            assert!(super::is_failure(bad), "{bad}");
            assert!(super::notice_ttl(bad) > super::notice_ttl("copied"));
        }
        assert!(!super::is_failure("no changes"));
    }

    #[test]
    fn readonly_flag_is_parsed_and_blocks_operations() {
        let args = ["--readonly", "-n", "kube-system", "po"].map(String::from);
        let (ns, res) = parse_args(args.into_iter()).unwrap();
        assert_eq!(
            (ns.as_deref(), res.as_deref()),
            (Some("kube-system"), Some("po"))
        );
        assert!(readonly());
        assert!(parse_args(["--debug".to_string()].into_iter()).is_ok());
        assert!(super::DEBUG.load(std::sync::atomic::Ordering::Relaxed));

        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let (tx, rx) = mpsc::channel();
        let mut activity = Activity::default();
        let ran = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let flag = ran.clone();
        spawn_op(
            rt.handle(),
            &tx,
            &mut activity,
            "deleting x".into(),
            async move {
                flag.store(true, std::sync::atomic::Ordering::Relaxed);
                String::new()
            },
        );
        let done = rx.try_recv().unwrap();
        set_readonly(false);
        assert!(done.message.unwrap().contains("read-only mode"));
        assert!(
            activity.status(0).is_none(),
            "no activity entry for a refused op"
        );
        rt.block_on(async { tokio::task::yield_now().await });
        assert!(
            !ran.load(std::sync::atomic::Ordering::Relaxed),
            "the future must never run"
        );
    }

    #[test]
    fn a_changed_edit_is_never_deleted() {
        let path = std::env::temp_dir().join(format!("kolombo-test-{}", std::process::id()));
        let run = |text: &str, failed: Option<&str>| {
            std::fs::write(&path, text).unwrap();
            edited::<BTreeMap<String, u8>>(&path, "a: 1\n", failed.map(str::to_string))
        };
        assert!(run("a: 1\n", None).unwrap().is_none() && !path.exists());
        assert!(run("a: 1\n", Some("exit 1")).is_err() && !path.exists());
        for (text, failed) in [("a: [\n", None), ("a: 2\n", Some("exit 1"))] {
            let err = format!("{:#}", run(text, failed).unwrap_err());
            assert!(
                err.contains(&*path.to_string_lossy()) && path.exists(),
                "{err}"
            );
        }
        assert_eq!(run("a: 2\n", None).unwrap().unwrap()["a"], 2);
        assert!(path.exists(), "kept until the save succeeds");
        std::fs::remove_file(&path).unwrap();
    }

    #[test]
    fn only_cluster_changes_hold_up_quitting() {
        let mut activity = Activity::default();
        activity.start("loading pods".into());
        assert!(activity.mutating().is_empty());
        let id = activity.start_op("draining n1".into());
        assert_eq!(activity.mutating(), ["draining n1"]);
        activity.finish(id);
        assert!(activity.mutating().is_empty());
    }

    #[test]
    fn small_terminals_are_detected() {
        assert!(too_small(Rect::new(0, 0, 79, 40)));
        assert!(too_small(Rect::new(0, 0, 120, 19)));
        assert!(!too_small(Rect::new(0, 0, 80, 20)));
    }

    #[tokio::test]
    async fn a_long_list_is_read_in_pages() {
        let page = |name: &str, more: &str| {
            let body = format!(
                r#"{{"apiVersion": "v1", "kind": "PodList", "metadata": {{"continue": "{more}"}}, "items": [{{"metadata": {{"name": "{name}"}}}}]}}"#
            );
            Some((200, body))
        };
        let names = async |client: Client| {
            let api = Api::<Pod>::all(client);
            let page = |p: ListParams| {
                let api = api.clone();
                async move { api.list(&p).await }
            };
            let found = list_all(&ListParams::default(), page).await.unwrap();
            found.iter().map(|p| p.name_any()).collect::<Vec<_>>()
        };
        let whole = crate::fake::client(move |uri| {
            assert!(uri.contains("limit=500"), "{uri}");
            match uri.contains("continue=next") {
                false => page("a", "next"),
                true => page("b", ""),
            }
        });
        assert_eq!(names(whole).await, ["a", "b"]);
        let expired = crate::fake::client(move |uri| match uri {
            u if u.contains("continue=") => Some(crate::fake::status(410, "too old")),
            u if u.contains("limit=") => page("a", "next"),
            _ => page("all", ""),
        });
        assert_eq!(names(expired).await, ["all"]);
    }

    #[test]
    fn quantities_have_every_suffix() {
        assert_eq!(
            (parse_mem("512m"), parse_mem("128974848000m")),
            (Some(1), Some(128974848))
        );
        assert_eq!(
            (parse_cpu("2k"), parse_cpu("1234567n")),
            (Some(2_000_000), Some(1))
        );
        assert_eq!(
            (parse_mem("1e3"), parse_mem("1.5Gi")),
            (Some(1000), Some(1610612736))
        );
        assert_eq!((parse_cpu("x"), parse_mem("Mi")), (None, None));
    }

    #[test]
    fn a_pod_adds_up_the_way_the_scheduler_counts() {
        let cpu = |spec: &str, limits| {
            let pod: Pod = serde_yaml_ng::from_str(&format!("{{spec: {spec}}}")).unwrap();
            sum_resource(&pod, limits, "cpu", parse_cpu)
        };
        let sidecar = "{name: s, restartPolicy: Always, resources: {requests: {cpu: 100m}, limits: {cpu: 100m}}}";
        let app = "{name: a, resources: {requests: {cpu: 200m}, limits: {cpu: 500m}}}";
        let pod =
            format!("{{initContainers: [{sidecar}], containers: [{app}], overhead: {{cpu: 10m}}}}");
        assert_eq!((cpu(&pod, false), cpu(&pod, true)), (Some(310), Some(610)));
        let init = "{name: i, resources: {requests: {cpu: 1}}}";
        let pod = format!("{{initContainers: [{sidecar}, {init}], containers: [{app}]}}");
        assert_eq!(
            cpu(&pod, false),
            Some(1100),
            "the init container needs the most"
        );
        let pod = format!("{{initContainers: [{sidecar}], containers: [{app}, {{name: b}}]}}");
        assert_eq!((cpu(&pod, false), cpu(&pod, true)), (Some(300), None));
        assert_eq!(cpu("{containers: [{name: b}]}", false), None);
    }

    #[test]
    fn repeats_and_static_pods_keep_their_events() {
        let event = |yaml: &str| serde_yaml_ng::from_str::<KubeEvent>(yaml).unwrap();
        let series = r#"{metadata: {name: e, namespace: n}, involvedObject: {name: api, uid: hash}, eventTime: "2026-01-01T00:00:00.000000Z", series: {count: 7, lastObservedTime: "2026-01-01T01:00:00.000000Z"}}"#;
        assert_eq!(event_seen(&event(series)), (1767229200, 7));
        let old = r#"{metadata: {name: e}, involvedObject: {}, lastTimestamp: "2026-01-01T00:00:00Z", count: 3}"#;
        assert_eq!(event_seen(&event(old)), (1767225600, 3));

        let (store, mut writer) = reflector::store();
        writer.apply_watcher_event(&watcher::Event::Init);
        writer.apply_watcher_event(&watcher::Event::InitApply(event(series)));
        writer.apply_watcher_event(&watcher::Event::InitDone);
        let pod = |extra: &str| -> Pod {
            serde_yaml_ng::from_str(&format!("{{metadata: {{name: api, uid: real{extra}}}}}"))
                .unwrap()
        };
        assert!(pod_events(&pod(""), &store).is_empty());
        let mirror = pod(", annotations: {kubernetes.io/config.mirror: hash}");
        assert_eq!(pod_events(&mirror, &store).len(), 1);
    }

    #[tokio::test]
    async fn an_edit_reaches_the_server_as_it_was_written() {
        let sent = Arc::new(Mutex::new(Vec::new()));
        let seen = sent.clone();
        let client = crate::fake::recording(move |method, uri, body| {
            seen.lock().unwrap().push(format!("{method} {uri} {body}"));
            Some(crate::fake::status(
                400,
                "strict decoding error: unknown field",
            ))
        });
        let file = std::env::temp_dir().join(format!("kolombo-strict-{}", std::process::id()));
        std::fs::write(
            &file,
            "apiVersion: v1\nkind: Pod\nmetadata: {name: p, lables: {a: b}}\nspec: {nodeNmae: x}",
        )
        .unwrap();
        let after = edited::<serde_yaml_ng::Value>(&file, "", None).unwrap();
        let obj = apply::plain(after.unwrap()).unwrap();
        let api: Api<Pod> = Api::namespaced(client, "n");
        let said = replace_obj(&api, "p", &obj, &file).await;
        assert!(
            said.contains("strict decoding error") && file.exists(),
            "{said}"
        );
        std::fs::remove_file(&file).unwrap();
        let sent = sent.lock().unwrap();
        let request = "PUT /api/v1/namespaces/n/pods/p?fieldValidation=Strict ";
        assert!(sent[0].starts_with(request), "{sent:?}");
        assert!(
            sent[0].contains("nodeNmae") && sent[0].contains("lables"),
            "{sent:?}"
        );
    }

    #[test]
    fn rows_are_cut_by_the_columns_they_take() {
        assert_eq!(cut_rows("abcde", 2), ["ab", "cd", "e"]);
        assert_eq!(cut_rows("日本語", 4), ["日本", "語"]);
        assert_eq!(cut_rows("a日本", 2), ["a", "日", "本"]);
        assert_eq!(
            (cut_rows("", 3), cut_rows("日", 1)),
            (vec!["".into()], vec!["日".into()])
        );
    }
}
