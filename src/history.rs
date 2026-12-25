//! `H`: the revisions of a Deployment, StatefulSet or DaemonSet, and going back to one.

use super::*;
use k8s_openapi::{
    api::apps::v1::{ControllerRevision, DaemonSet, Deployment, ReplicaSet, StatefulSet},
    serde_json::Value,
};

const REVISION: &str = "deployment.kubernetes.io/revision";
const CHANGE_CAUSE: &str = "kubernetes.io/change-cause";
/// Added by the Deployment controller to every ReplicaSet's template; not part of the revision.
const HASH: &str = "pod-template-hash";

#[derive(Clone, Copy, PartialEq, Debug)]
pub enum Kind {
    Deployment,
    StatefulSet,
    DaemonSet,
}

impl Kind {
    pub fn of(kind: &str) -> Option<Self> {
        match kind {
            "Deployment" => Some(Self::Deployment),
            "StatefulSet" => Some(Self::StatefulSet),
            "DaemonSet" => Some(Self::DaemonSet),
            _ => None,
        }
    }
}

#[derive(Clone, Debug)]
pub struct Workload {
    pub kind: Kind,
    pub namespace: String,
    pub name: String,
}

#[derive(Clone, Debug)]
pub struct Revision {
    pub number: i64,
    pub object: String, // the ReplicaSet or ControllerRevision holding it
    pub images: String,
    pub cause: String,
    pub created: i64,
    pub current: bool,
}

fn images(template: &Value) -> String {
    let containers = template["spec"]["containers"].as_array();
    let images: Vec<&str> = containers
        .into_iter()
        .flatten()
        .filter_map(|c| c["image"].as_str())
        .map(|i| i.rsplit('/').next().unwrap_or(i))
        .collect();
    sanitize::clean(&images.join(", "))
}

fn owned_by(meta: &ObjectMeta, uid: &str) -> bool {
    meta.owner_references.iter().flatten().any(|o| o.uid == uid)
}

fn annotation<'a>(meta: &'a ObjectMeta, key: &str) -> Option<&'a str> {
    meta.annotations.as_ref()?.get(key).map(String::as_str)
}

fn revision(meta: &ObjectMeta, number: i64, template: &Value) -> Revision {
    Revision {
        number,
        object: meta.name.clone().unwrap_or_default(),
        images: images(template),
        cause: sanitize::clean(annotation(meta, CHANGE_CAUSE).unwrap_or_default()),
        created: created_secs(meta),
        current: false,
    }
}

/// Newest first.
pub async fn load(client: &Client, of: &Workload) -> Result<Vec<Revision>, String> {
    let (ns, name) = (of.namespace.as_str(), of.name.as_str());
    let failed = |e: kube::Error| tidy_error(&e.to_string());
    let all = ListParams::default();
    let (mut found, current): (Vec<Revision>, Option<String>) = match of.kind {
        Kind::Deployment => {
            let api: Api<Deployment> = Api::namespaced(client.clone(), ns);
            let uid = api
                .get(name)
                .await
                .map_err(failed)?
                .uid()
                .unwrap_or_default();
            let sets: Api<ReplicaSet> = Api::namespaced(client.clone(), ns);
            let found = sets
                .list(&all)
                .await
                .map_err(failed)?
                .items
                .iter()
                .filter(|r| owned_by(&r.metadata, &uid))
                .filter_map(|r| {
                    let number = annotation(&r.metadata, REVISION)?.parse().ok()?;
                    let template = k8s_openapi::serde_json::to_value(r.spec.template.as_ref()?);
                    Some(revision(&r.metadata, number, &template.ok()?))
                })
                .collect();
            (found, None)
        }
        Kind::StatefulSet | Kind::DaemonSet => {
            let (uid, current) = if of.kind == Kind::StatefulSet {
                let api: Api<StatefulSet> = Api::namespaced(client.clone(), ns);
                let set = api.get(name).await.map_err(failed)?;
                let current = set.status.as_ref().and_then(|s| s.update_revision.clone());
                (set.uid(), current)
            } else {
                let api: Api<DaemonSet> = Api::namespaced(client.clone(), ns);
                (api.get(name).await.map_err(failed)?.uid(), None)
            };
            let uid = uid.unwrap_or_default();
            let revisions: Api<ControllerRevision> = Api::namespaced(client.clone(), ns);
            let found = revisions
                .list(&all)
                .await
                .map_err(failed)?
                .items
                .iter()
                .filter(|r| owned_by(&r.metadata, &uid))
                .map(|r| {
                    let template = &r.data.0["spec"]["template"];
                    revision(&r.metadata, r.revision.unwrap_or(0), template)
                })
                .collect();
            (found, current)
        }
    };
    found.sort_by_key(|r| std::cmp::Reverse(r.number));
    let current = current.or_else(|| found.first().map(|r| r.object.clone()));
    for r in &mut found {
        r.current = Some(&r.object) == current.as_ref();
    }
    Ok(found)
}

/// What `kubectl rollout undo --to-revision` does. Returns the line for the status bar.
pub async fn rollback(client: Client, of: Workload, to: Revision) -> String {
    let (name, number) = (of.name.clone(), to.number);
    match undo(&client, &of, &to).await {
        Ok(true) => format!("{name}: rolling back to revision {number}"),
        Ok(false) => format!("{name}: already at the template of revision {number}"),
        Err(e) => format!("{name}: rollback failed: {e}"),
    }
}

fn dynamic(client: &Client, ns: &str, kind: &str, plural: &str) -> Api<DynamicObject> {
    let gvk = GroupVersionKind::gvk("apps", "v1", kind);
    let resource = ApiResource::from_gvk_with_plural(&gvk, plural);
    Api::namespaced_with(client.clone(), ns, &resource)
}

/// False when there was nothing to change.
async fn undo(client: &Client, of: &Workload, to: &Revision) -> Result<bool, String> {
    let (ns, name) = (of.namespace.as_str(), of.name.as_str());
    let failed = |e: kube::Error| tidy_error(&e.to_string());
    if of.kind == Kind::Deployment {
        // Untyped: what our API types do not know must survive the round trip.
        let sets = dynamic(client, ns, "ReplicaSet", "replicasets");
        let set = sets.get(&to.object).await.map_err(failed)?;
        let mut template = set.data["spec"]["template"].clone();
        if !template.is_object() {
            return Err("that revision has no template".into());
        }
        if let Some(labels) = template["metadata"]["labels"].as_object_mut() {
            labels.remove(HASH);
        }
        let api = dynamic(client, ns, "Deployment", "deployments");
        let mut live = api.get(name).await.map_err(failed)?;
        if live.data["spec"]["paused"] == true {
            return Err("it is paused; resume it first".into());
        }
        if live.data["spec"]["template"] == template {
            return Ok(false);
        }
        // Replaced whole: a merge patch would keep what was added since. The resourceVersion
        // that came with `live` makes the server refuse if somebody else changed it meanwhile.
        live.data["spec"]["template"] = template;
        // the cause belongs to the revision, or history would blame this one on the last change
        let annotations = live.metadata.annotations.get_or_insert_default();
        match annotation(&set.metadata, CHANGE_CAUSE) {
            Some(cause) => annotations.insert(CHANGE_CAUSE.into(), cause.into()),
            None => annotations.remove(CHANGE_CAUSE),
        };
        api.replace(name, &PostParams::default(), &live)
            .await
            .map_err(failed)?;
        return Ok(true);
    }
    let revisions: Api<ControllerRevision> = Api::namespaced(client.clone(), ns);
    let revision = revisions.get(&to.object).await.map_err(failed)?;
    // Sent as it is: a strategic merge patch that says `$patch: replace` for the template.
    let patch = Patch::Strategic(revision.data.0);
    let params = PatchParams::default();
    if of.kind == Kind::StatefulSet {
        let api: Api<StatefulSet> = Api::namespaced(client.clone(), ns);
        api.patch(name, &params, &patch).await.map_err(failed)?;
    } else {
        let api: Api<DaemonSet> = Api::namespaced(client.clone(), ns);
        api.patch(name, &params, &patch).await.map_err(failed)?;
    }
    Ok(true)
}

pub enum Act {
    Close,
    Rollback(Workload, Revision),
}

type Loaded = Option<Result<Vec<Revision>, String>>;

pub struct History {
    pub of: Workload,
    shared: Arc<Mutex<Loaded>>,
    task: tokio::task::JoinHandle<()>,
    rows: Vec<Revision>, // as last drawn
    table: TableState,
}

impl Drop for History {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl History {
    pub fn open(rt: &tokio::runtime::Handle, client: &Client, of: Workload) -> Self {
        let shared: Arc<Mutex<Loaded>> = Arc::default();
        let (out, client, workload) = (shared.clone(), client.clone(), of.clone());
        let task = rt.spawn(async move {
            loop {
                let result = load(&client, &workload).await;
                *out.lock().unwrap() = Some(result);
                tokio::time::sleep(Duration::from_secs(5)).await;
            }
        });
        Self {
            of,
            shared,
            task,
            rows: Vec::new(),
            table: TableState::default().with_selected(Some(0)),
        }
    }

    pub fn render(&mut self, frame: &mut Frame, area: Rect, status: &str) {
        let loaded = self.shared.lock().unwrap().clone();
        let block = Block::bordered()
            .title(format!(" History of {} ", self.of.name))
            .title_bottom(format!(" {status} "));
        let note = match loaded {
            None => Some("loading revisions...".to_string()),
            Some(Err(e)) => Some(format!("cannot read the history: {}", sanitize::clean(&e))),
            Some(Ok(rows)) => {
                // the highlight stays on its revision when a new one arrives above it
                let kept = self.table.selected().and_then(|i| self.rows.get(i));
                if let Some(at) = kept.and_then(|k| rows.iter().position(|r| r.object == k.object))
                {
                    self.table.select(Some(at));
                }
                self.rows = rows;
                self.rows
                    .is_empty()
                    .then(|| "no revisions are kept".to_string())
            }
        };
        if let Some(note) = note {
            self.rows.clear();
            let note = Paragraph::new(note)
                .wrap(ratatui::widgets::Wrap { trim: true })
                .block(block);
            frame.render_widget(note, area);
            return;
        }
        let now = jiff::Timestamp::now().as_second();
        let rows = self.rows.iter().map(|r| {
            Row::new([
                r.number.to_string(),
                if r.current {
                    "current".into()
                } else {
                    String::new()
                },
                format_age(now - r.created),
                r.images.clone(),
                r.cause.clone(),
            ])
        });
        let widths = [
            Constraint::Length(8),
            Constraint::Length(8),
            Constraint::Length(6),
            Constraint::Fill(2),
            Constraint::Fill(1),
        ];
        let head = Style::new().add_modifier(Modifier::BOLD).fg(Color::Yellow);
        let table = Table::new(rows, widths)
            .header(Row::new(["REVISION", "", "AGE", "IMAGES", "CHANGE CAUSE"]).style(head))
            .row_highlight_style(Style::new().add_modifier(Modifier::REVERSED))
            .block(block);
        frame.render_stateful_widget(table, area, &mut self.table);
    }

    pub fn handle_key(&mut self, key: KeyEvent) -> Option<Act> {
        match key.code {
            KeyCode::Char('j') | KeyCode::Down => self.table.select_next(),
            KeyCode::Char('k') | KeyCode::Up => self.table.select_previous(),
            KeyCode::Char('g') => self.table.select_first(),
            KeyCode::Char('G') => self.table.select_last(),
            KeyCode::Enter => {
                let row = self.table.selected().and_then(|i| self.rows.get(i));
                return row
                    .filter(|r| !r.current)
                    .map(|r| Act::Rollback(self.of.clone(), r.clone()));
            }
            KeyCode::Esc | KeyCode::Char('q') => return Some(Act::Close),
            _ => {}
        }
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const OLD: &str = r#"{"metadata": {"name": "web-1"}, "spec": {"selector": {}, "template": {
        "metadata": {"labels": {"app": "web", "pod-template-hash": "abc"}},
        "spec": {"containers": [{"name": "c", "image": "web:1"}], "fieldFromTheFuture": 1}}}}"#;

    fn live(paused: bool) -> String {
        format!(
            r#"{{"apiVersion": "apps/v1", "kind": "Deployment",
            "metadata": {{"name": "web", "namespace": "apps", "resourceVersion": "7",
                "annotations": {{"kubernetes.io/change-cause": "the bad release"}}}},
            "spec": {{"paused": {paused}, "newSpecField": 2, "selector": {{}}, "template": {{
                "metadata": {{"labels": {{"app": "web", "added-later": "yes"}}}},
                "spec": {{"containers": [{{"name": "c", "image": "web:2"}}]}}}}}}}}"#
        )
    }

    fn run(paused: bool, kind: Kind) -> (String, Vec<(String, String)>) {
        let sent: Arc<Mutex<Vec<(String, String)>>> = Arc::default();
        let seen = sent.clone();
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let message = runtime.block_on(async {
            let client = crate::fake::recording(move |method, uri, body| {
                if method != "GET" {
                    seen.lock().unwrap().push((method.into(), body.into()));
                    return Some((200, live(false)));
                }
                Some((
                    200,
                    if uri.contains("replicasets") {
                        OLD.into()
                    } else if uri.contains("controllerrevisions") {
                        r#"{"metadata": {"name": "web-1"}, "revision": 1,
                        "data": {"spec": {"template": {"$patch": "replace"}}}}"#
                            .into()
                    } else {
                        live(paused)
                    },
                ))
            });
            let of = Workload {
                kind,
                namespace: "apps".into(),
                name: "web".into(),
            };
            let to = Revision {
                number: 1,
                object: "web-1".into(),
                images: String::new(),
                cause: String::new(),
                created: 0,
                current: false,
            };
            rollback(client, of, to).await
        });
        let sent = sent.lock().unwrap().clone();
        (message, sent)
    }

    #[test]
    fn a_deployment_gets_the_old_template_whole() {
        let (message, sent) = run(false, Kind::Deployment);
        assert!(message.contains("rolling back"), "{message}");
        let (method, body) = &sent[0];
        assert_eq!(method, "PUT");
        assert!(
            body.contains("web:1") && body.contains("\"resourceVersion\":\"7\""),
            "{body}"
        );
        assert!(
            !body.contains("added-later") && !body.contains("pod-template-hash"),
            "{body}"
        );
    }

    #[test]
    fn a_paused_deployment_is_left_alone() {
        let (message, sent) = run(true, Kind::Deployment);
        assert!(message.contains("paused"), "{message}");
        assert!(sent.is_empty(), "{sent:?}");
    }

    #[test]
    fn a_stateful_set_gets_the_revision_as_it_was_stored() {
        let (_, sent) = run(false, Kind::StatefulSet);
        let (method, body) = &sent[0];
        assert_eq!(method, "PATCH");
        assert!(body.contains("\"$patch\":\"replace\""), "{body}");
    }

    fn loaded(kind: Kind, object: &'static str, held: Vec<String>) -> Vec<(i64, bool)> {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        runtime.block_on(async {
            let client = crate::fake::client(move |uri: &str| {
                let path = uri.split('?').next().unwrap_or(uri);
                if path.ends_with("/web") {
                    return Some((200, object.into()));
                }
                let items: Vec<&str> = held.iter().map(String::as_str).collect();
                Some(crate::fake::list("Held", &items))
            });
            let of = Workload {
                kind,
                namespace: "apps".into(),
                name: "web".into(),
            };
            let found = load(&client, &of).await.unwrap();
            found.iter().map(|r| (r.number, r.current)).collect()
        })
    }

    fn owner(uid: &str) -> String {
        format!(
            r#""ownerReferences": [{{"apiVersion": "apps/v1", "kind": "X", "name": "web", "uid": "{uid}"}}]"#
        )
    }

    #[test]
    fn revisions_are_those_the_workload_owns_newest_first() {
        let set = |number: i64, uid: &str| {
            format!(
                r#"{{"metadata": {{"name": "web-{number}", "annotations": {{"{REVISION}": "{number}"}}, {}}},
                "spec": {{"selector": {{}}, "template": {{}}}}}}"#,
                owner(uid)
            )
        };
        let found = loaded(
            Kind::Deployment,
            r#"{"metadata": {"name": "web", "uid": "mine"}, "spec": {"selector": {}, "template": {}}}"#,
            vec![set(2, "mine"), set(9, "an-older-web"), set(3, "mine")],
        );
        assert_eq!(found, [(3, true), (2, false)]);

        let revision = |number: i64| {
            format!(
                r#"{{"metadata": {{"name": "web-{number}", {}}}, "revision": {number}, "data": {{}}}}"#,
                owner("mine")
            )
        };
        let found = loaded(
            Kind::StatefulSet,
            r#"{"metadata": {"name": "web", "uid": "mine"},
            "spec": {"selector": {}, "serviceName": "s", "template": {}},
            "status": {"replicas": 1, "updateRevision": "web-1"}}"#,
            vec![revision(1), revision(2)],
        );
        assert_eq!(
            found,
            [(2, false), (1, true)],
            "the set says which one it runs"
        );
    }
}
