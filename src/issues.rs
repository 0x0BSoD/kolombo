//! `:issues` - everything that looks broken, gathered from pods, workloads, jobs and nodes.

use super::*;
use k8s_openapi::api::{
    apps::v1::{DaemonSet, Deployment, StatefulSet},
    batch::v1::Job,
    core::v1::Node,
};
use kube::runtime::reflector::{Lookup, Store};
use std::fmt::Debug;
use std::hash::Hash;

/// How long something may be on its way (starting, stopping, rolling) before it counts.
const GRACE: i64 = 120;
/// Waiting reasons that do not fix themselves: reported at once.
const STUCK: [&str; 7] = [
    "CrashLoopBackOff",
    "ImagePullBackOff",
    "ErrImagePull",
    "InvalidImageName",
    "CreateContainerConfigError",
    "CreateContainerError",
    "RunContainerError",
];

#[derive(Clone, PartialEq, Debug)]
pub struct Problem {
    pub kind: &'static str,
    pub group: &'static str,
    pub plural: &'static str,
    pub namespace: Option<String>,
    pub name: String,
    pub what: String,
    pub since: Option<i64>, // unix seconds
}

fn secs(time: Option<&Time>) -> Option<i64> {
    time.map(|t| t.0.as_second())
}

/// Older than the grace period; an unknown time counts as old.
fn overdue(since: Option<i64>, now: i64) -> bool {
    since.is_none_or(|t| now - t > GRACE)
}

fn pod(p: &Pod, now: i64) -> Verdict {
    let status = p.status.as_ref()?;
    let phase = status.phase.as_deref().unwrap_or_default();
    let created = secs(p.metadata.creation_timestamp.as_ref());
    // the deletion timestamp is the deadline, already past the pod's own grace period
    if let Some(deadline) = secs(p.metadata.deletion_timestamp.as_ref()) {
        return (now - deadline > GRACE).then(|| ("Stuck terminating".into(), Some(deadline)));
    }
    if phase == "Succeeded" {
        return None;
    }
    let containers = status
        .init_container_statuses
        .iter()
        .chain(status.container_statuses.iter())
        .flatten();
    let stuck = containers
        .filter_map(|c| c.state.as_ref()?.waiting.as_ref()?.reason.as_deref())
        .find(|r| STUCK.contains(r));
    if let Some(reason) = stuck {
        return Some((reason.into(), created));
    }
    let condition = |kind: &str| {
        status
            .conditions
            .iter()
            .flatten()
            .find(|c| c.type_ == kind && c.status != "True")
    };
    match phase {
        "Failed" => {
            let reason = status.reason.clone().unwrap_or_else(|| pod_status(p));
            Some((reason, created))
        }
        "Pending" if overdue(created, now) => {
            let why = condition("PodScheduled")
                .and_then(|c| c.message.clone().or_else(|| c.reason.clone()))
                .unwrap_or_else(|| pod_status(p));
            Some((format!("Pending: {why}"), created))
        }
        "Running" => {
            let ready = condition("Ready")?;
            let since = secs(ready.last_transition_time.as_ref());
            overdue(since, now).then(|| {
                let (ready, total) = pod_ready(p);
                (format!("Not ready ({ready}/{total})"), since)
            })
        }
        "Unknown" => Some(("Unknown: the node does not answer".into(), created)),
        _ => None,
    }
}

fn deployment(d: &Deployment, now: i64) -> Verdict {
    let conditions = d.status.as_ref()?.conditions.as_ref()?;
    let find = |kind: &str| conditions.iter().find(|c| c.type_.as_deref() == Some(kind));
    if let Some(c) = find("Progressing")
        && c.reason.as_deref() == Some("ProgressDeadlineExceeded")
    {
        let since = secs(c.last_transition_time.as_ref());
        return Some(("Rollout stuck (ProgressDeadlineExceeded)".into(), since));
    }
    if let Some(c) = find("ReplicaFailure")
        && c.status.as_deref() == Some("True")
    {
        let why = c.message.clone().unwrap_or_default();
        return Some((
            format!("Cannot create pods: {why}"),
            secs(c.last_transition_time.as_ref()),
        ));
    }
    let available = find("Available").filter(|c| c.status.as_deref() == Some("False"))?;
    let since = secs(available.last_transition_time.as_ref());
    overdue(since, now).then(|| ("Not available".into(), since))
}

/// Pods that do not exist. Ones that exist and are not ready have rows of their own. A set does not
/// say since when it is short: `Issues` gives it the grace period, from when it was first seen.
fn short_of(ready: i32, want: i32, existing: i32) -> Verdict {
    (existing < want).then(|| (format!("{ready}/{want} ready"), None))
}

fn stateful_set(s: &StatefulSet, _now: i64) -> Verdict {
    let status = s.status.as_ref()?;
    let want = s.spec.replicas.unwrap_or(1);
    short_of(status.ready_replicas.unwrap_or(0), want, status.replicas)
}

fn daemon_set(d: &DaemonSet, _now: i64) -> Verdict {
    let status = d.status.as_ref()?;
    let want = status.desired_number_scheduled;
    short_of(status.number_ready, want, status.current_number_scheduled)
}

/// (plural, namespace, name) of a set that is short of pods, and when it was first seen like that.
type Short = HashMap<(&'static str, Option<String>, String), i64>;

/// Take the sets out that were first seen short only just now. How long the others have been, nobody
/// knows: that is longer than we have been watching.
fn settle(rows: &mut Vec<Problem>, short: &mut Short, now: i64) {
    let before = std::mem::take(short);
    rows.retain_mut(|p| {
        if !matches!(p.plural, "statefulsets" | "daemonsets") {
            return true;
        }
        let key = (p.plural, p.namespace.clone(), p.name.clone());
        let first = before.get(&key).copied().unwrap_or(now);
        short.insert(key, first);
        overdue(Some(first), now)
    });
}

fn job(j: &Job) -> Verdict {
    let conditions = j.status.as_ref()?.conditions.as_ref()?;
    let failed = conditions
        .iter()
        .find(|c| c.type_ == "Failed" && c.status == "True")?;
    let why = failed.reason.clone().unwrap_or_default();
    Some((
        format!("Failed: {why}"),
        secs(failed.last_transition_time.as_ref()),
    ))
}

fn node(n: &Node, now: i64) -> Verdict {
    let conditions = n.status.as_ref()?.conditions.as_ref()?;
    let bad: Vec<_> = conditions
        .iter()
        .filter(|c| match c.type_.as_str() {
            "Ready" => c.status != "True",
            "MemoryPressure" | "DiskPressure" | "PIDPressure" | "NetworkUnavailable" => {
                c.status == "True"
            }
            _ => false,
        })
        .collect();
    let since = secs(bad.first()?.last_transition_time.as_ref());
    let names: Vec<&str> = bad
        .iter()
        .map(|c| match c.type_.as_str() {
            "Ready" => "NotReady",
            other => other,
        })
        .collect();
    // a node that just joined is not Ready yet
    let new = !overdue(secs(n.metadata.creation_timestamp.as_ref()), now);
    (!new).then(|| (names.join(", "), since))
}

/// What is wrong with an object, and since when.
type Verdict = Option<(String, Option<i64>)>;
type Scan = Box<dyn Fn(i64, &mut Vec<Problem>)>;

/// One watched type and its classifier.
struct Source {
    plural: &'static str,
    watch: watch::Watch,
    scan: Scan,
}

fn source<K>(
    rt: &tokio::runtime::Handle,
    api: Api<K>,
    (kind, group, plural): (&'static str, &'static str, &'static str),
    classify: fn(&K, i64) -> Verdict,
) -> Source
where
    K: Resource + Lookup + Clone + DeserializeOwned + Debug + Send + Sync + 'static,
    <K as Resource>::DynamicType: Eq + Hash + Clone + Send + Sync + Default,
    K: Lookup<DynamicType = <K as Resource>::DynamicType>,
{
    let writer = reflector::store::Writer::<K>::default();
    let store: Store<K> = writer.as_reader();
    let watch = watch::spawn(rt, api, watcher::Config::default(), writer);
    let scan = Box::new(move |now, found: &mut Vec<Problem>| {
        found.extend(store.state().iter().filter_map(|o| {
            let (what, since) = classify(o, now)?;
            let meta = Resource::meta(&**o);
            Some(Problem {
                kind,
                group,
                plural,
                namespace: meta.namespace.clone(),
                name: meta.name.clone().unwrap_or_default(),
                what: sanitize::clean(&what.replace('\n', " ")),
                since,
            })
        }));
    });
    Source {
        plural,
        watch,
        scan,
    }
}

fn namespaced<K>(client: &Client, scope: Option<&str>) -> Api<K>
where
    K: Resource<Scope = k8s_openapi::NamespaceResourceScope>,
    <K as Resource>::DynamicType: Default,
{
    match scope {
        Some(ns) => Api::namespaced(client.clone(), ns),
        None => Api::all(client.clone()),
    }
}

pub enum Act {
    Close,
    Command,
    Open(Problem),
}

pub struct Issues {
    pub scope: Option<String>,
    sources: Vec<Source>,
    short: Short,
    rows: Vec<Problem>, // as last drawn: keys act on what was on screen
    table: TableState,
}

impl Issues {
    pub fn open(rt: &tokio::runtime::Handle, client: &Client, scope: Option<String>) -> Self {
        let ns = scope.as_deref();
        let sources = vec![
            // nodes first: their trouble explains much of what follows
            source(
                rt,
                Api::<Node>::all(client.clone()),
                ("Node", "", "nodes"),
                node,
            ),
            source(
                rt,
                namespaced(client, ns),
                ("Deployment", "apps", "deployments"),
                deployment,
            ),
            source(
                rt,
                namespaced(client, ns),
                ("StatefulSet", "apps", "statefulsets"),
                stateful_set,
            ),
            source(
                rt,
                namespaced(client, ns),
                ("DaemonSet", "apps", "daemonsets"),
                daemon_set,
            ),
            source(
                rt,
                namespaced(client, ns),
                ("Job", "batch", "jobs"),
                |j, _| job(j),
            ),
            source(rt, namespaced(client, ns), ("Pod", "", "pods"), pod),
        ];
        Self {
            scope,
            sources,
            short: Short::new(),
            rows: Vec::new(),
            table: TableState::default(),
        }
    }

    #[cfg(test)]
    pub fn len(&self) -> usize {
        self.rows.len()
    }

    /// Scan the stores, keeping the highlight on the same object.
    fn refresh(&mut self) {
        let now = jiff::Timestamp::now().as_second();
        let kept = self
            .table
            .selected()
            .and_then(|i| self.rows.get(i))
            .cloned();
        let mut rows = Vec::new();
        for s in &self.sources {
            let start = rows.len();
            (s.scan)(now, &mut rows);
            rows[start..]
                .sort_by(|a: &Problem, b| (&a.namespace, &a.name).cmp(&(&b.namespace, &b.name)));
        }
        settle(&mut rows, &mut self.short, now);
        let at = kept.and_then(|k| {
            rows.iter()
                .position(|r| (r.kind, &r.namespace, &r.name) == (k.kind, &k.namespace, &k.name))
        });
        let last = rows.len().checked_sub(1);
        let at = at.or(self.table.selected());
        self.table
            .select(last.map(|last| at.map_or(0, |i| i.min(last))));
        self.rows = rows;
    }

    /// What is missing from the list, if anything is: it must never pass for a clean bill.
    fn gaps(&self) -> Option<String> {
        let failed: Vec<(&str, String)> = self
            .sources
            .iter()
            .filter_map(|s| Some((s.plural, s.watch.error()?)))
            .collect();
        if let Some((_, first)) = failed.first() {
            // every name first: one long error must not push the others off the line
            let names: Vec<&str> = failed.iter().map(|(plural, _)| *plural).collect();
            let error = sanitize::clean(&tidy_error(first));
            return Some(format!("cannot list {} ({error})", names.join(", ")));
        }
        let loading: Vec<&str> = self
            .sources
            .iter()
            .filter(|s| !s.watch.listed())
            .map(|s| s.plural)
            .collect();
        if !loading.is_empty() {
            return Some(format!("loading {}", loading.join(", ")));
        }
        let shown = |(plural, ns, name): &&(&str, Option<String>, String)| {
            let same = |p: &Problem| (p.plural, &p.namespace, &p.name) == (*plural, ns, name);
            self.rows.iter().any(same)
        };
        let mut waiting: Vec<String> = (self.short.keys())
            .filter(|key| !shown(key))
            .map(|(_, ns, name)| format!("{}/{name}", ns.as_deref().unwrap_or_default()))
            .collect();
        waiting.sort();
        (!waiting.is_empty()).then(|| {
            let names = sanitize::clean(&waiting.join(", "));
            format!("short of pods, listed if it lasts 2m: {names}")
        })
    }

    pub fn render(&mut self, frame: &mut Frame, area: Rect, status: &str) {
        self.refresh();
        let gaps = self.gaps();
        let scope = self.scope.as_deref().unwrap_or("all namespaces");
        let footer = match (status.is_empty(), &gaps) {
            (false, _) => status.to_string(),
            (true, Some(gaps)) => gaps.clone(),
            (true, None) => String::new(),
        };
        let block = Block::bordered()
            .title(format!(" Issues ({}) - {scope} ", self.rows.len()))
            .title_bottom(format!(" {footer} "));
        if self.rows.is_empty() {
            let text = match gaps {
                None => "no problems found".into(),
                Some(gaps) => format!("nothing found yet; {gaps}"),
            };
            let text = Paragraph::new(text)
                .wrap(ratatui::widgets::Wrap { trim: true })
                .block(block);
            frame.render_widget(text, area);
            return;
        }
        let now = jiff::Timestamp::now().as_second();
        let rows = self.rows.iter().map(|p| {
            Row::new([
                p.kind.to_string(),
                p.namespace.clone().unwrap_or_default(),
                p.name.clone(),
                p.since.map_or(String::new(), |t| format_age(now - t)),
                p.what.clone(),
            ])
        });
        let widths = [
            Constraint::Length(11),
            Constraint::Fill(1),
            Constraint::Fill(2),
            Constraint::Length(6),
            Constraint::Fill(4),
        ];
        let head = Style::new().add_modifier(Modifier::BOLD).fg(Color::Yellow);
        let table = Table::new(rows, widths)
            .header(Row::new(["KIND", "NAMESPACE", "NAME", "FOR", "PROBLEM"]).style(head))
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
            KeyCode::Enter | KeyCode::Char('d') => {
                let row = self.table.selected().and_then(|i| self.rows.get(i));
                return row.cloned().map(Act::Open);
            }
            KeyCode::Char(':') => return Some(Act::Command),
            KeyCode::Esc | KeyCode::Char('q') => return Some(Act::Close),
            _ => {}
        }
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse<K: DeserializeOwned>(json: &str) -> K {
        serde_yaml_ng::from_str(json).unwrap()
    }

    #[test]
    fn pods_that_are_merely_starting_or_done_are_not_problems() {
        let now = jiff::Timestamp::now().as_second();
        let at = jiff::Timestamp::now().to_string();
        let what = |json: String| pod(&parse(&json), now).map(|p| p.0);
        let pending = |created: &str| {
            format!(
                r#"{{"metadata": {{"name": "p", "creationTimestamp": "{created}"}}, "status": {{"phase": "Pending",
                "conditions": [{{"type": "PodScheduled", "status": "False", "message": "0/3 nodes"}}]}}}}"#
            )
        };
        assert_eq!(what(pending(&at)), None);
        assert_eq!(
            what(pending("2020-01-01T00:00:00Z")).as_deref(),
            Some("Pending: 0/3 nodes")
        );
        let done = r#"{"metadata": {"name": "p"}, "status": {"phase": "Succeeded",
            "conditions": [{"type": "Ready", "status": "False"}]}}"#;
        assert_eq!(what(done.into()), None);
        let crashing = format!(
            r#"{{"metadata": {{"name": "p", "creationTimestamp": "{at}"}}, "status": {{"phase": "Running", "containerStatuses": [
            {{"name": "c", "ready": false, "restartCount": 3, "image": "x", "imageID": "x", "state": {{"waiting": {{"reason": "CrashLoopBackOff"}}}}}}]}}}}"#
        );
        assert_eq!(what(crashing).as_deref(), Some("CrashLoopBackOff"));
    }

    #[test]
    fn workloads_jobs_and_nodes() {
        let now = jiff::Timestamp::now().as_second();
        let d: Deployment = parse(
            r#"{"status": {"conditions": [{"type": "Progressing", "status": "False", "reason": "ProgressDeadlineExceeded"}]}}"#,
        );
        assert!(deployment(&d, now).is_some());
        let set = |ready: i32, updated: i32, replicas: i32| -> Verdict {
            let s: StatefulSet = parse(&format!(
                r#"{{"spec": {{"replicas": 3, "serviceName": "s", "selector": {{}}, "template": {{}}}},
                "status": {{"replicas": {replicas}, "readyReplicas": {ready}, "updatedReplicas": {updated}}}}}"#
            ));
            stateful_set(&s, now)
        };
        assert_eq!(set(3, 3, 3), None);
        assert_eq!(set(2, 1, 3), None, "rolling");
        assert_eq!(set(2, 3, 3), None, "the unready pod has its own row");
        assert_eq!(set(2, 3, 2).unwrap().0, "2/3 ready");
        assert_eq!(set(0, 0, 0).unwrap().0, "0/3 ready", "cannot create pods");
        let j: Job = parse(
            r#"{"status": {"conditions": [{"type": "Failed", "status": "True", "reason": "BackoffLimitExceeded"}]}}"#,
        );
        assert_eq!(job(&j).unwrap().0, "Failed: BackoffLimitExceeded");
        let n: Node = parse(
            r#"{"status": {"conditions": [{"type": "Ready", "status": "Unknown"}, {"type": "DiskPressure", "status": "True"}]}}"#,
        );
        assert_eq!(node(&n, now).unwrap().0, "NotReady, DiskPressure");
    }

    #[test]
    fn a_set_that_is_briefly_short_of_pods_is_not_a_problem() {
        let row = || Problem {
            kind: "StatefulSet",
            group: "apps",
            plural: "statefulsets",
            namespace: Some("n".into()),
            name: "db".into(),
            what: "3/10 ready".into(),
            since: None,
        };
        let mut short = Short::new();
        let mut seen = |mut rows: Vec<Problem>, now| {
            settle(&mut rows, &mut short, now);
            rows.first().map(|p| p.since)
        };
        assert_eq!(seen(vec![row()], 1000), None);
        assert_eq!(seen(vec![row()], 1000 + GRACE), None);
        assert_eq!(seen(vec![row()], 1001 + GRACE), Some(None));
        assert_eq!(seen(vec![], 1002 + GRACE), None);
        assert_eq!(seen(vec![row()], 1003 + GRACE), None, "it starts over");
    }
}
