//! `:apply`: what a YAML file would change (server-side apply, dry run), then applying it.

use super::*;
use k8s_openapi::serde_json::{self, Value};
use kube::api::{ApiResource, DynamicObject};
use serde_yaml_ng::Value as Yaml;

const MANAGER: &str = "kolombo";
const LIMIT: u64 = 2 * 1024 * 1024;
const CONTEXT_LINES: usize = 3;
/// Above this many line pairs a diff is not worth its memory: both texts are shown whole.
const DIFF_CELLS: usize = 4_000_000;
/// kubectl keeps a whole copy of the object here, secret values included.
const LAST_APPLIED: &str = "kubectl.kubernetes.io/last-applied-configuration";

#[derive(Clone, Copy, PartialEq, Debug)]
pub enum Mark {
    Head,
    Same,
    Added,
    Removed,
    Note,
}

type Shown = (Mark, String);

/// `0644` is a number to kubectl (YAML 1.1) and a string to our parser (YAML 1.2). Only the file
/// modes of volumes are converted: anywhere else such text can be meant as it is, a zip code say.
fn octal_modes(value: &mut Yaml) {
    let octal = |v: &Yaml| {
        let digits = v.as_str().filter(|s| s.starts_with('0'))?;
        u32::from_str_radix(digits, 8).ok()
    };
    match value {
        Yaml::Sequence(items) => items.iter_mut().for_each(octal_modes),
        Yaml::Mapping(map) => {
            let has = |key: &str| map.contains_key(key);
            // an entry of a volume's `items`
            let file = has("path") && (has("key") || has("fieldRef") || has("resourceFieldRef"));
            for (key, v) in map.iter_mut() {
                let mode = key == "defaultMode" || (file && key == "mode");
                match octal(v) {
                    Some(n) if mode => *v = n.into(),
                    _ => octal_modes(v),
                }
            }
        }
        _ => {}
    }
}

/// The objects of a YAML file; a `List` counts as its items.
pub fn documents(text: &str) -> Result<Vec<Value>, String> {
    use serde::Deserialize;
    let mut found = Vec::new();
    for document in serde_yaml_ng::Deserializer::from_str(text) {
        let mut parsed = Yaml::deserialize(document).map_err(|e| e.to_string())?;
        parsed.apply_merge().map_err(|e| e.to_string())?;
        octal_modes(&mut parsed);
        let value = serde_json::to_value(parsed).map_err(|e| e.to_string())?;
        match value {
            Value::Null => {}
            v if v["kind"] == "List" => {
                found.extend(v["items"].as_array().cloned().unwrap_or_default())
            }
            v => found.push(v),
        }
    }
    for v in &found {
        if !(v["apiVersion"].is_string() && v["kind"].is_string()) {
            return Err("a document has no apiVersion or kind".into());
        }
        if !v["metadata"]["name"].is_string() {
            return Err("a document has no metadata.name (generateName cannot be applied)".into());
        }
    }
    if found.is_empty() {
        return Err("no objects in the file".into());
    }
    Ok(found)
}

/// What the server said about `doc`, without the rest of the response around it, one entry per
/// line. An error about the content of a Secret can quote the content, so it is not repeated.
fn why(doc: &Value, e: kube::Error) -> Vec<String> {
    let message = match e {
        // these are about access, the name or who owns a field, not about values
        kube::Error::Api(e)
            if doc["kind"] == "Secret" && !matches!(e.code, 401 | 403 | 404 | 409) =>
        {
            format!(
                "rejected: {} ({}); the details are hidden, they can hold secret values",
                e.reason, e.code
            )
        }
        kube::Error::Api(e) => e.message,
        other => tidy_error(&other.to_string()),
    };
    message.lines().map(sanitize::clean).collect()
}

fn notes(lines: Vec<String>) -> impl Iterator<Item = Shown> {
    lines.into_iter().map(|l| (Mark::Note, l))
}

/// `lines` cut to `width`, so that scrolling counts what is on the screen.
fn wrap(lines: &[Shown], width: usize) -> Vec<Shown> {
    let mut out = Vec::new();
    for (mark, text) in lines {
        let chars: Vec<char> = text.chars().collect();
        if chars.is_empty() {
            out.push((*mark, String::new()));
        }
        out.extend(
            chars
                .chunks(width.max(1))
                .map(|c| (*mark, c.iter().collect())),
        );
    }
    out
}

/// Where one document goes, and how to call it.
struct Target {
    api: Api<DynamicObject>,
    name: String,
    title: String,
}

fn text(v: &Value) -> String {
    sanitize::clean(v.as_str().unwrap_or_default())
}

fn title(doc: &Value) -> String {
    format!("{} {}", text(&doc["kind"]), text(&doc["metadata"]["name"]))
}

fn target(
    client: &Client,
    types: &[resources::ResourceInfo],
    default_ns: &str,
    doc: &Value,
) -> Result<Target, String> {
    let api_version = doc["apiVersion"].as_str().unwrap_or_default();
    let (group, version) = api_version.rsplit_once('/').unwrap_or(("", api_version));
    let kind = doc["kind"].as_str().unwrap_or_default();
    let info = types
        .iter()
        .find(|t| t.group == group && t.kind == kind)
        .ok_or_else(|| {
            format!("the cluster does not serve {api_version} {kind}, or did not answer")
        })?;
    let gvk = GroupVersionKind::gvk(group, version, kind);
    let resource = ApiResource::from_gvk_with_plural(&gvk, &info.name);
    let name = doc["metadata"]["name"].as_str().unwrap_or_default();
    let (api, place) = if info.namespaced {
        let written = doc["metadata"]["namespace"].as_str();
        let ns = written.unwrap_or(default_ns);
        let note = if written.is_none() {
            " (not in the file)"
        } else {
            ""
        };
        (
            Api::namespaced_with(client.clone(), ns, &resource),
            format!("{ns}/{name}{note}"),
        )
    } else {
        (Api::all_with(client.clone(), &resource), name.to_string())
    };
    Ok(Target {
        api,
        name: name.to_string(),
        title: sanitize::clean(&format!("{kind} {place}")),
    })
}

fn params(force: bool, dry_run: bool) -> PatchParams {
    let mut params = PatchParams::apply(MANAGER);
    params.force = force;
    params.dry_run = dry_run;
    params
}

/// Drop what the server changes on its own, so that only the file's effect is left.
/// `get_mut` throughout: indexing would invent keys, and turn an absent object into one.
fn tidy(object: &mut Value) {
    if let Some(o) = object.as_object_mut() {
        o.remove("status");
    }
    if let Some(meta) = object.get_mut("metadata").and_then(Value::as_object_mut) {
        for key in [
            "managedFields",
            "resourceVersion",
            "generation",
            "uid",
            "creationTimestamp",
        ] {
            meta.remove(key);
        }
    }
}

/// A Secret's values never reach the screen; a changed one is only said to be changed.
fn mask(before: &mut Value, after: &mut Value) {
    for object in [&mut *before, &mut *after] {
        let annotations = object
            .get_mut("metadata")
            .and_then(|m| m.get_mut("annotations"));
        if let Some(a) = annotations.and_then(Value::as_object_mut) {
            a.remove(LAST_APPLIED);
        }
    }
    for field in ["data", "stringData"] {
        let old = before.get(field).cloned().unwrap_or_default();
        if let Some(values) = after.get_mut(field).and_then(Value::as_object_mut) {
            for (key, value) in values {
                let changed = old.get(key) != Some(&*value);
                *value = if changed {
                    "<hidden, new value>"
                } else {
                    "<hidden>"
                }
                .into();
            }
        }
        if let Some(values) = before.get_mut(field).and_then(Value::as_object_mut) {
            values.values_mut().for_each(|v| *v = "<hidden>".into());
        }
    }
}

fn yaml(value: &Value) -> Vec<String> {
    if value.is_null() {
        return Vec::new();
    }
    serde_yaml_ng::to_string(value)
        .unwrap_or_default()
        .lines()
        .map(sanitize::clean)
        .collect()
}

/// Line diff with a few lines of context around each change. Empty when nothing differs.
fn diff(old: &[String], new: &[String]) -> Vec<Shown> {
    let (n, m) = (old.len(), new.len());
    let mut all: Vec<Shown> = Vec::new();
    if n.saturating_mul(m) > DIFF_CELLS {
        all.extend(old.iter().map(|l| (Mark::Removed, l.clone())));
        all.extend(new.iter().map(|l| (Mark::Added, l.clone())));
        return if old == new { Vec::new() } else { all };
    }
    // length of the longest common subsequence of every pair of tails
    let mut common = vec![0u32; (n + 1) * (m + 1)];
    let at = |i: usize, j: usize| i * (m + 1) + j;
    for i in (0..n).rev() {
        for j in (0..m).rev() {
            common[at(i, j)] = if old[i] == new[j] {
                common[at(i + 1, j + 1)] + 1
            } else {
                common[at(i + 1, j)].max(common[at(i, j + 1)])
            };
        }
    }
    let (mut i, mut j) = (0, 0);
    while i < n || j < m {
        if i < n && j < m && old[i] == new[j] {
            all.push((Mark::Same, old[i].clone()));
            (i, j) = (i + 1, j + 1);
        } else if i < n && (j == m || common[at(i + 1, j)] >= common[at(i, j + 1)]) {
            all.push((Mark::Removed, old[i].clone()));
            i += 1;
        } else {
            all.push((Mark::Added, new[j].clone()));
            j += 1;
        }
    }
    let changed: Vec<usize> = (0..all.len()).filter(|&i| all[i].0 != Mark::Same).collect();
    let mut shown = Vec::new();
    let mut last: Option<usize> = None;
    for (i, line) in all.into_iter().enumerate() {
        let next = changed.partition_point(|&c| c < i);
        let near = [next.checked_sub(1), Some(next)]
            .into_iter()
            .flatten()
            .filter_map(|k| changed.get(k))
            .any(|&c| c.abs_diff(i) <= CONTEXT_LINES);
        if near {
            if last.is_some_and(|l| l + 1 < i) {
                shown.push((Mark::Note, "...".into()));
            }
            shown.push(line);
            last = Some(i);
        }
    }
    shown
}

fn owned_by_others(e: &kube::core::Status) -> bool {
    let causes = e.details.iter().flat_map(|d| &d.causes);
    e.code == 409
        && causes
            .into_iter()
            .any(|c| c.reason == "FieldManagerConflict")
}

pub struct Preview {
    pub lines: Vec<Shown>,
    pub changes: usize, // objects that would be created or changed, or could not be previewed
    pub conflicts: usize,
}

async fn preview(client: &Client, docs: &[Value], default_ns: &str, force: bool) -> Preview {
    let types = resources::discover(client).await;
    let mut out = Preview {
        lines: Vec::new(),
        changes: 0,
        conflicts: 0,
    };
    for doc in docs {
        let target = match target(client, &types, default_ns, doc) {
            Ok(t) => t,
            Err(e) => {
                // a kind defined by an earlier document of this very file
                out.changes += 1;
                out.lines
                    .push((Mark::Head, format!("{}: cannot preview", title(doc))));
                out.lines.push((Mark::Note, sanitize::clean(&e)));
                continue;
            }
        };
        let live = target.api.get_opt(&target.name).await;
        let tried = target
            .api
            .patch(&target.name, &params(force, true), &Patch::Apply(doc))
            .await;
        match (live, tried) {
            (Ok(live), Ok(after)) => {
                let mut before = live
                    .and_then(|o| serde_json::to_value(o).ok())
                    .unwrap_or(Value::Null);
                let mut after = serde_json::to_value(after).unwrap_or(Value::Null);
                tidy(&mut before);
                tidy(&mut after);
                if doc["kind"] == "Secret" {
                    mask(&mut before, &mut after);
                }
                let lines = diff(&yaml(&before), &yaml(&after));
                let what = match (before.is_null(), lines.is_empty()) {
                    (true, _) => "would be created",
                    (false, true) => "unchanged",
                    (false, false) => "would change",
                };
                out.changes += usize::from(!lines.is_empty());
                out.lines
                    .push((Mark::Head, format!("{}: {what}", target.title)));
                out.lines.extend(lines);
            }
            // any other conflict, such as an old resourceVersion in the file, is not for F to solve
            (_, Err(kube::Error::Api(e))) if owned_by_others(&e) => {
                out.conflicts += 1;
                out.lines.push((
                    Mark::Head,
                    format!("{}: conflict, others own some fields", target.title),
                ));
                out.lines.extend(notes(why(doc, kube::Error::Api(e))));
            }
            (Err(e), _) | (_, Err(e)) => {
                // such as a namespace that an earlier document creates
                out.changes += 1;
                out.lines
                    .push((Mark::Head, format!("{}: cannot preview", target.title)));
                out.lines.extend(notes(why(doc, e)));
            }
        }
    }
    out
}

/// Apply every document in file order. One line per object, failures first in the summary.
async fn apply(
    client: Client,
    docs: Arc<Vec<Value>>,
    default_ns: String,
    force: bool,
) -> Vec<Shown> {
    let mut types = resources::discover(&client).await;
    let mut lines = Vec::new();
    let defines_kinds = docs.iter().any(|d| d["kind"] == "CustomResourceDefinition");
    for doc in docs.iter() {
        let mut found = target(&client, &types, &default_ns, doc);
        // a kind the file has just defined takes a moment to be served
        let tries = if defines_kinds { 10 } else { 1 };
        for attempt in 0..tries {
            if found.is_ok() {
                break;
            }
            if attempt > 0 {
                tokio::time::sleep(std::time::Duration::from_millis(500)).await;
            }
            types = resources::discover(&client).await;
            found = target(&client, &types, &default_ns, doc);
        }
        let (name, failed) = match found {
            Ok(t) => {
                let sent = t
                    .api
                    .patch(&t.name, &params(force, false), &Patch::Apply(doc))
                    .await;
                (t.title, sent.err().map(|e| why(doc, e)))
            }
            Err(e) => (title(doc), Some(vec![sanitize::clean(&e)])),
        };
        match failed {
            None => lines.push((Mark::Added, format!("{name}: applied"))),
            Some(said) => {
                let mut said = said.into_iter();
                let first = said.next().unwrap_or_default();
                lines.push((Mark::Removed, format!("{name}: {first}")));
                lines.extend(said.map(|l| (Mark::Note, l)));
            }
        }
    }
    lines
}

fn summary(results: &[Shown]) -> String {
    let failed: Vec<&str> = results
        .iter()
        .filter(|r| r.0 == Mark::Removed)
        .map(|r| r.1.as_str())
        .collect();
    let done = results.iter().filter(|r| r.0 == Mark::Added).count();
    match failed.first() {
        None => format!("applied {done} of {done}"),
        Some(first) => format!(
            "apply failed for {} of {}: {first}",
            failed.len(),
            done + failed.len()
        ),
    }
}

enum State {
    Loading,
    Ready(Arc<Preview>),
    Applying,
    Done(Vec<Shown>),
}

pub enum Act {
    Close,
    Confirm { changes: usize, force: bool },
}

pub struct ApplyView {
    pub file: String,
    client: Client,
    rt: tokio::runtime::Handle,
    default_ns: String,
    docs: Arc<Vec<Value>>, // read once: what is applied is what was previewed
    force: bool,
    state: Arc<Mutex<State>>,
    task: Option<tokio::task::JoinHandle<()>>,
    scroll: usize,
    height: usize,
}

impl Drop for ApplyView {
    fn drop(&mut self) {
        if let Some(t) = &self.task {
            t.abort(); // the preview only: an apply runs on as an operation
        }
    }
}

/// The file's text, with `~/` for the home directory.
pub fn read(path: &str) -> Result<String, String> {
    let full = match path.strip_prefix("~/") {
        Some(rest) => std::env::var("HOME").map_or(path.into(), |home| format!("{home}/{rest}")),
        None => path.to_string(),
    };
    let meta = std::fs::metadata(&full).map_err(|e| e.to_string())?;
    if !meta.is_file() || meta.len() > LIMIT {
        return Err("not a file of at most 2 MiB".into());
    }
    std::fs::read_to_string(&full).map_err(|e| e.to_string())
}

impl ApplyView {
    pub fn open(
        rt: &tokio::runtime::Handle,
        client: &Client,
        path: &str,
        namespace: Option<String>,
    ) -> Result<Self, String> {
        let docs = documents(&read(path)?)?;
        let file = path.rsplit('/').next().unwrap_or(path).to_string();
        let mut view = Self {
            file: sanitize::clean(&file),
            client: client.clone(),
            rt: rt.clone(),
            default_ns: namespace.unwrap_or_else(|| client.default_namespace().to_string()),
            docs: Arc::new(docs),
            force: false,
            state: Arc::new(Mutex::new(State::Loading)),
            task: None,
            scroll: 0,
            height: 1,
        };
        view.plan();
        Ok(view)
    }

    fn plan(&mut self) {
        if let Some(t) = self.task.take() {
            t.abort();
        }
        self.state = Arc::new(Mutex::new(State::Loading));
        self.scroll = 0;
        let (client, docs, ns) = (
            self.client.clone(),
            self.docs.clone(),
            self.default_ns.clone(),
        );
        let (out, force) = (self.state.clone(), self.force);
        self.task = Some(self.rt.spawn(async move {
            let preview = preview(&client, &docs, &ns, force).await;
            *out.lock().unwrap() = State::Ready(Arc::new(preview));
        }));
    }

    /// The work of applying, to run as an operation so that quitting asks first.
    pub fn start(&mut self) -> impl Future<Output = String> + Send + 'static {
        let state = self.state.clone();
        *state.lock().unwrap() = State::Applying;
        let work = apply(
            self.client.clone(),
            self.docs.clone(),
            self.default_ns.clone(),
            self.force,
        );
        async move {
            let results = work.await;
            let line = summary(&results);
            *state.lock().unwrap() = State::Done(results);
            line
        }
    }

    pub fn render(&mut self, frame: &mut Frame, area: Rect, status: &str) {
        let state = self.state.lock().unwrap();
        let (lines, note): (&[Shown], &str) = match &*state {
            State::Loading => (&[], "asking the server what would change..."),
            State::Applying => (&[], "applying..."),
            State::Ready(p) if p.changes == 0 && p.conflicts == 0 => {
                (&p.lines, "nothing would change")
            }
            State::Ready(p) if p.conflicts > 0 && !self.force => (
                &p.lines,
                "Enter applies, F takes the conflicting fields over",
            ),
            State::Ready(p) => (&p.lines, "Enter applies"),
            State::Done(results) => (results, "done"),
        };
        let footer = if status.is_empty() { note } else { status };
        let force = if self.force {
            " - taking over fields"
        } else {
            ""
        };
        let block = Block::bordered()
            .title(format!(" Apply {}{force} ", self.file))
            .title_bottom(format!(" {footer} "));
        self.height = area.height.saturating_sub(2).max(1) as usize;
        let lines = wrap(lines, area.width.saturating_sub(4) as usize);
        self.scroll = self.scroll.min(lines.len().saturating_sub(self.height));
        let shown: Vec<Line> = if lines.is_empty() {
            vec![Line::raw(note.to_string())]
        } else {
            lines
                .iter()
                .skip(self.scroll)
                .take(self.height)
                .map(|(mark, text)| {
                    let (prefix, style) = match mark {
                        Mark::Head => ("", Style::new().add_modifier(Modifier::BOLD)),
                        Mark::Same => ("  ", Style::new()),
                        Mark::Added => ("+ ", Style::new().fg(Color::Green)),
                        Mark::Removed => ("- ", Style::new().fg(Color::Red)),
                        Mark::Note => ("  ", Style::new().fg(theme::DIM)),
                    };
                    Line::styled(format!("{prefix}{text}"), style)
                })
                .collect()
        };
        frame.render_widget(Paragraph::new(shown).block(block), area);
    }

    pub fn handle_key(&mut self, key: KeyEvent) -> Option<Act> {
        let half = (self.height / 2).max(1);
        let ctrl = key.modifiers.contains(KeyModifiers::CONTROL);
        match key.code {
            KeyCode::Char('j') | KeyCode::Down => self.scroll += 1,
            KeyCode::Char('k') | KeyCode::Up => self.scroll = self.scroll.saturating_sub(1),
            KeyCode::Char('d') if ctrl => self.scroll += half,
            KeyCode::Char('u') if ctrl => self.scroll = self.scroll.saturating_sub(half),
            KeyCode::Char('g') => self.scroll = 0,
            KeyCode::Char('G') => self.scroll = usize::MAX / 2,
            KeyCode::Char('F') => {
                let conflicts =
                    matches!(&*self.state.lock().unwrap(), State::Ready(p) if p.conflicts > 0);
                if conflicts && !self.force {
                    self.force = true;
                    self.plan();
                }
            }
            KeyCode::Enter => {
                if let State::Ready(p) = &*self.state.lock().unwrap()
                    && p.changes + p.conflicts > 0
                {
                    return Some(Act::Confirm {
                        changes: self.docs.len(),
                        force: self.force,
                    });
                }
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

    #[test]
    fn an_absent_object_stays_absent() {
        let (mut before, mut after) = (Value::Null, serde_json::json!({"data": {"a": "x"}}));
        tidy(&mut before);
        tidy(&mut after);
        mask(&mut before, &mut after);
        assert!(before.is_null(), "{before}");
        assert!(after.get("stringData").is_none(), "{after}");
    }

    #[test]
    fn a_file_is_its_objects() {
        let docs = documents(
            "apiVersion: v1\nkind: Namespace\nmetadata: {name: a}\n---\n---\napiVersion: v1\nkind: List\nitems:\n- {apiVersion: v1, kind: ConfigMap, metadata: {name: c}}\n",
        )
        .unwrap();
        assert_eq!(docs.len(), 2);
        assert!(documents("kind: ConfigMap\nmetadata: {name: x}").is_err());
        assert!(documents("apiVersion: v1\nkind: Pod\nmetadata: {generateName: x}").is_err());
        assert!(documents("").is_err());
    }

    #[test]
    fn a_diff_shows_changes_with_a_little_context() {
        let old: Vec<String> = (0..20).map(|i| format!("l{i}")).collect();
        let mut new = old.clone();
        new[10] = "changed".into();
        let shown = diff(&old, &new);
        let marks: Vec<Mark> = shown.iter().map(|l| l.0).collect();
        assert_eq!(marks.iter().filter(|m| **m == Mark::Same).count(), 6);
        assert!(shown.contains(&(Mark::Removed, "l10".into())));
        assert!(shown.contains(&(Mark::Added, "changed".into())));
        assert!(diff(&old, &old).is_empty());
    }

    #[test]
    fn secret_values_are_never_shown() {
        let mut before = serde_json::json!({"data": {"a": "b2xk", "b": "c2FtZQ=="},
            "metadata": {"annotations": {LAST_APPLIED: "b2xk"}}});
        let mut after = serde_json::json!({"data": {"a": "bmV3", "b": "c2FtZQ=="}});
        mask(&mut before, &mut after);
        let text = format!("{before}{after}");
        assert!(!text.contains("b2xk") && !text.contains("bmV3") && !text.contains("c2Ft"));
        assert_ne!(after["data"]["a"], after["data"]["b"]);
    }

    #[test]
    fn long_and_empty_lines_keep_every_character() {
        let lines = vec![
            (Mark::Note, "abcdef".to_string()),
            (Mark::Same, String::new()),
        ];
        let rows: Vec<String> = wrap(&lines, 4).into_iter().map(|r| r.1).collect();
        assert_eq!(rows, ["abcd", "ef", ""]);
    }

    #[test]
    fn a_file_is_read_as_kubectl_reads_it() {
        let docs = documents(
            r#"
apiVersion: v1
kind: Pod
metadata: {name: a, labels: &l {app: web}, annotations: {<<: *l, zip: 01234}}
spec:
  volumes:
  - secret: {defaultMode: 0644, items: [{key: k, path: p, mode: 0400}]}
  - configMap: {defaultMode: 420}
  files: [{path: /etc/x, mode: "0644"}]
"#,
        )
        .unwrap();
        let (meta, spec) = (&docs[0]["metadata"], &docs[0]["spec"]);
        assert_eq!(
            meta["annotations"],
            serde_json::json!({"app": "web", "zip": "01234"})
        );
        assert_eq!(spec["volumes"][0]["secret"]["defaultMode"], 420);
        assert_eq!(spec["volumes"][0]["secret"]["items"][0]["mode"], 256);
        assert_eq!(spec["volumes"][1]["configMap"]["defaultMode"], 420);
        assert_eq!(spec["files"][0]["mode"], "0644", "not a volume");
    }

    #[tokio::test]
    async fn an_error_never_shows_the_value_of_a_secret() {
        let answer = |uri: &str| {
            Some(match uri.split('?').next().unwrap() {
                "/api/v1" => (200, r#"{"kind": "APIResourceList", "groupVersion": "v1", "resources": [{"name": "secrets", "singularName": "secret", "namespaced": true, "kind": "Secret", "verbs": ["list", "watch"]}]}"#.to_string()),
                "/apis" => (200, r#"{"kind": "APIGroupList", "groups": []}"#.to_string()),
                _ => crate::fake::status(500, "expected string, got 12345"),
            })
        };
        let docs = documents(
            "apiVersion: v1\nkind: Secret\nmetadata: {name: s}\nstringData: {password: 12345}",
        )
        .unwrap();
        let text = |lines: Vec<Shown>| {
            lines
                .into_iter()
                .map(|l| l.1)
                .collect::<Vec<_>>()
                .join("\n")
        };
        let before = preview(&crate::fake::client(answer), &docs, "default", false).await;
        let sent = apply(
            crate::fake::client(answer),
            Arc::new(docs),
            "default".into(),
            false,
        )
        .await;
        for said in [text(before.lines), text(sent)] {
            assert!(
                said.contains("rejected") && !said.contains("12345"),
                "{said}"
            );
        }
    }

    #[tokio::test]
    async fn an_object_is_sent_in_the_version_of_the_file() {
        use crate::resources::tests::{CORE, served};
        let sent = Arc::new(std::sync::Mutex::new(Vec::new()));
        let seen = sent.clone();
        let client = crate::fake::recording(move |method, uri, _| {
            if method == "PATCH" {
                seen.lock().unwrap().push(uri.to_string());
            }
            Some(served(uri, (200, CORE.into())))
        });
        let docs =
            documents("apiVersion: gw.io/v1alpha2\nkind: HTTPRoute\nmetadata: {name: r}").unwrap();
        apply(client, Arc::new(docs), "default".into(), false).await;
        let sent = sent.lock().unwrap();
        assert!(
            sent[0].starts_with("/apis/gw.io/v1alpha2/namespaces/default/httproutes/r"),
            "{sent:?}"
        );
    }

    #[test]
    fn only_owned_fields_can_be_taken_over() {
        let conflict = |details: &str| {
            let json = format!(r#"{{"code": 409, "reason": "Conflict", "message": "m"{details}}}"#);
            owned_by_others(&serde_json::from_str(&json).unwrap())
        };
        assert!(conflict(
            r#", "details": {"causes": [{"reason": "FieldManagerConflict", "message": "m", "field": ".data.a"}]}"#
        ));
        assert!(!conflict(""), "an old resourceVersion");
    }
}
