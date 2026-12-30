//! Helm releases, read the way `helm list` does: from the `owner=helm` Secrets in each namespace.
//! Each revision is one Secret whose `release` value is base64(gzip(JSON)); only the newest revision
//! of each release is decoded.

use crate::tree_view::Source;
use base64::{Engine, engine::general_purpose::STANDARD};
use flate2::read::GzDecoder;
use k8s_openapi::{api::core::v1::Secret, jiff, serde_json::Value};
use kube::{Api, Client, ResourceExt, api::ListParams};
use ratatui::{
    Frame,
    crossterm::event::{KeyCode, KeyEvent},
    layout::{Constraint, Rect},
    style::{Color, Modifier, Style},
    text::{Line, Span},
    widgets::{Block, Cell, Row, Table, TableState},
};
use std::{
    collections::HashMap,
    io::Read,
    sync::{Arc, Mutex},
    time::Duration,
};

#[derive(Clone, Debug, Default, PartialEq)]
pub struct Release {
    pub name: String,
    pub ns: String,
    pub revision: u32,
    pub status: String,
    pub chart: String, // name-version
    pub app_version: String,
    pub updated: i64, // seconds since epoch
    pub manifest: String,
    pub values: Value, // what the user supplied (helm -f / --set)
}

/// A Secret holds 1 MiB at most, but a gzip that size can unpack to a thousand times more.
const MAX_RELEASE: u64 = 64 << 20;

/// Payload of a release Secret to JSON: undo the Secret's own base64 (already done by the API types),
/// Helm's base64, then gzip.
pub fn decode(raw: &[u8]) -> Result<Value, String> {
    let packed = STANDARD.decode(raw).map_err(|e| format!("base64: {e}"))?;
    let json = if packed.starts_with(&[0x1f, 0x8b]) {
        let mut out = Vec::new();
        GzDecoder::new(packed.as_slice())
            .take(MAX_RELEASE + 1)
            .read_to_end(&mut out)
            .map_err(|e| format!("gzip: {e}"))?;
        if out.len() as u64 > MAX_RELEASE {
            return Err("larger than 64 MiB unpacked".into());
        }
        out
    } else {
        packed
    };
    k8s_openapi::serde_json::from_slice(&json).map_err(|e| format!("json: {e}"))
}

fn text(v: &Value) -> String {
    v.as_str().unwrap_or_default().to_string()
}

/// A release that cannot be read still exists: show what the labels of its Secret say.
fn release_from(secret: &Secret) -> Release {
    let raw = secret.data.as_ref().and_then(|d| d.get("release"));
    let r = match raw.map_or(Err("no release data".into()), |raw| decode(&raw.0)) {
        Ok(r) => r,
        Err(why) => {
            return Release {
                name: secret.labels().get("name").cloned().unwrap_or_default(),
                ns: secret.namespace().unwrap_or_default(),
                revision: revision_label(secret),
                status: "unreadable".into(),
                chart: crate::sanitize::clean(&why),
                updated: crate::created_secs(&secret.metadata),
                ..Default::default()
            };
        }
    };
    let meta = &r["chart"]["metadata"];
    let updated = r["info"]["last_deployed"]
        .as_str()
        .and_then(|t| t.parse::<jiff::Timestamp>().ok())
        .map(|t| t.as_second());
    Release {
        name: text(&r["name"]),
        ns: secret.namespace().unwrap_or_default(),
        revision: r["version"].as_u64().unwrap_or(0) as u32,
        status: text(&r["info"]["status"]),
        chart: format!("{}-{}", text(&meta["name"]), text(&meta["version"])),
        app_version: text(&meta["appVersion"]),
        updated: updated.unwrap_or_else(|| crate::created_secs(&secret.metadata)),
        manifest: text(&r["manifest"]),
        values: r["config"].clone(),
    }
}

fn revision_label(s: &Secret) -> u32 {
    s.labels()
        .get("version")
        .and_then(|v| v.parse().ok())
        .unwrap_or(0)
}

/// All revisions of one release, newest first.
fn revisions(secrets: &[Secret], namespace: &str, name: &str) -> Vec<Release> {
    let mut out: Vec<Release> = secrets
        .iter()
        .filter(|s| {
            s.namespace().as_deref() == Some(namespace)
                && s.labels().get("name").is_some_and(|n| n == name)
        })
        .map(release_from)
        .collect();
    out.sort_by_key(|r| std::cmp::Reverse(r.revision));
    out
}

fn rollback_args(context: Option<&str>, namespace: &str, name: &str, revision: u32) -> Vec<String> {
    let mut args = vec![
        "rollback".to_string(),
        "--namespace".into(),
        namespace.into(),
    ];
    if let Some(context) = context {
        args.extend(["--kube-context".into(), context.into()]);
    }
    // after `--` nothing is read as an option
    args.extend(["--".into(), name.into(), revision.to_string()]);
    args
}

/// `helm rollback`, so that hooks and the release record are Helm's own work.
pub async fn rollback(
    context: Option<String>,
    namespace: String,
    name: String,
    revision: u32,
) -> String {
    let args = rollback_args(context.as_deref(), &namespace, &name, revision);
    let run = tokio::task::spawn_blocking(move || {
        use std::os::unix::process::CommandExt;
        std::process::Command::new("helm")
            .args(args)
            .process_group(0) // a Ctrl+C meant for a plugin must not stop it half way
            .stdin(std::process::Stdio::null())
            .output()
    });
    match run.await {
        Ok(Ok(out)) if out.status.success() => {
            format!("{name} rolled back to revision {revision}")
        }
        Ok(Ok(out)) => {
            let error = String::from_utf8_lossy(&out.stderr);
            format!(
                "rollback of {name} failed: {}",
                crate::sanitize::clean(error.trim())
            )
        }
        Ok(Err(e)) if e.kind() == std::io::ErrorKind::NotFound => {
            "rollback failed: helm not found in PATH".into()
        }
        Ok(Err(e)) => format!("rollback failed: cannot run helm: {e}"),
        Err(e) => format!("rollback failed: {e}"),
    }
}

/// Say what to do about a refused listing, instead of showing the bare API error.
fn list_error(e: &kube::Error, namespace: Option<&str>) -> String {
    match (e, namespace) {
        (kube::Error::Api(status), None) if status.code == 403 => {
            "not allowed to list Secrets cluster-wide: pick a namespace (Ctrl+n), then open :helm again"
                .into()
        }
        (kube::Error::Api(status), Some(ns)) if status.code == 403 => {
            format!("not allowed to list Secrets in namespace {ns}")
        }
        _ => e.to_string(),
    }
}

/// The newest revision of each release (by the `version` label), decoded, sorted by namespace and name.
pub fn latest(secrets: &[Secret]) -> Vec<Release> {
    let mut newest: HashMap<(String, String), &Secret> = HashMap::new();
    for s in secrets {
        let key = (
            s.namespace().unwrap_or_default(),
            s.labels().get("name").cloned().unwrap_or_default(),
        );
        if newest
            .get(&key)
            .is_none_or(|old| revision_label(old) < revision_label(s))
        {
            newest.insert(key, s);
        }
    }
    let mut out: Vec<Release> = newest.values().map(|s| release_from(s)).collect();
    out.sort_by(|a, b| (&a.ns, &a.name).cmp(&(&b.ns, &b.name)));
    out
}

/// Every Secret of `api` that holds a release, or None when nothing changed since `seen`: the
/// payloads can be many megabytes, so a poll that finds nothing new reads the metadata only.
async fn changed(
    api: &Api<Secret>,
    seen: &mut Vec<(String, String, String)>,
) -> Result<Option<Vec<Secret>>, kube::Error> {
    let params = ListParams::default().labels("owner=helm");
    let metadata = crate::list_all(&params, |p| {
        let api = api.clone();
        async move { api.list_metadata(&p).await }
    });
    let mut now: Vec<_> = metadata
        .await?
        .into_iter()
        .map(|s| {
            let version = s.resource_version().unwrap_or_default();
            (s.namespace().unwrap_or_default(), s.name_any(), version)
        })
        .collect();
    now.sort();
    if now == *seen {
        return Ok(None);
    }
    let params = params.limit(50); // up to 1 MiB each
    let secrets = crate::list_all(&params, |p| {
        let api = api.clone();
        async move { api.list(&p).await }
    });
    let secrets = secrets.await?;
    *seen = now;
    Ok(Some(secrets))
}

#[derive(Default)]
struct Snapshot {
    ready: bool,
    error: Option<String>,
    releases: Arc<Vec<Release>>, // a frame clones the pointer, not the manifests
    secrets: Arc<Vec<Secret>>,   // every revision, decoded only when a history is opened
}

fn status_color(s: &str) -> Color {
    match s {
        "deployed" => Color::Green,
        "failed" | "unreadable" => Color::Red,
        "superseded" | "uninstalled" => crate::theme::DIM,
        _ => Color::Yellow, // pending-install, pending-upgrade, uninstalling...
    }
}

pub enum Act {
    Close,
    Command,
    Tree(Source),
    Values(String, Value), // release name, the user-supplied values as JSON
    Rollback {
        namespace: String,
        name: String,
        revision: u32,
    },
}

pub struct HelmView {
    snap: Arc<Mutex<Snapshot>>,
    task: tokio::task::JoinHandle<()>,
    table: TableState,
    selected: Option<(String, String)>, // (namespace, name): the highlight survives a refresh
    history: Option<(Vec<Release>, TableState)>, // `H`: revisions of the highlighted release
}

impl Drop for HelmView {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl HelmView {
    /// `namespace` is the fallback when listing Secrets cluster-wide is forbidden.
    pub fn open(rt: &tokio::runtime::Handle, client: &Client, namespace: Option<&str>) -> Self {
        let snap = Arc::new(Mutex::new(Snapshot::default()));
        let (out, client, namespace) = (snap.clone(), client.clone(), namespace.map(String::from));
        let task = rt.spawn(async move {
            let all: Api<Secret> = Api::all(client.clone());
            let mut seen = Vec::new();
            loop {
                let mut found = changed(&all, &mut seen).await;
                // Not allowed to list Secrets cluster-wide: fall back to the namespace the user is in.
                if let (Err(kube::Error::Api(status)), Some(ns)) = (&found, &namespace)
                    && status.code == 403
                {
                    let one = Api::<Secret>::namespaced(client.clone(), ns);
                    found = changed(&one, &mut seen).await;
                }
                match found {
                    // decoding gunzips every newest revision: keep it off the UI thread
                    Ok(Some(secrets)) => {
                        let secrets = Arc::new(secrets);
                        let decode = secrets.clone();
                        let releases = tokio::task::spawn_blocking(move || latest(&decode))
                            .await
                            .unwrap_or_default();
                        *out.lock().unwrap() = Snapshot {
                            ready: true,
                            error: None,
                            releases: Arc::new(releases),
                            secrets,
                        };
                    }
                    Ok(None) => {
                        let mut snap = out.lock().unwrap();
                        snap.ready = true;
                        snap.error = None;
                    }
                    // what was found before stays, and the highlight with it
                    Err(e) => {
                        let mut snap = out.lock().unwrap();
                        snap.ready = true;
                        snap.error = Some(list_error(&e, namespace.as_deref()));
                    }
                }
                tokio::time::sleep(Duration::from_secs(crate::POLL_SECS)).await;
            }
        });
        Self {
            snap,
            task,
            table: TableState::default(),
            selected: None,
            history: None,
        }
    }

    pub fn in_history(&self) -> bool {
        self.history.is_some()
    }

    fn index(&self, rels: &[Release]) -> usize {
        self.selected
            .as_ref()
            .and_then(|(ns, n)| rels.iter().position(|r| &r.ns == ns && &r.name == n))
            .unwrap_or(0)
    }

    fn step(&mut self, delta: isize) {
        let rels = self.snap.lock().unwrap().releases.clone();
        let to = (self.index(&rels) as isize + delta)
            .clamp(0, rels.len().saturating_sub(1) as isize) as usize;
        self.selected = rels.get(to).map(|r| (r.ns.clone(), r.name.clone()));
    }

    fn history_key(&mut self, key: KeyEvent) -> Option<Act> {
        let (revisions, table) = self.history.as_mut()?;
        let last = revisions.len().saturating_sub(1);
        let at = table.selected().unwrap_or(0).min(last);
        match key.code {
            KeyCode::Esc | KeyCode::Char('q') => self.history = None,
            KeyCode::Char(':') => return Some(Act::Command),
            KeyCode::Char('j') | KeyCode::Down => table.select(Some((at + 1).min(last))),
            KeyCode::Char('k') | KeyCode::Up => table.select(Some(at.saturating_sub(1))),
            KeyCode::Char('g') => table.select(Some(0)),
            KeyCode::Char('G') => table.select(Some(last)),
            // the first row is the revision in place
            KeyCode::Enter if at > 0 => {
                let r = &revisions[at];
                let act = Act::Rollback {
                    namespace: r.ns.clone(),
                    name: r.name.clone(),
                    revision: r.revision,
                };
                return Some(act);
            }
            _ => {}
        }
        None
    }

    /// Back to the list, where the outcome of a rollback shows up.
    pub fn close_history(&mut self) {
        self.history = None;
    }

    pub fn handle_key(&mut self, key: KeyEvent) -> Option<Act> {
        if self.history.is_some() {
            return self.history_key(key);
        }
        match key.code {
            KeyCode::Char('H') => {
                let (rels, secrets) = {
                    let s = self.snap.lock().unwrap();
                    (s.releases.clone(), s.secrets.clone())
                };
                let r = rels.get(self.index(&rels))?;
                let found = revisions(&secrets, &r.ns, &r.name);
                self.history = Some((found, TableState::default().with_selected(Some(0))));
            }
            KeyCode::Esc | KeyCode::Char('q') => return Some(Act::Close),
            KeyCode::Char(':') => return Some(Act::Command),
            KeyCode::Char('j') | KeyCode::Down => self.step(1),
            KeyCode::Char('k') | KeyCode::Up => self.step(-1),
            KeyCode::Char('g') => self.step(isize::MIN / 2),
            KeyCode::Char('G') => self.step(isize::MAX / 2),
            KeyCode::Enter | KeyCode::Char('y') => {
                let rels = self.snap.lock().unwrap().releases.clone();
                let r = rels.get(self.index(&rels))?;
                return Some(if key.code == KeyCode::Enter {
                    Act::Tree(Source::Helm {
                        ns: r.ns.clone(),
                        name: r.name.clone(),
                        chart: r.chart.clone(),
                        status: r.status.clone(),
                        revision: r.revision,
                        manifest: r.manifest.clone(),
                    })
                } else {
                    Act::Values(format!("{}/{} values", r.ns, r.name), r.values.clone())
                });
            }
            _ => {}
        }
        None
    }

    pub fn render(&mut self, frame: &mut Frame, area: Rect, status: &str) {
        let dim = Style::new().fg(crate::theme::DIM);
        let (releases, error, ready) = {
            let s = self.snap.lock().unwrap();
            (s.releases.clone(), s.error.clone(), s.ready)
        };
        if !ready {
            return crate::spinner::render(frame, area, "loading helm releases…");
        }
        let now = jiff::Timestamp::now().as_second();
        if let Some((revisions, table)) = &mut self.history {
            let rows = revisions.iter().enumerate().map(|(i, r)| {
                Row::new(vec![
                    Cell::from(r.revision.to_string()),
                    Cell::from(Span::styled(
                        r.status.clone(),
                        Style::new().fg(status_color(&r.status)),
                    )),
                    Cell::from(r.chart.clone()),
                    Cell::from(r.app_version.clone()),
                    Cell::from(crate::format_age(now - r.updated)),
                    Cell::from(if i == 0 { "current" } else { "" }),
                ])
            });
            let widths = [
                Constraint::Length(4),
                Constraint::Length(16),
                Constraint::Fill(2),
                Constraint::Length(14),
                Constraint::Length(7),
                Constraint::Length(7),
            ];
            let of = revisions.first().map_or(String::new(), |r| {
                crate::sanitize::clean(&format!("{}/{}", r.ns, r.name))
            });
            let mut block = Block::bordered()
                .border_style(dim)
                .title(format!(" History of {of} "));
            if !status.is_empty() {
                block = block.title_bottom(Line::from(format!(" {status} ")).right_aligned());
            }
            let shown = Table::new(rows, widths)
                .header(
                    Row::new(["REV", "STATUS", "CHART", "APP VERSION", "UPDATED", ""]).style(dim),
                )
                .block(block)
                .row_highlight_style(Style::new().add_modifier(Modifier::REVERSED));
            return frame.render_stateful_widget(shown, area, table);
        }
        let rows: Vec<Row> = releases
            .iter()
            .map(|r| {
                Row::new(vec![
                    Cell::from(r.name.clone()),
                    Cell::from(r.ns.clone()),
                    Cell::from(r.revision.to_string()),
                    Cell::from(Span::styled(
                        r.status.clone(),
                        Style::new().fg(status_color(&r.status)),
                    )),
                    Cell::from(r.chart.clone()),
                    Cell::from(r.app_version.clone()),
                    Cell::from(crate::format_age(now - r.updated)),
                ])
            })
            .collect();
        let widths = [
            Constraint::Fill(2),
            Constraint::Fill(1),
            Constraint::Length(4),
            Constraint::Length(16),
            Constraint::Fill(2),
            Constraint::Length(14),
            Constraint::Length(7),
        ];
        let header = Row::new([
            "NAME",
            "NAMESPACE",
            "REV",
            "STATUS",
            "CHART",
            "APP VERSION",
            "UPDATED",
        ])
        .style(dim);
        let mut title = format!(" Helm releases ({}) ", releases.len());
        if let Some(e) = &error {
            let old = match releases.len() {
                0 => String::new(),
                n => format!(" ({n}, not up to date)"),
            };
            title = format!(" Helm releases{old} · cannot list secrets: {e} ");
        }
        let mut block = Block::bordered().border_style(dim).title(title);
        if !status.is_empty() {
            block = block.title_bottom(Line::from(format!(" {status} ")).right_aligned());
        }
        let at = self.index(&releases);
        self.selected = releases.get(at).map(|r| (r.ns.clone(), r.name.clone()));
        self.table.select((!releases.is_empty()).then_some(at));
        let table = Table::new(rows, widths)
            .header(header)
            .block(block)
            .row_highlight_style(Style::new().add_modifier(Modifier::REVERSED));
        frame.render_stateful_widget(table, area, &mut self.table);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use flate2::{Compression, write::GzEncoder};
    use std::io::Write;

    /// What Helm stores: base64(gzip(json)), then the API base64s the Secret value once more.
    fn secret(ns: &str, name: &str, version: u32, status: &str, chart_version: &str) -> Secret {
        let json = format!(
            r#"{{"name": "{name}", "version": {version}, "manifest": "kind: Service\nmetadata:\n  name: web\n", "config": {{"replicas": 2}},
                "info": {{"status": "{status}", "last_deployed": "2026-01-01T00:00:00Z"}},
                "chart": {{"metadata": {{"name": "shop", "version": "{chart_version}", "appVersion": "9.9"}}}}}}"#
        );
        let mut gz = GzEncoder::new(Vec::new(), Compression::default());
        gz.write_all(json.as_bytes()).unwrap();
        let inner = STANDARD.encode(gz.finish().unwrap());
        let outer = STANDARD.encode(inner);
        serde_yaml_ng::from_str(&format!(
            r#"{{"metadata": {{"name": "sh.helm.release.v1.{name}.v{version}", "namespace": "{ns}", "labels": {{"owner": "helm", "name": "{name}", "version": "{version}", "status": "{status}"}}}},
                "type": "helm.sh/release.v1", "data": {{"release": "{outer}"}}}}"#
        ))
        .unwrap()
    }

    #[test]
    fn decodes_the_release_payload_and_keeps_only_the_newest_revision() {
        let secrets = vec![
            secret("shop", "shop", 1, "superseded", "1.0.0"),
            secret("shop", "shop", 3, "deployed", "1.2.0"),
            secret("shop", "shop", 2, "superseded", "1.1.0"),
            secret("other", "db", 1, "failed", "0.1.0"),
        ];
        let rels = latest(&secrets);
        assert_eq!(rels.len(), 2);
        let shop = rels.iter().find(|r| r.name == "shop").unwrap();
        assert_eq!(
            (
                shop.revision,
                shop.status.as_str(),
                shop.chart.as_str(),
                shop.app_version.as_str()
            ),
            (3, "deployed", "shop-1.2.0", "9.9")
        );
        assert_eq!(shop.updated, 1767225600);
        assert!(shop.manifest.contains("kind: Service"));
        assert_eq!(shop.values["replicas"], 2);
        assert_eq!(rels[0].ns, "other"); // sorted by namespace
        assert!(decode(b"!!not base64").is_err());
    }

    #[test]
    fn forbidden_listing_says_what_to_do() {
        let forbidden = |code| {
            kube::Error::Api(Box::new(
                kube::core::Status::failure("denied", "Forbidden").with_code(code),
            ))
        };
        assert!(list_error(&forbidden(403), None).contains("pick a namespace"));
        assert!(list_error(&forbidden(403), Some("a")).contains("namespace a"));
        assert!(!list_error(&forbidden(500), None).contains("pick a namespace"));
    }

    #[test]
    fn history_lists_every_revision_and_offers_only_older_ones() {
        let secrets = vec![
            secret("shop", "shop", 1, "superseded", "1.0.0"),
            secret("shop", "shop", 2, "deployed", "1.1.0"),
            secret("shop", "other", 7, "deployed", "1.0.0"),
        ];
        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let mut view = HelmView {
            snap: Arc::new(Mutex::new(Snapshot {
                ready: true,
                error: None,
                releases: Arc::new(latest(&secrets)),
                secrets: Arc::new(secrets),
            })),
            task: rt.spawn(async {}),
            table: TableState::default(),
            selected: Some(("shop".into(), "shop".into())),
            history: None,
        };
        let press = |view: &mut HelmView, code| view.handle_key(KeyEvent::from(code));
        press(&mut view, KeyCode::Char('H'));
        assert!(
            press(&mut view, KeyCode::Enter).is_none(),
            "current revision"
        );
        press(&mut view, KeyCode::Char('j'));
        assert!(matches!(
            press(&mut view, KeyCode::Enter),
            Some(Act::Rollback { revision: 1, name, .. }) if name == "shop"
        ));
        press(&mut view, KeyCode::Esc);
        assert!(!view.in_history());
        assert_eq!(
            rollback_args(Some("prod"), "shop", "-x", 1).join(" "),
            "rollback --namespace shop --kube-context prod -- -x 1"
        );
    }

    #[test]
    fn a_release_that_cannot_be_read_is_still_listed() {
        let mut broken = secret("shop", "shop", 4, "deployed", "1.0.0");
        broken.data.as_mut().unwrap().get_mut("release").unwrap().0 = b"!!".to_vec();
        let secrets = [secret("shop", "shop", 3, "superseded", "1.0.0"), broken];
        let shop = latest(&secrets).remove(0);
        assert_eq!(
            (shop.name.as_str(), shop.revision, shop.status.as_str()),
            ("shop", 4, "unreadable")
        );
        assert!(shop.chart.contains("base64"), "{}", shop.chart);
    }

    #[tokio::test(start_paused = true)]
    async fn payloads_are_read_again_only_after_a_change_and_survive_a_failed_poll() {
        let state = Arc::new(Mutex::new((1, 0))); // (revisions there are, full lists asked for); 0 = the server is down
        let server = state.clone();
        let client = crate::fake::recording(move |_, uri, _| {
            let mut state = server.lock().unwrap();
            if state.0 == 0 {
                return Some(crate::fake::status(500, "down"));
            }
            state.1 += usize::from(uri.contains("limit=50&") || uri.ends_with("limit=50"));
            let all: Vec<String> = (1..=state.0)
                .map(|v| secret("shop", "shop", v, "deployed", "1.0.0"))
                .map(|s| k8s_openapi::serde_json::to_string(&s).unwrap())
                .collect();
            let all: Vec<&str> = all.iter().map(String::as_str).collect();
            Some(crate::fake::list("Secret", &all))
        });
        let view = HelmView::open(&tokio::runtime::Handle::current(), &client, None);
        let poll = async || {
            tokio::time::sleep(Duration::from_secs(crate::POLL_SECS * 3)).await;
            let s = view.snap.lock().unwrap();
            (s.releases.first().map(|r| r.revision), s.error.is_some())
        };
        assert_eq!(poll().await, (Some(1), false));
        assert_eq!(state.lock().unwrap().1, 1);
        state.lock().unwrap().0 = 2;
        assert_eq!(poll().await, (Some(2), false));
        assert_eq!(state.lock().unwrap().1, 2);
        state.lock().unwrap().0 = 0;
        assert_eq!(poll().await, (Some(2), true));
    }
}
