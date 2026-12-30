//! Key flows through the whole app, against a scripted API server and an off-screen terminal.

use super::*;
use ratatui::{Terminal, backend::TestBackend, crossterm::event::KeyEvent};

const POD: &str = r#"{"metadata": {"name": "web-1", "namespace": "apps", "labels": {"app": "web"}}, "spec": {"nodeName": "worker-1", "containers": [{"name": "c"}]}, "status": {"phase": "Running"}}"#;
const NODE: &str = r#"{"apiVersion": "v1", "kind": "Node", "metadata": {"name": "worker-1"}, "status": {"conditions": [{"type": "Ready", "status": "True"}]}}"#;
const OTHER_NODE: &str = r#"{"apiVersion": "v1", "kind": "Node", "metadata": {"name": "worker-0"}, "status": {"conditions": [{"type": "Ready", "status": "True"}]}}"#;
const DEPLOYMENT: &str = r#"{"apiVersion": "apps/v1", "kind": "Deployment", "metadata": {"name": "web", "namespace": "apps", "uid": "dep"}, "spec": {"template": {"spec": {"containers": [{"name": "c", "image": "web:2"}]}}, "selector": {"matchLabels": {"app": "web"}}}, "status": {"conditions": [{"type": "Available", "status": "False", "reason": "MinimumReplicasUnavailable", "message": "not enough replicas"}]}}"#;
const EVENT: &str = r#"{"metadata": {"name": "web.1", "namespace": "apps"}, "involvedObject": {"apiVersion": "apps/v1", "kind": "Deployment", "name": "web"}, "type": "Warning", "reason": "FailedCreate", "message": "quota exceeded"}"#;

const WIDGET: &str = r#"{"apiVersion": "example.com/v1", "kind": "Widget", "metadata": {"name": "gear", "namespace": "apps"}}"#;
const TABLE: &str = r#"{"kind": "Table", "columnDefinitions": [{"name": "Name", "priority": 0}, {"name": "Teeth", "priority": 0}], "rows": [{"cells": ["gear", "seventeen"], "object": {"metadata": {"name": "gear", "namespace": "apps"}}}]}"#;

const FAILED_JOB: &str = r#"{"apiVersion": "batch/v1", "kind": "Job", "metadata": {"name": "nightly", "namespace": "apps"}, "status": {"conditions": [{"type": "Failed", "status": "True", "reason": "BackoffLimitExceeded"}]}}"#;

const SERVICE: &str = r#"{"apiVersion": "v1", "kind": "Service", "metadata": {"name": "front", "namespace": "apps"}, "spec": {"selector": {"app": "web"}}}"#;
const INGRESS: &str = r#"{"apiVersion": "networking.k8s.io/v1", "kind": "Ingress", "metadata": {"name": "edge", "namespace": "apps"}, "spec": {"defaultBackend": {"service": {"name": "gone"}}, "rules": [{"http": {"paths": [{"backend": {"service": {"name": "front"}}}]}}]}}"#;

const OLD_SET: &str = r#"{"apiVersion": "apps/v1", "kind": "ReplicaSet", "metadata": {"name": "web-1", "namespace": "apps", "annotations": {"deployment.kubernetes.io/revision": "1"}, "ownerReferences": [{"apiVersion": "apps/v1", "kind": "Deployment", "name": "web", "uid": "dep"}]}, "spec": {"selector": {}, "template": {"spec": {"containers": [{"name": "c", "image": "web:1"}]}}}}"#;
const NEW_SET: &str = r#"{"apiVersion": "apps/v1", "kind": "ReplicaSet", "metadata": {"name": "web-2", "namespace": "apps", "annotations": {"deployment.kubernetes.io/revision": "2"}, "ownerReferences": [{"apiVersion": "apps/v1", "kind": "Deployment", "name": "web", "uid": "dep"}]}, "spec": {"selector": {}, "template": {}}}"#;

const CONFIG: &str = r#"{"apiVersion": "v1", "kind": "ConfigMap", "metadata": {"name": "settings", "namespace": "apps"}, "data": {"level": "info"}}"#;

const KUSTOMIZATION: &str = r#"{"apiVersion": "kustomize.toolkit.fluxcd.io/v1", "kind": "Kustomization", "metadata": {"name": "infra", "namespace": "apps"}, "spec": {"suspend": false}}"#;

/// Namespaces, one pod, one deployment and enough discovery for `:`. Deletes never answer.
fn cluster(forbid_deployments: bool) -> impl FnMut(&str) -> Option<(u16, String)> {
    move |uri: &str| {
        let path = uri.split('?').next().unwrap_or(uri);
        if uri.contains("watch=true") {
            return None;
        }
        let resources = |group: &str, items: &str| {
            let body = format!(
                r#"{{"kind": "APIResourceList", "groupVersion": "{group}", "resources": [{items}]}}"#
            );
            Some((200, body))
        };
        let resource = |name: &str, kind: &str, short: &str| {
            format!(
                r#"{{"name": "{name}", "singularName": "", "namespaced": true, "kind": "{kind}", "verbs": ["list", "watch"], "shortNames": ["{short}"]}}"#
            )
        };
        match path {
            "/api/v1" => resources(
                "v1",
                &[
                    resource("pods", "Pod", "po"),
                    resource("configmaps", "ConfigMap", "cm"),
                    resource("namespaces", "Namespace", "ns"),
                ]
                .join(","),
            ),
            "/apis" => Some((
                200,
                r#"{"kind": "APIGroupList", "groups": [{"name": "apps", "versions": [{"groupVersion": "apps/v1", "version": "v1"}]}, {"name": "batch", "versions": [{"groupVersion": "batch/v1", "version": "v1"}]}, {"name": "kustomize.toolkit.fluxcd.io", "versions": [{"groupVersion": "kustomize.toolkit.fluxcd.io/v1", "version": "v1"}]}, {"name": "example.com", "versions": [{"groupVersion": "example.com/v1", "version": "v1"}]}]}"#.into(),
            )),
            "/apis/apps/v1" => resources("apps/v1", &resource("deployments", "Deployment", "deploy")),
            "/apis/batch/v1" => resources("batch/v1", &resource("jobs", "Job", "jobs")),
            "/apis/kustomize.toolkit.fluxcd.io/v1" => resources(
                "kustomize.toolkit.fluxcd.io/v1",
                &resource("kustomizations", "Kustomization", "ks"),
            ),
            p if p.ends_with("/kustomizations") && uri.contains("limit=") => {
                Some(crate::fake::list("Kustomization", &[KUSTOMIZATION]))
            }
            p if p.ends_with("/kustomizations/infra") => Some((200, KUSTOMIZATION.into())),
            "/apis/example.com/v1" => resources(
                "example.com/v1",
                &resource("widgets", "Widget", "wg"),
            ),
            // the watcher pages its list; the printer columns are asked for without
            p if p.ends_with("/widgets") && uri.contains("limit=") => {
                Some(crate::fake::list("Widget", &[WIDGET]))
            }
            p if p.ends_with("/widgets") => Some((200, TABLE.into())),
            "/api/v1/nodes" => Some(crate::fake::list("Node", &[OTHER_NODE, NODE])),
            "/api/v1/namespaces/apps/services/front" => Some((200, SERVICE.into())),
            "/apis/networking.k8s.io/v1/namespaces/apps/ingresses/edge" => {
                Some((200, INGRESS.into()))
            }
            p if p.ends_with("/replicasets") => {
                Some(crate::fake::list("ReplicaSet", &[OLD_SET, NEW_SET]))
            }
            p if p.ends_with("/replicasets/web-1") => Some((200, OLD_SET.into())),
            p if p.ends_with("/deployments/web") => Some((200, DEPLOYMENT.into())),
            p if p.ends_with("/statefulsets") || p.ends_with("/daemonsets") => {
                Some(crate::fake::list("StatefulSet", &[]))
            }
            p if p.ends_with("/jobs") => Some(crate::fake::list("Job", &[FAILED_JOB])),
            "/api/v1/namespaces/apps/configmaps/settings" => Some((200, CONFIG.into())),
            // owned by another manager until forced
            "/api/v1/namespaces/apps/configmaps/owned" if uri.contains("force=true") => {
                Some((200, CONFIG.replace("settings", "owned")))
            }
            "/api/v1/namespaces/apps/configmaps/owned" if uri.contains('?') => Some(
                {
                    let (code, body) = crate::fake::status(409, "Apply failed with 2 conflicts:\\n- .data.first\\n- .data.second");
                    let causes = r#""details": {"causes": [{"reason": "FieldManagerConflict", "message": "m", "field": ".data.first"}]}, "code"#;
                    (code, body.replacen(r#""code"#, causes, 1))
                },
            ),
            // does not exist: a GET (no query) finds nothing, a PATCH creates it
            "/api/v1/namespaces/apps/configmaps/fresh" if uri.contains('?') => {
                Some((200, CONFIG.replace("settings", "fresh")))
            }
            "/api/v1/namespaces" => Some(crate::fake::list(
                "Namespace",
                &[r#"{"metadata": {"name": "apps"}, "status": {"phase": "Active"}}"#],
            )),
            p if p.ends_with("/pods") => Some(crate::fake::list("Pod", &[POD])),
            p if p.ends_with("/events") && uri.contains("Deployment") => {
                Some(crate::fake::list("Event", &[EVENT]))
            }
            p if p.ends_with("/events") => Some(crate::fake::list("Event", &[])),
            p if p.ends_with("/deployments") && forbid_deployments => {
                Some(crate::fake::status(403, "deployments is forbidden"))
            }
            p if p.ends_with("/deployments") => Some(crate::fake::list("Deployment", &[DEPLOYMENT])),
            p if p.ends_with("/web-1") => None, // a delete in progress
            _ => Some(crate::fake::status(404, "not served")),
        }
    }
}

fn highlighted(app: &App, snap: &Snapshot) -> Option<String> {
    match views::generic(&app.stack) {
        Some(g) => g.highlighted(),
        None => snap.selected.clone(),
    }
}

struct Harness<'a> {
    app: App<'a>,
    term: Terminal<TestBackend>,
    snap: Snapshot,
    sent: Sent,
}

/// Every request that was not a read: method, URI and body.
type Sent = Arc<Mutex<Vec<(String, String, String)>>>;

impl Harness<'_> {
    fn frame(&mut self) {
        self.snap = self.app.tick();
        let (app, snap) = (&mut self.app, &self.snap);
        self.term.draw(|f| app.draw(f, snap)).unwrap();
    }

    /// Draw until `done`, as the real loop does while data arrives.
    fn until(&mut self, what: &str, done: impl Fn(&App, &Snapshot) -> bool) {
        for _ in 0..300 {
            self.frame();
            if done(&self.app, &self.snap) {
                return;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        panic!("timed out waiting for {what}:\n{}", self.screen());
    }

    /// Wait for the list to show `name` and highlight it.
    fn row(&mut self, name: &str) {
        // the highlight, not the store: that can fill after the last frame was drawn
        self.until(name, |app, s| {
            highlighted(app, s).is_some_and(|k| k.ends_with(name))
        });
    }

    fn press(&mut self, code: KeyCode, modifiers: KeyModifiers) -> Option<Flow> {
        let flow = self.app.key(KeyEvent::new(code, modifiers), &self.snap);
        self.frame();
        flow
    }

    #[track_caller]
    fn key(&mut self, code: KeyCode) {
        assert!(self.press(code, KeyModifiers::NONE).is_none());
    }

    fn ctrl(&mut self, c: char) -> Option<Flow> {
        self.press(KeyCode::Char(c), KeyModifiers::CONTROL)
    }

    fn text(&mut self, text: &str) {
        text.chars().for_each(|c| self.key(KeyCode::Char(c)));
    }

    /// `:name` Enter, once discovery offers the type.
    fn open(&mut self, name: &str) {
        self.key(KeyCode::Char(':'));
        self.text(name);
        self.until(name, |_, s| !s.res_matches.is_empty());
        self.key(KeyCode::Enter);
    }

    fn crumbs(&self) -> String {
        self.snap.crumbs.join(" > ")
    }

    fn screen(&self) -> String {
        let buffer = self.term.backend().buffer();
        buffer.content().iter().map(|c| c.symbol()).collect()
    }
}

/// Run `test` against a fresh app that starts on the namespace list.
fn with_app(forbid_deployments: bool, test: impl FnOnce(&mut Harness)) {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let _enter = runtime.enter();
    let rt = runtime.handle().clone();
    let sent: Sent = Arc::default();
    let (seen, mut answer) = (sent.clone(), cluster(forbid_deployments));
    let client = crate::fake::recording(move |method, uri, body| {
        if method != "GET" {
            let request = (method.to_string(), uri.to_string(), body.to_string());
            seen.lock().unwrap().push(request);
        }
        answer(uri)
    });
    let api: Api<Namespace> = Api::all(client.clone());
    let (store, writer) = reflector::store();
    let mut ns_watch = watch::spawn(&rt, api.clone(), watcher::Config::default(), writer);
    let mut ops = Ops::new();
    let catalog: Arc<resources::Catalog> = Arc::default();
    rt.block_on(catalog.discover_first(&client));
    let info = HeaderInfo {
        context: "test".into(),
        version: Arc::new(OnceLock::new()),
    };
    let state = state::State {
        open: state::Level::Namespaces,
        ..Default::default()
    };
    let app = App::new(
        &store,
        &mut ns_watch,
        &mut ops,
        &api,
        &client,
        &rt,
        &info,
        state,
        None,
        String::new(),
        &catalog,
    );
    let mut app = app;
    static HARNESSES: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
    let number = HARNESSES.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let saved = std::env::temp_dir().join(format!("kolombo-app-{}-{number}", std::process::id()));
    app.save_dir = Some(saved);
    app.config = Default::default(); // not the one of whoever runs the tests
    let mut term = Terminal::new(TestBackend::new(140, 30)).unwrap();
    term.clear().unwrap();
    let snap = app.tick();
    let mut harness = Harness {
        app,
        term,
        snap,
        sent,
    };
    harness.frame();
    test(&mut harness);
}

#[test]
fn enter_drills_down_and_esc_climbs_back_to_the_dashboard() {
    with_app(false, |h| {
        h.row("apps");
        h.key(KeyCode::Enter);
        h.row("web-1");
        assert_eq!(h.crumbs(), "Namespaces > apps > Pods");
        h.key(KeyCode::Char('d'));
        assert_eq!(h.crumbs(), "Namespaces > apps > Pods > web-1 > Details");
        h.key(KeyCode::Esc);
        h.key(KeyCode::Esc);
        assert_eq!(h.crumbs(), "Namespaces");
        h.key(KeyCode::Esc);
        assert_eq!(h.crumbs(), "Dashboard");
    });
}

#[test]
fn a_resource_command_leaves_a_workloads_pods() {
    with_app(false, |h| {
        h.row("apps");
        h.open("deploy");
        h.row("web");
        assert_eq!(h.app.state.resource.name, "deployments");
        h.key(KeyCode::Enter);
        h.row("web-1");
        assert!(views::pods(&h.app.stack).is_some_and(|p| p.filter.is_some()));
        assert_eq!(
            h.app.state.resource.name, "deployments",
            "a detour is not remembered"
        );
        h.open("po");
        assert!(views::pods(&h.app.stack).is_some_and(|p| p.filter.is_none()));
        assert_eq!(h.app.state.resource.name, "pods");
    });
}

#[test]
fn search_text_is_not_taken_as_a_command() {
    with_app(false, |h| {
        h.row("apps");
        for list in ["namespaces", "deploy"] {
            if list == "deploy" {
                h.open(list);
                h.row("web");
            }
            h.key(KeyCode::Char('/'));
            h.key(KeyCode::Char('?'));
            assert!(h.ctrl('x').is_none());
            assert!(h.app.modal.is_none(), "{list}: a popup opened while typing");
            h.key(KeyCode::Esc);
        }
    });
}

#[test]
fn quitting_asks_while_a_delete_is_running() {
    with_app(false, |h| {
        h.row("apps");
        h.key(KeyCode::Enter);
        h.row("web-1");
        assert!(h.ctrl('d').is_none());
        h.key(KeyCode::Char('y'));
        assert!(h.ctrl('c').is_none());
        assert!(h.screen().contains("deleting web-1"), "{}", h.screen());
        let flow = h.press(KeyCode::Char('y'), KeyModifiers::NONE);
        assert!(matches!(flow, Some(Flow::Exit(Exit::Quit))));
    });
}

#[test]
fn a_forbidden_list_says_so_instead_of_looking_empty() {
    with_app(true, |h| {
        h.row("apps");
        h.open("deploy");
        h.until("the error", |_, s| s.status.starts_with("watch error"));
        assert!(h.screen().contains("forbidden"), "{}", h.screen());
        assert!(!h.screen().contains("nothing here"), "{}", h.screen());
    });
}

#[test]
fn a_context_switch_can_be_cancelled_and_a_failed_one_stays_put() {
    // no such context: connecting fails on reading the kubeconfig, nothing is contacted
    const NOWHERE: &str = "kolombo-test-no-such-context";
    with_app(false, |h| {
        h.row("apps");
        h.app.switch_to(NOWHERE.into());
        h.key(KeyCode::Esc);
        assert!(h.app.switching.is_none());
        assert_eq!(h.snap.status, "context switch cancelled");
        assert_eq!(h.crumbs(), "Namespaces", "Esc only cancelled");

        h.app.switch_to(NOWHERE.into());
        for _ in 0..300 {
            assert!(h.app.switched().is_none());
            if h.app.switching.is_none() {
                break;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        h.frame();
        assert!(
            h.snap.status.starts_with("cannot switch to"),
            "{}",
            h.snap.status
        );
        h.row("apps");
    });
}

#[test]
fn a_finished_switch_waits_until_nothing_is_open() {
    with_app(false, |h| {
        h.row("apps");
        h.app.switch_to("kolombo-test-no-such-context".into());
        h.until("the answer", |app, _| {
            app.switching.as_ref().is_some_and(|s| s.task.is_finished())
        });
        h.key(KeyCode::Char('/'));
        assert!(h.app.switched().is_none() && h.app.switching.is_some());
        h.key(KeyCode::Enter);
        assert!(h.app.switched().is_none() && h.app.switching.is_none());
    });
}

#[test]
fn esc_from_a_workloads_pods_returns_to_the_searched_list() {
    with_app(false, |h| {
        h.row("apps");
        h.open("deploy");
        h.row("web");
        h.key(KeyCode::Char('/'));
        h.text("we");
        h.key(KeyCode::Enter);
        h.key(KeyCode::Enter);
        h.row("web-1");
        h.key(KeyCode::Esc);
        assert_eq!(views::generic(&h.app.stack).unwrap().list.query, "we");
        h.key(KeyCode::Esc); // drops the search
        h.key(KeyCode::Esc);
        assert_eq!(h.crumbs(), "Namespaces");
        assert_eq!(h.app.state.open, state::Level::Namespaces);
    });
}

#[test]
fn the_namespace_picker_in_a_workloads_pods_keeps_the_way_back() {
    with_app(false, |h| {
        h.row("apps");
        h.open("deploy");
        h.row("web");
        h.key(KeyCode::Enter);
        h.row("web-1");
        assert!(h.ctrl('n').is_none());
        h.key(KeyCode::Enter); // all namespaces
        h.row("apps/web-1");
        h.key(KeyCode::Esc);
        h.row("web");
        assert_eq!(h.app.state.resource.name, "deployments");
    });
}

#[test]
fn overlays_and_commands_return_where_they_should() {
    with_app(false, |h| {
        h.row("apps");
        h.key(KeyCode::Enter);
        h.row("web-1");
        assert_eq!(h.app.state.open, state::Level::Resource);
        h.open("pf");
        assert_eq!(h.crumbs(), "Port forwards");
        h.key(KeyCode::Esc);
        assert_eq!(h.crumbs(), "Namespaces > apps > Pods");
        h.open("helm");
        assert_eq!(h.crumbs(), "Helm releases");
        h.key(KeyCode::Esc);
        assert_eq!(h.crumbs(), "Dashboard");
        assert_eq!(h.app.state.open, state::Level::Dashboard);
    });
}

#[test]
fn port_forwards_open_once_and_one_esc_leaves() {
    with_app(false, |h| {
        h.row("apps");
        h.open("pf");
        h.open("pf");
        h.key(KeyCode::Esc);
        assert_eq!(h.crumbs(), "Namespaces");
    });
}

#[test]
fn a_command_for_the_open_pod_list_keeps_its_search() {
    with_app(false, |h| {
        h.row("apps");
        h.key(KeyCode::Enter);
        h.row("web-1");
        h.key(KeyCode::Char('/'));
        h.text("we");
        h.key(KeyCode::Enter);
        h.open("po");
        assert_eq!(
            views::pods(&h.app.stack).unwrap().scope.as_deref(),
            Some("apps")
        );
        h.key(KeyCode::Esc); // the search survived, so this drops it
        assert_eq!(h.crumbs(), "Namespaces > apps > Pods");
    });
}

#[test]
fn helm_goes_back_to_the_dashboard_and_the_dashboard_quits() {
    with_app(false, |h| {
        h.row("apps");
        h.open("helm");
        h.key(KeyCode::Esc);
        assert_eq!(h.crumbs(), "Dashboard");
        let flow = h.press(KeyCode::Esc, KeyModifiers::NONE);
        assert!(matches!(flow, Some(Flow::Exit(Exit::Quit))));
    });
}

#[test]
fn the_namespace_list_keeps_its_search_across_the_dashboard() {
    with_app(false, |h| {
        h.row("apps");
        h.key(KeyCode::Char('/'));
        h.text("ap");
        h.key(KeyCode::Enter);
        h.key(KeyCode::Esc); // drops the search
        h.key(KeyCode::Char('>'));
        h.key(KeyCode::Esc);
        assert_eq!(h.crumbs(), "Dashboard");
        assert_eq!(h.app.state.open, state::Level::Dashboard);
        let sort = h.app.state.sort.namespaces;
        h.open("ns");
        assert_eq!(h.crumbs(), "Namespaces");
        assert_eq!(h.app.state.sort.namespaces, sort);
        h.row("apps");
    });
}

#[test]
fn crumbs_name_what_an_overlay_was_opened_from() {
    with_app(false, |h| {
        h.row("apps");
        h.key(KeyCode::Enter);
        h.row("web-1");
        h.key(KeyCode::Char('d'));
        h.key(KeyCode::Char('y'));
        assert_eq!(h.crumbs(), "Namespaces > apps > Pods > web-1 > YAML");
        h.key(KeyCode::Esc);
        assert_eq!(h.crumbs(), "Namespaces > apps > Pods > web-1 > Details");
        h.key(KeyCode::Char('l'));
        assert_eq!(h.crumbs(), "Namespaces > apps > Pods > web-1 > Logs");
        h.key(KeyCode::Esc);
        h.key(KeyCode::Esc); // details have no `:`
        h.open("deploy");
        h.row("web");
        let list = h.crumbs();
        h.key(KeyCode::Char('l'));
        assert_eq!(h.crumbs(), format!("{list} > Logs"));
        h.key(KeyCode::Esc);
        h.key(KeyCode::Enter); // its pods: a filtered list is still a resource level
        h.row("web-1");
        assert_eq!(h.app.state.open, state::Level::Resource);
    });
}

#[test]
fn details_of_any_object_show_its_conditions_and_events() {
    with_app(false, |h| {
        h.row("apps");
        h.open("deploy");
        h.row("web");
        h.key(KeyCode::Char('d'));
        for _ in 0..300 {
            h.frame();
            if h.screen().contains("quota exceeded") {
                break;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        for text in ["quota exceeded", "FailedCreate", "not enough replicas"] {
            assert!(h.screen().contains(text), "{text}: {}", h.screen());
        }
    });
}

#[test]
fn a_type_without_a_pane_shows_the_servers_columns() {
    with_app(false, |h| {
        h.row("apps");
        h.open("wg");
        h.row("gear");
        h.until("the columns", |app, _| {
            views::generic(&app.stack).is_some_and(|g| g.has_columns())
        });
        h.frame();
        assert!(
            h.screen().contains("TEETH") || h.screen().contains("Teeth"),
            "{}",
            h.screen()
        );
        assert!(h.screen().contains("seventeen"), "{}", h.screen());
    });
}

#[test]
fn issues_lists_what_is_broken_and_opens_it() {
    with_app(false, |h| {
        h.row("apps");
        h.open("issues");
        assert_eq!(h.crumbs(), "Issues");
        for _ in 0..300 {
            h.frame();
            if h.screen().contains("BackoffLimitExceeded") {
                break;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        assert!(
            h.screen().contains("BackoffLimitExceeded"),
            "{}",
            h.screen()
        );
        assert!(!h.screen().contains("cannot list"), "{}", h.screen());
        h.key(KeyCode::Esc);
        assert_eq!(h.crumbs(), "Namespaces");
    });
}

#[test]
fn issues_never_looks_clean_when_a_list_is_forbidden() {
    with_app(true, |h| {
        h.row("apps");
        h.open("issues");
        for _ in 0..300 {
            h.frame();
            if h.screen().contains("cannot list deployments") {
                break;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        assert!(
            h.screen().contains("cannot list deployments"),
            "{}",
            h.screen()
        );
        assert!(!h.screen().contains("no problems found"), "{}", h.screen());
    });
}

#[test]
fn enter_on_an_issue_opens_the_object_and_esc_returns() {
    with_app(false, |h| {
        h.row("apps");
        h.open("issues");
        h.until(
            "the failed job",
            |app, _| matches!(app.stack.last(), Some(View::Issues(i)) if i.len() > 0),
        );
        h.frame();
        h.key(KeyCode::Char('G')); // the job: the deployment's problem sorts above it
        h.key(KeyCode::Enter);
        h.row("nightly");
        assert_eq!(h.crumbs(), "Namespaces > issues > nightly > jobs");
        h.key(KeyCode::Esc);
        assert_eq!(h.crumbs(), "Issues");
    });
}

#[test]
fn a_command_from_issues_keeps_their_namespace() {
    with_app(false, |h| {
        h.row("apps");
        h.key(KeyCode::Enter);
        h.row("web-1");
        h.open("issues");
        h.open("deploy");
        assert_eq!(
            views::generic(&h.app.stack).unwrap().scope.as_deref(),
            Some("apps")
        );
    });
}

#[test]
fn a_label_selector_search_never_shows_everything_by_mistake() {
    with_app(false, |h| {
        h.row("apps");
        h.key(KeyCode::Enter);
        h.row("web-1");
        for (query, rows) in [
            ("-l app=web", 1),
            ("-l app!=web", 0),
            ("-l app in (", 0),
            ("-l !app", 0),
        ] {
            h.key(KeyCode::Char('/'));
            h.text(query);
            h.key(KeyCode::Enter);
            assert_eq!(h.snap.order.len(), rows, "{query}");
            assert_eq!(h.snap.items.len(), 1, "{query}: the total keeps every row");
            h.key(KeyCode::Esc);
        }
        h.open("deploy");
        h.row("web");
        h.key(KeyCode::Char('/'));
        h.text("-l nope");
        h.key(KeyCode::Enter);
        assert!(h.screen().contains("no match"), "{}", h.screen());
    });
}

#[test]
fn t_opens_the_tree_of_a_workload_and_esc_returns() {
    with_app(false, |h| {
        h.row("apps");
        h.open("deploy");
        h.row("web");
        h.key(KeyCode::Char('T'));
        assert!(h.crumbs().ends_with("web > Tree"), "{}", h.crumbs());
        h.key(KeyCode::Esc);
        assert!(h.crumbs().ends_with("deployments"), "{}", h.crumbs());
    });
}

#[test]
fn an_ingress_tree_shows_backends_their_pods_and_what_is_missing() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    runtime.block_on(async {
        let client = crate::fake::client(cluster(false));
        let (tree, unlisted) = object_tree::build(&client, "Ingress", "apps", "edge")
            .await
            .unwrap();
        assert!(unlisted.is_empty(), "{unlisted:?}");
        let services = &tree.root.children;
        assert_eq!(services[0].name, "front");
        assert_eq!(services[0].children[0].name, "web-1");
        assert_eq!(
            (services[1].name.as_str(), services[1].status.as_str()),
            ("gone", "Missing")
        );
    });
}

#[test]
fn h_opens_the_history_of_a_deployment() {
    with_app(false, |h| {
        h.row("apps");
        h.open("deploy");
        h.row("web");
        h.key(KeyCode::Char('H'));
        assert!(h.crumbs().ends_with("web > History"), "{}", h.crumbs());
        h.key(KeyCode::Enter); // nothing loaded: nothing to confirm
        assert!(h.app.modal.is_none());
        h.key(KeyCode::Esc);
        assert!(h.crumbs().ends_with("deployments"), "{}", h.crumbs());
    });
}

#[test]
fn rolling_back_asks_and_then_replaces_the_deployment() {
    with_app(false, |h| {
        h.row("apps");
        h.open("deploy");
        h.row("web");
        h.key(KeyCode::Char('d'));
        h.key(KeyCode::Char('H'));
        assert!(
            h.crumbs().ends_with("deployments > web > History"),
            "{}",
            h.crumbs()
        );
        for _ in 0..300 {
            h.frame();
            if h.screen().contains("web:1") {
                break;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        h.key(KeyCode::Char('j'));
        h.key(KeyCode::Enter);
        assert!(
            h.screen().contains("apps/web back to revision 1"),
            "{}",
            h.screen()
        );
        assert!(
            h.sent.lock().unwrap().is_empty(),
            "nothing before the answer"
        );
        h.key(KeyCode::Char('y'));
        for _ in 0..300 {
            if !h.sent.lock().unwrap().is_empty() {
                break;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        let sent = h.sent.lock().unwrap();
        let (method, _, body) = &sent[0];
        assert_eq!(method, "PUT");
        assert!(body.contains("web:1"), "{body}");
    });
}

#[test]
fn ctrl_s_saves_yaml_and_logs_but_not_while_searching() {
    with_app(false, |h| {
        let dir = h.app.save_dir.clone().unwrap();
        let files = || std::fs::read_dir(&dir).map_or(0, |d| d.count());
        h.row("apps");
        h.key(KeyCode::Enter);
        h.row("web-1");
        h.key(KeyCode::Char('y'));
        assert!(h.ctrl('s').is_none());
        assert!(h.snap.status.starts_with("saved to "), "{}", h.snap.status);
        h.key(KeyCode::Esc);
        h.key(KeyCode::Char('l'));
        h.key(KeyCode::Char('/'));
        h.ctrl('s');
        assert_eq!(files(), 1, "typing a search");
        h.key(KeyCode::Esc);
        h.ctrl('s');
        assert_eq!(files(), 2);
        std::fs::remove_dir_all(&dir).unwrap();
    });
}

#[test]
fn a_debug_container_is_asked_for_and_refused_in_read_only_mode() {
    with_app(false, |h| {
        h.row("apps");
        h.key(KeyCode::Enter);
        h.row("web-1");
        set_readonly(true);
        h.key(KeyCode::Char('D'));
        assert!(h.app.modal.is_none());
        assert!(h.snap.status.contains("read-only"), "{}", h.snap.status);
        set_readonly(false);
        h.key(KeyCode::Char('D'));
        assert!(
            h.screen().contains("until the pod is deleted"),
            "{}",
            h.screen()
        );
        h.text("-dbg");
        let flow = h.press(KeyCode::Enter, KeyModifiers::NONE);
        assert!(matches!(
            flow,
            Some(Flow::Debug { container, image, .. }) if container == "c" && image == "busybox-dbg"
        ));
    });
}

#[test]
fn apply_previews_as_a_dry_run_and_sends_the_change_only_after_yes() {
    let file = std::env::temp_dir().join(format!("kolombo-apply-{}.yaml", std::process::id()));
    std::fs::write(
        &file,
        "apiVersion: v1\nkind: ConfigMap\nmetadata: {name: settings, namespace: apps}\ndata: {level: debug}\n",
    )
    .unwrap();
    with_app(false, |h| {
        h.row("apps");
        set_readonly(true);
        h.open("apply");
        assert!(h.app.modal.is_none());
        set_readonly(false);
        h.open("apply");
        h.text(file.to_str().unwrap());
        h.key(KeyCode::Enter);
        for _ in 0..300 {
            h.frame();
            if h.screen().contains("Enter applies") {
                break;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        // the fake answers the dry run with the live object: nothing changes, nothing to confirm
        assert!(
            h.screen().contains("ConfigMap apps/settings"),
            "{}",
            h.screen()
        );
        let writes = |h: &Harness| {
            let sent = h.sent.lock().unwrap();
            sent.iter().filter(|r| !r.1.contains("dryRun")).count()
        };
        assert!(
            !h.sent.lock().unwrap().is_empty(),
            "a dry run was asked for"
        );
        assert_eq!(writes(h), 0);
        h.key(KeyCode::Esc);
        assert_eq!(h.crumbs(), "Namespaces");
    });
    std::fs::remove_file(file).unwrap();
}

#[test]
fn apply_creates_only_after_the_answer() {
    let file = std::env::temp_dir().join(format!("kolombo-new-{}.yaml", std::process::id()));
    let yaml = "apiVersion: v1\nkind: ConfigMap\nmetadata: {name: fresh, namespace: apps}\n";
    std::fs::write(&file, yaml).unwrap();
    with_app(false, |h| {
        h.row("apps");
        h.open("apply");
        h.text(file.to_str().unwrap());
        h.key(KeyCode::Enter);
        let wait = |h: &mut Harness, text: &str| {
            for _ in 0..300 {
                h.frame();
                if h.screen().contains(text) {
                    return;
                }
                std::thread::sleep(Duration::from_millis(10));
            }
            panic!("no {text}: {}", h.screen());
        };
        wait(h, "would be created");
        // changing the file now must not change what is applied
        std::fs::write(
            &file,
            "apiVersion: v1\nkind: Namespace\nmetadata: {name: other}\n",
        )
        .unwrap();
        h.key(KeyCode::Enter);
        assert!(h.screen().contains("Apply 1 object(s)"), "{}", h.screen());
        h.key(KeyCode::Char('y'));
        wait(h, "apps/fresh: applied");
        let sent = h.sent.lock().unwrap();
        let real: Vec<_> = sent.iter().filter(|r| !r.1.contains("dryRun")).collect();
        assert_eq!(real.len(), 1, "{sent:?}");
        assert!(real[0].2.contains("fresh"), "{}", real[0].2);
    });
    std::fs::remove_file(file).unwrap();
}

#[test]
fn a_plugin_gets_the_object_and_read_only_mode_runs_none() {
    with_app(false, |h| {
        h.app.config = serde_yaml_ng::from_str(
            "aliases: {zz: configmaps}\nplugins: [{name: who, scopes: [pods], command: echo, args: ['{namespace}/{name}']}]",
        )
        .unwrap();
        h.row("apps");
        h.key(KeyCode::Char('!'));
        assert!(h.app.modal.is_none(), "no plugin for namespaces");
        h.key(KeyCode::Enter);
        h.row("web-1");
        set_readonly(true);
        h.key(KeyCode::Char('!'));
        assert!(h.app.modal.is_none());
        set_readonly(false);
        h.key(KeyCode::Char('!'));
        let flow = h.press(KeyCode::Enter, KeyModifiers::NONE);
        assert!(matches!(flow, Some(Flow::Plugin(argv)) if argv == ["echo", "apps/web-1"]));
        h.open("zz");
        let crumbs = h.crumbs().to_lowercase();
        assert!(crumbs.contains("configmap"), "{crumbs}");
    });
}

#[test]
fn flux_objects_are_reconciled_and_suspended_unless_read_only() {
    with_app(false, |h| {
        h.row("apps");
        h.open("kustomizations");
        h.row("infra");
        let wait = |h: &mut Harness, n: usize| {
            for _ in 0..300 {
                h.frame();
                if h.sent.lock().unwrap().len() >= n {
                    return;
                }
                std::thread::sleep(Duration::from_millis(10));
            }
            panic!("only {:?}", h.sent.lock().unwrap());
        };
        set_readonly(true);
        h.key(KeyCode::Char('S'));
        assert!(h.sent.lock().unwrap().is_empty());
        set_readonly(false);
        h.key(KeyCode::Char('S'));
        wait(h, 1);
        h.key(KeyCode::Char('r'));
        wait(h, 2);
        let sent = h.sent.lock().unwrap();
        assert!(sent[0].2.contains(r#""suspend":true"#), "{}", sent[0].2);
        assert!(
            sent[1].2.contains("reconcile.fluxcd.io/requestedAt"),
            "{}",
            sent[1].2
        );
    });
}

#[test]
fn a_conflict_shows_every_field_and_force_is_previewed_first() {
    let file = std::env::temp_dir().join(format!("kolombo-conflict-{}.yaml", std::process::id()));
    let yaml = "apiVersion: v1\nkind: ConfigMap\nmetadata: {name: owned, namespace: apps}\n";
    std::fs::write(&file, yaml).unwrap();
    with_app(false, |h| {
        h.row("apps");
        h.open("apply");
        h.text(file.to_str().unwrap());
        h.key(KeyCode::Enter);
        let wait = |h: &mut Harness, text: &str| {
            for _ in 0..300 {
                h.frame();
                if h.screen().contains(text) {
                    return;
                }
                std::thread::sleep(Duration::from_millis(10));
            }
            panic!("no {text}: {}", h.screen());
        };
        wait(h, "F takes the conflicting fields over");
        assert!(h.screen().contains(".data.first"), "{}", h.screen());
        assert!(h.screen().contains(".data.second"), "{}", h.screen());
        h.key(KeyCode::Char('F'));
        wait(h, "would be created");
        let sent = h.sent.lock().unwrap();
        assert!(sent.iter().all(|r| r.1.contains("dryRun")), "{sent:?}");
        assert!(sent.last().unwrap().1.contains("force=true"), "{sent:?}");
    });
    std::fs::remove_file(file).unwrap();
}

#[test]
fn f_on_a_pod_opens_its_node_and_esc_returns() {
    with_app(false, |h| {
        h.row("apps");
        h.key(KeyCode::Enter);
        h.row("web-1");
        h.key(KeyCode::Char('f'));
        h.row("worker-1");
        assert_eq!(h.crumbs(), "Namespaces > apps > Pods > web-1 > nodes");
        assert!(!h.screen().contains("worker-0"), "{}", h.screen());
        h.key(KeyCode::Esc);
        assert_eq!(h.crumbs(), "Namespaces > apps > Pods");

        h.key(KeyCode::Char('d'));
        h.key(KeyCode::Char('f'));
        h.row("worker-1");
        assert_eq!(h.crumbs(), "Namespaces > apps > Pods > web-1 > nodes");
        h.key(KeyCode::Esc);
        assert_eq!(h.crumbs(), "Namespaces > apps > Pods > web-1 > Details");
        h.key(KeyCode::Esc);

        h.ctrl('f');
        assert!(matches!(h.app.modal, Some(Modal::PortForward(_))));
    });
}

#[test]
fn f_on_a_pod_without_a_node_says_so() {
    with_app(false, |h| {
        h.row("apps");
        h.key(KeyCode::Enter);
        h.row("web-1");
        let (store, mut writer) = reflector::store();
        let mut pod: Pod = serde_yaml_ng::from_str(POD).unwrap();
        pod.spec.as_mut().unwrap().node_name = None;
        writer.apply_watcher_event(&watcher::Event::Apply(pod));
        views::listing_mut(&mut h.app.stack)
            .pods
            .as_mut()
            .unwrap()
            .store = store;
        h.key(KeyCode::Char('f'));
        assert_eq!(h.crumbs(), "Namespaces > apps > Pods");
        assert!(h.screen().contains("not scheduled"), "{}", h.screen());
    });
}

#[test]
fn popups_show_over_fullscreen_logs() {
    with_app(false, |h| {
        h.row("apps");
        h.key(KeyCode::Enter);
        h.row("web-1");
        h.key(KeyCode::Char('l'));
        h.key(KeyCode::Char('f'));
        h.app.modal = Some(Modal::Quit {
            forwards: 1,
            ops: vec!["draining n1".into()],
        });
        h.frame();
        assert!(h.screen().contains("draining n1"), "{}", h.screen());
    });
}

#[test]
fn a_success_does_not_hide_a_failure_of_the_same_batch() {
    with_app(false, |h| {
        h.row("apps");
        let mut finish = |messages: &[&str]| {
            h.app.activity.ops_started += 1; // a new batch
            h.frame();
            for m in messages {
                let message = Some(m.to_string());
                h.app.tx.send(Done { id: 0, message }).unwrap();
            }
            h.frame();
            h.snap.status.clone()
        };
        assert_eq!(finish(&["a deleting", "b deleting"]), "b deleting");
        let one = finish(&["a deleting", "delete failed: b", "c deleting"]);
        assert_eq!(one, "delete failed: b");
        let two = finish(&["delete failed: a", "b deleting", "delete failed: c"]);
        assert_eq!(two, "2 failed: delete failed: a; delete failed: c");
        assert_eq!(finish(&["d deleting"]), "d deleting");
    });
}

#[test]
fn a_delete_is_sent_after_yes_and_takes_the_dependents() {
    with_app(false, |h| {
        h.row("apps");
        h.open("jobs");
        h.row("nightly");
        h.ctrl('d');
        assert!(h.sent.lock().unwrap().is_empty());
        h.key(KeyCode::Char('y'));
        let sent = h.sent.clone();
        h.until("the request", |_, _| !sent.lock().unwrap().is_empty());
        let (method, uri, body) = sent.lock().unwrap()[0].clone();
        assert_eq!(method, "DELETE");
        assert!(uri.contains("/namespaces/apps/jobs/nightly"), "{uri}");
        assert!(
            body.contains(r#""propagationPolicy":"Background""#),
            "{body}"
        );
    });
}

#[test]
fn ctrl_with_a_letter_is_not_that_letter() {
    with_app(false, |h| {
        h.row("apps");
        assert!(h.ctrl('e').is_none(), "no editor");
        h.key(KeyCode::Enter);
        h.row("web-1");
        h.key(KeyCode::Char('f'));
        h.row("worker-1");
        assert!(h.ctrl('u').is_none());
        assert_eq!(h.app.activity.ops_started, 0, "nothing is uncordoned");
    });
}

#[test]
fn another_namespace_keeps_the_node_of_a_pod_list() {
    with_app(false, |h| {
        h.row("apps");
        h.key(KeyCode::Enter);
        h.row("web-1");
        h.key(KeyCode::Char('f'));
        h.row("worker-1");
        h.key(KeyCode::Enter);
        h.until("the node's pods", |app, _| {
            views::pods(&app.stack).is_some()
        });
        h.ctrl('n');
        h.text("apps");
        h.key(KeyCode::Enter);
        let pods = views::pods(&h.app.stack).unwrap();
        assert_eq!(pods.scope.as_deref(), Some("apps"));
        let filter = pods.filter.as_ref().unwrap();
        assert_eq!(filter.fields.as_deref(), Some("spec.nodeName=worker-1"));
    });
}

#[test]
fn a_command_from_helm_goes_to_the_last_namespace() {
    with_app(false, |h| {
        h.row("apps");
        h.app.state.namespace = Some("last".into());
        h.open("helm");
        h.open("deploy");
        assert_eq!(
            views::generic(&h.app.stack).unwrap().scope.as_deref(),
            Some("last")
        );
    });
}

#[test]
fn a_notice_waits_until_the_search_is_typed() {
    with_app(false, |h| {
        h.row("apps");
        h.key(KeyCode::Char('/'));
        h.app
            .notices
            .push(format!("update failed, {KEPT}/tmp/x: no"));
        h.text("ap");
        assert!(h.app.modal.is_none());
        h.key(KeyCode::Enter);
        assert!(matches!(h.app.modal, Some(Modal::Notice(_))));
    });
}

#[test]
fn helm_and_issues_can_be_the_first_screen() {
    with_app(false, |h| {
        for (name, crumbs) in [("helm", "Helm releases"), ("issues", "Issues")] {
            let all = h.app.resource_types.get();
            let found = resources::matches(&all, name, &SkimMatcherV2::default()); // as main does
            h.app.state.resource = found[0].clone();
            h.app.state.open = state::Level::Resource;
            h.app.stack.truncate(1);
            h.app.reopen();
            h.frame();
            assert_eq!(h.crumbs(), crumbs);
        }
    });
}

#[test]
fn a_delete_names_the_whole_object() {
    with_app(false, |h| {
        h.row("apps");
        let name = format!(
            "kube-system/{}-7d9f8b6c5d-abcde",
            "very-long-deployment-name".repeat(4)
        );
        h.app.modal = Some(Modal::Delete {
            names: vec![name],
            kind: "pod".into(),
            yes: false,
        });
        h.frame();
        assert!(h.screen().contains("7d9f8b6c5d-abcde\"?"), "{}", h.screen());
        assert!(h.screen().contains(" Yes "), "{}", h.screen());
    });
}

#[test]
fn marked_rows_are_deleted_and_nothing_else_is() {
    with_app(false, |h| {
        h.row("apps");
        h.key(KeyCode::Enter);
        h.row("web-1");
        let (store, mut writer) = reflector::store();
        for name in ["web-1", "web-2", "web-3"] {
            let pod: Pod = serde_yaml_ng::from_str(&POD.replace("web-1", name)).unwrap();
            writer.apply_watcher_event(&watcher::Event::Apply(pod));
        }
        let pods = views::listing_mut(&mut h.app.stack).pods.as_mut();
        pods.unwrap().store = store;
        h.frame();
        h.key(KeyCode::Char(' '));
        h.key(KeyCode::Char('j'));
        h.key(KeyCode::Char(' '));
        h.ctrl('d');
        assert!(h.screen().contains("Delete 2 "), "{}", h.screen());
        assert!(h.sent.lock().unwrap().is_empty(), "not before the answer");
        h.key(KeyCode::Char('y'));
        let sent = h.sent.clone();
        h.until("two requests", |_, _| sent.lock().unwrap().len() >= 2);
        std::thread::sleep(Duration::from_millis(50)); // a third one would be there by now
        let mut sent: Vec<_> = sent
            .lock()
            .unwrap()
            .iter()
            .map(|r| format!("{} {}", r.0, r.1))
            .collect();
        sent.sort();
        assert_eq!(sent.len(), 2, "{sent:?}");
        for (request, pod) in sent.iter().zip(["web-1", "web-3"]) {
            let expected = format!("DELETE /api/v1/namespaces/apps/pods/{pod}");
            assert!(request.trim_end_matches('?') == expected, "{sent:?}");
        }
    });
}
