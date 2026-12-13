//! Port forwarding for pods and services: the Ctrl+f popup, the background listeners and the
//! `:pf` pane. Forwards belong to the main loop, so they survive navigation and stop with it.

use k8s_openapi::api::core::v1::{Pod, Service};
use kube::{Api, Client, ResourceExt, api::ListParams, api::Portforwarder};
use ratatui::{
    Frame,
    crossterm::event::KeyCode,
    layout::{Constraint, Rect},
    style::{Color, Modifier, Style},
    text::{Line, Span},
    widgets::{Block, Cell, Clear, Paragraph, Row, Table, TableState, Wrap},
};
use std::{
    collections::HashSet,
    sync::{Arc, Mutex},
};
use tokio::{net::TcpStream, task::JoinSet};

#[derive(Clone, Copy, PartialEq, Debug)]
pub enum Kind {
    Pod,
    Service,
}

impl Kind {
    fn word(self) -> &'static str {
        match self {
            Kind::Pod => "pod",
            Kind::Service => "service",
        }
    }
}

/// What to forward to. For a service, `remote` is the service port, not the pod's.
#[derive(Clone, Debug)]
pub struct Target {
    pub kind: Kind,
    pub ns: String,
    pub name: String,
}

#[derive(Default)]
struct Status {
    open: usize,   // connections being carried right now
    error: String, // newest failure; cleared by the next connection that gets through
}

/// One listening local port. Dropping it closes the listener and its connections.
pub struct Forward {
    target: Target,
    pub local: u16,
    remote: u16,
    status: Arc<Mutex<Status>>,
    task: tokio::task::JoinHandle<()>,
}

impl Drop for Forward {
    fn drop(&mut self) {
        self.task.abort(); // the task owns the JoinSet, so its connections go with it
    }
}

/// How many forwards are running, and whether any of them reports an error.
pub fn summary(forwards: &[Forward]) -> (usize, bool) {
    let failing = forwards
        .iter()
        .any(|f| !f.status.lock().unwrap().error.is_empty());
    (forwards.len(), failing)
}

impl Forward {
    pub fn describe(&self) -> String {
        let t = &self.target;
        format!(
            "127.0.0.1:{} -> {} {}/{}:{}",
            self.local,
            t.kind.word(),
            t.ns,
            t.name,
            self.remote
        )
    }

    /// Bind the local port now, so "address in use" is reported at once, and serve in the background.
    pub fn start(
        rt: &tokio::runtime::Handle,
        client: &Client,
        target: Target,
        local: u16,
        remote: u16,
    ) -> std::io::Result<Self> {
        // Loopback only: anything wider would expose the cluster port to the local network.
        let listener = std::net::TcpListener::bind(("127.0.0.1", local))?;
        listener.set_nonblocking(true)?;
        let listener = {
            let _guard = rt.enter(); // from_std needs the runtime
            tokio::net::TcpListener::from_std(listener)?
        };
        let status: Arc<Mutex<Status>> = Arc::default();
        let task = {
            let (client, target, status) = (client.clone(), target.clone(), status.clone());
            rt.spawn(async move {
                // Check once up front, so a wrong port or a service without pods shows before first use.
                if let Err(e) = resolve(&client, &target, remote).await {
                    status.lock().unwrap().error = e;
                }
                let mut connections = JoinSet::new();
                loop {
                    let conn = match listener.accept().await {
                        Ok((conn, _)) => conn,
                        Err(e) => {
                            status.lock().unwrap().error = e.to_string();
                            tokio::time::sleep(std::time::Duration::from_secs(1)).await;
                            continue;
                        }
                    };
                    while connections.try_join_next().is_some() {} // forget finished ones
                    let (client, target, status) = (client.clone(), target.clone(), status.clone());
                    connections.spawn(async move {
                        status.lock().unwrap().open += 1;
                        let result = pipe(&client, &target, remote, conn, &status).await;
                        let mut s = status.lock().unwrap();
                        s.open -= 1;
                        if let Err(e) = result {
                            s.error = e;
                        }
                    });
                }
            })
        };
        Ok(Self {
            target,
            local,
            remote,
            status,
            task,
        })
    }
}

/// Kube's forwarder task is only detached on drop, so abort it explicitly.
struct Upstream(Portforwarder);

impl Drop for Upstream {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// Carry one local connection over its own port-forward stream.
async fn pipe(
    client: &Client,
    target: &Target,
    remote: u16,
    mut conn: TcpStream,
    status: &Mutex<Status>,
) -> Result<(), String> {
    // Resolved per connection, so a service forward survives its pod being replaced.
    let (pod, port) = resolve(client, target, remote).await?;
    let api: Api<Pod> = Api::namespaced(client.clone(), &target.ns);
    let mut up = Upstream(
        api.portforward(&pod, &[port])
            .await
            .map_err(|e| e.to_string())?,
    );
    let mut stream = up.0.take_stream(port).ok_or("no stream for the port")?;
    let failed =
        up.0.take_error(port)
            .ok_or("no error channel for the port")?;
    status.lock().unwrap().error.clear();
    tokio::select! {
        biased; // the server's reason ("connection refused") beats the closed stream it causes
        Some(e) = failed => Err(e),
        // a client hanging up mid-copy is normal, not a failure of the forward
        _ = tokio::io::copy_bidirectional(&mut conn, &mut stream) => Ok(()),
    }
}

/// The pod and pod port behind a target. Services have no port-forward of their own.
async fn resolve(client: &Client, target: &Target, remote: u16) -> Result<(String, u16), String> {
    let pods: Api<Pod> = Api::namespaced(client.clone(), &target.ns);
    if target.kind == Kind::Pod {
        pods.get(&target.name).await.map_err(|e| e.to_string())?;
        return Ok((target.name.clone(), remote));
    }
    let services: Api<Service> = Api::namespaced(client.clone(), &target.ns);
    let svc = services
        .get(&target.name)
        .await
        .map_err(|e| e.to_string())?;
    let selector = svc
        .spec
        .as_ref()
        .and_then(|s| s.selector.as_ref())
        .filter(|s| !s.is_empty())
        .ok_or("service has no selector")?
        .iter()
        .map(|(k, v)| format!("{k}={v}"))
        .collect::<Vec<_>>()
        .join(",");
    let list = pods
        .list(&ListParams::default().labels(&selector))
        .await
        .map_err(|e| e.to_string())?;
    service_backend(&svc, &list.items, remote)
}

/// First ready pod, and the service port translated to its `targetPort` (number, name or absent).
fn service_backend(svc: &Service, pods: &[Pod], port: u16) -> Result<(String, u16), String> {
    use k8s_openapi::apimachinery::pkg::util::intstr::IntOrString;
    let declared = svc
        .spec
        .iter()
        .flat_map(|s| s.ports.iter().flatten())
        .find(|p| p.port == i32::from(port) && p.protocol.as_deref() != Some("UDP"))
        .ok_or_else(|| format!("service has no TCP port {port}"))?;
    let pod = pods
        .iter()
        .find(|p| {
            let (ready, total) = crate::pod_ready(p);
            crate::pod_status(p) == "Running" && total > 0 && ready == total
        })
        .ok_or("no ready pod behind the service")?;
    let target = match &declared.target_port {
        None => i32::from(port),
        Some(IntOrString::Int(n)) => *n,
        Some(IntOrString::String(name)) => pod
            .spec
            .iter()
            .flat_map(|s| &s.containers)
            .flat_map(|c| c.ports.iter().flatten())
            .find(|p| p.name.as_ref() == Some(name))
            .map(|p| p.container_port)
            .ok_or_else(|| format!("pod has no port named {name}"))?,
    };
    let target = u16::try_from(target).map_err(|_| format!("bad target port {target}"))?;
    Ok((pod.name_any(), target))
}

/// First TCP port the pod's containers declare.
pub fn pod_port(pod: &Pod) -> Option<u16> {
    pod.spec
        .iter()
        .flat_map(|s| &s.containers)
        .flat_map(|c| c.ports.iter().flatten())
        .find(|p| p.protocol.as_deref() != Some("UDP"))
        .and_then(|p| u16::try_from(p.container_port).ok())
}

/// List keys (`name`, or `ns/name` when `scope` is all namespaces) that have a forward.
pub fn marked(forwards: &[Forward], kind: Kind, scope: Option<&str>) -> HashSet<String> {
    keys(forwards.iter().map(|f| &f.target), kind, scope)
}

fn keys<'a>(
    targets: impl Iterator<Item = &'a Target>,
    kind: Kind,
    scope: Option<&str>,
) -> HashSet<String> {
    targets
        .filter(|t| t.kind == kind)
        .filter_map(|t| match scope {
            None => Some(format!("{}/{}", t.ns, t.name)),
            Some(ns) => (ns == t.ns).then(|| t.name.clone()),
        })
        .collect()
}

// ---- Ctrl+f popup -------------------------------------------------------------------------

/// The ports being typed.
pub struct Dialog {
    pub target: Target,
    remote: String,
    local: String,
    on_local: bool, // which field has the cursor
    edited: bool,   // local was typed, so it stops following remote
    pub error: String,
}

pub enum Choice {
    Stay,
    Cancel,
    Start { local: u16, remote: u16 },
}

impl Dialog {
    pub fn new(target: Target, port: Option<u16>) -> Self {
        let port = port.map(|p| p.to_string()).unwrap_or_default();
        Self {
            target,
            remote: port.clone(),
            local: port,
            on_local: true,
            edited: false,
            error: String::new(),
        }
    }

    pub fn handle_key(&mut self, code: KeyCode) -> Choice {
        match code {
            KeyCode::Esc => return Choice::Cancel,
            KeyCode::Tab | KeyCode::BackTab | KeyCode::Up | KeyCode::Down => {
                self.on_local = !self.on_local
            }
            KeyCode::Char(c) if c.is_ascii_digit() => {
                let field = if self.on_local {
                    &mut self.local
                } else {
                    &mut self.remote
                };
                if field.len() < 5 {
                    field.push(c);
                    self.after_edit();
                }
            }
            KeyCode::Backspace => {
                if self.on_local {
                    self.local.pop()
                } else {
                    self.remote.pop()
                };
                self.after_edit();
            }
            KeyCode::Enter => {
                let port = |s: &str| s.parse::<u16>().ok().filter(|p| *p > 0);
                match (port(&self.local), port(&self.remote)) {
                    (Some(local), Some(remote)) => return Choice::Start { local, remote },
                    _ => self.error = "ports are 1-65535".into(),
                }
            }
            _ => {}
        }
        Choice::Stay
    }

    fn after_edit(&mut self) {
        self.error.clear();
        if self.on_local {
            self.edited = true;
        } else if !self.edited {
            self.local = self.remote.clone();
        }
    }

    pub fn render(&self, frame: &mut Frame) {
        // 60% of the screen wide; tall enough for both fields, the hint and the whole error.
        let width = frame.area().width * 60 / 100;
        let error_rows = wrapped_rows(&self.error, width.saturating_sub(3));
        let area = frame.area().centered(
            Constraint::Length(width),
            Constraint::Length(5 + error_rows),
        );
        let field = |label: &str, value: &str, focused: bool| {
            let style = if focused {
                Style::new().add_modifier(Modifier::REVERSED)
            } else {
                Style::new()
            };
            Line::from(vec![
                Span::raw(format!(" {label:<12}")),
                Span::styled(format!(" {value:<5} "), style),
            ])
        };
        let remote = match self.target.kind {
            Kind::Pod => "Pod port",
            Kind::Service => "Service port",
        };
        let lines = vec![
            field("Local port", &self.local, self.on_local),
            field(remote, &self.remote, !self.on_local),
            Line::styled(format!(" {}", self.error), Style::new().fg(Color::Red)),
            Line::styled(
                " Tab switch · Enter start · Esc cancel",
                Style::new().fg(crate::theme::DIM),
            ),
        ];

        let title = format!(" Port forward {}/{} ", self.target.ns, self.target.name);
        frame.render_widget(Clear, area);
        frame.render_widget(
            Paragraph::new(lines)
                .wrap(Wrap { trim: false })
                .block(Block::bordered().title(title)),
            area,
        );
        // the label is 12 wide plus the leading space, then a space inside the field
        let typed = if self.on_local {
            &self.local
        } else {
            &self.remote
        };
        frame.set_cursor_position((
            area.x + 1 + 13 + 1 + typed.len() as u16,
            area.y + 1 + u16::from(!self.on_local),
        ));
    }
}

/// Lines `text` takes when wrapped to `width` columns (at least one, for the empty row).
fn wrapped_rows(text: &str, width: u16) -> u16 {
    let width = usize::from(width.max(1));
    text.chars().count().div_ceil(width).max(1) as u16
}

/// The first free loopback port above `port`, to suggest when the wanted one is taken.
pub fn free_port_after(port: u16) -> Option<u16> {
    (port.checked_add(1)?..=port.saturating_add(100))
        .find(|p| std::net::TcpListener::bind(("127.0.0.1", *p)).is_ok())
}

// ---- `:pf` pane ---------------------------------------------------------------------------

pub fn render(
    frame: &mut Frame,
    area: Rect,
    forwards: &[Forward],
    table: &mut TableState,
    status: &str,
) {
    let rows = forwards.iter().map(|f| {
        let (open, error) = {
            let s = f.status.lock().unwrap();
            (s.open, s.error.clone())
        };
        let (text, color) = match (error.is_empty(), open) {
            (false, _) => (error, Color::Red),
            (true, 0) => ("listening".to_string(), Color::Green),
            (true, n) => (format!("active ({n})"), Color::Cyan),
        };
        Row::new(vec![
            Cell::from(f.target.name.clone()),
            Cell::from(f.target.kind.word()),
            Cell::from(f.target.ns.clone()),
            Cell::from(format!("127.0.0.1:{}", f.local)),
            Cell::from(f.remote.to_string()),
            Cell::from(text).style(Style::new().fg(color)),
        ])
    });
    let widths = [
        Constraint::Fill(2),
        Constraint::Length(8),
        Constraint::Fill(1),
        Constraint::Length(15),
        Constraint::Length(6),
        Constraint::Fill(2),
    ];
    if table.selected().is_none_or(|i| i >= forwards.len()) {
        table.select((!forwards.is_empty()).then(|| forwards.len() - 1));
    }
    let widget = Table::new(rows, widths)
        .header(
            Row::new(["NAME", "KIND", "NAMESPACE", "LOCAL", "PORT", "STATUS"])
                .style(Style::new().add_modifier(Modifier::BOLD)),
        )
        .block(
            Block::bordered()
                .title(format!(" Port forwards ({}) ", forwards.len()))
                .title_bottom(format!(" {status} ")),
        )
        .row_highlight_style(Style::new().add_modifier(Modifier::REVERSED));
    frame.render_stateful_widget(widget, area, table);
}

#[cfg(test)]
mod tests {
    use super::*;

    fn service(ports: &str) -> Service {
        serde_yaml_ng::from_str(&format!(
            r#"{{"metadata": {{"name": "web"}}, "spec": {{"ports": {ports}}}}}"#
        ))
        .unwrap()
    }

    fn pod(name: &str, ready: bool) -> Pod {
        serde_yaml_ng::from_str(&format!(
            r#"{{"metadata": {{"name": "{name}"}},
                "spec": {{"containers": [{{"name": "c", "ports": [{{"name": "http", "containerPort": 8080}}]}}]}},
                "status": {{"phase": "Running", "containerStatuses": [{{"name": "c", "ready": {ready}, "restartCount": 0, "image": "i", "imageID": "i"}}]}}}}"#
        ))
        .unwrap()
    }

    #[test]
    fn service_port_maps_to_a_ready_pods_target_port() {
        let svc = service(
            r#"[{"port": 80, "targetPort": "http"}, {"port": 81, "targetPort": 9000}, {"port": 82}, {"port": 53, "protocol": "UDP"}]"#,
        );
        let pods = [pod("starting", false), pod("up", true)];
        let to = |port| service_backend(&svc, &pods, port);
        assert_eq!(to(80), Ok(("up".into(), 8080)));
        assert_eq!(to(81), Ok(("up".into(), 9000)));
        assert_eq!(to(82), Ok(("up".into(), 82)));
        assert!(to(53).is_err()); // UDP cannot be forwarded
        assert!(to(99).is_err());
        assert!(service_backend(&svc, &pods[..1], 80).is_err()); // nothing ready
        assert_eq!(pod_port(&pods[0]), Some(8080));
    }

    #[test]
    fn marks_follow_kind_and_list_scope() {
        let t = |kind, ns: &str| Target {
            kind,
            ns: ns.into(),
            name: "web".into(),
        };
        let all = [t(Kind::Pod, "a"), t(Kind::Service, "b")];
        let marks = |kind, scope| keys(all.iter(), kind, scope);
        assert_eq!(marks(Kind::Pod, None), HashSet::from(["a/web".to_string()]));
        assert_eq!(
            marks(Kind::Pod, Some("a")),
            HashSet::from(["web".to_string()])
        );
        assert!(marks(Kind::Pod, Some("b")).is_empty());
        assert_eq!(
            marks(Kind::Service, Some("b")),
            HashSet::from(["web".to_string()])
        );
    }

    #[test]
    fn local_port_follows_remote_until_typed() {
        let target = Target {
            kind: Kind::Pod,
            ns: "a".into(),
            name: "web".into(),
        };
        let mut d = Dialog::new(target, None);
        assert!(matches!(d.handle_key(KeyCode::Enter), Choice::Stay)); // nothing typed
        d.handle_key(KeyCode::Tab);
        d.handle_key(KeyCode::Char('8'));
        d.handle_key(KeyCode::Char('0'));
        assert!(matches!(
            d.handle_key(KeyCode::Enter),
            Choice::Start {
                local: 80,
                remote: 80
            }
        ));
        d.handle_key(KeyCode::Tab);
        d.handle_key(KeyCode::Char('8'));
        assert!(matches!(
            d.handle_key(KeyCode::Enter),
            Choice::Start {
                local: 808,
                remote: 80
            }
        ));
    }

    #[test]
    fn long_errors_get_rows_and_a_free_port_is_found() {
        assert_eq!(wrapped_rows("", 40), 1);
        assert_eq!(wrapped_rows(&"x".repeat(40), 40), 1);
        assert_eq!(wrapped_rows(&"x".repeat(41), 40), 2);
        // hold a port, ask for the one below it: the answer must be free and above the request
        let held = std::net::TcpListener::bind(("127.0.0.1", 0)).unwrap();
        let port = held.local_addr().unwrap().port();
        let free = free_port_after(port - 1).unwrap();
        assert!(free > port && free <= port + 100);
        assert!(std::net::TcpListener::bind(("127.0.0.1", free)).is_ok());
    }

    fn dialog() -> Dialog {
        Dialog::new(
            Target {
                kind: Kind::Pod,
                ns: "a".into(),
                name: "web".into(),
            },
            None,
        )
    }

    #[test]
    fn dialog_rejects_bad_ports_and_clears_the_error_on_edit() {
        let mut d = dialog();
        d.handle_key(KeyCode::Char('0'));
        assert!(matches!(d.handle_key(KeyCode::Enter), Choice::Stay)); // port 0
        assert_eq!(d.error, "ports are 1-65535");
        for c in "99999".chars() {
            d.handle_key(KeyCode::Char(c));
        }
        assert!(d.local.len() <= 5, "at most five digits");
        assert!(matches!(d.handle_key(KeyCode::Enter), Choice::Stay)); // 099999 > 65535
        assert!(!d.error.is_empty());
        d.handle_key(KeyCode::Backspace);
        assert!(d.error.is_empty(), "typing clears the error");
        assert!(matches!(dialog().handle_key(KeyCode::Esc), Choice::Cancel));
        assert!(matches!(d.handle_key(KeyCode::Char('x')), Choice::Stay)); // non-digits are ignored
    }

    #[test]
    fn a_forward_holds_its_port_until_dropped() {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .unwrap();
        // a client that never connects: only the listener matters here
        let client = {
            let _guard = rt.enter();
            let config = kube::Config::new("http://127.0.0.1:9".parse().unwrap());
            Client::try_from(config).unwrap()
        };
        let port = free_port_after(41_000).unwrap();
        let target = || Target {
            kind: Kind::Pod,
            ns: "a".into(),
            name: "web".into(),
        };
        let forward = Forward::start(rt.handle(), &client, target(), port, 80).unwrap();
        let again = Forward::start(rt.handle(), &client, target(), port, 80);
        assert_eq!(
            again.err().map(|e| e.kind()),
            Some(std::io::ErrorKind::AddrInUse)
        );
        drop(forward);
        // the abort lands on the runtime thread; wait for the listener to go
        let freed = (0..50).any(|_| {
            std::thread::sleep(std::time::Duration::from_millis(20));
            std::net::TcpListener::bind(("127.0.0.1", port)).is_ok()
        });
        assert!(
            freed,
            "port {port} should be free after the forward is dropped"
        );
        assert_eq!(summary(&[]), (0, false));
    }
}
