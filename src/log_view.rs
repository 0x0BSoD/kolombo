//! Live pod logs: one follow stream per container, merged by timestamp.

use futures::{AsyncBufReadExt, StreamExt};
use k8s_openapi::{api::core::v1::Pod, jiff::Timestamp};
use kube::{
    Api, Client, ResourceExt,
    api::{ListParams, LogParams},
};
use ratatui::{
    Frame,
    crossterm::event::{KeyCode, KeyEvent, KeyModifiers},
    layout::Rect,
    style::{Color, Modifier, Style},
    text::{Line, Span},
    widgets::{Block, Paragraph},
};
use std::{
    collections::{HashMap, HashSet, VecDeque},
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{
    runtime::Handle,
    task::{AbortHandle, JoinHandle, JoinSet},
};

const CAP: usize = 20_000; // lines kept; the oldest go first
const RETRY: Duration = Duration::from_secs(3);
const RESCAN: Duration = Duration::from_secs(5); // how often a group looks for new or gone pods
const MAX_STREAMS: usize = 50; // containers followed at once in a group
const NAME_MAX: usize = 32; // longest source label shown
const NO_SOURCE: usize = usize::MAX; // notes that belong to no container
const PALETTE: [Color; 6] = [
    Color::Cyan,
    Color::Magenta,
    Color::Yellow,
    Color::Green,
    Color::Blue,
    Color::LightRed,
];

#[derive(Clone, Copy, PartialEq, Debug)]
enum Range {
    Minutes(i64),
    All,
}

struct LogLine {
    ts: i128, // unix nanoseconds, the merge key
    clock: String,
    container: usize, // index into Buf::names
    text: String,
    note: bool, // our own message (stream error), not pod output
}

#[derive(Default)]
struct Buf {
    lines: VecDeque<LogLine>, // sorted by ts
    names: Vec<String>,       // one label per followed container; LogLine::container indexes it
}

/// Keep the end of a long label: for pods it is the part that tells them apart.
fn short(name: &str) -> String {
    let n = name.chars().count();
    if n <= NAME_MAX {
        return name.to_string();
    }
    let tail: String = name.chars().skip(n - (NAME_MAX - 1)).collect();
    format!("…{tail}")
}

fn register(shared: &Mutex<Buf>, label: &str) -> usize {
    let mut b = shared.lock().unwrap();
    b.names.push(short(label));
    b.names.len() - 1
}

/// `2026-11-23T10:15:30.123456789Z message` -> timestamp + message. Lines without a timestamp
/// (should not happen with `timestamps: true`) keep the whole text and sort as "now".
fn parse(container: usize, raw: &str) -> LogLine {
    let (stamp, text) = raw.split_once(' ').unwrap_or((raw, ""));
    match stamp.parse::<Timestamp>() {
        Ok(t) => LogLine {
            ts: t.as_nanosecond(),
            clock: t.strftime("%H:%M:%S").to_string(),
            container,
            text: text.to_string(),
            note: false,
        },
        Err(_) => note_or_plain(container, raw, false),
    }
}

fn note_or_plain(container: usize, text: &str, note: bool) -> LogLine {
    let now = Timestamp::now();
    LogLine {
        ts: now.as_nanosecond(),
        clock: now.strftime("%H:%M:%S").to_string(),
        container,
        text: text.to_string(),
        note,
    }
}

fn push(shared: &Mutex<Buf>, line: LogLine) {
    let mut b = shared.lock().unwrap();
    let at = if b.lines.back().is_none_or(|l| l.ts <= line.ts) {
        b.lines.len()
    } else {
        b.lines.partition_point(|l| l.ts <= line.ts)
    };
    b.lines.insert(at, line);
    if b.lines.len() > CAP + 1000 {
        b.lines.drain(..1000); // drop in chunks so this is not O(n) per line
    }
}

/// Follow one container forever: reconnects after the stream ends or fails (restart, still
/// starting), asking only for lines newer than the last one seen.
async fn follow(
    api: Api<Pod>,
    pod: String,
    container: String,
    index: usize,
    range: Range,
    shared: Arc<Mutex<Buf>>,
) {
    let mut last: Option<i128> = None;
    let mut last_note = String::new();
    loop {
        let mut lp = LogParams {
            container: Some(container.clone()),
            follow: true,
            timestamps: true,
            ..Default::default()
        };
        match (last, range) {
            (Some(t), _) => lp.since_time = Timestamp::from_nanosecond(t + 1).ok(),
            (None, Range::Minutes(m)) => lp.since_seconds = Some(m * 60),
            (None, Range::All) => lp.tail_lines = Some(CAP as i64),
        }
        match api.log_stream(&pod, &lp).await {
            Ok(stream) => {
                last_note.clear();
                let mut lines = Box::pin(stream.lines());
                while let Some(item) = lines.next().await {
                    match item {
                        Ok(raw) => {
                            let line = parse(index, &raw);
                            if last.is_some_and(|l| line.ts <= l) {
                                continue; // already shown before the reconnect
                            }
                            last = Some(line.ts);
                            push(&shared, line);
                        }
                        Err(_) => break,
                    }
                }
            }
            Err(e) => {
                let msg = format!("{e}");
                if msg != last_note {
                    push(&shared, note_or_plain(index, &msg, true));
                    last_note = msg;
                }
            }
        }
        tokio::time::sleep(RETRY).await;
    }
}

/// Follow every container of the pods a label selector matches, and keep looking: pods that
/// appear later (a rollout, a scale-up) join, pods that are gone stop.
async fn supervise(
    client: Client,
    scope: Option<String>,
    labels: String,
    range: Range,
    shared: Arc<Mutex<Buf>>,
) {
    let pods: Api<Pod> = match &scope {
        Some(ns) => Api::namespaced(client.clone(), ns),
        None => Api::all(client.clone()),
    };
    let lp = ListParams::default().labels(&labels);
    // Dropping the set (this task being aborted) aborts every stream in it.
    let mut set = JoinSet::new();
    let mut running: HashMap<(String, String, String), AbortHandle> = HashMap::new();
    let mut last_note = String::new();
    loop {
        match pods.list(&lp).await {
            Ok(list) => {
                last_note.clear();
                let mut alive = HashSet::new();
                for pod in list.items {
                    let (ns, name) = (pod.namespace().unwrap_or_default(), pod.name_any());
                    let containers = crate::container_names(&pod);
                    let many = containers.len() > 1;
                    for c in containers {
                        let key = (ns.clone(), name.clone(), c.clone());
                        alive.insert(key.clone());
                        if running.contains_key(&key) {
                            continue;
                        }
                        if running.len() >= MAX_STREAMS {
                            let msg = format!("showing the first {MAX_STREAMS} containers only");
                            if msg != last_note {
                                push(&shared, note_or_plain(NO_SOURCE, &msg, true));
                                last_note = msg;
                            }
                            continue;
                        }
                        let label = if many {
                            format!("{name}/{c}")
                        } else {
                            name.clone()
                        };
                        let index = register(&shared, &label);
                        let api = Api::namespaced(client.clone(), &ns);
                        let handle =
                            set.spawn(follow(api, name.clone(), c, index, range, shared.clone()));
                        running.insert(key, handle);
                    }
                }
                running.retain(|k, h| {
                    let keep = alive.contains(k);
                    if !keep {
                        h.abort();
                    }
                    keep
                });
            }
            Err(e) => {
                let msg = format!("{e}");
                if msg != last_note {
                    push(&shared, note_or_plain(NO_SOURCE, &msg, true));
                    last_note = msg;
                }
            }
        }
        // Reap finished (aborted) streams so the set does not grow.
        while set.try_join_next().is_some() {}
        tokio::time::sleep(RESCAN).await;
    }
}

enum Source {
    /// Some containers of one pod.
    Pod {
        api: Api<Pod>,
        containers: Vec<String>,
    },
    /// All pods matching a selector.
    Group {
        client: Client,
        scope: Option<String>,
        labels: String,
    },
}

pub struct LogView {
    source: Source,
    rt: Handle,
    title: String, // the pod, or the workload a group was opened from
    range: Range,
    follow: bool, // "autoscroll"
    wrap: bool,
    full: bool,     // bare text over the whole screen, for copy-paste
    top: usize,     // first shown line while not following
    hscroll: usize, // columns skipped when not wrapping
    height: usize,  // body rows, learned at render time
    shared: Arc<Mutex<Buf>>,
    tasks: Vec<JoinHandle<()>>,
}

impl Drop for LogView {
    fn drop(&mut self) {
        for t in &self.tasks {
            t.abort(); // a dropped JoinHandle would leave the streams running
        }
    }
}

impl LogView {
    pub fn new(api: Api<Pod>, rt: Handle, pod: String, containers: Vec<String>) -> Self {
        Self::with(Source::Pod { api, containers }, rt, pod)
    }

    /// Merged logs of every pod that `labels` selects in `scope` (None = all namespaces).
    pub fn group(
        client: Client,
        rt: Handle,
        scope: Option<String>,
        labels: String,
        title: String,
    ) -> Self {
        let source = Source::Group {
            client,
            scope,
            labels,
        };
        Self::with(source, rt, title)
    }

    fn with(source: Source, rt: Handle, title: String) -> Self {
        let mut v = Self {
            source,
            rt,
            title,
            range: Range::Minutes(1),
            follow: true,
            wrap: false,
            full: false,
            top: 0,
            hscroll: 0,
            height: 1,
            shared: Arc::default(),
            tasks: vec![],
        };
        v.start();
        v
    }

    fn start(&mut self) {
        // A fresh buffer per start: a task that is aborted mid-poll can still write once more,
        // and it must write into the old one.
        self.shared = Arc::default();
        let (range, shared) = (self.range, self.shared.clone());
        self.tasks = match &self.source {
            Source::Pod { api, containers } => {
                // `title` may be a `namespace/name` list key; the API wants the bare name.
                let pod = self.title.rsplit('/').next().unwrap_or(&self.title);
                containers
                    .iter()
                    .map(|c| {
                        let index = register(&shared, c);
                        let follower = follow(
                            api.clone(),
                            pod.to_string(),
                            c.clone(),
                            index,
                            range,
                            shared.clone(),
                        );
                        self.rt.spawn(follower)
                    })
                    .collect()
            }
            Source::Group {
                client,
                scope,
                labels,
            } => vec![self.rt.spawn(supervise(
                client.clone(),
                scope.clone(),
                labels.clone(),
                range,
                shared,
            ))],
        };
    }

    fn set_range(&mut self, range: Range) {
        for t in self.tasks.drain(..) {
            t.abort();
        }
        self.range = range;
        self.follow = false; // choosing a range means "let me read it"
        self.top = 0;
        self.start();
    }

    pub fn is_full(&self) -> bool {
        self.full
    }

    pub fn pod(&self) -> &str {
        &self.title
    }

    fn scroll_to(&mut self, to: usize, last: usize) {
        self.follow = false; // scrolling by hand always stops autoscroll
        self.top = to.min(last);
    }

    /// true = close the view.
    pub fn handle_key(&mut self, key: KeyEvent) -> bool {
        let n = self.shared.lock().unwrap().lines.len();
        let last = n.saturating_sub(1);
        let ctrl = key.modifiers.contains(KeyModifiers::CONTROL);
        let half = (self.height / 2).max(1);
        match key.code {
            KeyCode::Char('1') => self.set_range(Range::Minutes(1)),
            KeyCode::Char('2') => self.set_range(Range::Minutes(5)),
            KeyCode::Char('3') => self.set_range(Range::Minutes(15)),
            KeyCode::Char('0') => self.set_range(Range::All),
            KeyCode::Char('s') => self.follow = !self.follow,
            KeyCode::Char('f') => self.full = !self.full,
            KeyCode::Esc if self.full => self.full = false,
            KeyCode::Char('w') => {
                self.wrap = !self.wrap;
                self.hscroll = 0;
            }
            KeyCode::Char('j') | KeyCode::Down => self.scroll_to(self.top + 1, last),
            KeyCode::Char('k') | KeyCode::Up => self.scroll_to(self.top.saturating_sub(1), last),
            KeyCode::Char('d') if ctrl => self.scroll_to(self.top + half, last),
            KeyCode::Char('u') if ctrl => self.scroll_to(self.top.saturating_sub(half), last),
            KeyCode::PageDown => self.scroll_to(self.top + self.height, last),
            KeyCode::PageUp => self.scroll_to(self.top.saturating_sub(self.height), last),
            KeyCode::Char('g') => self.scroll_to(0, last),
            KeyCode::Char('G') => self.follow = true,
            KeyCode::Char('l') | KeyCode::Right if !self.wrap => self.hscroll += 8,
            KeyCode::Char('h') | KeyCode::Left if !self.wrap => {
                self.hscroll = self.hscroll.saturating_sub(8)
            }
            KeyCode::Esc | KeyCode::Char('q') => return true,
            _ => {}
        }
        false
    }

    pub fn render(&mut self, frame: &mut Frame, area: Rect, message: &str) {
        let border = if self.full { 0 } else { 2 };
        self.height = area.height.saturating_sub(border).max(1) as usize;
        let (border, bare) = if self.full { (0, true) } else { (2, false) };
        let buf = self.shared.lock().unwrap();
        let multi = buf.names.len() > 1;
        let name_w = if multi {
            buf.names
                .iter()
                .map(|c| c.chars().count())
                .max()
                .unwrap_or(0)
        } else {
            0
        };
        let fmt = Fmt {
            wrap: self.wrap,
            hscroll: self.hscroll,
            width: area.width.saturating_sub(border) as usize,
            multi,
            name_w,
            bare,
        };

        let n = buf.lines.len();
        let rows: Vec<Line> = if self.follow {
            // Walk back from the newest line until the screen is full.
            let (mut acc, mut count, mut i) = (Vec::new(), 0, n);
            while i > 0 && count < self.height {
                i -= 1;
                let r = fmt.rows(&buf.lines[i], &buf.names);
                count += r.len();
                acc.push(r);
            }
            self.top = i; // so turning autoscroll off keeps what you see
            let mut flat: Vec<Line> = acc.into_iter().rev().flatten().collect();
            flat.drain(..flat.len().saturating_sub(self.height));
            flat
        } else {
            self.top = self.top.min(n.saturating_sub(1));
            let (mut out, mut i) = (Vec::new(), self.top);
            while i < n && out.len() < self.height {
                out.extend(fmt.rows(&buf.lines[i], &buf.names));
                i += 1;
            }
            out.truncate(self.height);
            out
        };
        drop(buf);

        if self.full {
            frame.render_widget(Paragraph::new(rows), area);
            return;
        }
        let dim = Style::new().fg(crate::theme::DIM);
        let on = Style::new().add_modifier(Modifier::BOLD).fg(Color::Yellow);
        let choice = |label: &str, range: Range| {
            Span::styled(
                format!(" {label} "),
                if self.range == range {
                    on.add_modifier(Modifier::REVERSED)
                } else {
                    dim
                },
            )
        };
        let title = Line::from(vec![
            Span::raw(" Logs "),
            choice("1:1m", Range::Minutes(1)),
            choice("2:5m", Range::Minutes(5)),
            choice("3:15m", Range::Minutes(15)),
            choice("0:all", Range::All),
        ]);
        let flag = |name: &str, on_: bool| {
            if on_ {
                Span::styled(format!(" {name} ● "), Style::new().fg(Color::Green))
            } else {
                Span::styled(format!(" {name} ○ "), dim)
            }
        };
        let tags = Line::from(vec![
            flag("autoscroll", self.follow),
            flag("wrap", self.wrap),
            Span::styled(format!(" {n} lines · UTC "), dim),
        ])
        .right_aligned();
        let body = if rows.is_empty() {
            vec![Line::styled("no lines in this range yet…", dim)]
        } else {
            rows
        };
        frame.render_widget(
            Paragraph::new(body).block(
                Block::bordered()
                    .title(title)
                    .title(tags)
                    .title_bottom(format!(" {message} ")),
            ),
            area,
        );
    }
}

/// How to turn one log line into screen rows.
struct Fmt {
    wrap: bool,
    hscroll: usize,
    width: usize,
    multi: bool,
    name_w: usize,
    bare: bool, // no clock, no container name
}

impl Fmt {
    fn prefix_width(&self) -> usize {
        if self.bare {
            return 0;
        }
        9 + if self.multi { self.name_w + 1 } else { 0 }
    }

    fn rows(&self, l: &LogLine, names: &[String]) -> Vec<Line<'static>> {
        let dim = Style::new().fg(crate::theme::DIM);
        let text = crate::sanitize::clean(&l.text);
        let mut head = if self.bare {
            vec![]
        } else {
            vec![Span::styled(format!("{} ", l.clock), dim)]
        };
        if self.multi && !self.bare {
            let color = PALETTE[l.container % PALETTE.len()];
            let name = names.get(l.container).map_or("", |n| n.as_str());
            head.push(Span::styled(
                format!("{name:<w$} ", w = self.name_w),
                Style::new().fg(color),
            ));
        }
        let style = text_style(&text, l.note);
        if !self.wrap {
            let shown: String = text.chars().skip(self.hscroll).collect();
            head.push(Span::styled(shown, style));
            return vec![Line::from(head)];
        }
        let room = self.width.saturating_sub(self.prefix_width()).max(10);
        let chars: Vec<char> = text.chars().collect();
        if chars.is_empty() {
            return vec![Line::from(head)];
        }
        chars
            .chunks(room)
            .enumerate()
            .map(|(i, c)| {
                let part = Span::styled(c.iter().collect::<String>(), style);
                if i == 0 {
                    let mut first = head.clone();
                    first.push(part);
                    Line::from(first)
                } else {
                    Line::from(vec![Span::raw(" ".repeat(self.prefix_width())), part]) // continuation rows line up under the text
                }
            })
            .collect()
    }
}

fn text_style(t: &str, note: bool) -> Style {
    if note {
        return Style::new()
            .fg(crate::theme::DIM)
            .add_modifier(Modifier::ITALIC);
    }
    let has = |needles: &[&str]| needles.iter().any(|n| t.contains(n));
    if has(&[
        "ERROR",
        "FATAL",
        "level=error",
        "\"level\":\"error\"",
        "panic:",
    ]) {
        Style::new().fg(Color::Red)
    } else if has(&["WARN", "level=warn", "\"level\":\"warn"]) {
        Style::new().fg(Color::Yellow)
    } else {
        Style::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_timestamp_and_orders_lines() {
        let a = parse(0, "2026-11-23T10:00:05.5Z second");
        let b = parse(1, "2026-11-23T10:00:05.123456789Z first");
        assert_eq!((a.text.as_str(), a.clock.as_str()), ("second", "10:00:05"));
        assert!(b.ts < a.ts); // ".123…" is earlier than ".5", though "5Z" sorts before "1" as text
        let shared = Mutex::new(Buf::default());
        push(&shared, a);
        push(&shared, b);
        let texts: Vec<_> = shared
            .lock()
            .unwrap()
            .lines
            .iter()
            .map(|l| l.text.clone())
            .collect();
        assert_eq!(texts, ["first", "second"]);
    }

    #[test]
    fn long_labels_keep_their_tail() {
        assert_eq!(short("web-1"), "web-1");
        let long = format!("{}-abc12", "x".repeat(60));
        let s = short(&long);
        assert_eq!(s.chars().count(), NAME_MAX);
        assert!(s.starts_with('…') && s.ends_with("-abc12"));
    }

    #[test]
    fn wrap_continues_under_the_text_and_names_show_for_many_containers() {
        let line = parse(1, "2026-11-23T10:00:00Z 0123456789abcdefghij");
        let names = vec!["web".to_string(), "sidecar".to_string()];
        let f = Fmt {
            wrap: true,
            hscroll: 0,
            width: 9 + 8 + 10,
            multi: true,
            name_w: 7,
            bare: false,
        };
        let rows = f.rows(&line, &names);
        let text = |l: &Line| {
            l.spans
                .iter()
                .map(|s| s.content.to_string())
                .collect::<String>()
        };
        assert_eq!(rows.len(), 2);
        assert_eq!(text(&rows[0]), "10:00:00 sidecar 0123456789");
        assert_eq!(text(&rows[1]), "                 abcdefghij");

        let bare = Fmt {
            bare: true,
            width: 10,
            ..f
        };
        assert_eq!(
            bare.rows(&line, &names)
                .iter()
                .map(text)
                .collect::<Vec<_>>(),
            ["0123456789", "abcdefghij"]
        );
    }
}
