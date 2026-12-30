//! Live pod logs: one follow stream per container, merged by timestamp.

use futures::{AsyncBufRead, AsyncBufReadExt};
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
    top: usize, // first shown line while not following; here, because `push` moves the lines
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

/// `2026-11-23T10:15:30.123456789Z message` -> timestamp + message. None without a timestamp: with
/// `timestamps: true` that is the kubelet talking, not the container.
fn parse(container: usize, raw: &str) -> Option<LogLine> {
    let (stamp, text) = raw.split_once(' ').unwrap_or((raw, ""));
    let t = stamp.parse::<Timestamp>().ok()?;
    Some(LogLine {
        ts: t.as_nanosecond(),
        clock: t.strftime("%H:%M:%S").to_string(),
        container,
        text: crate::sanitize::clean(text),
        note: false,
    })
}

fn note_or_plain(container: usize, text: &str, note: bool) -> LogLine {
    let now = Timestamp::now();
    LogLine {
        ts: now.as_nanosecond(),
        clock: now.strftime("%H:%M:%S").to_string(),
        container,
        text: crate::sanitize::clean(text),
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
    // keep the same line at the top, except at the very start: that stays the start
    if b.top > 0 && at <= b.top {
        b.top += 1;
    }
    if b.lines.len() > CAP + 1000 {
        b.lines.drain(..1000); // drop in chunks so this is not O(n) per line
        b.top = b.top.saturating_sub(1000);
    }
}

/// Where a stream is, kept across reconnects.
#[derive(Default)]
struct Position {
    last: Option<i128>, // the newest timestamp seen
    said: String,       // the last line without one, which every reconnect can repeat
}

/// Read one connection to its end. Bytes that are not UTF-8 are replaced, not treated as a failure.
async fn read_lines(
    stream: impl AsyncBufRead,
    container: usize,
    position: &mut Position,
    shared: &Mutex<Buf>,
) -> std::io::Result<()> {
    // `sinceTime` has a resolution of seconds, so a reconnect repeats some lines. Only those are
    // dropped: within a connection, stdout and stderr can be slightly out of order.
    let resumed_from = position.last;
    let mut stream = std::pin::pin!(stream);
    let mut raw = Vec::new();
    loop {
        raw.clear();
        if stream.read_until(b'\n', &mut raw).await? == 0 {
            return Ok(());
        }
        let text = String::from_utf8_lossy(&raw);
        let text = text.trim_end_matches(['\n', '\r']);
        match parse(container, text) {
            Some(line) => {
                if resumed_from.is_some_and(|t| line.ts <= t) {
                    continue;
                }
                position.last = position.last.max(Some(line.ts));
                position.said.clear();
                push(shared, line);
            }
            None if position.said == text => {}
            None => {
                position.said = text.to_string();
                push(shared, note_or_plain(container, text, true));
            }
        }
    }
}

/// Follow one container forever: reconnects after the stream ends or fails (restart, still
/// starting), asking only for lines newer than the last one seen. With `previous`, read the log of
/// the last terminated instance once instead.
async fn follow(
    api: Api<Pod>,
    pod: String,
    container: String,
    index: usize,
    range: Range,
    previous: bool,
    shared: Arc<Mutex<Buf>>,
) {
    let mut position = Position::default();
    let mut last_note = String::new();
    loop {
        let mut lp = LogParams {
            container: Some(container.clone()),
            follow: !previous,
            previous,
            timestamps: true,
            ..Default::default()
        };
        // A dead instance may have stopped long before any time range, so take its tail.
        let range = if previous { Range::All } else { range };
        match (position.last, range) {
            (Some(t), _) => lp.since_time = Timestamp::from_nanosecond(t + 1).ok(),
            (None, Range::Minutes(m)) => lp.since_seconds = Some(m * 60),
            (None, Range::All) => lp.tail_lines = Some(CAP as i64),
        }
        match api.log_stream(&pod, &lp).await {
            Ok(stream) => {
                last_note.clear();
                let read = read_lines(stream, index, &mut position, &shared).await;
                // a live log reconnects and goes on; this one would just look complete
                if let (Err(e), true) = (read, previous) {
                    let msg = format!("log cut short: {e}");
                    push(&shared, note_or_plain(index, &msg, true));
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
        if previous {
            return; // that log is finished; there is nothing to wait for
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
    previous: bool,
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
    let mut capped = false;
    loop {
        match pods.list(&lp).await {
            Ok(list) => {
                last_note.clear();
                let mut alive = HashSet::new();
                let was_capped = std::mem::take(&mut capped);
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
                            if !was_capped && !capped {
                                push(&shared, note_or_plain(NO_SOURCE, &msg, true));
                            }
                            capped = true;
                            continue;
                        }
                        let label = if many {
                            format!("{name}/{c}")
                        } else {
                            name.clone()
                        };
                        let index = register(&shared, &label);
                        let api = Api::namespaced(client.clone(), &ns);
                        let handle = set.spawn(follow(
                            api,
                            name.clone(),
                            c,
                            index,
                            range,
                            previous,
                            shared.clone(),
                        ));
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
    previous: bool, // the logs of the containers' last terminated instances
    query: String,  // search text, matched ignoring ASCII case
    typing: bool,   // the search text is being typed
    only: bool,     // show matching lines only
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
            previous: false,
            query: String::new(),
            typing: false,
            only: true,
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
        let (range, previous, shared) = (self.range, self.previous, self.shared.clone());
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
                            previous,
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
                previous,
                shared,
            ))],
        };
    }

    fn set_range(&mut self, range: Range) {
        self.range = range;
        self.follow = false; // choosing a range means "let me read it"
        self.restart();
    }

    fn restart(&mut self) {
        for t in self.tasks.drain(..) {
            t.abort();
        }
        self.start(); // a new buffer, read from its top
    }

    /// Keys are search text right now, not commands.
    pub fn typing(&self) -> bool {
        self.typing
    }

    pub fn is_full(&self) -> bool {
        self.full
    }

    pub fn pod(&self) -> &str {
        &self.title
    }

    /// Move by hand `count` lines down (or up), skipping lines the filter hides.
    fn scroll(&mut self, down: bool, count: usize) {
        self.follow = false; // scrolling by hand always stops autoscroll
        let needle = self.filter();
        let mut buf = self.shared.lock().unwrap();
        for _ in 0..count {
            match next_match(&buf.lines, buf.top, down, &needle) {
                Some(i) => buf.top = i,
                None => break,
            }
        }
    }

    /// What a line must contain to be shown: nothing unless a search is filtering.
    fn filter(&self) -> String {
        if self.only {
            self.query.to_ascii_lowercase()
        } else {
            String::new()
        }
    }

    /// `n` / `N`: the next or previous line that matches the search.
    fn jump(&mut self, down: bool) {
        if self.query.is_empty() {
            return;
        }
        let needle = self.query.to_ascii_lowercase();
        let mut buf = self.shared.lock().unwrap();
        if let Some(i) = next_match(&buf.lines, buf.top, down, &needle) {
            buf.top = i;
            self.follow = false;
        }
    }

    /// true = close the view.
    pub fn handle_key(&mut self, key: KeyEvent) -> bool {
        let ctrl = key.modifiers.contains(KeyModifiers::CONTROL);
        if self.typing {
            match key.code {
                KeyCode::Char(c) if !ctrl => self.query.push(c),
                KeyCode::Backspace => {
                    self.query.pop();
                }
                KeyCode::Enter => self.typing = false,
                KeyCode::Esc => {
                    self.typing = false;
                    self.query.clear();
                }
                _ => {}
            }
            return false;
        }
        let half = (self.height / 2).max(1);
        match key.code {
            KeyCode::Char('1') if !self.previous => self.set_range(Range::Minutes(1)),
            KeyCode::Char('2') if !self.previous => self.set_range(Range::Minutes(5)),
            KeyCode::Char('3') if !self.previous => self.set_range(Range::Minutes(15)),
            KeyCode::Char('0') if !self.previous => self.set_range(Range::All),
            KeyCode::Char('p') => {
                self.previous = !self.previous;
                self.follow = true;
                self.restart();
            }
            KeyCode::Char('/') => {
                self.query.clear();
                self.typing = true;
                self.full = false; // the search text is not drawn there
            }
            KeyCode::Char('n') => self.jump(true),
            KeyCode::Char('N') => self.jump(false),
            KeyCode::Char('m') => self.only = !self.only,
            KeyCode::Char('s') => self.follow = !self.follow,
            KeyCode::Char('f') => self.full = !self.full,
            KeyCode::Esc if !self.query.is_empty() => self.query.clear(),
            KeyCode::Esc if self.full => self.full = false,
            KeyCode::Char('w') => {
                self.wrap = !self.wrap;
                self.hscroll = 0;
            }
            KeyCode::Char('j') | KeyCode::Down => self.scroll(true, 1),
            KeyCode::Char('k') | KeyCode::Up => self.scroll(false, 1),
            KeyCode::Char('d') if ctrl => self.scroll(true, half),
            KeyCode::Char('u') if ctrl => self.scroll(false, half),
            KeyCode::PageDown => self.scroll(true, self.height),
            KeyCode::PageUp => self.scroll(false, self.height),
            KeyCode::Char('g') => {
                self.follow = false;
                self.shared.lock().unwrap().top = 0;
            }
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

    pub fn title(&self) -> &str {
        &self.title
    }

    /// The lines held, with full timestamps; only the matches while only they are shown.
    pub fn text(&self) -> String {
        let needle = self.query.to_ascii_lowercase();
        let filter = if self.only { needle.as_str() } else { "" };
        let buf = self.shared.lock().unwrap();
        let mut out = String::new();
        for line in buf.lines.iter().filter(|l| matches(l, filter)) {
            let at = k8s_openapi::jiff::Timestamp::from_nanosecond(line.ts)
                .map_or_else(|_| line.clock.clone(), |t| t.to_string());
            let name = buf.names.get(line.container).map_or("", String::as_str);
            out.push_str(&format!("{at} {name} {}\n", line.text));
        }
        out
    }

    pub fn render(&mut self, frame: &mut Frame, area: Rect, message: &str) {
        let border = if self.full { 0 } else { 2 };
        self.height = area.height.saturating_sub(border).max(1) as usize;
        let (border, bare) = if self.full { (0, true) } else { (2, false) };
        let mut buf = self.shared.lock().unwrap();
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
        let needle = self.query.to_ascii_lowercase();
        let filter = if self.only { needle.as_str() } else { "" };
        let show = |i: usize| {
            let line = &buf.lines[i];
            let mut rows = fmt.rows(line, &buf.names);
            if !needle.is_empty() {
                rows = rows.into_iter().map(|r| highlight(r, &needle)).collect();
            }
            rows
        };
        let top;
        let rows: Vec<Line> = if self.follow {
            // Walk back from the newest line until the screen is full.
            let (mut acc, mut count, mut i) = (Vec::new(), 0, n);
            while i > 0 && count < self.height {
                i -= 1;
                if !matches(&buf.lines[i], filter) {
                    continue;
                }
                let r = show(i);
                count += r.len();
                acc.push(r);
            }
            top = i; // so turning autoscroll off keeps what you see
            let mut flat: Vec<Line> = acc.into_iter().rev().flatten().collect();
            flat.drain(..flat.len().saturating_sub(self.height));
            flat
        } else {
            top = snap(&buf.lines, buf.top.min(n.saturating_sub(1)), filter);
            let (mut out, mut i) = (Vec::new(), top);
            while i < n && out.len() < self.height {
                if matches(&buf.lines[i], filter) {
                    out.extend(show(i));
                }
                i += 1;
            }
            out.truncate(self.height);
            out
        };
        buf.top = top;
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
        let title = if self.previous {
            Line::from(Span::styled(" Logs · previous instance ", on))
        } else {
            Line::from(vec![
                Span::raw(" Logs "),
                choice("1:1m", Range::Minutes(1)),
                choice("2:5m", Range::Minutes(5)),
                choice("3:15m", Range::Minutes(15)),
                choice("0:all", Range::All),
            ])
        };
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
            let why = if n > 0 {
                "no line matches the search - Esc clears it"
            } else {
                "no lines in this range yet…"
            };
            vec![Line::styled(why, dim)]
        } else {
            rows
        };
        let search = if self.typing {
            format!(" /{}▏", self.query)
        } else if self.query.is_empty() {
            format!(" {message} ")
        } else {
            let mode = if self.only {
                "matches only"
            } else {
                "all lines"
            };
            format!(" /{} · {mode} {message} ", self.query)
        };
        frame.render_widget(
            Paragraph::new(body).block(
                Block::bordered()
                    .title(title)
                    .title(tags)
                    .title_bottom(search),
            ),
            area,
        );
    }
}

fn matches(line: &LogLine, needle: &str) -> bool {
    needle.is_empty() || line.text.to_ascii_lowercase().contains(needle)
}

/// `top`, unless nothing from there on matches: then the nearest match above it.
fn snap(lines: &VecDeque<LogLine>, top: usize, needle: &str) -> usize {
    if lines.iter().skip(top).any(|l| matches(l, needle)) {
        top
    } else {
        next_match(lines, top, false, needle).unwrap_or(top)
    }
}

/// The nearest line after (or before) `from` that contains `needle`.
fn next_match(lines: &VecDeque<LogLine>, from: usize, down: bool, needle: &str) -> Option<usize> {
    let hit = |i: &usize| matches(&lines[*i], needle);
    if down {
        (from + 1..lines.len()).find(hit)
    } else {
        (0..from.min(lines.len())).rev().find(hit)
    }
}

/// Reverse the matched parts of one screen row. A match cut by wrapping is not marked.
fn highlight(line: Line<'static>, needle: &str) -> Line<'static> {
    let mut spans = Vec::new();
    for span in line.spans {
        let text = span.content.into_owned();
        let low = text.to_ascii_lowercase(); // same byte offsets as `text`
        let mut at = 0;
        for (i, m) in low.match_indices(needle) {
            spans.push(Span::styled(text[at..i].to_string(), span.style));
            let marked = span.style.add_modifier(Modifier::REVERSED);
            at = i + m.len();
            spans.push(Span::styled(text[i..at].to_string(), marked));
        }
        spans.push(Span::styled(text[at..].to_string(), span.style));
    }
    Line::from(spans)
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
        let text = l.text.as_str();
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
        let style = text_style(text, l.note);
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
        let a = parse(0, "2026-11-23T10:00:05.5Z second").unwrap();
        let b = parse(1, "2026-11-23T10:00:05.123456789Z first").unwrap();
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
    fn search_finds_lines_and_marks_them() {
        let lines: VecDeque<_> = ["ok", "Error: a", "ok", "error: b"]
            .iter()
            .map(|t| note_or_plain(0, t, false))
            .collect();
        assert_eq!(next_match(&lines, 0, true, "error"), Some(1));
        assert_eq!(next_match(&lines, 1, true, "error"), Some(3));
        assert_eq!(next_match(&lines, 3, false, "error"), Some(1));
        assert_eq!(next_match(&lines, 1, false, "error"), None);
        assert_eq!(next_match(&lines, 0, true, ""), Some(1));
        assert_eq!(snap(&lines, 2, "error"), 2);
        assert_eq!(snap(&lines, 2, "a"), 1);
        let colored = parse(0, "2026-11-23T10:00:00Z level=\x1b[31merror\x1b[0m").unwrap();
        assert!(matches(&colored, "level=error"));
        let marked = highlight(Line::from("an ERROR, é error"), "error");
        let hits: Vec<_> = marked
            .spans
            .iter()
            .filter(|s| s.style.add_modifier.contains(Modifier::REVERSED))
            .map(|s| s.content.as_ref())
            .collect();
        assert_eq!(hits, ["ERROR", "error"]);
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
        let line = parse(1, "2026-11-23T10:00:00Z 0123456789abcdefghij").unwrap();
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

    #[tokio::test]
    async fn a_connection_keeps_every_new_line() {
        let shared = Mutex::new(Buf::default());
        let mut at = Position::default();
        let mut read = async |bytes: &[u8]| {
            let stream = futures::io::Cursor::new(bytes.to_vec());
            read_lines(stream, 0, &mut at, &shared).await.unwrap();
            let buf = shared.lock().unwrap();
            buf.lines.iter().map(|l| l.text.clone()).collect::<Vec<_>>()
        };
        // not UTF-8, and one line out of order
        let first =
            b"2026-01-01T00:00:01Z a\n2026-01-01T00:00:03Z caf\xe9\n2026-01-01T00:00:02Z b\r\n";
        assert_eq!(read(first).await, ["a", "b", "caf\u{fffd}"]);
        // reconnected: the overlap is dropped, what is new stays, a repeated notice shows once
        let again =
            b"2026-01-01T00:00:03Z caf\xe9\n2026-01-01T00:00:05Z d\n2026-01-01T00:00:04Z c\n";
        assert_eq!(read(again).await, ["a", "b", "caf\u{fffd}", "c", "d"]);
        for _ in 0..3 {
            assert_eq!(read(b"unable to retrieve container logs\n").await.len(), 6);
        }
        // the notice, stamped with our clock, did not move the position
        let late = read(b"2026-01-01T00:00:06Z e\n").await;
        assert!(late.contains(&"e".to_string()), "{late:?}");
    }

    #[test]
    fn the_line_being_read_stays_where_it_is() {
        let shared = Mutex::new(Buf::default());
        let line = |n: usize| {
            let mut line = note_or_plain(0, &n.to_string(), false);
            line.ts = n as i128;
            line
        };
        (0..CAP + 1000).for_each(|n| push(&shared, line(n * 2)));
        shared.lock().unwrap().top = 5000;
        let top = || {
            let b = shared.lock().unwrap();
            b.lines[b.top].text.clone()
        };
        assert_eq!(top(), "10000");
        push(&shared, line(101)); // late, and one too many: the oldest lines go
        assert_eq!(
            (top().as_str(), shared.lock().unwrap().top),
            ("10000", 4001)
        );
    }
}
