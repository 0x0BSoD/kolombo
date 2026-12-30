//! Events and conditions of the one object open in a details pane.

use super::*;
use kube::api::DynamicObject;
use ratatui::{text::Text, widgets::Wrap};

/// An informer on the events about one object, alive while its details are.
pub struct EventWatch {
    pub key: String, // list key of the object
    store: Store<KubeEvent>,
    watch: watch::Watch,
    group: String,
    pub scroll: TableState,
}

impl EventWatch {
    pub fn open(
        rt: &tokio::runtime::Handle,
        client: &Client,
        key: String,
        object: &DynamicObject,
        kind: &str,
        group: &str,
    ) -> Self {
        // Events of a cluster-scoped object are written to some namespace, so look in all of them.
        let api: Api<KubeEvent> = match object.namespace() {
            Some(ns) => Api::namespaced(client.clone(), &ns),
            None => Api::all(client.clone()),
        };
        // By name, not UID: the UID in node events is often just the node's name.
        let fields = format!(
            "involvedObject.kind={kind},involvedObject.name={}",
            object.name_any()
        );
        let (store, writer) = reflector::store();
        let watch = watch::spawn(rt, api, watcher::Config::default().fields(&fields), writer);
        Self {
            key,
            store,
            watch,
            group: group.to_string(),
            scroll: TableState::default(),
        }
    }

    /// Newest first. The same kind name in another API group is somebody else.
    fn rows(&self) -> Vec<EventRow> {
        let mut found: Vec<(i64, EventRow)> =
            self.store
                .state()
                .iter()
                .filter(|e| {
                    e.involved_object.api_version.as_deref().is_none_or(|v| {
                        v.rsplit_once('/').map_or("", |(group, _)| group) == self.group
                    })
                })
                .map(|e| event_row(e))
                .collect();
        found.sort_by_key(|(at, _)| std::cmp::Reverse(*at));
        found.into_iter().map(|(_, r)| r).collect()
    }

    pub fn render(&mut self, frame: &mut Frame, area: Rect) {
        let rows = self.rows();
        let error = self.watch.error().map(|e| {
            let error = sanitize::clean(&tidy_error(&e));
            format!("cannot list events: {error}")
        });
        let mut title = format!(" Events ({}) ", rows.len());
        // events that are known stay on screen
        let note = match error {
            Some(e) if rows.is_empty() => Some(e),
            Some(e) => {
                title = format!(" Events ({}) - {e} ", rows.len());
                None
            }
            None if rows.is_empty() && !self.watch.listed() => Some("loading...".into()),
            None if rows.is_empty() => Some("<none>".into()),
            None => None,
        };
        let block = Block::bordered()
            .border_style(Style::new().fg(crate::theme::DIM))
            .title(title);
        if let Some(note) = note {
            let note = Paragraph::new(note).wrap(Wrap { trim: true }).block(block);
            frame.render_widget(note, area);
            return;
        }
        const FIXED: [u16; 3] = [12, 8, 20];
        // borders, the three fixed columns and a space after each
        let width = usize::from(area.width.saturating_sub(2 + 40 + 3)).max(20);
        let table_rows = rows.iter().map(|e| {
            let color = if e.kind == "Warning" {
                Color::Red
            } else {
                Color::Reset
            };
            let message = wrap(&e.message, width);
            let height = message.len().max(1) as u16;
            Row::new([
                Cell::from(e.age.clone()),
                Cell::from(e.kind.clone()),
                Cell::from(e.reason.clone()),
                Cell::from(Text::from_iter(message)),
            ])
            .height(height)
            .style(Style::new().fg(color))
        });
        let head = Style::new().add_modifier(Modifier::BOLD).fg(Color::Yellow);
        if let Some(i) = self.scroll.selected() {
            self.scroll.select(Some(i.min(rows.len() - 1)));
        }
        frame.render_stateful_widget(
            Table::new(
                table_rows,
                [
                    Constraint::Length(FIXED[0]),
                    Constraint::Length(FIXED[1]),
                    Constraint::Length(FIXED[2]),
                    Constraint::Fill(1),
                ],
            )
            .header(Row::new(["AGE", "TYPE", "REASON", "MESSAGE"]).style(head))
            .row_highlight_style(Style::new().add_modifier(Modifier::BOLD))
            .block(block),
            area,
            &mut self.scroll,
        );
    }
}

/// Cut `text` into lines of at most `width` characters, at spaces where there are any.
fn wrap(text: &str, width: usize) -> Vec<String> {
    let mut lines = Vec::new();
    let mut rest: Vec<char> = text.chars().collect();
    while rest.len() > width {
        let cut = rest[..=width]
            .iter()
            .rposition(|c| *c == ' ')
            .filter(|i| *i > 0)
            .unwrap_or(width);
        lines.push(rest[..cut].iter().collect());
        rest.drain(..cut);
        if rest.first() == Some(&' ') {
            rest.remove(0);
        }
    }
    lines.push(rest.iter().collect());
    lines
}

pub struct Condition {
    kind: String,
    status: String,
    age: String,
    reason: String,
    message: String,
}

/// `status.conditions`, as most resources write them.
pub fn conditions(object: &DynamicObject) -> Vec<Condition> {
    let text = |v: &k8s_openapi::serde_json::Value| {
        sanitize::clean(&v.as_str().unwrap_or_default().replace('\n', " "))
    };
    let status = &object.data["status"];
    // Cluster API also writes them under `v1beta2`
    let found = status["conditions"]
        .as_array()
        .filter(|c| !c.is_empty())
        .or_else(|| status["v1beta2"]["conditions"].as_array());
    found
        .into_iter()
        .flatten()
        .map(|c| Condition {
            kind: text(&c["type"]),
            status: text(&c["status"]),
            age: c["lastTransitionTime"]
                .as_str()
                .and_then(|t| t.parse::<jiff::Timestamp>().ok())
                .map_or(String::new(), |t| ago(&Time(t))),
            reason: text(&c["reason"]),
            message: text(&c["message"]),
        })
        .collect()
}

/// The status is shown as written: whether True is good depends on the condition.
pub fn render_conditions(frame: &mut Frame, area: Rect, conditions: &[Condition]) {
    let head = Style::new().add_modifier(Modifier::BOLD).fg(Color::Yellow);
    let rows = conditions.iter().map(|c| {
        Row::new([
            c.kind.clone(),
            c.status.clone(),
            c.age.clone(),
            c.reason.clone(),
            c.message.clone(),
        ])
    });
    let widths = [
        Constraint::Length(24),
        Constraint::Length(7),
        Constraint::Length(6),
        Constraint::Length(28),
        Constraint::Fill(1),
    ];
    let block = Block::bordered()
        .border_style(Style::new().fg(crate::theme::DIM))
        .title(format!(" Conditions ({}) ", conditions.len()));
    frame.render_widget(
        Table::new(rows, widths)
            .header(Row::new(["CONDITION", "STATUS", "AGE", "REASON", "MESSAGE"]).style(head))
            .block(block),
        area,
    );
}

#[cfg(test)]
mod tests {
    #[test]
    fn wrap_breaks_at_spaces_and_inside_long_words() {
        assert_eq!(super::wrap("aaa bbb cc", 7), ["aaa bbb", "cc"]);
        assert_eq!(super::wrap("abcdefgh", 3), ["abc", "def", "gh"]);
        assert_eq!(super::wrap("", 3), [""]);
    }

    /// Does ratatui show a row taller than the space there is for it?
    #[test]
    fn a_message_taller_than_the_box_still_shows() {
        use super::*;
        let mut term = ratatui::Terminal::new(ratatui::backend::TestBackend::new(30, 4)).unwrap();
        term.draw(|f| {
            let row = Row::new([Cell::from(Text::from_iter(["first", "2", "3", "4", "5"]))]);
            let table = Table::new([row.height(5)], [Constraint::Fill(1)]);
            f.render_stateful_widget(table, f.area(), &mut TableState::default());
        })
        .unwrap();
        let screen: String = term
            .backend()
            .buffer()
            .content()
            .iter()
            .map(|c| c.symbol())
            .collect();
        assert!(screen.contains("first"), "{screen}");
    }
}
