//! The server's printer columns (what `kubectl get` shows) for types that have no pane of our own.

use super::*;
use k8s_openapi::serde_json::Value;
use kube::api::{ApiResource, DynamicObject};
use std::hash::{DefaultHasher, Hash, Hasher};

/// The table is a whole list request, so a busy resource is asked no more often than this.
const INTERVAL: Duration = Duration::from_secs(5);
/// Columns every list here already has.
const OWN: [&str; 3] = ["name", "age", "created at"];
/// Some columns render a time as "5m", which only a new request moves on.
const REFRESH: Duration = Duration::from_secs(60);
const MAX_WIDTH: usize = 40;

#[derive(Default)]
pub struct Table {
    pub titles: Vec<String>,
    pub widths: Vec<u16>,
    pub has_status: bool, // the server has a Status column: it takes the place of our guess
    rows: HashMap<(String, String), Row>, // by namespace and name
}

/// One object's status, if the server has that column, and its other cells.
type Row = (String, Vec<String>);

impl Table {
    pub fn row(&self, namespace: &str, name: &str) -> Row {
        self.rows
            .get(&(namespace.to_string(), name.to_string()))
            .cloned()
            // newer than the last answer: empty until the next one
            .unwrap_or_else(|| (String::new(), vec![String::new(); self.titles.len()]))
    }

    /// From a `meta.k8s.io/v1` Table. Columns of priority above 0 are what `-o wide` adds.
    fn parse(answer: &Value) -> Option<Self> {
        if answer["kind"] != "Table" {
            return None; // a server that ignored the Accept header sends the plain list
        }
        let mut columns: Vec<(usize, String)> = answer["columnDefinitions"]
            .as_array()?
            .iter()
            .enumerate()
            .filter(|(_, c)| c["priority"].as_i64().unwrap_or(0) == 0)
            .filter_map(|(i, c)| Some((i, sanitize::clean(c["name"].as_str()?))))
            .filter(|(_, name)| !OWN.contains(&name.to_lowercase().as_str()))
            .collect();
        let status = columns
            .iter()
            .position(|(_, name)| name.eq_ignore_ascii_case("status"))
            .map(|at| columns.remove(at).0);
        let mut widths: Vec<usize> = columns.iter().map(|(_, t)| t.chars().count()).collect();
        let mut rows = HashMap::new();
        for row in answer["rows"].as_array().into_iter().flatten() {
            let cells: Vec<String> = columns
                .iter()
                .map(|(i, _)| text(&row["cells"][i]))
                .collect();
            for (width, cell) in widths.iter_mut().zip(&cells) {
                *width = (*width).max(cell.chars().count());
            }
            let meta = &row["object"]["metadata"];
            let key = (text(&meta["namespace"]), text(&meta["name"]));
            let status = status.map_or_else(String::new, |i| text(&row["cells"][i]));
            rows.insert(key, (status, cells));
        }
        Some(Self {
            titles: columns.into_iter().map(|(_, t)| t).collect(),
            widths: widths
                .into_iter()
                .map(|w| w.min(MAX_WIDTH) as u16)
                .collect(),
            has_status: status.is_some(),
            rows,
        })
    }
}

fn text(value: &Value) -> String {
    match value {
        Value::Null => String::new(),
        Value::String(s) => sanitize::clean(&s.replace('\n', " ")),
        other => sanitize::clean(&other.to_string()),
    }
}

/// Keeps the columns of one list up to date.
#[derive(Default)]
pub struct Printer {
    latest: Arc<Mutex<Arc<Table>>>,
    task: Option<tokio::task::JoinHandle<()>>,
    asked: Option<(u64, Instant)>, // what the objects looked like, and when
}

impl Drop for Printer {
    fn drop(&mut self) {
        if let Some(t) = &self.task {
            t.abort();
        }
    }
}

impl Printer {
    /// Ask again if the objects changed since the last answer. Called every frame.
    pub fn follow(
        &mut self,
        rt: &tokio::runtime::Handle,
        client: &Client,
        resource: &ApiResource,
        namespace: Option<&str>,
        objects: &[Arc<DynamicObject>],
    ) {
        if self.task.as_ref().is_some_and(|t| !t.is_finished()) {
            return;
        }
        let age = self.asked.map(|(_, at)| at.elapsed());
        if age.is_some_and(|a| a < INTERVAL) {
            return;
        }
        let fingerprint = objects.iter().fold(0, |sum: u64, o| {
            let mut h = DefaultHasher::new();
            (
                &o.metadata.uid,
                &o.metadata.name,
                &o.metadata.resource_version,
            )
                .hash(&mut h);
            sum.wrapping_add(h.finish())
        });
        // unchanged objects are asked about rarely: that also retries a request that failed
        let unchanged = self.asked.is_some_and(|(seen, _)| seen == fingerprint);
        if unchanged && age.is_some_and(|a| a < REFRESH) {
            return;
        }
        self.asked = Some((fingerprint, Instant::now()));
        let url = DynamicObject::url_path(resource, namespace);
        let (client, latest) = (client.clone(), self.latest.clone());
        self.task = Some(rt.spawn(async move {
            let Ok(mut request) = kube::core::Request::new(url).list(&ListParams::default()) else {
                return;
            };
            if let Ok(accept) = "application/json;as=Table;v=v1;g=meta.k8s.io".parse() {
                request.headers_mut().insert("accept", accept);
            }
            // on failure the list just keeps the columns it has
            if let Ok(answer) = client.request::<Value>(request).await
                && let Some(table) = Table::parse(&answer)
            {
                *latest.lock().unwrap() = Arc::new(table);
            }
        }));
    }

    pub fn table(&self) -> Arc<Table> {
        self.latest.lock().unwrap().clone()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_table_keeps_the_default_columns_we_do_not_have() {
        let answer = k8s_openapi::serde_json::json!({
            "kind": "Table",
            "columnDefinitions": [
                {"name": "Name", "priority": 0}, {"name": "Size", "priority": 0},
                {"name": "Wide", "priority": 1}, {"name": "Age", "priority": 0},
            ],
            "rows": [{"cells": ["a", 3, "w", "1d"],
                      "object": {"metadata": {"name": "a", "namespace": "x"}}}],
        });
        let table = Table::parse(&answer).unwrap();
        assert_eq!(table.titles, ["Size"]);
        assert_eq!(table.row("x", "a").1, ["3"]);
        assert_eq!(table.row("x", "other").1, [""]);
        assert!(Table::parse(&k8s_openapi::serde_json::json!({"kind": "List"})).is_none());
    }

    #[test]
    fn a_status_column_becomes_the_status() {
        let answer = k8s_openapi::serde_json::json!({
            "kind": "Table",
            "columnDefinitions": [{"name": "NAME"}, {"name": "status"}, {"name": "Size"}],
            "rows": [{"cells": ["a", "Broken", 1], "object": {"metadata": {"name": "a"}}}],
        });
        let table = Table::parse(&answer).unwrap();
        assert!(table.has_status);
        assert_eq!(table.titles, ["Size"]);
        assert_eq!(table.row("", "a"), ("Broken".into(), vec!["1".into()]));
    }

    #[test]
    fn wide_columns_do_not_squeeze_out_the_name() {
        let table = Table {
            titles: vec!["A".into(), "B".into(), "C".into()],
            widths: vec![40, 40, 40],
            ..Default::default()
        };
        let item = Item {
            name: "a-rather-long-object-name".into(),
            forwarded: false,
            on_node: String::new(),
            status: String::new(),
            created: 0,
            labels: Vec::new(),
            pod: None,
            node: None,
            extra: Some(vec![("x".into(), Color::Reset); 3]),
            selectable: Default::default(),
        };
        let mut term = ratatui::Terminal::new(ratatui::backend::TestBackend::new(80, 24)).unwrap();
        let mut list = ListView::sorted(Default::default());
        term.draw(|f| {
            let kind = ListKind::Printed(&table);
            render_list(f, f.area(), kind, &[&item], 1, &mut list, "");
        })
        .unwrap();
        let screen: String = term
            .backend()
            .buffer()
            .content()
            .iter()
            .map(|c| c.symbol())
            .collect();
        assert!(screen.contains(&item.name), "{screen}");
    }
}
