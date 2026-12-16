//! Operations and access: HorizontalPodAutoscaler, PodDisruptionBudget, CustomResourceDefinition
//! and RBAC (Role, ClusterRole, RoleBinding, ClusterRoleBinding).

use crate::net_panes::{Hop, target};
use crate::panes::{Pane, lines, mark, num, ratio, text};
use crate::resources::ResourceInfo;
use crate::{created_text, field, status_span};
use k8s_openapi::serde_json::Value;
use kube::{ResourceExt, core::DynamicObject};
use ratatui::{
    layout::Constraint,
    style::{Color, Style},
    text::{Line, Span},
};

const RBAC: &str = "rbac.authorization.k8s.io";

pub fn kind_of(info: &ResourceInfo) -> Option<Pane> {
    match (info.group.as_str(), info.name.as_str()) {
        ("autoscaling", "horizontalpodautoscalers") => Some(Pane::Hpa),
        ("policy", "poddisruptionbudgets") => Some(Pane::Pdb),
        ("apiextensions.k8s.io", "customresourcedefinitions") => Some(Pane::Crd),
        (RBAC, "roles" | "clusterroles") => Some(Pane::Role),
        (RBAC, "rolebindings" | "clusterrolebindings") => Some(Pane::Binding),
        _ => None,
    }
}

pub(crate) fn arr(v: &Value) -> impl Iterator<Item = &Value> {
    v.as_array().into_iter().flatten()
}

fn strings(v: &Value) -> impl Iterator<Item = String> + '_ {
    arr(v).filter_map(|s| s.as_str().map(String::from))
}

/// `a, b, c` without repeats, in first-seen order.
pub(crate) fn unique(items: impl Iterator<Item = String>) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    for i in items {
        if !out.contains(&i) {
            out.push(i);
        }
    }
    out
}

pub(crate) fn condition<'a>(o: &'a DynamicObject, kind: &str) -> Option<&'a Value> {
    arr(&o.data["status"]["conditions"]).find(|c| c["type"].as_str() == Some(kind))
}

pub(crate) fn conditions(o: &DynamicObject) -> Vec<Line<'static>> {
    let dim = Style::new().fg(crate::theme::DIM);
    lines(
        "Conditions",
        arr(&o.data["status"]["conditions"])
            .map(|c| {
                vec![
                    mark(c["status"] == "True"),
                    Span::raw(format!(" {}  ", text(&c["type"]))),
                    Span::styled(text(&c["reason"]), dim),
                ]
            })
            .collect(),
    )
}

// ---- HorizontalPodAutoscaler ---------------------------------------------------------------

/// The key a metric spec or status entry keeps its data under ("Resource" -> "resource").
fn metric_key(kind: &str) -> &'static str {
    match kind {
        "Resource" => "resource",
        "ContainerResource" => "containerResource",
        "Pods" => "pods",
        "Object" => "object",
        "External" => "external",
        _ => "",
    }
}

fn metric_name(m: &Value) -> String {
    let kind = m["type"].as_str().unwrap_or("");
    let body = &m[metric_key(kind)];
    match kind {
        "Resource" => text(&body["name"]),
        "ContainerResource" => format!("{}/{}", text(&body["container"]), text(&body["name"])),
        _ => text(&body["metric"]["name"]),
    }
}

/// `80%` for a utilization, else the plain value or average value.
fn amount(v: &Value) -> Option<String> {
    if let Some(u) = v["averageUtilization"].as_u64() {
        return Some(format!("{u}%"));
    }
    ["averageValue", "value"]
        .iter()
        .map(|k| text(&v[*k]))
        .find(|s| !s.is_empty())
}

/// One entry per metric: `cpu 45%/80%`. The current value is `<unknown>` until the HPA has read it.
fn hpa_metrics(o: &DynamicObject) -> Vec<String> {
    let current = &o.data["status"]["currentMetrics"];
    arr(&o.data["spec"]["metrics"])
        .map(|m| {
            let (kind, name) = (m["type"].as_str().unwrap_or(""), metric_name(m));
            let key = metric_key(kind);
            let target = amount(&m[key]["target"]).unwrap_or_default();
            let now = arr(current)
                .find(|c| c["type"].as_str() == Some(kind) && metric_name(c) == name)
                .and_then(|c| amount(&c[key]["current"]))
                .unwrap_or_else(|| "<unknown>".into());
            format!("{name} {now}/{target}")
        })
        .collect()
}

fn hpa_target(o: &DynamicObject) -> String {
    let r = &o.data["spec"]["scaleTargetRef"];
    format!("{}/{}", text(&r["kind"]), text(&r["name"]))
}

fn hpa_min(o: &DynamicObject) -> u64 {
    o.data["spec"]["minReplicas"].as_u64().unwrap_or(1)
}

// ---- RBAC ----------------------------------------------------------------------------------

fn rules(o: &DynamicObject) -> impl Iterator<Item = &Value> {
    arr(&o.data["rules"])
}

fn role_verbs(o: &DynamicObject) -> Vec<String> {
    unique(rules(o).flat_map(|r| strings(&r["verbs"])))
}

fn role_resources(o: &DynamicObject) -> Vec<String> {
    unique(rules(o).flat_map(|r| strings(&r["resources"]).chain(strings(&r["nonResourceURLs"]))))
}

fn subject_text(s: &Value) -> String {
    let (name, ns) = (text(&s["name"]), text(&s["namespace"]));
    match s["kind"].as_str().unwrap_or("") {
        "ServiceAccount" => format!("sa:{ns}/{name}"),
        "User" => format!("user:{name}"),
        "Group" => format!("group:{name}"),
        other => format!("{}:{name}", other.to_lowercase()),
    }
}

fn role_ref(o: &DynamicObject) -> (String, String) {
    let r = &o.data["roleRef"];
    (text(&r["kind"]), text(&r["name"]))
}

// ---- panes ---------------------------------------------------------------------------------

pub fn columns(w: Pane) -> Vec<(&'static str, Constraint)> {
    let n = |t, w| (t, Constraint::Length(w));
    let fill = |t, w| (t, Constraint::Fill(w));
    match w {
        Pane::Hpa => vec![
            fill("TARGET", 1),
            n("MIN", 4),
            n("MAX", 4),
            n("REPLICAS", 8),
            fill("METRICS", 2),
        ],
        Pane::Pdb => vec![
            n("MIN AVAILABLE", 13),
            n("MAX UNAVAILABLE", 15),
            n("ALLOWED", 7),
            n("HEALTHY", 7),
        ],
        Pane::Crd => vec![
            fill("GROUP", 1),
            n("KIND", 24),
            n("SCOPE", 10),
            n("VERSIONS", 16),
        ],
        Pane::Role => vec![n("RULES", 8), fill("RESOURCES", 2), fill("VERBS", 1)],
        Pane::Binding => vec![fill("ROLE", 2), fill("SUBJECTS", 2)],
        _ => vec![],
    }
}

pub fn status(w: Pane, o: &DynamicObject) -> String {
    let st = &o.data["status"];
    match w {
        Pane::Hpa => {
            let max = o.data["spec"]["maxReplicas"].as_u64().unwrap_or(0);
            if condition(o, "ScalingActive").is_some_and(|c| c["status"] == "False") {
                "NotActive".into()
            } else if max > 0 && num(&st["desiredReplicas"]) >= max {
                "AtLimit".into()
            } else if st["conditions"].is_array() {
                "Active".into()
            } else {
                String::new() // no status yet
            }
        }
        Pane::Pdb => {
            // zero allowed disruptions with pods behind it is what stalls a drain
            if num(&st["disruptionsAllowed"]) == 0 && num(&st["expectedPods"]) > 0 {
                "Blocking".into()
            } else {
                "OK".into()
            }
        }
        Pane::Crd => {
            if condition(o, "Established").is_some_and(|c| c["status"] == "True") {
                "Established".into()
            } else {
                "NotEstablished".into()
            }
        }
        _ => String::new(),
    }
}

pub fn cells(w: Pane, o: &DynamicObject) -> Vec<(String, Color)> {
    let (spec, st) = (&o.data["spec"], &o.data["status"]);
    let plain = |t: String| (t, Color::Reset);
    match w {
        Pane::Hpa => {
            let (cur, want) = (num(&st["currentReplicas"]), num(&st["desiredReplicas"]));
            vec![
                plain(hpa_target(o)),
                plain(hpa_min(o).to_string()),
                plain(text(&spec["maxReplicas"])),
                (format!("{cur}/{want}"), ratio(cur, want)),
                plain(hpa_metrics(o).join(", ")),
            ]
        }
        Pane::Pdb => {
            let (allowed, healthy, expected) = (
                num(&st["disruptionsAllowed"]),
                num(&st["currentHealthy"]),
                num(&st["expectedPods"]),
            );
            let or_dash = |s: String| if s.is_empty() { "-".into() } else { s };
            vec![
                plain(or_dash(text(&spec["minAvailable"]))),
                plain(or_dash(text(&spec["maxUnavailable"]))),
                (
                    allowed.to_string(),
                    if allowed == 0 && expected > 0 {
                        Color::Red
                    } else {
                        Color::Reset
                    },
                ),
                (format!("{healthy}/{expected}"), ratio(healthy, expected)),
            ]
        }
        Pane::Crd => {
            let versions: Vec<String> = arr(&spec["versions"])
                .filter(|v| v["served"] == true)
                .map(|v| text(&v["name"]))
                .collect();
            vec![
                plain(text(&spec["group"])),
                plain(text(&spec["names"]["kind"])),
                plain(text(&spec["scope"])),
                plain(versions.join(", ")),
            ]
        }
        Pane::Role => {
            let count = rules(o).count();
            let aggregated = !o.data["aggregationRule"].is_null();
            let (verbs, resources) = (role_verbs(o), role_resources(o));
            // a wildcard grants everything: make it stand out
            let wide = |list: &[String]| {
                if list.iter().any(|s| s == "*") {
                    Color::Yellow
                } else {
                    Color::Reset
                }
            };
            vec![
                plain(if aggregated {
                    format!("{count}+agg")
                } else {
                    count.to_string()
                }),
                (resources.join(", "), wide(&resources)),
                (verbs.join(","), wide(&verbs)),
            ]
        }
        Pane::Binding => {
            let (kind, name) = role_ref(o);
            vec![
                plain(format!("{}/{name}", kind.to_lowercase())),
                plain(
                    arr(&o.data["subjects"])
                        .map(subject_text)
                        .collect::<Vec<_>>()
                        .join(", "),
                ),
            ]
        }
        _ => vec![],
    }
}

pub fn info_rows(w: Pane, o: &DynamicObject) -> Vec<Line<'static>> {
    let (spec, st) = (&o.data["spec"], &o.data["status"]);
    let dim = Style::new().fg(crate::theme::DIM);
    let mut rows = Vec::new();
    let status = status(w, o);
    if !status.is_empty() {
        rows.push(field("Status", status_span(&status)));
    }
    match w {
        Pane::Hpa => {
            rows.push(field("Target", Span::raw(hpa_target(o))));
            rows.push(field(
                "Replicas",
                Span::raw(format!(
                    "min {} · max {} · current {} · desired {}",
                    hpa_min(o),
                    text(&spec["maxReplicas"]),
                    num(&st["currentReplicas"]),
                    num(&st["desiredReplicas"])
                )),
            ));
            rows.extend(lines(
                "Metrics",
                hpa_metrics(o)
                    .into_iter()
                    .map(|m| vec![Span::raw(m)])
                    .collect(),
            ));
            rows.extend(conditions(o));
        }
        Pane::Pdb => {
            let or_dash = |s: String| if s.is_empty() { "-".into() } else { s };
            rows.push(field(
                "Budget",
                Span::raw(format!(
                    "min available {} · max unavailable {}",
                    or_dash(text(&spec["minAvailable"])),
                    or_dash(text(&spec["maxUnavailable"]))
                )),
            ));
            rows.push(field(
                "Pods",
                Span::raw(format!(
                    "{} healthy of {} expected · {} needed · {} disruptions allowed",
                    num(&st["currentHealthy"]),
                    num(&st["expectedPods"]),
                    num(&st["desiredHealthy"]),
                    num(&st["disruptionsAllowed"])
                )),
            ));
            let selector = crate::panes::selector_string(&spec["selector"]);
            rows.push(field("Selector", Span::raw(selector)));
            rows.extend(conditions(o));
        }
        Pane::Crd => {
            let names = &spec["names"];
            rows.push(field("Group", Span::raw(text(&spec["group"]))));
            rows.push(field(
                "Kind",
                Span::raw(format!(
                    "{} (plural {}, singular {})",
                    text(&names["kind"]),
                    text(&names["plural"]),
                    text(&names["singular"])
                )),
            ));
            let short: Vec<String> = strings(&names["shortNames"]).collect();
            if !short.is_empty() {
                rows.push(field("Short names", Span::raw(short.join(", "))));
            }
            rows.push(field("Scope", Span::raw(text(&spec["scope"]))));
            rows.extend(lines(
                "Versions",
                arr(&spec["versions"])
                    .map(|v| {
                        let flags: Vec<&str> = [
                            (v["served"] == true, "served"),
                            (v["storage"] == true, "storage"),
                            (v["deprecated"] == true, "deprecated"),
                        ]
                        .into_iter()
                        .filter_map(|(on, name)| on.then_some(name))
                        .collect();
                        vec![
                            Span::raw(format!("{}  ", text(&v["name"]))),
                            Span::styled(flags.join(" · "), dim),
                        ]
                    })
                    .collect(),
            ));
            rows.extend(conditions(o));
        }
        Pane::Role => {
            const SHOWN: usize = 40;
            let all: Vec<&Value> = rules(o).collect();
            let mut shown: Vec<Vec<Span>> = all
                .iter()
                .take(SHOWN)
                .map(|r| {
                    let what: Vec<String> = strings(&r["resources"])
                        .chain(strings(&r["nonResourceURLs"]))
                        .collect();
                    let groups: Vec<String> = strings(&r["apiGroups"])
                        .map(|g| if g.is_empty() { "core".into() } else { g })
                        .collect();
                    let names: Vec<String> = strings(&r["resourceNames"]).collect();
                    let mut on = what.join(", ");
                    if !groups.is_empty() {
                        on.push_str(&format!(" [{}]", groups.join(", ")));
                    }
                    if !names.is_empty() {
                        on.push_str(&format!(" named {}", names.join(", ")));
                    }
                    vec![
                        Span::styled(
                            strings(&r["verbs"]).collect::<Vec<_>>().join(",") + "  ",
                            dim,
                        ),
                        Span::raw(on),
                    ]
                })
                .collect();
            if all.len() > SHOWN {
                shown.push(vec![Span::styled(
                    format!("… {} more rules (y shows all)", all.len() - SHOWN),
                    dim,
                )]);
            }
            rows.extend(lines("Rules", shown));
            if !o.data["aggregationRule"].is_null() {
                rows.push(field(
                    "Aggregates",
                    Span::raw(format!(
                        "{} label selector(s) of other ClusterRoles",
                        arr(&o.data["aggregationRule"]["clusterRoleSelectors"]).count()
                    )),
                ));
            }
        }
        Pane::Binding => {
            let (kind, name) = role_ref(o);
            rows.push(field("Role", Span::raw(format!("{kind} {name}"))));
            rows.extend(lines(
                "Subjects",
                arr(&o.data["subjects"])
                    .map(|s| vec![Span::raw(subject_text(s))])
                    .collect(),
            ));
        }
        _ => {}
    }
    rows.push(field("Created", Span::raw(created_text(&o.metadata))));
    rows
}

// ---- hops ----------------------------------------------------------------------------------

pub fn has_hop(w: Pane) -> bool {
    matches!(w, Pane::Binding | Pane::Crd)
}

/// Enter on a binding opens the role it grants; on a CRD, the objects of that type.
pub fn enter(w: Pane, o: &DynamicObject) -> Option<Hop> {
    match w {
        Pane::Binding => {
            let (kind, name) = role_ref(o);
            let ns = o.namespace();
            Some(Hop::Open(vec![if kind == "ClusterRole" {
                target(RBAC, "clusterroles", move |r| r.name_any() == name)
            } else {
                target(RBAC, "roles", move |r| {
                    r.name_any() == name && r.namespace() == ns
                })
            }]))
        }
        Pane::Crd => {
            let (group, plural) = (
                text(&o.data["spec"]["group"]),
                text(&o.data["spec"]["names"]["plural"]),
            );
            if group.is_empty() || plural.is_empty() {
                return None;
            }
            // targets hold 'static names; these two short strings are leaked once per Enter
            let leak = |s: String| -> &'static str { Box::leak(s.into_boxed_str()) };
            Some(Hop::Open(vec![target(leak(group), leak(plural), |_| true)]))
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn obj(yaml: &str) -> DynamicObject {
        serde_yaml_ng::from_str(yaml).unwrap()
    }

    fn texts(w: Pane, o: &DynamicObject) -> Vec<String> {
        cells(w, o).into_iter().map(|(t, _)| t).collect()
    }

    #[test]
    fn hpa_shows_target_metrics_and_limits() {
        let o = obj(r#"{
          "metadata": {"name": "web", "namespace": "a"},
          "spec": {"scaleTargetRef": {"kind": "Deployment", "name": "web"}, "minReplicas": 2, "maxReplicas": 10,
            "metrics": [
              {"type": "Resource", "resource": {"name": "cpu", "target": {"type": "Utilization", "averageUtilization": 80}}},
              {"type": "Resource", "resource": {"name": "memory", "target": {"type": "AverageValue", "averageValue": "200Mi"}}}]},
          "status": {"currentReplicas": 3, "desiredReplicas": 4,
            "currentMetrics": [{"type": "Resource", "resource": {"name": "cpu", "current": {"averageUtilization": 45}}}],
            "conditions": [{"type": "ScalingActive", "status": "True"}]}}"#);
        assert_eq!(
            texts(Pane::Hpa, &o),
            [
                "Deployment/web",
                "2",
                "10",
                "3/4",
                "cpu 45%/80%, memory <unknown>/200Mi"
            ]
        );
        assert_eq!(status(Pane::Hpa, &o), "Active");
        // at the ceiling, and a broken metric source
        let o = obj(
            r#"{"metadata": {"name": "w"}, "spec": {"maxReplicas": 4}, "status": {"desiredReplicas": 4, "conditions": [{"type": "ScalingActive", "status": "True"}]}}"#,
        );
        assert_eq!(status(Pane::Hpa, &o), "AtLimit");
        let o = obj(
            r#"{"metadata": {"name": "w"}, "spec": {"maxReplicas": 4}, "status": {"conditions": [{"type": "ScalingActive", "status": "False", "reason": "FailedGetResourceMetric"}]}}"#,
        );
        assert_eq!(status(Pane::Hpa, &o), "NotActive");
        assert_eq!(
            status(Pane::Hpa, &obj(r#"{"metadata": {"name": "w"}}"#)),
            ""
        );
    }

    #[test]
    fn pdb_flags_a_budget_that_blocks_drains() {
        let blocking = obj(r#"{"metadata": {"name": "p"}, "spec": {"minAvailable": 2},
          "status": {"disruptionsAllowed": 0, "currentHealthy": 2, "desiredHealthy": 2, "expectedPods": 2}}"#);
        assert_eq!(texts(Pane::Pdb, &blocking), ["2", "-", "0", "2/2"]);
        assert_eq!(status(Pane::Pdb, &blocking), "Blocking");
        let free = obj(
            r#"{"metadata": {"name": "p"}, "spec": {"maxUnavailable": "25%"},
          "status": {"disruptionsAllowed": 1, "currentHealthy": 4, "desiredHealthy": 3, "expectedPods": 4}}"#,
        );
        assert_eq!(texts(Pane::Pdb, &free), ["-", "25%", "1", "4/4"]);
        assert_eq!(status(Pane::Pdb, &free), "OK");
        // nothing behind the budget: not a blocker
        assert_eq!(
            status(Pane::Pdb, &obj(r#"{"metadata": {"name": "p"}}"#)),
            "OK"
        );
    }

    #[test]
    fn crd_lists_served_versions_and_established() {
        let o = obj(r#"{"metadata": {"name": "widgets.example.com"},
          "spec": {"group": "example.com", "scope": "Namespaced", "names": {"kind": "Widget", "plural": "widgets"},
            "versions": [{"name": "v1", "served": true, "storage": true}, {"name": "v1beta1", "served": false}]},
          "status": {"conditions": [{"type": "Established", "status": "True"}]}}"#);
        assert_eq!(
            texts(Pane::Crd, &o),
            ["example.com", "Widget", "Namespaced", "v1"]
        );
        assert_eq!(status(Pane::Crd, &o), "Established");
        assert_eq!(
            status(Pane::Crd, &obj(r#"{"metadata": {"name": "x"}}"#)),
            "NotEstablished"
        );
    }

    #[test]
    fn roles_summarise_rules_and_flag_wildcards() {
        let o = obj(r#"{"metadata": {"name": "r"}, "rules": [
          {"apiGroups": [""], "resources": ["pods", "services"], "verbs": ["get", "list"]},
          {"apiGroups": ["apps"], "resources": ["pods"], "verbs": ["get", "watch"]}]}"#);
        let c = cells(Pane::Role, &o);
        assert_eq!(c[0].0, "2");
        assert_eq!(c[1].0, "pods, services");
        assert_eq!(c[2], ("get,list,watch".to_string(), Color::Reset));
        let admin = obj(
            r#"{"metadata": {"name": "a"}, "rules": [{"apiGroups": ["*"], "resources": ["*"], "verbs": ["*"]}]}"#,
        );
        let c = cells(Pane::Role, &admin);
        assert_eq!((c[1].1, c[2].1), (Color::Yellow, Color::Yellow));
        let agg =
            obj(r#"{"metadata": {"name": "a"}, "aggregationRule": {"clusterRoleSelectors": []}}"#);
        assert_eq!(texts(Pane::Role, &agg)[0], "0+agg");
    }

    #[test]
    fn bindings_name_the_role_and_subjects() {
        let o = obj(r#"{"metadata": {"name": "b", "namespace": "a"},
          "roleRef": {"kind": "ClusterRole", "name": "view"},
          "subjects": [{"kind": "ServiceAccount", "name": "web", "namespace": "a"}, {"kind": "User", "name": "alice"}, {"kind": "Group", "name": "dev"}]}"#);
        assert_eq!(
            texts(Pane::Binding, &o),
            ["clusterrole/view", "sa:a/web, user:alice, group:dev"]
        );
        assert!(has_hop(Pane::Binding) && enter(Pane::Binding, &o).is_some());
        assert!(enter(Pane::Role, &o).is_none());
    }

    #[test]
    fn info_rows_render_for_every_kind() {
        let text_of = |w, o: &DynamicObject| {
            info_rows(w, o)
                .iter()
                .map(|l| {
                    l.spans
                        .iter()
                        .map(|s| s.content.to_string())
                        .collect::<String>()
                })
                .collect::<Vec<_>>()
                .join("\n")
        };
        let role = obj(
            r#"{"metadata": {"name": "r"}, "rules": [{"apiGroups": [""], "resources": ["secrets"], "resourceNames": ["x"], "verbs": ["get"]}]}"#,
        );
        let t = text_of(Pane::Role, &role);
        assert!(
            t.contains("get") && t.contains("secrets [core] named x"),
            "{t}"
        );
        let many = obj(&format!(
            r#"{{"metadata": {{"name": "r"}}, "rules": [{}]}}"#,
            vec![r#"{"resources": ["pods"], "verbs": ["get"]}"#; 50].join(",")
        ));
        assert!(text_of(Pane::Role, &many).contains("10 more rules"));
        let b = obj(
            r#"{"metadata": {"name": "b"}, "roleRef": {"kind": "Role", "name": "r"}, "subjects": [{"kind": "User", "name": "u"}]}"#,
        );
        assert!(text_of(Pane::Binding, &b).contains("Role r"));
    }
}
