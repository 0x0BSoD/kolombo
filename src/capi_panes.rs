//! Cluster API: Cluster, Machine, MachineSet, MachineDeployment, MachinePool, MachineHealthCheck,
//! ClusterClass, KubeadmControlPlane and KubeadmConfig. Infrastructure kinds stay generic.

use crate::net_panes::{Hop, target};
use crate::ops_panes::{arr, conditions};
use crate::panes::{Pane, lines, num, ratio, text};
use crate::resources::ResourceInfo;
use crate::{created_text, field, status_span};
use k8s_openapi::serde_json::Value;
use kube::{ResourceExt, core::DynamicObject};
use ratatui::{
    layout::Constraint,
    style::{Color, Style},
    text::{Line, Span},
};

const CORE: &str = "cluster.x-k8s.io";
const CLUSTER_LABEL: &str = "cluster.x-k8s.io/cluster-name";
const DEPLOYMENT_LABEL: &str = "cluster.x-k8s.io/deployment-name";
const HASH_LABEL: &str = "machine-template-hash";

/// Only the group and plural matter: the version (v1beta1, v1beta2, ...) is never matched.
pub fn kind_of(info: &ResourceInfo) -> Option<Pane> {
    match (info.group.as_str(), info.name.as_str()) {
        (CORE, "clusters") => Some(Pane::Cluster),
        (CORE, "machines") => Some(Pane::Machine),
        (CORE, "machinesets") => Some(Pane::MachineSet),
        (CORE, "machinedeployments") => Some(Pane::MachineDeployment),
        (CORE, "machinepools") => Some(Pane::MachinePool),
        (CORE, "machinehealthchecks") => Some(Pane::Mhc),
        (CORE, "clusterclasses") => Some(Pane::ClusterClass),
        ("controlplane.cluster.x-k8s.io", "kubeadmcontrolplanes") => Some(Pane::Kcp),
        ("bootstrap.cluster.x-k8s.io", "kubeadmconfigs") => Some(Pane::KubeadmConfig),
        _ => None,
    }
}

/// `status.conditions` (v1beta1), else `status.v1beta2.conditions`.
fn conds(o: &DynamicObject) -> &Value {
    let st = &o.data["status"];
    if st["conditions"].as_array().is_some_and(|a| !a.is_empty()) {
        &st["conditions"]
    } else {
        &st["v1beta2"]["conditions"]
    }
}

fn cond<'a>(o: &'a DynamicObject, kind: &str) -> Option<&'a Value> {
    arr(conds(o)).find(|c| c["type"].as_str() == Some(kind))
}

fn cond_state(o: &DynamicObject, kind: &str) -> Option<bool> {
    cond(o, kind).map(|c| c["status"] == "True")
}

fn cluster_name(o: &DynamicObject) -> String {
    if let Some(l) = o.labels().get(CLUSTER_LABEL) {
        return l.clone();
    }
    let n = text(&o.data["spec"]["clusterName"]);
    if !n.is_empty() {
        return n;
    }
    o.owner_references()
        .iter()
        .find(|r| r.kind == "Cluster")
        .or_else(|| o.owner_references().first())
        .map(|r| r.name.clone())
        .unwrap_or_default()
}

fn kind_ref(v: &Value) -> String {
    text(&v["kind"])
}

/// Replica counts that moved between API versions: first one present wins.
fn count(v: &Value, keys: &[&str]) -> u64 {
    keys.iter().find_map(|k| v[*k].as_u64()).unwrap_or(0)
}

fn desired(o: &DynamicObject) -> u64 {
    o.data["spec"]["replicas"]
        .as_u64()
        .unwrap_or_else(|| num(&o.data["status"]["replicas"]))
}

fn ready_replicas(o: &DynamicObject) -> u64 {
    count(&o.data["status"], &["readyReplicas"])
}

fn version(o: &DynamicObject) -> String {
    let spec = &o.data["spec"];
    [
        &spec["version"],
        &spec["topology"]["version"],
        &spec["template"]["spec"]["version"],
    ]
    .iter()
    .map(|v| text(v))
    .find(|s| !s.is_empty())
    .unwrap_or_default()
}

fn or_dash(s: String) -> String {
    if s.is_empty() { "-".into() } else { s }
}

fn yes_no(v: &Value) -> (String, Color) {
    match v.as_bool() {
        Some(true) => ("true".into(), Color::Green),
        Some(false) => ("false".into(), Color::Red),
        None => ("-".into(), crate::theme::DIM),
    }
}

fn ready_cell(o: &DynamicObject) -> (String, Color) {
    match cond_state(o, "Ready").or_else(|| cond_state(o, "Available")) {
        Some(true) => ("True".into(), Color::Green),
        Some(false) => ("False".into(), Color::Red),
        None => ("-".into(), crate::theme::DIM),
    }
}

fn ratio_cell(ready: u64, want: u64) -> (String, Color) {
    (format!("{ready}/{want}"), ratio(ready, want))
}

fn mhc_unhealthy(o: &DynamicObject) -> bool {
    let st = &o.data["status"];
    num(&st["currentHealthy"]) < num(&st["expectedMachines"])
}

fn class_workers(o: &DynamicObject) -> usize {
    let w = &o.data["spec"]["workers"];
    arr(&w["machineDeployments"]).count() + arr(&w["machinePools"]).count()
}

/// The template kind a ClusterClass names: `ref` in v1beta1, `templateRef` in v1beta2.
fn class_template(v: &Value) -> String {
    let k = kind_ref(&v["ref"]);
    if k.is_empty() {
        kind_ref(&v["templateRef"])
    } else {
        k
    }
}

// ---- panes ---------------------------------------------------------------------------------

pub fn columns(w: Pane) -> Vec<(&'static str, Constraint)> {
    let n = |t, w| (t, Constraint::Length(w));
    let fill = |t, w| (t, Constraint::Fill(w));
    match w {
        Pane::Cluster => vec![
            n("PHASE", 12),
            fill("CONTROL PLANE", 1),
            fill("INFRA", 1),
            n("VERSION", 10),
            n("READY", 6),
        ],
        Pane::Machine => vec![
            fill("CLUSTER", 1),
            fill("NODE", 1),
            fill("PROVIDERID", 2),
            n("VERSION", 10),
            n("PHASE", 12),
        ],
        Pane::MachineSet => vec![
            fill("CLUSTER", 1),
            n("REPLICAS", 8),
            n("AVAILABLE", 9),
            n("VERSION", 10),
        ],
        Pane::MachineDeployment => vec![
            fill("CLUSTER", 1),
            n("REPLICAS", 8),
            n("UPDATED", 7),
            n("UNAVAILABLE", 11),
            n("VERSION", 10),
            n("PHASE", 12),
        ],
        Pane::MachinePool => vec![
            fill("CLUSTER", 1),
            n("REPLICAS", 8),
            n("PHASE", 12),
            n("VERSION", 10),
        ],
        Pane::Mhc => vec![
            fill("CLUSTER", 1),
            n("EXPECTED", 8),
            n("HEALTHY", 7),
            n("MAX UNHEALTHY", 13),
        ],
        Pane::ClusterClass => vec![
            n("VARIABLES", 9),
            fill("CONTROL PLANE", 1),
            fill("INFRA", 1),
            n("WORKERS", 7),
        ],
        Pane::Kcp => vec![
            fill("CLUSTER", 1),
            n("REPLICAS", 8),
            n("UPDATED", 7),
            n("VERSION", 10),
            n("INITIALIZED", 11),
            n("API READY", 9),
        ],
        Pane::KubeadmConfig => vec![fill("CLUSTER", 1), n("DATA READY", 10), n("FORMAT", 12)],
        _ => vec![],
    }
}

pub fn status(w: Pane, o: &DynamicObject) -> String {
    let phase = text(&o.data["status"]["phase"]);
    if !phase.is_empty() {
        return phase;
    }
    if w == Pane::Mhc && o.data["status"]["expectedMachines"].is_number() {
        return if mhc_unhealthy(o) {
            "Unhealthy"
        } else {
            "Healthy"
        }
        .into();
    }
    match cond_state(o, "Ready").or_else(|| cond_state(o, "Available")) {
        Some(true) => "Ready".into(),
        Some(false) => "NotReady".into(),
        None => String::new(),
    }
}

pub fn cells(w: Pane, o: &DynamicObject) -> Vec<(String, Color)> {
    let (spec, st) = (&o.data["spec"], &o.data["status"]);
    let plain = |t: String| (t, Color::Reset);
    let phase = || {
        let p = text(&st["phase"]);
        (or_dash(p.clone()), crate::status_color(&p))
    };
    let cluster = || plain(or_dash(cluster_name(o)));
    match w {
        Pane::Cluster => vec![
            phase(),
            plain(or_dash(kind_ref(&spec["controlPlaneRef"]))),
            plain(or_dash(kind_ref(&spec["infrastructureRef"]))),
            plain(or_dash(version(o))),
            ready_cell(o),
        ],
        Pane::Machine => vec![
            cluster(),
            plain(or_dash(text(&st["nodeRef"]["name"]))),
            plain(or_dash(text(&spec["providerID"]))),
            plain(or_dash(version(o))),
            phase(),
        ],
        Pane::MachineSet => vec![
            cluster(),
            ratio_cell(ready_replicas(o), desired(o)),
            (count(st, &["availableReplicas"]).to_string(), Color::Reset),
            plain(or_dash(version(o))),
        ],
        Pane::MachineDeployment => {
            let unavailable = count(st, &["unavailableReplicas"]);
            vec![
                cluster(),
                ratio_cell(ready_replicas(o), desired(o)),
                plain(count(st, &["updatedReplicas", "upToDateReplicas"]).to_string()),
                (
                    unavailable.to_string(),
                    if unavailable > 0 {
                        Color::Red
                    } else {
                        Color::Reset
                    },
                ),
                plain(or_dash(version(o))),
                phase(),
            ]
        }
        Pane::MachinePool => vec![
            cluster(),
            ratio_cell(ready_replicas(o), desired(o)),
            phase(),
            plain(or_dash(version(o))),
        ],
        Pane::Mhc => {
            let (expected, healthy) = (num(&st["expectedMachines"]), num(&st["currentHealthy"]));
            vec![
                cluster(),
                plain(expected.to_string()),
                (
                    healthy.to_string(),
                    if mhc_unhealthy(o) {
                        Color::Red
                    } else {
                        Color::Reset
                    },
                ),
                plain(or_dash(text(&spec["maxUnhealthy"]))),
            ]
        }
        Pane::ClusterClass => vec![
            plain(arr(&spec["variables"]).count().to_string()),
            plain(or_dash(class_template(&spec["controlPlane"]))),
            plain(or_dash(class_template(&spec["infrastructure"]))),
            plain(class_workers(o).to_string()),
        ],
        Pane::Kcp => vec![
            cluster(),
            ratio_cell(ready_replicas(o), desired(o)),
            plain(count(st, &["updatedReplicas", "upToDateReplicas"]).to_string()),
            plain(or_dash(version(o))),
            yes_no(&st["initialized"]),
            yes_no(&st["ready"]),
        ],
        Pane::KubeadmConfig => vec![
            cluster(),
            yes_no(&st["ready"]),
            plain(or_dash(text(&spec["format"]))),
        ],
        _ => vec![],
    }
}

pub fn info_rows(w: Pane, o: &DynamicObject) -> Vec<Line<'static>> {
    let (spec, st) = (&o.data["spec"], &o.data["status"]);
    let mut rows = Vec::new();
    let status = status(w, o);
    if !status.is_empty() {
        rows.push(field("Status", status_span(&status)));
    }
    let raw = |label: &str, v: String, rows: &mut Vec<Line<'static>>| {
        if !v.is_empty() {
            rows.push(field(label, Span::raw(v)));
        }
    };
    let obj_ref = |v: &Value| {
        let (k, n) = (kind_ref(v), text(&v["name"]));
        if k.is_empty() {
            String::new()
        } else {
            format!("{k} {n}")
        }
    };
    if w != Pane::Cluster && w != Pane::ClusterClass {
        raw("Cluster", cluster_name(o), &mut rows);
    }
    match w {
        Pane::Cluster => {
            raw(
                "Control plane",
                obj_ref(&spec["controlPlaneRef"]),
                &mut rows,
            );
            raw(
                "Infrastructure",
                obj_ref(&spec["infrastructureRef"]),
                &mut rows,
            );
            raw("Class", text(&spec["topology"]["class"]), &mut rows);
            raw("Version", version(o), &mut rows);
            raw(
                "Paused",
                if spec["paused"] == true {
                    "true".into()
                } else {
                    String::new()
                },
                &mut rows,
            );
        }
        Pane::Machine => {
            raw("Node", text(&st["nodeRef"]["name"]), &mut rows);
            raw("Provider ID", text(&spec["providerID"]), &mut rows);
            raw("Version", version(o), &mut rows);
            raw(
                "Bootstrap",
                obj_ref(&spec["bootstrap"]["configRef"]),
                &mut rows,
            );
            raw(
                "Infrastructure",
                obj_ref(&spec["infrastructureRef"]),
                &mut rows,
            );
            let addrs: Vec<String> = arr(&st["addresses"])
                .map(|a| format!("{} {}", text(&a["type"]), text(&a["address"])))
                .collect();
            rows.extend(lines(
                "Addresses",
                addrs.into_iter().map(|a| vec![Span::raw(a)]).collect(),
            ));
        }
        Pane::MachineSet | Pane::MachineDeployment | Pane::MachinePool => {
            rows.push(field(
                "Replicas",
                Span::raw(format!(
                    "{} desired · {} ready · {} available",
                    desired(o),
                    ready_replicas(o),
                    count(st, &["availableReplicas"])
                )),
            ));
            raw("Version", version(o), &mut rows);
            raw(
                "Deployment",
                o.labels()
                    .get(DEPLOYMENT_LABEL)
                    .cloned()
                    .unwrap_or_default(),
                &mut rows,
            );
        }
        Pane::Mhc => {
            rows.push(field(
                "Machines",
                Span::raw(format!(
                    "{} healthy of {} expected",
                    num(&st["currentHealthy"]),
                    num(&st["expectedMachines"])
                )),
            ));
            raw("Max unhealthy", text(&spec["maxUnhealthy"]), &mut rows);
            raw(
                "Selector",
                crate::panes::selector_string(&spec["selector"]),
                &mut rows,
            );
        }
        Pane::ClusterClass => {
            raw(
                "Control plane",
                class_template(&spec["controlPlane"]),
                &mut rows,
            );
            raw(
                "Infrastructure",
                class_template(&spec["infrastructure"]),
                &mut rows,
            );
            rows.push(field(
                "Variables",
                Span::raw(
                    arr(&spec["variables"])
                        .map(|v| text(&v["name"]))
                        .collect::<Vec<_>>()
                        .join(", "),
                ),
            ));
            rows.push(field("Workers", Span::raw(class_workers(o).to_string())));
        }
        Pane::Kcp => {
            rows.push(field(
                "Replicas",
                Span::raw(format!(
                    "{} desired · {} ready · {} updated",
                    desired(o),
                    ready_replicas(o),
                    count(st, &["updatedReplicas", "upToDateReplicas"])
                )),
            ));
            raw("Version", version(o), &mut rows);
            raw(
                "Infrastructure",
                obj_ref(&spec["machineTemplate"]["infrastructureRef"]),
                &mut rows,
            );
        }
        Pane::KubeadmConfig => {
            raw("Format", text(&spec["format"]), &mut rows);
            raw("Data secret", text(&st["dataSecretName"]), &mut rows);
        }
        _ => {}
    }
    let red = Style::new().fg(Color::Red);
    for (label, v) in [
        ("Failure reason", &st["failureReason"]),
        ("Failure message", &st["failureMessage"]),
    ] {
        let t = text(v);
        if !t.is_empty() {
            rows.push(field(label, Span::styled(t, red)));
        }
    }
    rows.extend(capi_conditions(o));
    rows.push(field("Created", Span::raw(created_text(&o.metadata))));
    rows
}

/// Conditions of the v1beta1 shape through the shared renderer; a v1beta2-only object is shown
/// by moving its conditions to the place that renderer reads.
fn capi_conditions(o: &DynamicObject) -> Vec<Line<'static>> {
    if o.data["status"]["conditions"]
        .as_array()
        .is_some_and(|a| !a.is_empty())
    {
        return conditions(o);
    }
    let mut copy = o.clone();
    copy.data["status"]["conditions"] = o.data["status"]["v1beta2"]["conditions"].clone();
    conditions(&copy)
}

// ---- hops ----------------------------------------------------------------------------------

pub fn has_hop(w: Pane) -> bool {
    matches!(
        w,
        Pane::Cluster
            | Pane::Machine
            | Pane::MachineSet
            | Pane::MachineDeployment
            | Pane::ClusterClass
    )
}

fn machines_where(
    ns: Option<String>,
    keep: impl Fn(&DynamicObject) -> bool + Send + Sync + 'static,
) -> Hop {
    Hop::Open(vec![target(CORE, "machines", move |m| {
        m.namespace() == ns && keep(m)
    })])
}

/// Enter: Cluster -> its Machines, Machine -> its Node, MachineSet -> its Machines,
/// MachineDeployment -> its MachineSets, ClusterClass -> the Clusters built from it.
pub fn enter(w: Pane, o: &DynamicObject) -> Option<Hop> {
    let (ns, name) = (o.namespace(), o.name_any());
    match w {
        Pane::Cluster => Some(machines_where(ns, move |m| {
            m.labels().get(CLUSTER_LABEL) == Some(&name)
        })),
        Pane::Machine => {
            let node = text(&o.data["status"]["nodeRef"]["name"]);
            (!node.is_empty())
                .then(|| Hop::Open(vec![target("", "nodes", move |n| n.name_any() == node)]))
        }
        Pane::MachineSet => {
            let sel: Vec<(String, String)> = o.data["spec"]["selector"]["matchLabels"]
                .as_object()
                .into_iter()
                .flatten()
                .map(|(k, v)| (k.clone(), text(v)))
                .collect();
            let hash = o.data["spec"]["template"]["metadata"]["labels"][HASH_LABEL]
                .as_str()
                .or_else(|| o.labels().get(HASH_LABEL).map(String::as_str))
                .map(String::from);
            Some(machines_where(ns, move |m| {
                let l = m.labels();
                if sel.is_empty() {
                    hash.as_ref().is_some_and(|h| l.get(HASH_LABEL) == Some(h))
                } else {
                    sel.iter().all(|(k, v)| l.get(k) == Some(v))
                }
            }))
        }
        Pane::MachineDeployment => Some(Hop::Open(vec![target(CORE, "machinesets", move |s| {
            s.namespace() == ns && s.labels().get(DEPLOYMENT_LABEL) == Some(&name)
        })])),
        Pane::ClusterClass => Some(Hop::Open(vec![target(CORE, "clusters", move |c| {
            c.namespace() == ns && text(&c.data["spec"]["topology"]["class"]) == name
        })])),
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

    fn info(group: &str, name: &str, version: &str) -> ResourceInfo {
        ResourceInfo {
            group: group.into(),
            name: name.into(),
            version: version.into(),
            ..Default::default()
        }
    }

    fn keep(h: Hop, plural: &str, o: &DynamicObject) -> bool {
        let Hop::Open(targets) = h else {
            panic!("not an Open hop")
        };
        assert_eq!(targets[0].plural, plural);
        (targets[0].keep)(o)
    }

    #[test]
    fn kinds_match_group_and_plural_for_any_version() {
        for v in ["v1alpha4", "v1beta1", "v1beta2"] {
            assert_eq!(kind_of(&info(CORE, "clusters", v)), Some(Pane::Cluster));
        }
        assert_eq!(
            kind_of(&info(
                "controlplane.cluster.x-k8s.io",
                "kubeadmcontrolplanes",
                "v1beta1"
            )),
            Some(Pane::Kcp)
        );
        assert_eq!(
            kind_of(&info(
                "bootstrap.cluster.x-k8s.io",
                "kubeadmconfigs",
                "v1beta1"
            )),
            Some(Pane::KubeadmConfig)
        );
        assert_eq!(kind_of(&info("example.com", "clusters", "v1")), None);
        assert_eq!(kind_of(&info(CORE, "machinepools2", "v1")), None);
    }

    #[test]
    fn cluster_row_and_status() {
        let o = obj(r#"{"metadata": {"name": "c", "namespace": "a"},
          "spec": {"controlPlaneRef": {"kind": "KubeadmControlPlane"}, "infrastructureRef": {"kind": "VSphereCluster"},
            "topology": {"version": "v1.30.1", "class": "std"}},
          "status": {"phase": "Provisioned", "conditions": [{"type": "Ready", "status": "True"}]}}"#);
        assert_eq!(
            texts(Pane::Cluster, &o),
            [
                "Provisioned",
                "KubeadmControlPlane",
                "VSphereCluster",
                "v1.30.1",
                "True"
            ]
        );
        assert_eq!(status(Pane::Cluster, &o), "Provisioned");
        let no_phase = obj(
            r#"{"metadata": {"name": "c"}, "status": {"conditions": [{"type": "Ready", "status": "False"}]}}"#,
        );
        assert_eq!(status(Pane::Cluster, &no_phase), "NotReady");
    }

    #[test]
    fn v1beta2_conditions_are_a_fallback() {
        let o = obj(
            r#"{"metadata": {"name": "c"}, "status": {"v1beta2": {"conditions": [{"type": "Available", "status": "True"}]}}}"#,
        );
        assert_eq!(status(Pane::Cluster, &o), "Ready");
        assert_eq!(texts(Pane::Cluster, &o)[4], "True");
        let t: String = info_rows(Pane::Cluster, &o)
            .iter()
            .flat_map(|l| l.spans.iter().map(|s| s.content.to_string()))
            .collect();
        assert!(t.contains("Available"), "{t}");
    }

    #[test]
    fn machine_names_cluster_node_and_hops_to_node() {
        let o = obj(
            r#"{"metadata": {"name": "m", "labels": {"cluster.x-k8s.io/cluster-name": "c"}},
          "spec": {"providerID": "vsphere://1", "version": "v1.30.1"},
          "status": {"phase": "Running", "nodeRef": {"name": "node-1"}}}"#,
        );
        assert_eq!(
            texts(Pane::Machine, &o),
            ["c", "node-1", "vsphere://1", "v1.30.1", "Running"]
        );
        let node = obj(r#"{"metadata": {"name": "node-1"}}"#);
        let other = obj(r#"{"metadata": {"name": "node-2"}}"#);
        let h = enter(Pane::Machine, &o).unwrap();
        let Hop::Open(t) = h else { panic!() };
        assert_eq!((t[0].group, t[0].plural), ("", "nodes"));
        assert!((t[0].keep)(&node) && !(t[0].keep)(&other));
        // no node yet: nothing to open
        assert!(enter(Pane::Machine, &obj(r#"{"metadata": {"name": "m"}}"#)).is_none());
    }

    #[test]
    fn cluster_hop_filters_machines_by_label_and_namespace() {
        let c = obj(r#"{"metadata": {"name": "c", "namespace": "a"}}"#);
        let m = |ns: &str, cl: &str| {
            obj(&format!(
                r#"{{"metadata": {{"name": "m", "namespace": "{ns}", "labels": {{"cluster.x-k8s.io/cluster-name": "{cl}"}}}}}}"#
            ))
        };
        assert!(keep(
            enter(Pane::Cluster, &c).unwrap(),
            "machines",
            &m("a", "c")
        ));
        assert!(!keep(
            enter(Pane::Cluster, &c).unwrap(),
            "machines",
            &m("a", "d")
        ));
        assert!(!keep(
            enter(Pane::Cluster, &c).unwrap(),
            "machines",
            &m("b", "c")
        ));
    }

    #[test]
    fn machine_set_and_deployment_rows_and_hops() {
        let ms = obj(
            r#"{"metadata": {"name": "ms", "namespace": "a", "labels": {"cluster.x-k8s.io/cluster-name": "c"}},
          "spec": {"replicas": 3, "template": {"metadata": {"labels": {"machine-template-hash": "h1"}}, "spec": {"version": "v1.30.1"}}},
          "status": {"readyReplicas": 2, "availableReplicas": 2}}"#,
        );
        assert_eq!(texts(Pane::MachineSet, &ms), ["c", "2/3", "2", "v1.30.1"]);
        let mk = |h: &str| {
            obj(&format!(
                r#"{{"metadata": {{"name": "m", "namespace": "a", "labels": {{"machine-template-hash": "{h}"}}}}}}"#
            ))
        };
        assert!(keep(
            enter(Pane::MachineSet, &ms).unwrap(),
            "machines",
            &mk("h1")
        ));
        assert!(!keep(
            enter(Pane::MachineSet, &ms).unwrap(),
            "machines",
            &mk("h2")
        ));

        let md = obj(r#"{"metadata": {"name": "md", "namespace": "a"},
          "spec": {"replicas": 3, "template": {"spec": {"version": "v1.30.1"}}},
          "status": {"readyReplicas": 3, "updatedReplicas": 2, "unavailableReplicas": 1, "phase": "ScalingUp"}}"#);
        assert_eq!(
            texts(Pane::MachineDeployment, &md),
            ["-", "3/3", "2", "1", "v1.30.1", "ScalingUp"]
        );
        assert_eq!(cells(Pane::MachineDeployment, &md)[3].1, Color::Red);
        let set = obj(
            r#"{"metadata": {"name": "s", "namespace": "a", "labels": {"cluster.x-k8s.io/deployment-name": "md"}}}"#,
        );
        assert!(keep(
            enter(Pane::MachineDeployment, &md).unwrap(),
            "machinesets",
            &set
        ));
    }

    #[test]
    fn health_check_goes_red_below_expected() {
        let o = obj(
            r#"{"metadata": {"name": "h", "labels": {"cluster.x-k8s.io/cluster-name": "c"}},
          "spec": {"maxUnhealthy": "40%"}, "status": {"expectedMachines": 3, "currentHealthy": 2}}"#,
        );
        let c = cells(Pane::Mhc, &o);
        assert_eq!(
            c.iter().map(|x| x.0.as_str()).collect::<Vec<_>>(),
            ["c", "3", "2", "40%"]
        );
        assert_eq!(c[2].1, Color::Red);
        assert_eq!(status(Pane::Mhc, &o), "Unhealthy");
        let ok = obj(
            r#"{"metadata": {"name": "h"}, "status": {"expectedMachines": 3, "currentHealthy": 3}}"#,
        );
        assert_eq!(cells(Pane::Mhc, &ok)[2].1, Color::Reset);
    }

    #[test]
    fn class_kcp_and_config_rows() {
        let cc = obj(r#"{"metadata": {"name": "std", "namespace": "a"},
          "spec": {"variables": [{"name": "a"}, {"name": "b"}],
            "controlPlane": {"ref": {"kind": "KubeadmControlPlaneTemplate"}},
            "infrastructure": {"ref": {"kind": "VSphereClusterTemplate"}},
            "workers": {"machineDeployments": [{"class": "w"}], "machinePools": [{"class": "p"}]}}}"#);
        assert_eq!(
            texts(Pane::ClusterClass, &cc),
            [
                "2",
                "KubeadmControlPlaneTemplate",
                "VSphereClusterTemplate",
                "2"
            ]
        );
        let user = obj(
            r#"{"metadata": {"name": "c", "namespace": "a"}, "spec": {"topology": {"class": "std"}}}"#,
        );
        let other = obj(
            r#"{"metadata": {"name": "d", "namespace": "a"}, "spec": {"topology": {"class": "x"}}}"#,
        );
        assert!(keep(
            enter(Pane::ClusterClass, &cc).unwrap(),
            "clusters",
            &user
        ));
        assert!(!keep(
            enter(Pane::ClusterClass, &cc).unwrap(),
            "clusters",
            &other
        ));

        let kcp = obj(
            r#"{"metadata": {"name": "k", "ownerReferences": [{"apiVersion": "cluster.x-k8s.io/v1beta1", "kind": "Cluster", "name": "c", "uid": "u"}]},
          "spec": {"replicas": 3, "version": "v1.30.1"},
          "status": {"readyReplicas": 3, "updatedReplicas": 3, "initialized": true, "ready": false}}"#,
        );
        assert_eq!(
            texts(Pane::Kcp, &kcp),
            ["c", "3/3", "3", "v1.30.1", "true", "false"]
        );
        assert_eq!(cells(Pane::Kcp, &kcp)[5].1, Color::Red);

        let cfg = obj(
            r#"{"metadata": {"name": "b", "labels": {"cluster.x-k8s.io/cluster-name": "c"}}, "spec": {"format": "cloud-config"}, "status": {"ready": true}}"#,
        );
        assert_eq!(
            texts(Pane::KubeadmConfig, &cfg),
            ["c", "true", "cloud-config"]
        );
        assert!(!has_hop(Pane::Kcp) && enter(Pane::Kcp, &kcp).is_none());
    }

    #[test]
    fn info_rows_show_failures_in_red() {
        let o = obj(
            r#"{"metadata": {"name": "m"}, "status": {"failureReason": "CreateError", "failureMessage": "boom"}}"#,
        );
        let rows = info_rows(Pane::Machine, &o);
        let red: Vec<String> = rows
            .iter()
            .flat_map(|l| &l.spans)
            .filter(|s| s.style.fg == Some(Color::Red))
            .map(|s| s.content.to_string())
            .collect();
        assert!(red.contains(&"CreateError".to_string()) && red.contains(&"boom".to_string()));
        for w in [
            Pane::Cluster,
            Pane::MachinePool,
            Pane::Mhc,
            Pane::ClusterClass,
            Pane::Kcp,
            Pane::KubeadmConfig,
        ] {
            assert!(!info_rows(w, &obj(r#"{"metadata": {"name": "x"}}"#)).is_empty());
        }
    }
}
