//! The cluster's resource types (what `kubectl api-resources` lists) and name/alias lookup.

use fuzzy_matcher::{FuzzyMatcher, skim::SkimMatcherV2};
use k8s_openapi::apimachinery::pkg::apis::meta::v1::APIResourceList;
use kube::Client;
use serde::{Deserialize, Serialize};
use std::{
    collections::HashSet,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, Default)]
#[serde(default)]
pub struct ResourceInfo {
    pub name: String, // plural, e.g. "pods"
    pub singular: String,
    pub short_names: Vec<String>, // e.g. ["po"]
    pub kind: String,
    pub group: String, // "" for the core group
    pub version: String,
    pub namespaced: bool,
}

/// What the app can open today.
#[derive(Clone, Copy, PartialEq, Debug)]
pub enum Target {
    Namespaces,
    Pods,
    Dashboard,
    Helm,
    PortForwards,
    Issues,
    Apply,
    Generic, // any other type, through the untyped list
}

impl ResourceInfo {
    pub fn target(&self) -> Target {
        match (self.group.as_str(), self.name.as_str()) {
            ("", "pods") => Target::Pods,
            ("", "namespaces") => Target::Namespaces,
            ("", "dashboard") => Target::Dashboard,
            ("", "helmreleases") => Target::Helm,
            ("", "portforwards") => Target::PortForwards,
            ("", "issues") => Target::Issues,
            ("", "apply") => Target::Apply,
            _ => Target::Generic,
        }
    }

    pub fn api_version(&self) -> String {
        if self.group.is_empty() {
            self.version.clone()
        } else {
            format!("{}/{}", self.group, self.version)
        }
    }

    pub fn aliases(&self) -> String {
        self.short_names.join(", ")
    }
}

/// Used until discovery has answered (or when it fails), so `:po` and `:ns` always work.
pub fn builtin() -> Vec<ResourceInfo> {
    let info = |name: &str, singular: &str, short: &str, kind: &str| ResourceInfo {
        name: name.into(),
        singular: singular.into(),
        short_names: vec![short.into()],
        kind: kind.into(),
        group: String::new(),
        version: "v1".into(),
        namespaced: name == "pods",
    };
    vec![
        info("namespaces", "namespace", "ns", "Namespace"),
        info("nodes", "node", "no", "Node"),
        info("pods", "pod", "po", "Pod"),
        dashboard(),
        helm(),
        port_forwards(),
        issues(),
        apply(),
    ]
}

/// Not an API resource either: releases are read from Helm's Secrets.
fn helm() -> ResourceInfo {
    ResourceInfo {
        name: "helmreleases".into(),
        singular: "helmrelease".into(),
        short_names: vec!["helm".into(), "hr".into(), "releases".into()],
        kind: "HelmRelease".into(),
        version: "v1".into(),
        ..Default::default()
    }
}

/// Not an API resource: applying a YAML file.
fn apply() -> ResourceInfo {
    ResourceInfo {
        name: "apply".into(),
        singular: "apply".into(),
        short_names: Vec::new(),
        kind: "Apply".into(),
        version: "v1".into(),
        ..Default::default()
    }
}

/// Not an API resource: what looks broken, gathered from several types.
fn issues() -> ResourceInfo {
    ResourceInfo {
        name: "issues".into(),
        singular: "issue".into(),
        short_names: vec!["problems".into()],
        kind: "Issue".into(),
        version: "v1".into(),
        ..Default::default()
    }
}

/// Not an API resource: the forwards this run is serving.
fn port_forwards() -> ResourceInfo {
    ResourceInfo {
        name: "portforwards".into(),
        singular: "portforward".into(),
        short_names: vec!["pf".into()],
        kind: "PortForward".into(),
        version: "v1".into(),
        ..Default::default()
    }
}

/// Not an API resource: the start screen, reachable through `:` like any type.
fn dashboard() -> ResourceInfo {
    ResourceInfo {
        name: "dashboard".into(),
        singular: "dashboard".into(),
        short_names: vec!["dash".into(), "home".into()],
        kind: "Dashboard".into(),
        version: "v1".into(),
        ..Default::default()
    }
}

fn collect(list: APIResourceList, out: &mut Vec<ResourceInfo>) {
    let group = list
        .group_version
        .split_once('/')
        .map_or("", |(g, _)| g)
        .to_string();
    let version = list
        .group_version
        .rsplit('/')
        .next()
        .unwrap_or_default()
        .to_string();
    for r in list.resources {
        // "pods/log" and friends are subresources; "watch" and "list" are what a list view needs.
        if r.name.contains('/') || !r.verbs.iter().any(|v| v == "list") {
            continue;
        }
        out.push(ResourceInfo {
            name: r.name,
            singular: r.singular_name,
            short_names: r.short_names.unwrap_or_default(),
            kind: r.kind,
            group: group.clone(),
            version: version.clone(),
            namespaced: r.namespaced,
        });
    }
}

/// Everything the cluster serves; a part that fails to answer is left out.
pub async fn discover(client: &Client) -> Vec<ResourceInfo> {
    probe(client).await.types
}

struct Probe {
    types: Vec<ResourceInfo>,
    listed: bool,        // the core group and the list of groups both answered
    failed: Vec<String>, // groups that did not
}

async fn probe(client: &Client) -> Probe {
    let mut out = Vec::new();
    let mut failed = Vec::new();
    let mut listed = true;
    match crate::answered(client.list_core_api_resources("v1")).await {
        Ok(core) => collect(core, &mut out),
        Err(_) => listed = false,
    }
    match crate::answered(client.list_api_groups()).await {
        Ok(groups) => {
            // every version, the preferred one first: some kinds are served only in another
            let versions: Vec<(String, String)> = groups
                .groups
                .into_iter()
                .flat_map(|g| {
                    let preferred = g.preferred_version.map(|v| v.group_version);
                    let mut versions: Vec<String> =
                        g.versions.into_iter().map(|v| v.group_version).collect();
                    versions.sort_by_key(|v| Some(v) != preferred.as_ref()); // stable
                    versions.into_iter().map(move |v| (g.name.clone(), v))
                })
                .collect();
            let lists = futures::future::join_all(
                versions
                    .iter()
                    .map(|(_, v)| crate::answered(client.list_api_group_resources(v))),
            )
            .await;
            for ((group, _), list) in versions.into_iter().zip(lists) {
                match list {
                    Ok(list) => collect(list, &mut out),
                    Err(_) => failed.push(group),
                }
            }
            let mut seen = HashSet::new();
            out.retain(|r| seen.insert((r.group.clone(), r.name.clone())));
        }
        Err(_) => listed = false,
    }
    if !out.is_empty() {
        out.push(dashboard());
        out.push(helm());
        out.push(port_forwards());
        out.push(issues());
        out.push(apply());
    }
    if !listed && !out.is_empty() {
        // half an answer: `:po`, `:ns` and `:no` must work all the same
        for r in builtin() {
            if find(&out, &r.group, &r.name).is_none() {
                out.push(r);
            }
        }
    }
    Probe {
        types: out,
        listed,
        failed,
    }
}

const REFRESH_AFTER: Duration = Duration::from_secs(60);

/// The types the cluster serves: built-ins until discovery answers, refreshed on demand so a CRD
/// installed while we run shows up.
#[derive(Default)]
pub struct Catalog {
    state: Mutex<CatalogState>,
}

#[derive(Default)]
struct CatalogState {
    found: Option<Arc<Vec<ResourceInfo>>>,
    asked: Option<Instant>,
}

impl Catalog {
    pub fn get(&self) -> Arc<Vec<ResourceInfo>> {
        let found = self.state.lock().unwrap().found.clone();
        found.unwrap_or_else(|| Arc::new(builtin()))
    }

    /// An empty answer is a failed discovery and never replaces a list.
    fn store(&self, types: Vec<ResourceInfo>) -> bool {
        let ok = !types.is_empty();
        if ok {
            self.state.lock().unwrap().found = Some(Arc::new(types));
        }
        ok
    }

    /// A later answer: ignored when incomplete, and a group that failed keeps what it had.
    fn update(&self, probe: Probe) {
        if !probe.listed {
            return;
        }
        let mut types = probe.types;
        let previous = self.get();
        for r in previous.iter().filter(|r| probe.failed.contains(&r.group)) {
            // the known entry wins: the new one may be of another version, only because the
            // preferred one did not answer
            match types
                .iter_mut()
                .find(|t| t.group == r.group && t.name == r.name)
            {
                Some(found) => *found = r.clone(),
                None => types.push(r.clone()),
            }
        }
        self.store(types);
    }

    /// True at most once per `REFRESH_AFTER`, and only after a first answer: until then
    /// `discover_first` is still retrying.
    fn due(&self, now: Instant) -> bool {
        let mut s = self.state.lock().unwrap();
        let due = s.found.is_some()
            && s.asked
                .is_none_or(|at| now.duration_since(at) >= REFRESH_AFTER);
        if due {
            s.asked = Some(now);
        }
        due
    }

    /// Discover until there is a whole answer; half of one is used meanwhile.
    pub async fn discover_first(&self, client: &Client) {
        let mut wait = Duration::from_secs(5);
        loop {
            let probe = probe(client).await;
            if self.store(probe.types) && probe.listed {
                break;
            }
            tokio::time::sleep(wait).await;
            wait = (wait * 2).min(REFRESH_AFTER);
        }
        self.state.lock().unwrap().asked = Some(Instant::now());
    }

    /// Discover again in the background if the list is old.
    pub fn refresh(self: &Arc<Self>, rt: &tokio::runtime::Handle, client: &Client) {
        if self.due(Instant::now()) {
            let (catalog, client) = (self.clone(), client.clone());
            rt.spawn(async move { catalog.update(probe(&client).await) });
        }
    }
}

/// The served type with this group and plural name (preferred version).
pub fn find(all: &[ResourceInfo], group: &str, plural: &str) -> Option<ResourceInfo> {
    all.iter()
        .find(|r| r.group == group && r.name == plural)
        .cloned()
}

/// Match strength of `query` against one resource; None = not a match.
/// Exact name/alias/singular/kind beats a prefix, which beats a fuzzy match.
fn score(info: &ResourceInfo, query: &str, matcher: &SkimMatcherV2) -> Option<i64> {
    if query.is_empty() {
        return Some(0);
    }
    let kind = info.kind.to_lowercase();
    let names = || {
        [info.name.as_str(), info.singular.as_str(), kind.as_str()]
            .into_iter()
            .chain(info.short_names.iter().map(String::as_str))
    };
    if names().any(|n| n == query) {
        Some(3000)
    } else if names().any(|n| n.starts_with(query)) {
        Some(2000 - info.name.len() as i64)
    } else {
        matcher.fuzzy_match(&info.name, query).map(|s| s.min(1500))
    }
}

/// Best matches first; the core group wins ties (`pods` is also a metrics.k8s.io resource).
pub fn matches(all: &[ResourceInfo], query: &str, matcher: &SkimMatcherV2) -> Vec<ResourceInfo> {
    let query = query.trim().to_lowercase();
    let mut scored: Vec<(i64, &ResourceInfo)> = all
        .iter()
        .filter_map(|r| Some((score(r, &query, matcher)?, r)))
        .collect();
    scored.sort_by(|a, b| {
        b.0.cmp(&a.0)
            .then_with(|| a.1.group.is_empty().cmp(&b.1.group.is_empty()).reverse())
            .then_with(|| a.1.name.cmp(&b.1.name))
            .then_with(|| a.1.group.cmp(&b.1.group))
    });
    scored.into_iter().map(|(_, r)| r.clone()).collect()
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    fn res(name: &str, singular: &str, short: &[&str], kind: &str, group: &str) -> ResourceInfo {
        ResourceInfo {
            name: name.into(),
            singular: singular.into(),
            short_names: short.iter().map(|s| s.to_string()).collect(),
            kind: kind.into(),
            group: group.into(),
            version: "v1".into(),
            namespaced: true,
        }
    }

    #[test]
    fn resolves_names_aliases_singulars_and_kinds() {
        let all = vec![
            res("pods", "", &[], "PodMetrics", "metrics.k8s.io"),
            res("services", "", &["svc"], "Service", ""),
            res("pods", "pod", &["po"], "Pod", ""),
            res("deployments", "", &["deploy"], "Deployment", "apps"),
        ];
        let m = SkimMatcherV2::default();
        let first = |q: &str| {
            matches(&all, q, &m)
                .first()
                .map(|r| (r.name.clone(), r.group.clone()))
        };
        assert_eq!(first("po"), Some(("pods".into(), "".into()))); // alias, core group before metrics
        assert_eq!(first("pods"), Some(("pods".into(), "".into())));
        assert_eq!(first("svc"), Some(("services".into(), "".into())));
        assert_eq!(first("Service"), Some(("services".into(), "".into()))); // kind, any case
        assert_eq!(first("dep"), Some(("deployments".into(), "apps".into()))); // prefix
        assert_eq!(first("dpl"), Some(("deployments".into(), "apps".into()))); // fuzzy
        assert_eq!(first("zzz"), None);
        assert_eq!(matches(&all, "", &m).len(), 4);
    }

    #[test]
    fn core_pods_and_namespaces_are_typed_everything_else_is_generic() {
        let b = builtin();
        assert_eq!(b[0].target(), Target::Namespaces);
        assert_eq!(b[2].target(), Target::Pods);
        assert_eq!(b[1].target(), Target::Generic); // nodes use the untyped list with extra columns
        assert_eq!(
            res("pods", "", &[], "PodMetrics", "metrics.k8s.io").target(),
            Target::Generic
        );
        assert_eq!(
            res("widgets", "", &[], "Widget", "example.com").api_version(),
            "example.com/v1"
        );
    }

    #[test]
    fn the_catalog_refreshes_and_never_loses_a_list() {
        let catalog = Catalog::default();
        let now = Instant::now();
        assert!(!catalog.due(now), "the first discovery has its own loop");
        assert!(!catalog.store(vec![]));
        assert!(catalog.store(builtin().into_iter().take(1).collect()));
        assert!(catalog.due(now) && !catalog.due(now));
        assert!(catalog.due(now + REFRESH_AFTER));
        assert!(!catalog.store(vec![]) && catalog.get().len() == 1);

        let crd = ResourceInfo {
            group: "x.io".into(),
            ..builtin().remove(0)
        };
        catalog.store(vec![crd.clone()]);
        let probe = |listed, failed: &[&str]| Probe {
            types: builtin().into_iter().take(2).collect(),
            listed,
            failed: failed.iter().map(|g| g.to_string()).collect(),
        };
        catalog.update(probe(false, &[]));
        assert_eq!(catalog.get().len(), 1, "half an answer changes nothing");
        catalog.update(probe(true, &["x.io"]));
        assert!(catalog.get().contains(&crd) && catalog.get().len() == 3);
        let mut other = probe(true, &["x.io"]);
        other.types.push(ResourceInfo {
            version: "v1alpha1".into(),
            ..crd.clone()
        });
        catalog.update(other);
        assert!(catalog.get().contains(&crd) && catalog.get().len() == 3);
        catalog.update(probe(true, &[]));
        assert!(!catalog.get().contains(&crd), "a deleted CRD goes");
    }

    /// Discovery of one group with two versions; `core` answers for `/api/v1`.
    pub(crate) fn served(uri: &str, core: (u16, String)) -> (u16, String) {
        let list = |version: &str, kinds: &[(&str, &str)]| {
            let kinds: Vec<String> = kinds
                .iter()
                .map(|(name, kind)| {
                    format!(
                        r#"{{"name": "{name}", "singularName": "", "namespaced": true, "kind": "{kind}", "verbs": ["list", "watch"]}}"#
                    )
                })
                .collect();
            let body = format!(
                r#"{{"kind": "APIResourceList", "groupVersion": "{version}", "resources": [{}]}}"#,
                kinds.join(",")
            );
            (200, body)
        };
        match uri.split('?').next().unwrap() {
            "/api/v1" => core,
            "/apis" => (
                200,
                r#"{"kind": "APIGroupList", "groups": [{"name": "gw.io", "versions": [{"groupVersion": "gw.io/v1alpha2", "version": "v1alpha2"}, {"groupVersion": "gw.io/v1", "version": "v1"}], "preferredVersion": {"groupVersion": "gw.io/v1", "version": "v1"}}]}"#.into(),
            ),
            "/apis/gw.io/v1" => list("gw.io/v1", &[("httproutes", "HTTPRoute")]),
            "/apis/gw.io/v1alpha2" => list(
                "gw.io/v1alpha2",
                &[("httproutes", "HTTPRoute"), ("tcproutes", "TCPRoute")],
            ),
            _ => crate::fake::status(404, "not served"),
        }
    }

    pub(crate) const CORE: &str = r#"{"kind": "APIResourceList", "groupVersion": "v1", "resources": [{"name": "secrets", "singularName": "secret", "namespaced": true, "kind": "Secret", "verbs": ["list", "watch"]}]}"#;

    #[tokio::test]
    async fn kinds_of_every_version_are_found_in_the_preferred_one() {
        let client = crate::fake::client(|uri| Some(served(uri, (200, CORE.into()))));
        let types = discover(&client).await;
        let version = |name: &str| find(&types, "gw.io", name).unwrap().version;
        assert_eq!(version("httproutes"), "v1");
        assert_eq!(version("tcproutes"), "v1alpha2");
        assert_eq!(types.iter().filter(|r| r.name == "httproutes").count(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn half_a_first_answer_keeps_the_builtin_types_and_is_asked_again() {
        let half =
            crate::fake::client(|uri| Some(served(uri, crate::fake::status(500, "try again"))));
        let types = discover(&half).await;
        assert!(
            find(&types, "", "nodes").is_some() && find(&types, "gw.io", "tcproutes").is_some()
        );
        assert!(find(&types, "", "secrets").is_none());

        let mut asked = 0;
        let client = crate::fake::client(move |uri| {
            asked += usize::from(uri == "/api/v1");
            let core = match asked {
                0 | 1 => crate::fake::status(500, "try again"),
                _ => (200, CORE.into()),
            };
            Some(served(uri, core))
        });
        let catalog = Catalog::default();
        catalog.discover_first(&client).await;
        assert!(find(&catalog.get(), "", "secrets").is_some());
    }
}
