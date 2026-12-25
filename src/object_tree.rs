//! `T` on a workload, Service or Ingress: what hangs below it, down to the pods.

use crate::tree_view::{Node, Tree, World, grow, index, live, node, pod_node, rs_node};
use crate::{net_panes, panes};
use k8s_openapi::{api::core::v1::Pod, serde_json::Value};
use kube::{
    Api, Client, ResourceExt,
    api::ListParams,
    core::{ApiResource, DynamicObject, GroupVersionKind},
};
use std::collections::BTreeSet;

pub async fn build(
    client: &Client,
    kind: &str,
    ns: &str,
    name: &str,
) -> Result<(Tree, BTreeSet<String>), String> {
    let mut unlisted = BTreeSet::new();
    let mut header = vec![("Namespace".into(), ns.to_string())];
    let root = match kind {
        "Service" => {
            let service = fetch(client, ns, ("", "v1", "Service", "services"), name)
                .await
                .map_err(|e| e.to_string())?;
            let selector = panes::selector_string(&service.data["spec"]["selector"]);
            header.push(("Selector".into(), selector));
            service_node(client, ns, &service, &mut unlisted).await
        }
        "Ingress" => {
            let id = ("networking.k8s.io", "v1", "Ingress", "ingresses");
            let ingress = fetch(client, ns, id, name)
                .await
                .map_err(|e| e.to_string())?;
            let mut names: Vec<String> = net_panes::ingress_services(&ingress)
                .into_iter()
                .map(|(_, service)| service)
                .collect();
            names.sort();
            let mut root = node("Ingress", name, ns, "", String::new());
            for service in names {
                let id = ("", "v1", "Service", "services");
                let child = match fetch(client, ns, id, &service).await {
                    Ok(s) => service_node(client, ns, &s, &mut unlisted).await,
                    Err(kube::Error::Api(e)) if e.code == 404 => {
                        node("Service", &service, ns, "Missing", String::new())
                    }
                    Err(_) => {
                        unlisted.insert("Service".to_string());
                        node("Service", &service, ns, "Unknown", "cannot read".into())
                    }
                };
                root.children.push(child);
            }
            root
        }
        _ => {
            let world = World::load(client, &BTreeSet::from([ns.to_string()])).await;
            let replica_set = || {
                world
                    .replica_sets
                    .iter()
                    .find(|r| r.name_any() == name)
                    .map(rs_node)
            };
            let mut root = match kind {
                "ReplicaSet" => replica_set().unwrap_or_else(|| {
                    if world.unlisted.contains(kind) {
                        node(kind, name, ns, "Unknown", "cannot list".into())
                    } else {
                        node(kind, name, ns, "Missing", String::new())
                    }
                }),
                _ => {
                    let (status, note) = live(&world, kind, ns, name).unwrap_or_default();
                    node(kind, name, ns, &status, note)
                }
            };
            grow(&mut root, &index(&world));
            unlisted = world.unlisted;
            root
        }
    };
    let tree = Tree { header, root };
    Ok((tree, unlisted))
}

async fn fetch(
    client: &Client,
    ns: &str,
    (group, version, kind, plural): (&str, &str, &str, &str),
    name: &str,
) -> Result<DynamicObject, kube::Error> {
    let gvk = GroupVersionKind::gvk(group, version, kind);
    let resource = ApiResource::from_gvk_with_plural(&gvk, plural);
    Api::namespaced_with(client.clone(), ns, &resource)
        .get(name)
        .await
}

/// A Service and the pods it selects. No selector means no pods, not all of them.
async fn service_node(
    client: &Client,
    ns: &str,
    service: &DynamicObject,
    unlisted: &mut BTreeSet<String>,
) -> Node {
    let name = service.name_any();
    let selector: &Value = &service.data["spec"]["selector"];
    let selector = panes::selector_string(selector);
    let mut root = node("Service", &name, ns, "", String::new());
    if selector.is_empty() {
        root.note = "no selector".into();
        return root;
    }
    let pods: Api<Pod> = Api::namespaced(client.clone(), ns);
    match pods.list(&ListParams::default().labels(&selector)).await {
        Ok(list) => {
            root.children = list.items.iter().map(pod_node).collect();
            root.children.sort_by(|a, b| a.name.cmp(&b.name));
            root.note = format!("{} pods", root.children.len());
        }
        Err(_) => {
            unlisted.insert("Pod".to_string());
            root.note = "cannot list pods".into();
        }
    }
    root
}
