//! The view stack. The top view is on screen and takes the keys; what `Esc` goes back to is below
//! it. The bottom entry is always the namespace list, so its cursor and search outlive the rest.

use super::*;

pub enum View {
    Listing(Box<Listing>),
    Generic(Box<generic_view::GenericView>),
    Dashboard(dashboard::Dashboard),
    Helm(helm::HelmView),
    Tree(tree_view::TreeView),
    Yaml(YamlView),
    Logs(Box<log_view::LogView>),
    PortForwards(TableState),
    Issues(Box<issues::Issues>),
    History(Box<history::History>),
    Apply(Box<apply::ApplyView>),
}

/// The namespace list, or a pod list, with the details opened from it.
pub struct Listing {
    pub pods: Option<PodLevel>, // None: namespaces
    pub list: ListView,
    pub typing: bool,                  // true while the search popup is open
    pub viewing: Option<String>,       // object shown in the details view
    pub container_sel: TableState,     // selected row of the details Containers table
    pub cview: Option<(String, bool)>, // container pane: (name, is init)
    pub env_sel: TableState,           // scroll position of the container's env table
}

impl Listing {
    pub fn view(pods: Option<PodLevel>, sort: state::Sort) -> View {
        View::Listing(Box::new(Self {
            pods,
            list: ListView::sorted(sort),
            typing: false,
            viewing: None,
            container_sel: TableState::default(),
            cview: None,
            env_sel: TableState::default(),
        }))
    }
}

fn is_level(view: &View) -> bool {
    matches!(view, View::Listing(_) | View::Generic(_) | View::Issues(_))
}

/// The view that says where we are: a list, as opposed to something laid over one.
pub fn level(stack: &[View]) -> &View {
    stack
        .iter()
        .rev()
        .find(|v| is_level(v))
        .unwrap_or(&stack[0])
}

pub fn generic(stack: &[View]) -> Option<&generic_view::GenericView> {
    match level(stack) {
        View::Generic(g) => Some(g),
        _ => None,
    }
}

pub fn generic_mut(stack: &mut [View]) -> Option<&mut generic_view::GenericView> {
    let level = stack.iter_mut().rev().find(|v| is_level(v));
    match level {
        Some(View::Generic(g)) => Some(g),
        _ => None,
    }
}

/// The nearest namespace or pod list.
pub fn listing(stack: &[View]) -> &Listing {
    stack
        .iter()
        .rev()
        .find_map(|v| match v {
            View::Listing(l) => Some(&**l),
            _ => None,
        })
        .expect("the namespace list is never popped")
}

pub fn listing_mut(stack: &mut [View]) -> &mut Listing {
    stack
        .iter_mut()
        .rev()
        .find_map(|v| match v {
            View::Listing(l) => Some(&mut **l),
            _ => None,
        })
        .expect("the namespace list is never popped")
}

/// The pod list we are on; None on a generic list, even one that is above it.
pub fn pods(stack: &[View]) -> Option<&PodLevel> {
    match level(stack) {
        View::Listing(l) => l.pods.as_ref(),
        _ => None,
    }
}

/// Drop views down to `len`, stopping the spinners of the lists that go with them.
pub fn truncate(stack: &mut Vec<View>, activity: &mut Activity, len: usize) {
    while stack.len() > len.max(1) {
        match stack.pop() {
            Some(View::Listing(l)) => {
                if let Some(p) = l.pods {
                    activity.finish(p.loading); // dropping `p` aborts its watchers
                }
            }
            Some(View::Generic(g)) => activity.finish(g.loading),
            _ => {}
        }
    }
}

/// The list whose watch error is worth showing under what is on screen.
pub fn watched<'a>(stack: &'a [View], ns_watch: &'a watch::Watch) -> Option<&'a watch::Watch> {
    for view in stack.iter().rev() {
        match view {
            View::Yaml(_) | View::Logs(_) | View::Tree(_) => {}
            View::History(_) | View::Apply(_) => return None, // they report their own failures
            View::Generic(g) => return Some(&g.watch),
            View::Listing(l) => return Some(l.pods.as_ref().map_or(ns_watch, |p| &p.watch)),
            // issues reports on its own watches
            View::Dashboard(_) | View::Helm(_) | View::PortForwards(_) | View::Issues(_) => {
                return None;
            }
        }
    }
    None
}

/// The path to the top view.
pub fn crumbs(stack: &[View]) -> Vec<String> {
    let Some((top, below)) = stack.split_last() else {
        return Vec::new();
    };
    match top {
        View::PortForwards(_) => vec!["Port forwards".into()],
        View::Dashboard(_) => vec!["Dashboard".into()],
        View::Issues(_) => vec!["Issues".into()],
        View::Helm(_) => vec!["Helm releases".into()],
        View::Generic(g) => {
            let mut path = vec!["Namespaces".into()];
            path.extend(g.crumbs());
            path
        }
        View::Listing(l) => {
            let mut path = list_crumbs(l);
            if let Some(name) = &l.viewing {
                path.push(name.clone());
                path.push("Details".into());
                path.extend(l.cview.as_ref().map(|(c, _)| c.clone()));
            }
            path
        }
        // laid over a view: its path without any details, then what this is
        over => {
            let mut path = match below.last() {
                Some(View::Listing(l)) => list_crumbs(l),
                // without the details it may have been opened from
                Some(View::Generic(g)) => {
                    let mut path = vec!["Namespaces".into()];
                    path.extend(g.base_crumbs());
                    path
                }
                _ => crumbs(below),
            };
            match over {
                View::Yaml(v) => path.extend([v.name(), "YAML".into()]),
                View::Logs(l) => {
                    if !matches!(below.last(), Some(View::Generic(_))) {
                        path.push(l.pod().to_string());
                    }
                    path.push("Logs".into());
                }
                View::Tree(t) => path.extend([t.title(), "Tree".into()]),
                View::History(h) => path.extend([h.of.name.clone(), "History".into()]),
                View::Apply(a) => path.extend([a.file.clone(), "Apply".into()]),
                _ => {}
            }
            path
        }
    }
}

pub fn list_crumbs(listing: &Listing) -> Vec<String> {
    let mut path = vec!["Namespaces".into()];
    if let Some(p) = &listing.pods {
        match &p.filter {
            Some(f) => {
                path.clear();
                path.push("Namespaces".into());
                path.extend(f.crumbs.clone());
            }
            None => path.push(p.scope.clone().unwrap_or_else(|| "All namespaces".into())),
        }
        path.push("Pods".into());
    }
    path
}

/// The keys the top view takes.
pub fn hints(stack: &[View]) -> Hints {
    match stack.last() {
        Some(View::PortForwards(_)) => PF_HINTS,
        Some(View::Tree(_)) => TREE_HINTS,
        Some(View::Helm(h)) if h.in_history() => HISTORY_HINTS,
        Some(View::Helm(_)) => HELM_HINTS,
        Some(View::Dashboard(_)) => DASHBOARD_HINTS,
        Some(View::Issues(_)) => ISSUE_HINTS,
        Some(View::History(_)) => HISTORY_HINTS,
        Some(View::Apply(_)) => APPLY_HINTS,
        Some(View::Generic(g)) => g.hints(),
        Some(View::Yaml(_)) => YAML_HINTS,
        Some(View::Logs(_)) => LOG_HINTS,
        Some(View::Listing(l)) => match (&l.viewing, &l.cview, &l.pods) {
            (Some(_), Some(_), _) => CONTAINER_HINTS,
            (Some(_), None, Some(_)) => POD_DETAILS_HINTS,
            (Some(_), None, None) => DETAILS_HINTS,
            (None, _, Some(_)) => POD_HINTS,
            (None, _, None) => LIST_HINTS,
        },
        None => LIST_HINTS,
    }
}
