//! The two things done to Flux objects from their list: reconcile now, and suspend or resume.

use k8s_openapi::{
    jiff,
    serde_json::{Value, json},
};
use kube::api::DynamicObject;

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Op {
    Reconcile,
    ToggleSuspend,
}

/// Flux's own API groups: `kustomize.`, `helm.`, `source.` and the rest.
pub fn serves(group: &str) -> bool {
    group.ends_with(".toolkit.fluxcd.io")
}

/// The merge patch for `op`, and what to say once it is in.
pub fn patch(op: Op, object: &DynamicObject) -> (Value, &'static str) {
    match op {
        // the same annotation `flux reconcile` sets: any new value is a request
        Op::Reconcile => (
            json!({"metadata": {"annotations": {
                "reconcile.fluxcd.io/requestedAt": jiff::Timestamp::now().to_string()
            }}}),
            "reconcile requested",
        ),
        Op::ToggleSuspend => {
            let suspended = object.data["spec"]["suspend"].as_bool() == Some(true);
            (
                json!({"spec": {"suspend": !suspended}}),
                if suspended { "resumed" } else { "suspended" },
            )
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn suspend_flips_what_the_object_says() {
        let mut object: DynamicObject =
            serde_yaml_ng::from_str("{metadata: {name: a}, spec: {suspend: true}}").unwrap();
        assert_eq!(
            patch(Op::ToggleSuspend, &object).0["spec"]["suspend"],
            false
        );
        object.data = json!({"spec": {}});
        assert_eq!(patch(Op::ToggleSuspend, &object).0["spec"]["suspend"], true);
        assert!(serves("helm.toolkit.fluxcd.io"));
        assert!(!serves("fluxcd.io") && !serves(""));
    }
}
