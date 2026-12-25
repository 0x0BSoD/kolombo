//! The two things done to Flux objects from their list: reconcile now, and suspend or resume.

use k8s_openapi::{
    jiff,
    serde_json::{Value, json},
};
use kube::{
    Api,
    api::{DynamicObject, Patch, PatchParams},
};

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Op {
    Reconcile,
    ToggleSuspend,
}

/// Flux's own API groups: `kustomize.`, `helm.`, `source.` and the rest.
pub fn serves(group: &str) -> bool {
    group.ends_with(".toolkit.fluxcd.io")
}

fn suspended(object: &DynamicObject) -> bool {
    object.data["spec"]["suspend"].as_bool() == Some(true)
}

/// Do `op`, and say what came of it.
pub async fn run(api: Api<DynamicObject>, name: String, op: Op, object: DynamicObject) -> String {
    // controllers ignore the request while suspended
    if op == Op::Reconcile && suspended(&object) {
        return format!("{name}: suspended, resume it first");
    }
    let (change, done) = patch(op, &object);
    match api
        .patch(&name, &PatchParams::default(), &Patch::Merge(change))
        .await
    {
        // a kind without the field has it pruned, and the request still succeeds
        Ok(now) if op == Op::ToggleSuspend && suspended(&now) == suspended(&object) => {
            format!("{name}: update failed: this kind cannot be suspended")
        }
        Ok(_) => format!("{name}: {done}"),
        Err(e) => format!("{name}: update failed: {e}"),
    }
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
            let was = suspended(object);
            (
                json!({"spec": {"suspend": !was}}),
                if was { "resumed" } else { "suspended" },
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
