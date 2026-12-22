//! Interactive shell into a container, through `kubectl exec`.

use std::process::Command;

use ratatui::DefaultTerminal;

/// Shells in order of preference.
const SHELLS: [&str; 2] = ["bash", "sh"];

pub struct Target<'a> {
    pub context: Option<&'a str>, // None: no kubeconfig, let kubectl find the cluster itself
    pub namespace: &'a str,
    pub pod: &'a str,
    pub container: &'a str,
}

fn exec_args<'a>(t: &Target<'a>, flags: &[&'a str], command: &[&'a str]) -> Vec<&'a str> {
    let mut args = Vec::new();
    if let Some(context) = t.context {
        args.extend(["--context", context]);
    }
    args.push("exec");
    args.extend(flags);
    args.extend(["-n", t.namespace, t.pod, "-c", t.container, "--"]);
    args.extend(command);
    args
}

fn spawn_error(e: std::io::Error) -> String {
    match e.kind() {
        std::io::ErrorKind::NotFound => "kubectl not found in PATH".into(),
        _ => format!("cannot run kubectl: {e}"),
    }
}

/// The first shell the container can run.
fn probe(t: &Target) -> Result<&'static str, String> {
    let mut error = String::new();
    for shell in SHELLS {
        let out = Command::new("kubectl")
            .args(exec_args(t, &[], &[shell, "-c", "exit 0"]))
            .output()
            .map_err(spawn_error)?;
        if out.status.success() {
            return Ok(shell);
        }
        error = reason(&String::from_utf8_lossy(&out.stderr));
    }
    Err(error)
}

/// The line of kubectl's stderr that says why: some runtimes follow it with a bare exit code.
fn reason(stderr: &str) -> String {
    let lines = || stderr.lines().rev().filter(|l| !l.trim().is_empty());
    lines()
        .find(|l| !l.starts_with("command terminated with exit code"))
        .or_else(|| lines().next())
        .unwrap_or("no bash or sh in the container")
        .to_string()
}

/// Hand the terminal to a shell in the container, and take it back when the shell ends.
pub fn open(terminal: &mut DefaultTerminal, t: &Target) -> Result<(), String> {
    ratatui::restore();
    println!("connecting to {}/{}…", t.pod, t.container);
    let result = probe(t).and_then(|shell| {
        // The exit status is that of the last command typed, so it says nothing about us.
        Command::new("kubectl")
            .args(exec_args(t, &["-it"], &[shell]))
            .status()
            .map(drop)
            .map_err(spawn_error)
    });
    *terminal = ratatui::init();
    result
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exec_args_pin_the_context_when_there_is_one() {
        let mut t = Target {
            context: Some("prod"),
            namespace: "ns",
            pod: "p",
            container: "c",
        };
        assert_eq!(
            exec_args(&t, &["-it"], &["bash"]).join(" "),
            "--context prod exec -it -n ns p -c c -- bash"
        );
        t.context = None;
        assert_eq!(
            exec_args(&t, &[], &["sh"]).join(" "),
            "exec -n ns p -c c -- sh"
        );
    }
}
