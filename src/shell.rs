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

/// An ephemeral container next to `t.container`, sharing its process namespace.
fn debug_args(t: &Target, image: &str) -> Vec<String> {
    let mut args = Vec::new();
    if let Some(context) = t.context {
        args.extend(["--context".to_string(), context.to_string()]);
    }
    args.extend(["debug", "-it", "-n", t.namespace, t.pod].map(String::from));
    // joined with `=`, so that an image cannot be read as another option
    args.push(format!("--image={image}"));
    args.push(format!("--target={}", t.container));
    args
}

/// Hand the terminal to `kubectl debug`, and take it back when its container's shell ends.
pub fn debug(terminal: &mut DefaultTerminal, t: &Target, image: &str) -> Result<(), String> {
    survive_interrupt();
    ratatui::restore();
    println!("adding a debug container to {}…", t.pod);
    let status = Command::new("kubectl")
        .args(debug_args(t, image))
        .status()
        .map_err(spawn_error);
    if !status.as_ref().is_ok_and(|s| s.success()) {
        // or what kubectl said is gone before it can be read
        println!("press Enter to return");
        let _ = std::io::stdin().read_line(&mut String::new());
    }
    *terminal = ratatui::init();
    status.map(drop)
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

/// While a child has the terminal, Ctrl+C reaches the whole process group. A handler (not an
/// ignore, which the child would inherit) lets the child end and Kolombo stay.
pub fn survive_interrupt() {
    use tokio::signal::unix::{SignalKind, signal};
    // the handler stays installed after the stream is dropped
    let _ = signal(SignalKind::interrupt());
}

/// Hand the terminal to a shell in the container, and take it back when the shell ends.
pub fn open(terminal: &mut DefaultTerminal, t: &Target) -> Result<(), String> {
    survive_interrupt();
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
    fn debug_args_target_the_container_and_keep_the_image_one_argument() {
        let t = Target {
            context: Some("prod"),
            namespace: "ns",
            pod: "p",
            container: "c",
        };
        assert_eq!(
            debug_args(&t, "-x").join(" "),
            "--context prod debug -it -n ns p --image=-x --target=c"
        );
    }

    #[tokio::test]
    async fn an_interrupt_leaves_us_running() {
        survive_interrupt();
        let status = Command::new("sh")
            .args(["-c", "kill -INT $PPID"])
            .status()
            .unwrap();
        assert!(status.success());
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }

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
