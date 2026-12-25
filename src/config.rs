//! What the user writes by hand, in `config.yaml` beside the state file: aliases for `:` and
//! commands to run on the highlighted object. Kolombo only reads it.

use std::{collections::BTreeMap, fs, io, path::Path, process::Command};

use ratatui::DefaultTerminal;
use serde::Deserialize;

#[derive(Default, Debug, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct Config {
    pub aliases: BTreeMap<String, String>, // what is typed -> the resource it stands for
    pub plugins: Vec<Plugin>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Plugin {
    pub name: String,
    pub scopes: Vec<String>, // plural resource names, such as `pods`; `*` for all
    pub command: String,
    #[serde(default)]
    pub args: Vec<String>, // `{context}`, `{namespace}`, `{name}` and `{kind}` are filled in
}

/// The object a plugin is run on.
pub struct Object {
    pub context: Option<String>,
    pub kind: String, // plural
    pub namespace: String,
    pub name: String,
}

impl Config {
    /// A missing file is an empty config. The String is a warning for the status line.
    pub fn load(path: Option<&Path>) -> (Config, String) {
        let Some(path) = path else {
            return (Config::default(), String::new());
        };
        let text = match fs::read_to_string(path) {
            Ok(text) => text,
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                return (Config::default(), String::new());
            }
            Err(e) => return (Config::default(), format!("config not read: {e}")),
        };
        match serde_yaml_ng::from_str::<Option<Config>>(&text) {
            Ok(config) => (config.unwrap_or_default(), String::new()),
            Err(e) => (Config::default(), format!("config not read: {e}")),
        }
    }

    pub fn expand<'a>(&'a self, query: &'a str) -> &'a str {
        self.aliases.get(query).map_or(query, String::as_str)
    }

    pub fn plugins_for(&self, kind: &str) -> Vec<Plugin> {
        self.plugins
            .iter()
            .filter(|p| p.scopes.iter().any(|s| s == kind || s == "*"))
            .cloned()
            .collect()
    }
}

impl Plugin {
    /// Program and arguments. Nothing goes through a shell, so a value stays one argument.
    pub fn argv(&self, object: &Object) -> Result<Vec<String>, String> {
        let mut argv = vec![self.command.clone()];
        for arg in &self.args {
            let context = object.context.as_deref();
            if arg.contains("{context}") && context.is_none() {
                return Err("there is no kubeconfig context to fill in".into());
            }
            argv.push(
                arg.replace("{context}", context.unwrap_or_default())
                    .replace("{namespace}", &object.namespace)
                    .replace("{name}", &object.name)
                    .replace("{kind}", &object.kind),
            );
        }
        Ok(argv)
    }
}

/// Hand the terminal to the command, and take it back once its output has been read.
pub fn run(terminal: &mut DefaultTerminal, argv: &[String]) -> Result<(), String> {
    let Some((program, args)) = argv.split_first() else {
        return Ok(());
    };
    crate::shell::survive_interrupt();
    ratatui::restore();
    println!("$ {}", argv.join(" "));
    let status = Command::new(program).args(args).status();
    match &status {
        Ok(status) => println!("\n{status} - press Enter to return"),
        Err(e) => println!("\ncannot run {program}: {e} - press Enter to return"),
    }
    let _ = io::stdin().read_line(&mut String::new());
    *terminal = ratatui::init();
    status.map(drop).map_err(|e| e.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_config_fills_in_arguments_one_by_one() {
        let config: Config = serde_yaml_ng::from_str(
            "aliases: {dp: deployments}\nplugins:\n- {name: logs, scopes: [pods], command: stern, args: ['-n', '{namespace}', '{name} x', '--context={context}']}\n",
        )
        .unwrap();
        assert_eq!(config.expand("dp"), "deployments");
        assert_eq!(config.expand("po"), "po");
        assert!(config.plugins_for("services").is_empty());
        let mut object = Object {
            context: Some("prod".into()),
            kind: "pods".into(),
            namespace: "ns".into(),
            name: "a;rm".into(),
        };
        let argv = config.plugins_for("pods")[0].argv(&object).unwrap();
        assert_eq!(argv, ["stern", "-n", "ns", "a;rm x", "--context=prod"]);
        object.context = None;
        assert!(config.plugins_for("pods")[0].argv(&object).is_err());
    }

    #[test]
    fn a_broken_or_absent_config_is_not_fatal() {
        let path = std::env::temp_dir().join(format!("kolombo-config-{}", std::process::id()));
        assert_eq!(Config::load(Some(&path)).1, "");
        fs::write(&path, "plugin: []\n").unwrap(); // misspelt
        let (config, warning) = Config::load(Some(&path));
        assert!(config.plugins.is_empty() && warning.starts_with("config not read"));
        fs::remove_file(path).unwrap();
    }
}
