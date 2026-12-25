//! `Ctrl+s` on logs or YAML: write what is shown to a file only the user can read.

use std::{
    fs::{self, OpenOptions},
    io::{self, Write},
    os::unix::fs::{DirBuilderExt, OpenOptionsExt},
    path::{Path, PathBuf},
};

/// Next to the state file: it stays until deleted, unlike a temp directory.
pub fn dir() -> Option<PathBuf> {
    Some(crate::state::default_path()?.parent()?.join("saved"))
}

/// A new file in `dir` named after `name`; an existing one is never overwritten.
pub fn write(dir: &Path, name: &str, extension: &str, text: &str) -> io::Result<PathBuf> {
    fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(dir)?;
    // list keys hold a `/`, and a name must not be able to leave the directory
    let safe: String = name
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || "._-".contains(c) {
                c
            } else {
                '_'
            }
        })
        .take(100)
        .collect();
    let stamp = k8s_openapi::jiff::Timestamp::now().strftime("%Y%m%d-%H%M%S");
    for attempt in 1..100 {
        let number = if attempt == 1 {
            String::new()
        } else {
            format!("-{attempt}")
        };
        let path = dir.join(format!("{safe}-{stamp}{number}.{extension}"));
        let file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&path);
        match file {
            Ok(mut file) => {
                file.write_all(text.as_bytes())?;
                if !text.ends_with('\n') {
                    file.write_all(b"\n")?;
                }
                return Ok(path);
            }
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {}
            Err(e) => return Err(e),
        }
    }
    Err(io::Error::from(io::ErrorKind::AlreadyExists))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;

    #[test]
    fn files_are_private_stay_in_the_directory_and_are_never_overwritten() {
        let dir = std::env::temp_dir().join(format!("kolombo-save-{}", std::process::id()));
        let first = write(&dir, "apps/../web-1", "log", "one").unwrap();
        let second = write(&dir, "apps/../web-1", "log", "two").unwrap();
        assert_ne!(first, second);
        assert_eq!(first.parent(), Some(dir.as_path()));
        assert_eq!(fs::read_to_string(&first).unwrap(), "one\n");
        let mode = fs::metadata(&first).unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o600);
        fs::remove_dir_all(dir).unwrap();
    }
}
