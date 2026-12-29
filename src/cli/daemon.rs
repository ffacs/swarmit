//! Startup shared by the Master and Slave. Resolve executables before
//! changing working directory, reserving any jobs or consuming any leases.
use std::{
    env, fs, io,
    path::{Path, PathBuf},
};

use anyhow::{Context, Result, anyhow, ensure};
use serde::de::DeserializeOwned;
use swarmit::{ConfigObject, process::Process};

use super::connect::text;

pub fn load<T: DeserializeOwned>(path: &Path) -> Result<(PathBuf, T)> {
    let file = std::path::absolute(path).context("cannot resolve configuration path")?;
    ensure!(file.is_file(), "expected a regular configuration file");
    let bytes = fs::read(&file).context("cannot read configuration file")?;
    let ConfigObject(config) = serde_json::from_slice::<ConfigObject<T>>(&bytes)
        .map_err(|e| anyhow!("invalid configuration  {}", text(&e.to_string())))?;
    Ok((
        file.parent()
            .context("missing configuration directory")?
            .to_path_buf(),
        config,
    ))
}

pub fn program(base: &Path, ConfigObject(mut process): ConfigObject<Process>) -> Result<Process> {
    process.validate()?;
    let name = Path::new(&process.program);
    let resolved = if name.parent() == Some(Path::new("")) {
        let path = env::var_os("PATH").context("missing PATH for agent executable")?;
        env::split_paths(&path).find_map(|dir| executable(dir.join(name)))
    } else {
        executable(base.join(name))
    }
    .context("agent program not found or not executable")?;
    // Keep the final symlink name. A virtual environment may depend on it.
    process.program = std::path::absolute(resolved)?
        .into_os_string()
        .into_string()
        .map_err(|_| anyhow!("agent program path must be UTF-8"))?;
    Ok(process)
}

pub fn resolve(base: &Path, path: &Path) -> Result<PathBuf> {
    ensure!(!path.as_os_str().is_empty(), "empty path in configuration");
    Ok(base.join(path))
}

fn executable(path: PathBuf) -> Option<PathBuf> {
    // A dot in a program name such as python3.12 is not a reason to
    // replace its suffix. Do not implicitly select a batch interpreter.
    #[cfg(windows)]
    let path = if path
        .extension()
        .is_some_and(|s| s.eq_ignore_ascii_case("exe") || s.eq_ignore_ascii_case("com"))
    {
        path
    } else {
        let mut name = path.into_os_string();
        name.push(".exe");
        PathBuf::from(name)
    };
    if !path.is_file() {
        return None;
    }
    #[cfg(unix)]
    rustix::fs::access(&path, rustix::fs::Access::EXEC_OK).ok()?;
    Some(path)
}

// Install both handlers before starting a process. The caller signals
// cancellation and then awaits cleanup without dropping an active job.
#[cfg(unix)]
pub fn stop_signal() -> io::Result<impl Future<Output = ()>> {
    use tokio::signal::unix::{SignalKind, signal};
    let mut interrupt = signal(SignalKind::interrupt())?;
    let mut terminate = signal(SignalKind::terminate())?;
    Ok(async move {
        tokio::select! {
            _ = interrupt.recv() => (),
            _ = terminate.recv() => (),
        }
    })
}

#[cfg(windows)]
pub fn stop_signal() -> io::Result<impl Future<Output = ()>> {
    use tokio::signal::windows::{ctrl_break, ctrl_c};
    let mut interrupt = ctrl_c()?;
    let mut stop = ctrl_break()?;
    Ok(async move {
        tokio::select! {
            _ = interrupt.recv() => (),
            _ = stop.recv() => (),
        }
    })
}

#[cfg(all(windows, test))]
mod tests {
    use super::*;

    #[test]
    fn versioned_program_names_preserve_their_suffix() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("python3.12.exe");
        fs::write(&file, []).unwrap();
        assert_eq!(
            executable(dir.path().join("python3.12")),
            Some(file.clone())
        );
        assert_eq!(executable(file.clone()), Some(file));
        fs::write(dir.path().join("worker.cmd"), []).unwrap();
        assert!(executable(dir.path().join("worker")).is_none());
    }
}
