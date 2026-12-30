use anyhow::{Context, Result, ensure};
use russh::keys::{PrivateKey, ssh_key::LineEnding};
use std::{fs, io::Write, path::Path};
use swarmit::ssh;
use tempfile::NamedTempFile;

/// Create the private file atomically. Never replace an existing key,
/// even if two initial logins race or the public half was deleted.
pub(super) fn load_or_generate(path: &Path) -> Result<PrivateKey> {
    let parent = path.parent().context("missing SSH key directory")?;
    let mut public = path.as_os_str().to_owned();
    public.push(".pub");
    let public = Path::new(&public);
    if !path.try_exists()? {
        ensure!(
            !public.try_exists()?,
            "SSH private key missing for existing public key"
        );
        let key = ssh::generate()?;
        let mut file = NamedTempFile::new_in(parent)?;
        file.write_all(key.to_openssh(LineEnding::LF)?.as_bytes())?;
        file.as_file().sync_all()?;
        if let Err(error) = file.persist_noclobber(path)
            && error.error.kind() != std::io::ErrorKind::AlreadyExists
        {
            return Err(error.error.into());
        }
    }
    let key = ssh::read_key(path)?;
    if !public.try_exists()? {
        let mut file = NamedTempFile::new_in(parent)?;
        writeln!(file, "{}", key.public_key().to_openssh()?)?;
        if let Err(error) = file.persist_noclobber(public)
            && error.error.kind() != std::io::ErrorKind::AlreadyExists
        {
            return Err(error.error.into());
        }
    }
    let saved = russh::keys::PublicKey::from_openssh(&fs::read_to_string(public)?)
        .context("invalid SSH public key")?;
    ensure!(
        key.public_key().key_data() == saved.key_data(),
        "SSH public key does not match private key"
    );
    Ok(key)
}
