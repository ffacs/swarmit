use std::{
    fs::File,
    io::{self, Read, Write},
    path::{Path, PathBuf},
};

use anyhow::{Context, Result, ensure};
use clap::{Args, Subcommand};
use swarmit::access::Credential;

#[derive(Subcommand)]
pub enum Command {
    /// Write a random token to a new file and print only its SHA-256 digest.
    Create {
        /// New file in a private directory. Existing files are never replaced.
        #[arg(long)]
        out: PathBuf,
    },
    /// Print the SHA-256 digest of an existing bearer token.
    Digest(TokenFile),
}

#[derive(Args)]
pub struct TokenFile {
    /// File containing one bearer token.
    #[arg(long, env = "SWARMIT_TOKEN_FILE", hide_env_values = true)]
    token_file: PathBuf,
}

impl Command {
    pub fn run(self) -> Result<()> {
        let credential = match self {
            Self::Create { out } => create(&out).context("cannot create token file")?,
            Self::Digest(file) => Credential::from_token(&file.read()?)
                .map_err(|_| anyhow::anyhow!("expected one valid bearer token in the file"))?,
        };
        writeln!(io::stdout().lock(), "{}", credential.sha256())?;
        Ok(())
    }
}

fn create(path: &Path) -> Result<Credential> {
    ensure!(path.file_name().is_some(), "expected a token file name");
    let parent = path
        .parent()
        .filter(|dir| !dir.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    #[cfg(unix)]
    let directory = File::open(parent).context("cannot open token directory")?;
    let mut random = [0; 32];
    getrandom::fill(&mut random).context("cannot generate token")?;
    let mut token = String::with_capacity(64);
    for byte in random {
        use std::fmt::Write;
        write!(token, "{byte:02x}")?;
    }
    let credential = Credential::from_token(&token)?;
    // Publish only a complete file, and never clobber another enrollment.
    let mut temp = tempfile::NamedTempFile::new_in(parent)?;
    writeln!(temp, "{token}")?;
    temp.as_file().sync_all()?;
    temp.persist_noclobber(path).map_err(|e| e.error)?;
    #[cfg(unix)]
    directory
        .sync_all()
        .context("token file created but its directory could not be synced")?;
    Ok(credential)
}

impl TokenFile {
    pub fn read(&self) -> Result<String> {
        let path = &self.token_file;
        let metadata = path.metadata().context("cannot inspect token file")?;
        ensure!(metadata.is_file(), "expected a regular token file");
        let mut options = File::options();
        options.read(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            // Do not block opening a FIFO substituted after inspection.
            options.custom_flags(libc::O_NONBLOCK | libc::O_NOCTTY);
        }
        let file = options.open(path).context("cannot open token file")?;
        ensure!(file.metadata()?.is_file(), "expected a regular token file");
        // Bound metadata size and allow one optional LF or CRLF. Never
        // include credential bytes in parser diagnostics or logs.
        const MAX: usize = 4096;
        let mut text = String::new();
        file.take((MAX + 3) as u64)
            .read_to_string(&mut text)
            .context("cannot read token file")?;
        if text.ends_with('\n') {
            text.pop();
            if text.ends_with('\r') {
                text.pop();
            }
        }
        ensure!(text.len() <= MAX, "token exceeds {MAX} bytes");
        Ok(text)
    }
}
