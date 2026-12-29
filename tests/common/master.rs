//! A launch directory separate from the directory containing configuration.
#![allow(dead_code)]
use std::{
    fs,
    path::{Path, PathBuf},
};

use serde_json::{Value, json};
use tokio::process::Command;

pub struct Home(tempfile::TempDir);

impl Home {
    pub fn new() -> Self {
        let home = Self(tempfile::tempdir().unwrap());
        fs::create_dir(home.config()).unwrap();
        fs::write(
            home.config().join("access.json"),
            super::support::config("admin"),
        )
        .unwrap();
        home
    }

    pub fn root(&self) -> &Path {
        self.0.path()
    }
    pub fn config(&self) -> PathBuf {
        self.root().join("conf")
    }
    pub fn state(&self) -> PathBuf {
        self.config().join("data")
    }

    pub fn settings(&self) -> Value {
        let bin = std::env::current_exe().unwrap();
        json!({
            "state_dir":"data",
            "access_file":"access.json",
            "projects":[{"id":"survey",
                "planner":{"program":bin},
                "maintainer":{"program":bin}
            }]
        })
    }
    pub fn command(&self, name: &str, settings: &Value) -> Command {
        fs::write(
            self.config().join("master.json"),
            serde_json::to_vec(settings).unwrap(),
        )
        .unwrap();
        let mut cmd = super::cli::app(self.root());
        cmd.args([name, "--config", "conf/master.json"]);
        cmd
    }
}

pub fn configure_tls(home: &Home, settings: &mut Value) {
    let pair = rcgen::generate_simple_self_signed(vec!["127.0.0.1".into()]).unwrap();
    fs::write(home.config().join("cert.pem"), pair.cert.pem()).unwrap();
    fs::write(
        home.config().join("key.pem"),
        pair.signing_key.serialize_pem(),
    )
    .unwrap();
    settings["tls"] = json!({"cert_file":"cert.pem","key_file":"key.pem"});
}
