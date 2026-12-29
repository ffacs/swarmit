//! Real child processes. Each launch reserves a fresh loopback port and
//! reports it only after storage recovery. Drain logs while tests run.
#![allow(dead_code)]

use super::{cli, master::Home, support};
use serde_json::{Value, json};
use std::{process::Stdio, time::Duration};
use swarmit::{
    rpc::{GetProjectStatusRequest, GetProjectStatusResponse},
    service::{GrpcClient, grpc_client},
};
use tokio::{
    io::{AsyncBufReadExt, BufReader},
    process::{Child, Command},
    sync::mpsc,
    time::{sleep, timeout},
};
use tonic::transport::{Certificate, Channel, ClientTlsConfig};

pub fn process(source: &str) -> Value {
    json!({"program":"sh","args":["-c",source,"agent"]})
}

pub fn config(home: &Home) -> Value {
    let mut cfg = home.settings();
    cfg["grpc"] = json!("127.0.0.1:0");
    cfg["web"] = json!("127.0.0.1:0");
    cfg["projects"][0]["planner"] = process(r#"cat >/dev/null; echo '{"tasks":[]}'"#);
    cfg["projects"][0]["maintainer"] = process(r#"cat >/dev/null; echo '{"operations":[]}'"#);
    cfg
}

pub struct Running {
    pub ready: Value,
    pub endpoint: String,
    test_ca: Option<Certificate>,
    child: Child,
    logs: mpsc::UnboundedReceiver<Value>,
}

impl Running {
    pub async fn start(home: &Home, cfg: &Value) -> Self {
        let mut child = home
            .command("master", cfg)
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let mut lines = BufReader::new(child.stderr.take().unwrap()).lines();
        let (tx, mut logs) = mpsc::unbounded_channel();
        tokio::spawn(async move {
            while let Some(line) = lines.next_line().await.unwrap() {
                let event: Value = serde_json::from_str(&line).unwrap_or_else(|_| panic!("{line}"));
                if tx.send(event["fields"].clone()).is_err() {
                    return;
                }
            }
        });
        let mut startup = vec![];
        let ready = timeout(Duration::from_secs(15), async {
            while let Some(event) = logs.recv().await {
                if event["message"] == "Master ready" {
                    return event;
                }
                startup.push(event);
            }
            panic!("startup failed {startup:?}");
        })
        .await
        .expect("Master readiness");
        let scheme = if ready["tls"] == true {
            "https"
        } else {
            "http"
        };
        let endpoint = format!("{scheme}://{}", ready["grpc"].as_str().unwrap());
        // The local TLS fixture uses a self-signed server certificate.
        let test_ca = cfg["tls"]["cert_file"]
            .as_str()
            .map(|path| Certificate::from_pem(std::fs::read(home.config().join(path)).unwrap()));
        Self {
            ready,
            endpoint,
            test_ca,
            child,
            logs,
        }
    }

    pub fn cli(&self, home: &Home, who: &str) -> Command {
        cli::client(home.root(), &self.endpoint, who)
    }

    pub async fn rpc(&self) -> GrpcClient {
        let mut endpoint = Channel::from_shared(self.endpoint.clone()).unwrap();
        if let Some(ca) = &self.test_ca {
            endpoint = endpoint
                .tls_config(ClientTlsConfig::new().ca_certificate(ca.clone()))
                .unwrap();
        }
        grpc_client(endpoint.connect().await.unwrap())
    }

    pub async fn status(&self) -> GetProjectStatusResponse {
        self.status_in("survey").await
    }

    pub async fn status_in(&self, project: &str) -> GetProjectStatusResponse {
        self.rpc()
            .await
            .get_project_status(support::request(
                "owner",
                GetProjectStatusRequest {
                    project_id: project.into(),
                    request_id: uuid::Uuid::new_v4().to_string(),
                    requirement_id: None,
                },
            ))
            .await
            .unwrap()
            .into_inner()
    }

    pub async fn until(
        &self,
        condition: impl Fn(&GetProjectStatusResponse) -> bool,
    ) -> GetProjectStatusResponse {
        self.until_in("survey", condition).await
    }

    pub async fn until_in(
        &self,
        project: &str,
        condition: impl Fn(&GetProjectStatusResponse) -> bool,
    ) -> GetProjectStatusResponse {
        timeout(Duration::from_secs(15), async {
            loop {
                let current = self.status_in(project).await;
                if condition(&current) {
                    return current;
                }
                sleep(Duration::from_millis(25)).await;
            }
        })
        .await
        .expect("expected project state")
    }

    pub fn signal(&self, signal: i32) {
        let pid = self.child.id().unwrap() as i32;
        assert!(pid > 0);
        // SAFETY: only the Master process started by this test is signalled.
        assert_eq!(unsafe { libc::kill(pid, signal) }, 0);
    }

    pub async fn event(&mut self, message: &str) -> Value {
        timeout(Duration::from_secs(10), async {
            while let Some(event) = self.logs.recv().await {
                if event["message"] == message {
                    return event;
                }
            }
            panic!("missing {message}");
        })
        .await
        .unwrap()
    }

    pub async fn shutdown(self) {
        self.shutdown_events().await;
    }

    pub async fn shutdown_events(mut self) -> Vec<Value> {
        self.signal(libc::SIGTERM);
        let status = timeout(Duration::from_secs(10), self.child.wait())
            .await
            .expect("Master shutdown")
            .unwrap();
        assert!(status.success(), "{status}");
        timeout(Duration::from_secs(10), async {
            let mut events = vec![];
            while let Some(event) = self.logs.recv().await {
                if event["message"] == "Master stopped" {
                    return events;
                }
                events.push(event);
            }
            panic!("missing Master stopped: {events:?}");
        })
        .await
        .unwrap()
    }

    pub async fn crash(mut self) {
        self.child.kill().await.unwrap();
    }
}
