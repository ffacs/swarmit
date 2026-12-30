#[path = "common/agent.rs"]
mod agent;
mod common;
#[path = "common/grpc.rs"]
mod grpc;
#[path = "common/prepared.rs"]
mod prepared;
#[path = "common/slave.rs"]
mod slave;
#[path = "common/service.rs"]
mod support;

use prepared::{Assigned, local};
use slave::*;
use std::{fs, path::Path, sync::Arc, time::Duration};
use swarmit::{
    agent::{Agent, AgentError, AgentRequest, AgentResult, AgentRole, WorkerResult},
    schedule::Status,
    slave::{Error, Runner},
    store::{Claim, Outcome},
};
use tokio_util::sync::CancellationToken;

fn reply(bytes: &[u8]) -> AgentResult {
    AgentResult::parse(AgentRole::Worker, bytes).unwrap()
}

fn runner<A: Agent>(f: &Assigned, agent: A) -> Runner<A> {
    Runner::new(f.worker.clone(), agent, &f.scratch, Some(f.shared.clone()))
}

#[tokio::test]
async fn mixed_worker_outputs_are_staged_once_and_published_only_on_send() {
    let f = Assigned::new().await;
    let (agent, mut calls) = agent::agent();
    let run = runner(&f, agent);
    let cancel = CancellationToken::new();
    let (result, ()) = tokio::join!(run.execute(f.task.clone(), &cancel), async {
        let call = calls.next().await;
        assert_eq!(call.request.role, AgentRole::Worker);
        let ctx: serde_json::Value = serde_json::from_str(&call.request.context).unwrap();
        let input = &ctx["input_attachments"][f.task.inputs.keys().next().unwrap()][0];
        assert_eq!(
            fs::read(call.path.join(input["path"].as_str().unwrap())).unwrap(),
            b"chart"
        );
        let target = |id| {
            call.path.join(
                ctx["artifacts"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .find(|p| p["id"] == id)
                    .unwrap()["path"]
                    .as_str()
                    .unwrap(),
            )
        };
        fs::write(target("../counts"), b"18").unwrap();
        fs::write(target("backend").join("api/examples"), b"new").unwrap();
        fs::write(call.path.join("chart.svg"), b"graphic").unwrap();
        call.send(reply(br#"{"outcome":"SUCCESS","outputs":[ 9007199254740993 ],"files":["chart.svg"],"artifacts":["../counts","backend"]}"#));
    });
    let submission = result.unwrap();
    assert_eq!(fs::read_dir(&f.scratch).unwrap().count(), 0);
    assert!(!cancel.is_cancelled());
    let peer = remote(&f.live, "next").await;
    assert!(matches!(
        peer.claim("pending").await.unwrap(),
        Claim::Wait { .. }
    ));
    let receipt = submission.send().await.unwrap();
    assert_eq!(receipt.status, Status::Done);
    assert_eq!(submission.send().await.unwrap(), receipt);
    assert!(calls.none());
    let inspect = take(&peer, "inspect").await.task;
    let id = &f.task.binding.task_id;
    assert_eq!(inspect.inputs[id], b"[ 9007199254740993 ]");
    let (work, request) = peer
        .prepare_inputs(
            Arc::new(inspect),
            &f.scratch,
            Some(f.shared.clone()),
            &cancel,
        )
        .await
        .unwrap();
    let ctx: serde_json::Value = serde_json::from_str(&request.context).unwrap();
    assert_eq!(fs::read(local(&work, &ctx, "../counts")).unwrap(), b"18");
    assert_eq!(
        fs::read(local(&work, &ctx, "backend").join("api/examples")).unwrap(),
        b"new"
    );
    let graphic = &ctx["input_attachments"][id][0];
    assert_eq!(graphic["name"], "chart.svg");
    assert_eq!(
        fs::read(work.path().join(graphic["path"].as_str().unwrap())).unwrap(),
        b"graphic"
    );
    work.close().await.unwrap();
    f.close().await;
}

#[tokio::test]
async fn failed_invocations_do_not_deliver_a_result_or_consume_the_lease() {
    let f = Assigned::new().await;
    let (agent, mut calls) = agent::agent();
    let run = runner(&f, agent);
    let cancel = CancellationToken::new();
    for trial in 0..4 {
        let (result, ()) = tokio::join!(run.execute(f.task.clone(), &cancel), async {
            let call = calls.next().await;
            match trial {
                0 => call.fail(),
                1 => call.send(
                    AgentResult::parse(AgentRole::Maintainer, br#"{"operations":[]}"#).unwrap(),
                ),
                2 => call.send(AgentResult::Worker(WorkerResult {
                    outcome: Outcome::Failure {
                        reason: "error".into(),
                        help_request: None,
                    },
                    files: vec!["not-a-success".into()],
                    artifacts: vec![],
                    diagnostics: None,
                })),
                _ => call.send(reply(
                    br#"{"outcome":"SUCCESS","outputs":null,"files":["../escape"]}"#,
                )),
            }
        });
        match trial {
            0 => assert!(matches!(result, Err(Error::Agent(_)))),
            1 | 2 => assert!(matches!(result, Err(Error::InvalidDelivery(_)))),
            _ => assert!(matches!(result, Err(Error::InvalidOutput))),
        }
        assert_eq!(fs::read_dir(&f.scratch).unwrap().count(), 0);
        assert_eq!(take(&f.worker, "claim").await.task, *f.task);
    }
    f.close().await;
}

struct SlowExit {
    ready: CancellationToken,
    stopping: CancellationToken,
    finish: CancellationToken,
}
impl Agent for SlowExit {
    async fn invoke(
        &self,
        _: AgentRequest,
        workspace: &Path,
        cancel: &CancellationToken,
    ) -> Result<AgentResult, AgentError> {
        self.ready.cancel();
        cancel.cancelled().await;
        self.stopping.cancel();
        self.finish.cancelled().await;
        assert!(workspace.is_dir());
        Ok(reply(br#"{"outcome":"SUCCESS","outputs":true}"#))
    }
}

#[tokio::test]
async fn a_dropped_or_cancelled_attempt_waits_for_the_worker_to_stop_before_cleanup() {
    let f = Assigned::new().await;
    for abort in [false, true] {
        let ready = CancellationToken::new();
        let stopping = CancellationToken::new();
        let finish = CancellationToken::new();
        let run = runner(
            &f,
            SlowExit {
                ready: ready.clone(),
                stopping: stopping.clone(),
                finish: finish.clone(),
            },
        );
        let task = f.task.clone();
        let cancel = CancellationToken::new();
        let signal = cancel.clone();
        tokio::time::timeout(Duration::from_secs(8), async {
            let handle = tokio::spawn(async move { run.execute(task, &signal).await });
            ready.cancelled().await;
            if abort {
                handle.abort();
            } else {
                cancel.cancel();
            }
            stopping.cancelled().await;
            assert_eq!(fs::read_dir(&f.scratch).unwrap().count(), 1);
            if !abort {
                assert!(!handle.is_finished());
            }
            finish.cancel();
            let result = handle.await;
            if abort {
                assert!(matches!(result,Err(e) if e.is_cancelled()));
                while fs::read_dir(&f.scratch).unwrap().count() > 0 {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            } else {
                assert!(matches!(result, Ok(Err(Error::Cancelled))));
                assert_eq!(fs::read_dir(&f.scratch).unwrap().count(), 0);
            }
            assert_eq!(take(&f.worker, "claim").await.task, *f.task);
        })
        .await
        .unwrap();
    }
    f.close().await;
}

struct Panicking;

impl Agent for Panicking {
    async fn invoke(
        &self,
        _: AgentRequest,
        _: &Path,
        _: &CancellationToken,
    ) -> Result<AgentResult, AgentError> {
        panic!("simulated Worker panic")
    }
}

#[tokio::test]
async fn a_panicking_agent_stops_and_cleans_up_before_returning() {
    let f = Assigned::new().await;
    let result = runner(&f, Panicking)
        .execute(f.task.clone(), &CancellationToken::new())
        .await;
    assert!(matches!(result, Err(Error::Stopped)));
    assert_eq!(fs::read_dir(&f.scratch).unwrap().count(), 0);
    assert_eq!(take(&f.worker, "claim").await.task, *f.task);
    f.close().await;
}

#[cfg(unix)]
fn script(text: &str) -> swarmit::process::Process {
    swarmit::process::Process {
        program: "/bin/sh".into(),
        args: vec!["-c".into(), text.into(), "worker".into()],
        env: vec![],
        env_prefixes: vec![],
        inherit_common_env: false,
        timeout_ms: Some(6000),
        max_output_bytes: 1024 * 1024,
    }
}

#[cfg(unix)]
#[tokio::test]
async fn fresh_processes_can_split_then_request_help_for_a_child() {
    let f = Assigned::new().await;
    let worker = script(
        r#"cat > input
        grep -q '"role":"worker"' input || exit 2
        test ! -e private || exit 3
        touch private
        printf '%s' '{"outcome":"SPLIT","tasks":[{"id":"quote","depends_on":[],"payload":"find quotes"}]}'"#,
    );
    let cancel = CancellationToken::new();
    let split = runner(&f, worker)
        .execute(f.task.clone(), &cancel)
        .await
        .unwrap()
        .send()
        .await
        .unwrap();
    assert_eq!(split.status, Status::Replaced);
    let child = take(&f.worker, "after").await.task;
    assert_eq!(child.binding.task_id, split.replacements["quote"]);
    assert_eq!(child.inputs, f.task.inputs);
    let help = script(
        r#"cat >/dev/null
        test ! -e private || exit 4
        printf '%s' '{"outcome":"FAILURE","reason":"missing permission","help_request":"Which quotes are cleared?"}'"#,
    );
    let failed = runner(&f, help)
        .execute(Arc::new(child), &cancel)
        .await
        .unwrap()
        .send()
        .await
        .unwrap();
    assert_eq!(failed.status, Status::Failed);
    let response = f
        .live
        .client
        .clone()
        .list_failed_tasks(support::request(
            "owner",
            swarmit::rpc::ListFailedTasksRequest {
                project_id: "survey".into(),
                request_id: "review".into(),
            },
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        response.tasks[0]
            .failure
            .as_ref()
            .unwrap()
            .help_request
            .as_deref(),
        Some("Which quotes are cleared?")
    );
    f.close().await;
}
