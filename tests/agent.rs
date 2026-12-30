mod common;

use common::*;
use serde_json::Value;
use swarmit::{
    agent::{AgentError, AgentRequest, AgentResult, AgentRole, LocalInputs},
    store::*,
};

const BIG: &str = r#"{ "n":123456789012345678901234567890, "f":1.00e+999, "x":"\u0030" }"#;

#[test]
fn json_values_survive_delivery_maintenance_and_direct_inputs() {
    let mut store = Clock::default().open(":memory:");
    let source = add(&mut store, "initial", BIG.as_bytes(), &[]);
    let root = claim(&mut store, "slave", "c1");
    success(&mut store, "slave", "d1", &root, b"null");
    let job = store.start_maintenance("survey").unwrap().unwrap();
    let request = AgentRequest::maintainer(job.input()).unwrap();
    assert!(request.context.as_str().contains(BIG));
    assert!(request.context.as_str().contains(r#""outputs":null"#));
    let reply = format!(
        r#"{{"operations":[{{"op":"ADD_NODE","node":{{"id":"copy","depends_on":["{source}"],"payload":{BIG}}}}}]}}"#
    );
    let AgentResult::Maintainer(changes) =
        AgentResult::parse(request.role, reply.as_bytes()).unwrap()
    else {
        panic!()
    };
    assert!(matches!(
        store.finish_maintenance(&job, Some(&changes)).unwrap(),
        MaintenanceResult::Applied { .. }
    ));
    let assigned = claim(&mut store, "slave", "c2");
    assert_eq!(assigned.payload, BIG.as_bytes());
    let worker = AgentRequest::worker("survey", &assigned, &LocalInputs::default()).unwrap();
    assert!(worker.context.as_str().contains(BIG));
    assert!(
        worker
            .context
            .as_str()
            .contains(&format!(r#""inputs":{{"{source}":null}}"#))
    );
    let response = format!(r#"{{"outputs":{BIG},"outcome":"SUCCESS"}}"#);
    let AgentResult::Worker(result) = AgentResult::parse(worker.role, response.as_bytes()).unwrap()
    else {
        panic!()
    };
    store
        .deliver_task(slave("slave", "d2"), &assigned.binding, &result.outcome)
        .unwrap();
    let review = store.start_maintenance("survey").unwrap().unwrap();
    let request = AgentRequest::maintainer(review.input()).unwrap();
    assert_eq!(request.context.as_str().matches(BIG).count(), 3);
    let agent_response = format!(
        r#"{{"operations":[{{"op":"ADD_NODE","node":{{"id":"verify","payload":null,"depends_on":["{}"]}}}}]}}"#,
        assigned.binding.task_id
    );
    let AgentResult::Maintainer(proposal) =
        AgentResult::parse(request.role, agent_response.as_bytes()).unwrap()
    else {
        panic!()
    };
    assert!(matches!(
        store.finish_maintenance(&review, Some(&proposal)).unwrap(),
        MaintenanceResult::Applied { .. }
    ));
    let next = claim(&mut store, "slave", "c3");
    assert_eq!(next.payload, b"null");
    assert_eq!(next.inputs[&assigned.binding.task_id], BIG.as_bytes());
    assert!(
        AgentRequest::worker("survey", &next, &LocalInputs::default())
            .unwrap()
            .context
            .as_str()
            .contains(BIG)
    );
}

#[test]
fn workers_see_named_local_copies_and_retry_context_without_transport_secrets() {
    let mut store = Clock::default().open(":memory:");
    add(&mut store, "a", br#""summarize""#, &[]);
    let mut task = claim(&mut store, "slave", "claim");
    task.artifacts.push(PinnedArtifact {
        id: "repo".into(),
        kind: ArtifactKind::Git,
        base_revision: Some("C1".into()),
        uri: Some("private-uri".into()),
    });
    task.scope.push(Grant {
        id: "repo".into(),
        access: Access::Read,
        paths: vec!["docs".into()],
    });
    task.last_failure = Some(Failure {
        reason: "gap".into(),
        help_request: Some("which export?".into()),
    });
    let mut local = LocalInputs::default();
    for i in 0..2 {
        task.input_attachments.insert(
            format!("p{i}"),
            vec![Attachment {
                attachment_id: format!("f{i}"),
                name: "same.csv".into(),
                size_bytes: 0,
                sha256: "hash".into(),
            }],
        );
        local
            .attachments
            .insert(format!("f{i}"), format!("inputs/{i}/same.csv"));
    }
    assert!(matches!(
        AgentRequest::worker("survey", &task, &local),
        Err(AgentError::MissingInput)
    ));
    local.artifacts.insert("repo".into(), "artifacts/0".into());
    let request = AgentRequest::worker("survey", &task, &local).unwrap();
    let json = String::from_utf8(request.encode().unwrap()).unwrap();
    for secret in [
        "private-uri",
        &task.binding.lease_id,
        &task.snapshot_id,
        "expires_at",
    ] {
        assert!(!json.contains(secret));
    }
    let parsed: Value = serde_json::from_str(&json).unwrap();
    assert_eq!(parsed["role"], "worker");
    let context = &parsed["context"];
    assert_eq!(context["attempt_no"], 1);
    assert_eq!(context["attempt_limit"], 3);
    assert_eq!(context["last_failure"]["help_request"], "which export?");
    assert!(context.get("guidance").is_none());
    assert_eq!(
        context["input_attachments"]["p0"][0]["path"],
        "inputs/0/same.csv"
    );
    assert_eq!(context["input_attachments"]["p1"][0]["name"], "same.csv");
    assert_eq!(context["artifacts"][0]["path"], "artifacts/0");
    assert_eq!(context["artifacts"][0]["base_revision"], "C1");
    assert_eq!(context["scope"][0]["paths"][0], "docs");
}

#[test]
fn role_envelopes_reject_missing_values_foreign_fields_and_invalid_authority() {
    for bad in [
        r#"{"outcome":"SUCCESS"}"#,
        r#"{"outcome":"SUCCESS","outputs":null,"help_request":null}"#,
        r#"{"outcome":"SPLIT","tasks":[],"files":[]}"#,
        r#"{"outcome":"SPLIT","tasks":[{"id":"bad","depends_on":[]}]}"#,
        r#"{"outcome":"FAILURE","reason":"x","outputs":null}"#,
        r#"{"outcome":"FAILURE","reason":"x","help_request":"  "}"#,
        r#"{"outcome":"FAILURE","reason":"x","help_request":null}"#,
        r#"{"outcome":"FAILURE","reason":"x","artifacts":[]}"#,
        r#"{"outcome":"SUCCESS","outputs":0,"outputs":1}"#,
        r#"{"outcome":"SUCCESS","outputs":0} {}"#,
        r#"{"outcome":"SUCCESS","outputs":0,"outcome":"SPLIT"}"#,
        r#"{"outcome":{"SUCCESS":null},"outputs":null}"#,
        r#"["SUCCESS",42,[],[]]"#,
        r#"{}"#,
        r#"{"outcome":"SPLIT","tasks":[["id",[],5,[]]]}"#,
        r#"{"outcome":"SPLIT","tasks":[{"id":"x","depends_on":[],"payload":null,"status":"DONE"}]}"#,
        r#"{"outcome":"SPLIT","tasks":[{"id":"x","depends_on":[],"payload":null,"scope":[{"id":"repo","access":"write","path":["a"]}]}]}"#,
        r#"{"outcome":"SPLIT","tasks":[],"operations":[]}"#,
        r#"{"outcome":"SPLIT","tasks":[{"id":"x","depends_on":[],"payload":null,"scope":[{"id":"repo","access":{"write":null}}]}]}"#,
    ] {
        assert!(
            AgentResult::parse(AgentRole::Worker, bad.as_bytes()).is_err(),
            "{bad}"
        );
    }
    assert!(
        AgentResult::parse(
            AgentRole::Maintainer,
            br#"{"operations":[{"op":"ADD_NODE","node":{"id":"x","depends_on":[]}}]}"#
        )
        .is_err()
    );
}

#[test]
fn splits_help_requests_and_maintenance_references_decode_independently() {
    let split=br#"{"outcome":"SPLIT","tasks":[{"id":"a","payload":[1,false],"depends_on":[]},{"id":"b","depends_on":["a"],"payload":null}]}"#;
    let AgentResult::Worker(result) = AgentResult::parse(AgentRole::Worker, split).unwrap() else {
        panic!()
    };
    let Outcome::Split { tasks } = result.outcome else {
        panic!()
    };
    assert_eq!(tasks[0].task.payload, b"[1,false]");
    assert_eq!(tasks[1].task.payload, b"null");
    assert_eq!(tasks[1].task.depends_on, ["a"]);
    let help = br#"{"outcome":"FAILURE","reason":"missing","help_request":"which?"}"#;
    let AgentResult::Worker(result) = AgentResult::parse(AgentRole::Worker, help).unwrap() else {
        panic!()
    };
    assert!(matches!(result.outcome,Outcome::Failure{help_request:Some(s),..} if s=="which?"));
    let review=br#"{"operations":[{"op":"REMOVE_EDGE","task_id":"X","depends_on":"Y"},{"op":"REMOVE_NODE","task_id":"Y"}],"relied_on":["Z"],"artifacts":["A"]}"#;
    let AgentResult::Maintainer(review) =
        AgentResult::parse(AgentRole::Maintainer, review).unwrap()
    else {
        panic!()
    };
    assert_eq!(review.operations.len(), 2);
    assert_eq!(review.relied_on, ["Z"]);
    assert_eq!(review.artifacts, ["A"]);
}

#[cfg(unix)]
#[tokio::test]
async fn process_implements_the_same_typed_protocol() {
    use swarmit::{agent::Agent, process::Process};
    use tokio_util::sync::CancellationToken;
    let mut store = Clock::default().open(":memory:");
    add(&mut store, "a", b"true", &[]);
    let task = claim(&mut store, "worker", "claim");
    let request = AgentRequest::worker("survey", &task, &LocalInputs::default()).unwrap();
    let dir = tempfile::tempdir().unwrap();
    let agent = Process {
        program: "/bin/sh".into(),
        args: vec!["-c".into(), r#"cat >request.json; printf '%s' '{"outcome":"SUCCESS","outputs":null,"files":["a.txt"],"artifacts":["report"]}'"#.into()],
        env: vec![],
        env_prefixes: vec![],
        inherit_common_env: false,
        timeout_ms: Some(5000),
        max_output_bytes: 2048,
    };
    let AgentResult::Worker(result) = agent
        .invoke(request, dir.path(), &CancellationToken::new())
        .await
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(result.files, ["a.txt"]);
    assert_eq!(result.artifacts, ["report"]);
    assert!(matches!(result.outcome, Outcome::Success {outputs} if outputs==b"null"));
    let json: Value =
        serde_json::from_reader(std::fs::File::open(dir.path().join("request.json")).unwrap())
            .unwrap();
    assert_eq!(json["context"]["payload"], true);
    assert!(json["system_prompt"].as_str().unwrap().contains("SUCCESS"));
    assert!(json["tools"].as_array().unwrap().is_empty());
}

#[test]
fn encoding_waits_only_until_cancellation_or_the_invocation_deadline() {
    use swarmit::{
        agent::Agent,
        process::{Process, ProcessError},
    };
    use tokio_util::sync::CancellationToken;
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(1)
        .build()
        .unwrap();
    runtime.block_on(async {
        let (release, blocked) = std::sync::mpsc::channel::<()>();
        let hold = tokio::task::spawn_blocking(move || {
            let _ = blocked.recv();
        });
        let process = Process {
            program: "never-start".into(),
            args: vec![],
            env: vec![],
            env_prefixes: vec![],
            inherit_common_env: false,
            timeout_ms: Some(20),
            max_output_bytes: 1024,
        };
        let mut store = Clock::default().open(":memory:");
        add(&mut store, "a", b"null", &[]);
        let task = claim(&mut store, "worker", "claim");
        for cancel in [true, false] {
            let token = CancellationToken::new();
            if cancel {
                token.cancel();
            }
            let request = AgentRequest::worker("survey", &task, &LocalInputs::default()).unwrap();
            let result = tokio::time::timeout(
                std::time::Duration::from_secs(1),
                process.invoke(request, std::path::Path::new("."), &token),
            )
            .await
            .expect("queued codec can be cancelled");
            if cancel {
                assert!(matches!(
                    result,
                    Err(AgentError::Process(ProcessError::Cancelled))
                ));
            } else {
                assert!(matches!(
                    result,
                    Err(AgentError::Process(ProcessError::Timeout))
                ));
            }
        }
        release.send(()).unwrap();
        hold.await.unwrap();
    });
}

#[test]
fn only_maintainers_have_a_default_invocation_timeout() {
    use futures_util::FutureExt;
    use std::{path::Path, time::Duration};
    use swarmit::{
        agent::Agent,
        process::{Process, ProcessError},
    };
    use tokio::time;
    use tokio_util::sync::CancellationToken;

    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .start_paused(true)
        .max_blocking_threads(1)
        .build()
        .unwrap();
    runtime.block_on(async {
        // Keep both encoders queued so no child process or real sleep is needed.
        let (release, blocked) = std::sync::mpsc::channel::<()>();
        let hold = tokio::task::spawn_blocking(move || blocked.recv());
        let process: Process = serde_json::from_str(r#"{"program":"never-start"}"#).unwrap();
        let cancel = CancellationToken::new();
        let invoke = |role| {
            let request = AgentRequest {
                role,
                system_prompt: String::new(),
                context: "{}".into(),
                tools: vec![],
                timeout_ms: None,
                progress_file: None,
                extra_env: Default::default(),
            };
            process.invoke(request, Path::new("."), &cancel)
        };
        let limit = Duration::from_secs(30 * 60);
        let tick = Duration::from_millis(1);
        let worker = invoke(AgentRole::Worker);
        let maintainer = time::timeout(limit + tick, invoke(AgentRole::Maintainer));
        tokio::pin!(worker, maintainer);
        assert!(worker.as_mut().now_or_never().is_none());
        assert!(maintainer.as_mut().now_or_never().is_none());
        time::advance(limit - tick).await;
        assert!(maintainer.as_mut().now_or_never().is_none());
        time::advance(3 * tick).await;
        assert!(matches!(
            maintainer.await,
            Ok(Err(AgentError::Process(ProcessError::Timeout)))
        ));
        assert!(worker.as_mut().now_or_never().is_none());
        cancel.cancel();
        assert!(matches!(
            worker.now_or_never(),
            Some(Err(AgentError::Process(ProcessError::Cancelled)))
        ));
        release.send(()).unwrap();
        hold.await.unwrap().unwrap();
    });
}

#[test]
fn serializer_keys_are_ordinary_data_and_envelope_keys_remain_unique() {
    let raw =
        br#"{"$serde_json::private::RawValue":"uninterpreted","outcome":"FAILURE","scope":["x"]}"#;
    let mut store = Clock::default().open(":memory:");
    add(&mut store, "raw", raw, &[]);
    let task = claim(&mut store, "s", "claim");
    let request = AgentRequest::worker("survey", &task, &LocalInputs::default()).unwrap();
    assert!(
        request
            .encode()
            .unwrap()
            .windows(raw.len())
            .any(|s| s == raw)
    );
    let response = format!(
        r#"{{"outcome":"SUCCESS","outputs":{}}}"#,
        std::str::from_utf8(raw).unwrap()
    );
    let AgentResult::Worker(result) =
        AgentResult::parse(AgentRole::Worker, response.as_bytes()).unwrap()
    else {
        panic!()
    };
    store
        .deliver_task(slave("s", "done"), &task.binding, &result.outcome)
        .unwrap();
    let job = store.start_maintenance("survey").unwrap().unwrap();
    let review = AgentRequest::maintainer(job.input()).unwrap();
    assert_eq!(
        review
            .context
            .matches(std::str::from_utf8(raw).unwrap())
            .count(),
        2
    );
    for invalid in [
        br#"{"outcome":"SUCCESS","outputs":null,"\u006futputs":1}"#.as_slice(),
        br#"{"outcome":"SUCCESS","outputs":[0,]}"#,
        br#"{"outcome":"SUCCESS","outputs":01}"#,
        br#"{"outcome":"SUCCESS","outputs":{} false}"#,
        b"{\"outcome\":\"SUCCESS\",\"outputs\":\"\xff\"}",
    ] {
        assert!(AgentResult::parse(AgentRole::Worker, invalid).is_err());
    }
}

#[test]
fn nested_errors_do_not_echo_data_or_accept_unknown_operation_fields() {
    let raw =
        br#"{"operations":[{"op":"REMOVE_NODE","task_id":"private contents","unexpected":true}]}"#;
    let error = AgentResult::parse(AgentRole::Maintainer, raw).unwrap_err();
    assert!(!error.to_string().contains("private contents"));
    assert!(error.to_string().contains("operation"));
}

#[test]
fn agent_envelopes_do_not_reduce_the_supported_json_nesting_depth() {
    for depth in [125, 126, 127, 128, 129, 130, 2048, 32768] {
        let mut store = Clock::default().open(":memory:");
        let nested = format!("{}false{}", "[".repeat(depth), "]".repeat(depth));
        let root = add(&mut store, "root", nested.as_bytes(), &[]);
        let task = claim(&mut store, "s", "claim");
        success(&mut store, "s", "done", &task, nested.as_bytes());
        add(&mut store, "next", nested.as_bytes(), &[&root]);
        let next = claim(&mut store, "s", "claim2");
        let review = store.start_maintenance("survey").unwrap().unwrap();
        for request in [
            AgentRequest::worker("survey", &next, &LocalInputs::default()),
            AgentRequest::maintainer(review.input()),
        ] {
            let bytes = request.unwrap().encode().unwrap();
            serde_json::from_slice::<serde::de::IgnoredAny>(&bytes).unwrap();
            let body = std::str::from_utf8(&bytes).unwrap();
            assert!(body.matches(&nested).count() >= 2);
        }
    }
}

#[test]
fn split_and_maintenance_preserve_proposed_task_names_and_worker_attempt_metadata() {
    let mut store = Clock::default().open(":memory:");
    let root = store
        .add_named_task(
            admin("root"),
            &NewTask {
                payload: b"{\"go\":true}".to_vec(),
                depends_on: vec![],
                scope: vec![],
            },
            Some("Root task"),
        )
        .unwrap()
        .task_id;
    let first = claim(&mut store, "slave", "c1");
    assert_eq!(first.binding.task_id, root);
    assert_eq!(first.name.as_deref(), Some("Root task"));
    assert_eq!(first.attempt_no, 1);
    assert_eq!(first.attempt_limit, 3);

    // Split with named subtasks
    let split_json = br#"{"outcome":"SPLIT","tasks":[{"id":"part-a","name":"Analyze step A","depends_on":[],"payload":{"part":"a"}}]}"#;
    let AgentResult::Worker(res) = AgentResult::parse(AgentRole::Worker, split_json).unwrap()
    else {
        panic!()
    };
    let delivered = store
        .deliver_task(slave("slave", "d1"), &first.binding, &res.outcome)
        .unwrap();
    let child_id = delivered.replacements["part-a"].clone();
    assert_eq!(
        store
            .get_task(admin("show"), &child_id)
            .unwrap()
            .name
            .as_deref(),
        Some("Analyze step A")
    );

    // First attempt of child fails -> second attempt sees attempt_no == 2 and name
    let child_a1 = claim(&mut store, "slave", "c2");
    assert_eq!(child_a1.binding.task_id, child_id);
    store
        .deliver_task(
            slave("slave", "d2"),
            &child_a1.binding,
            &Outcome::Failure {
                reason: "retryable".into(),
                help_request: None,
            },
        )
        .unwrap();
    let child_a2 = claim(&mut store, "slave", "c3");
    assert_eq!(child_a2.attempt_no, 2);
    assert_eq!(child_a2.attempt_limit, 3);
    assert_eq!(child_a2.name.as_deref(), Some("Analyze step A"));
    let req = AgentRequest::worker("survey", &child_a2, &LocalInputs::default()).unwrap();
    let ctx: Value = serde_json::from_str(&req.context).unwrap();
    assert_eq!(ctx["name"], "Analyze step A");
    assert_eq!(ctx["attempt_no"], 2);
    assert_eq!(ctx["attempt_limit"], 3);

    // Maintainer ADD_NODE with name
    let job = store.start_maintenance("survey").unwrap().unwrap();
    let maint_json = br#"{"operations":[{"op":"ADD_NODE","node":{"id":"followup","name":"Verify output","depends_on":[],"payload":null}}]}"#;
    let AgentResult::Maintainer(prop) =
        AgentResult::parse(AgentRole::Maintainer, maint_json).unwrap()
    else {
        panic!()
    };
    let MaintenanceResult::Applied { mapping } =
        store.finish_maintenance(&job, Some(&prop)).unwrap()
    else {
        panic!()
    };
    assert_eq!(
        store
            .get_task(admin("show2"), &mapping["followup"])
            .unwrap()
            .name
            .as_deref(),
        Some("Verify output")
    );
}
