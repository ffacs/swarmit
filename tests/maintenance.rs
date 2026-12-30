mod common;

use common::*;
use swarmit::{schedule::Status, store::*};

fn review(store: &mut Store) -> MaintenanceJob {
    store.start_maintenance("survey").unwrap().unwrap()
}

fn apply(store: &mut Store, job: &MaintenanceJob, operations: Vec<Operation>) -> MaintenanceResult {
    store
        .finish_maintenance(
            job,
            Some(&MaintenanceProposal {
                operations,
                ..Default::default()
            }),
        )
        .unwrap()
}

fn edge(source: &str, target: &str) -> Operation {
    Operation::AddEdge {
        task_id: target.into(),
        depends_on: source.into(),
    }
}

fn remove(id: &str) -> Operation {
    Operation::RemoveNode { task_id: id.into() }
}

fn new_node(id: &str, deps: &[&str]) -> Operation {
    Operation::AddNode {
        node: ProposedTask {
            id: id.into(),
            name: None,
            task: NewTask {
                payload: b"null".to_vec(),
                depends_on: deps.iter().map(|s| s.to_string()).collect(),
                scope: vec![],
            },
            options: Default::default(),
        },
    }
}

#[test]
fn maintenance_changes_only_the_pending_targets_inputs_and_readiness() {
    let mut s = Clock::default().open(":memory:");
    let d = add(&mut s, "d", b"42", &[]);
    let e = add(&mut s, "e", b"0", &[&d]);
    let c = add(&mut s, "c", b"3", &[]);
    let job = review(&mut s);
    assert!(s.start_maintenance("survey").unwrap().is_none());
    assert!(matches!(
        apply(&mut s, &job, vec![edge(&c, &d)]),
        MaintenanceResult::Applied { .. }
    ));
    let state = s.project_status(admin("state")).unwrap();
    assert_eq!(state.graph_version, 4);
    assert_eq!(
        state
            .tasks
            .iter()
            .map(|t| t.node_version)
            .collect::<Vec<_>>(),
        [2, 1, 1]
    );
    assert_eq!(state.tasks[0].unfinished, [c.as_str()]);
    assert_eq!(state.tasks[1].depends_on, [d.as_str()]);
    let a = claim(&mut s, "one", "c");
    assert_eq!(a.binding.task_id, c);
    success(&mut s, "one", "report", &a, b"9");
    let a = claim(&mut s, "one", "d");
    assert_eq!(a.binding.task_id, d);
    assert_eq!(a.payload, b"42");
    assert_eq!(a.inputs[&c], b"9");
    success(&mut s, "one", "d-report", &a, b"0");
    assert_eq!(claim(&mut s, "one", "e").binding.task_id, e);
}

#[test]
fn late_cycle_rolls_back_all_operations_and_queue_changes() {
    let mut s = Clock::default().open(":memory:");
    let a = add(&mut s, "a", b"1", &[]);
    let b = add(&mut s, "b", b"2", &[&a]);
    let c = add(&mut s, "c", b"3", &[]);
    let before = s.project_status(admin("before")).unwrap();
    let job = review(&mut s);
    let result = apply(
        &mut s,
        &job,
        vec![new_node("local", &[]), edge("local", &c), edge(&b, &a)],
    );
    assert_eq!(result, MaintenanceResult::Discarded(Rejection::Cycle));
    assert_eq!(before, s.project_status(admin("after")).unwrap());
    assert_eq!(claim(&mut s, "first", "a").binding.task_id, a);
    assert_eq!(claim(&mut s, "next", "c").binding.task_id, c);
}

#[test]
fn a_claim_or_a_failed_kept_task_invalidates_the_whole_proposal() {
    let mut s = Clock::default().open(":memory:");
    let a = add(&mut s, "a", b"0", &[]);
    let b = add(&mut s, "b", b"0", &[]);
    let job = review(&mut s);
    let assigned = claim(&mut s, "runner", "req");
    assert_eq!(
        apply(&mut s, &job, vec![new_node("n", &[]), edge(&b, &a)]),
        MaintenanceResult::Discarded(Rejection::StaleNode)
    );
    s.renew_lease(slave("runner", "ok"), &assigned.binding)
        .unwrap();
    let job = review(&mut s);
    s.deliver_task(
        slave("runner", "error"),
        &assigned.binding,
        &Outcome::Failure {
            reason: "question".into(),
            help_request: Some("which one?".into()),
        },
    )
    .unwrap();
    let proposal = MaintenanceProposal {
        operations: vec![remove(&b)],
        relied_on: vec![a.clone()],
        ..Default::default()
    };
    assert_eq!(
        s.finish_maintenance(&job, Some(&proposal)).unwrap(),
        MaintenanceResult::Discarded(Rejection::StaleNode)
    );
    let job = review(&mut s);
    assert_eq!(
        job.input().executions[0].reason.as_deref(),
        Some("question")
    );
    assert!(job.input().executions[0].delivery_id.is_some());
    assert_eq!(
        apply(&mut s, &job, vec![remove(&a)]),
        MaintenanceResult::Discarded(Rejection::NotPending)
    );
    assert_eq!(claim(&mut s, "runner", "keep").binding.task_id, b);
}

#[test]
fn only_global_graph_and_relevant_decision_inputs_must_stay_current() {
    let mut s = Clock::default().open(":memory:");
    let a = add(&mut s, "a", b"1", &[]);
    let job = review(&mut s);
    let b = add(&mut s, "b", b"2", &[]);
    assert_eq!(
        apply(&mut s, &job, vec![remove(&a)]),
        MaintenanceResult::Discarded(Rejection::StaleGraph)
    );
    let job = review(&mut s);
    let active = claim(&mut s, "somebody", "active");
    assert!(matches!(
        apply(&mut s, &job, vec![remove(&b)]),
        MaintenanceResult::Applied { .. }
    ));
    let state = s.project_status(admin("s")).unwrap();
    assert_eq!(state.tasks[0].status, Status::Running);
    assert_eq!(state.tasks[1].status, Status::Deleted);
    s.renew_lease(slave("somebody", "renew"), &active.binding)
        .unwrap();
}

#[test]
fn removing_a_previous_input_does_not_forward_it_on_retry() {
    let mut s = Clock::default().open(":memory:");
    let a = add(&mut s, "a", b"1", &[]);
    let b = add(&mut s, "b", b"2", &[&a]);
    let producer = claim(&mut s, "one", "a");
    success(&mut s, "one", "a-done", &producer, b"true");
    let consumer = claim(&mut s, "one", "b");
    assert_eq!(consumer.inputs[&a], b"true");
    s.deliver_task(
        slave("one", "fail"),
        &consumer.binding,
        &Outcome::Failure {
            reason: "obsolete".into(),
            help_request: None,
        },
    )
    .unwrap();
    let job = review(&mut s);
    assert!(matches!(
        apply(
            &mut s,
            &job,
            vec![Operation::RemoveEdge {
                task_id: b.clone(),
                depends_on: a
            }]
        ),
        MaintenanceResult::Applied { .. }
    ));
    let next = claim(&mut s, "two", "retry");
    assert_eq!(next.binding.task_id, b);
    assert!(next.inputs.is_empty());
    assert!(next.last_failure.is_some());
}

#[test]
fn structural_noop_does_not_increment_versions_and_deletion_checks_live_successors() {
    let mut s = Clock::default().open(":memory:");
    let a = add(&mut s, "a", b"1", &[]);
    let b = add(&mut s, "b", b"2", &[&a]);
    let before = s.project_status(admin("s")).unwrap();
    let job = review(&mut s);
    assert_eq!(
        apply(&mut s, &job, vec![remove(&a)]),
        MaintenanceResult::Discarded(Rejection::HasDependents(vec![b.clone()]))
    );
    let job = review(&mut s);
    let ops = vec![
        Operation::RemoveEdge {
            task_id: b.clone(),
            depends_on: a.clone(),
        },
        edge(&a, &b),
    ];
    assert!(matches!(
        apply(&mut s, &job, ops),
        MaintenanceResult::Applied { .. }
    ));
    assert_eq!(s.project_status(admin("after")).unwrap(), before);
    let job = review(&mut s);
    assert!(matches!(
        apply(&mut s, &job, vec![remove(&b), remove(&a)]),
        MaintenanceResult::Applied { .. }
    ));
    assert_eq!(
        s.claim_task(slave("idle", "done")).unwrap(),
        Claim::Complete
    );
}

#[test]
fn active_review_waits_interrupted_review_is_dropped_and_adoption_replays() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("db");
    let clock = Clock::default();
    let mut s = clock.open(&file);
    let id = add(&mut s, "a", b"1", &[]);
    s.delete_task(admin("remove"), &id, None).unwrap();
    let first = review(&mut s);
    assert!(!s.project_status(admin("state")).unwrap().project_complete);
    assert!(matches!(
        s.claim_task(slave("idle", "waiting")).unwrap(),
        Claim::Wait { .. }
    ));
    drop(s);
    let mut s = clock.open(&file);
    assert_eq!(
        s.claim_task(slave("idle", "done")).unwrap(),
        Claim::Complete
    );
    let second = review(&mut s);
    assert_eq!(
        apply(&mut s, &first, vec![new_node("ghost", &[])]),
        MaintenanceResult::Abandoned
    );
    let applied = apply(
        &mut s,
        &second,
        vec![
            new_node("consumer", &["producer"]),
            new_node("producer", &[]),
        ],
    );
    let MaintenanceResult::Applied { ref mapping } = applied else {
        panic!()
    };
    drop(s);
    let mut s = clock.open(&file);
    assert_eq!(s.finish_maintenance(&second, None).unwrap(), applied);
    let state = s.project_status(admin("status")).unwrap();
    assert_eq!(state.graph_version, 3);
    assert_eq!(state.tasks.len(), 3);
    assert_eq!(
        claim(&mut s, "one", "first").binding.task_id,
        mapping["producer"]
    );
}

#[test]
fn a_failed_adoption_record_cannot_publish_a_queue_or_leave_partial_edges() {
    let file = tempfile::NamedTempFile::new().unwrap();
    let clock = Clock::default();
    let mut s = clock.open(&file);
    let a = add(&mut s, "a", b"1", &[]);
    let b = add(&mut s, "b", b"2", &[]);
    let before = s.project_status(admin("s")).unwrap();
    drop(s);
    rusqlite::Connection::open(&file)
        .unwrap()
        .execute_batch(
            "CREATE TRIGGER fail BEFORE UPDATE OF result ON maintenance_runs
         BEGIN SELECT RAISE(ABORT, 'storage unavailable'); END;",
        )
        .unwrap();
    let mut s = clock.open(&file);
    let job = review(&mut s);
    let proposal = MaintenanceProposal {
        operations: vec![new_node("n", &[]), edge(&b, &a)],
        ..Default::default()
    };
    assert!(matches!(
        s.finish_maintenance(&job, Some(&proposal)),
        Err(Error::Database(_))
    ));
    assert_eq!(s.schedule("survey").unwrap().next_ready(), Some(a.as_str()));
    assert_eq!(s.project_status(admin("s")).unwrap(), before);
    drop(s);
    let mut s = clock.open(&file);
    assert_eq!(s.project_status(admin("s")).unwrap(), before);
    assert_eq!(
        s.finish_maintenance(&job, Some(&proposal)).unwrap(),
        MaintenanceResult::Abandoned
    );
}

#[test]
fn referenced_expiry_is_visible_even_when_no_slave_polls_during_review() {
    let clock = Clock::default();
    let mut s = clock.open(":memory:");
    let first = add(&mut s, "a", b"1", &[]);
    let second = add(&mut s, "b", b"2", &[]);
    claim(&mut s, "runner", "active");
    let job = review(&mut s);
    clock.set(100);
    let proposal = MaintenanceProposal {
        operations: vec![remove(&second)],
        relied_on: vec![first.clone()],
        ..Default::default()
    };
    assert_eq!(
        s.finish_maintenance(&job, Some(&proposal)).unwrap(),
        MaintenanceResult::Discarded(Rejection::StaleNode)
    );
    assert_eq!(claim(&mut s, "one", "again").binding.task_id, first);
    assert_eq!(claim(&mut s, "two", "other").binding.task_id, second);
}

#[test]
fn empty_claim_receipts_do_not_create_a_project_to_review() {
    let file = tempfile::NamedTempFile::new().unwrap();
    let clock = Clock::default();
    let mut s = clock.open(&file);
    assert!(s.start_maintenance("survey").unwrap().is_none());
    assert_eq!(
        s.claim_task(slave("idle", "poll")).unwrap(),
        Claim::Complete
    );
    assert!(s.start_maintenance("survey").unwrap().is_none());
    drop(s);
    let mut s = clock.open(&file);
    assert!(s.start_maintenance("survey").unwrap().is_none());
}

#[test]
fn mixed_local_and_existing_dependencies_unlock_once_in_either_order() {
    for external_first in [false, true] {
        let mut store = Store::open(":memory:").unwrap();
        let id = add(&mut store, "manual", b"0", &[]);
        let external = claim(&mut store, "s1", "external");
        let job = review(&mut store);
        let MaintenanceResult::Applied { mapping } = apply(
            &mut store,
            &job,
            vec![new_node("join", &["local", &id]), new_node("local", &[])],
        ) else {
            panic!()
        };
        let local = claim(&mut store, "s2", "local");
        let join = &mapping["join"];
        assert_eq!(
            store
                .schedule("survey")
                .unwrap()
                .node(join)
                .unwrap()
                .remaining,
            2
        );
        let mut steps = [("s1", external), ("s2", local)];
        if !external_first {
            steps.reverse();
        }
        for (i, (who, assignment)) in steps.into_iter().enumerate() {
            for _ in 0..2 {
                success(&mut store, who, "publish", &assignment, b"null");
                let graph = store.schedule("survey").unwrap();
                assert_eq!(graph.node(join).unwrap().remaining, 1 - i);
                assert_eq!(graph.next_ready(), (i == 1).then_some(join.as_str()));
            }
        }
        assert_eq!(claim(&mut store, "s3", "join").inputs.len(), 2);
        assert_eq!(store.schedule("survey").unwrap().next_ready(), None);
    }
}

#[test]
fn ordered_edits_cannot_create_tombstones_or_edit_as_yet_undeclared_endpoints() {
    let mut s = Clock::default().open(":memory:");
    let a = add(&mut s, "a", b"1", &[]);
    let before = s.project_status(admin("before")).unwrap();
    for (ops, expected) in [
        (
            vec![new_node("x", &[]), remove("x")],
            Rejection::MissingTask,
        ),
        (
            vec![edge(&a, "x"), new_node("x", &[])],
            Rejection::MissingTask,
        ),
        (
            vec![edge("x", &a), new_node("x", &[])],
            Rejection::MissingPrerequisite("x".into()),
        ),
        (vec![remove("missing")], Rejection::MissingTask),
    ] {
        let job = review(&mut s);
        assert_eq!(
            apply(&mut s, &job, ops),
            MaintenanceResult::Discarded(expected)
        );
        assert_eq!(s.project_status(admin("after")).unwrap(), before);
    }
    let job = review(&mut s);
    assert!(matches!(
        apply(&mut s, &job, vec![new_node("x", &[]), edge("x", &a)]),
        MaintenanceResult::Applied { .. }
    ));
}

#[test]
fn reviews_reuse_an_unchanged_snapshot_but_see_claims_expiry_and_graph_edits() {
    let clock = Clock::default();
    let mut s = clock.open(":memory:");
    let task = add(&mut s, "task", b"true", &[]);
    let initial = review(&mut s);
    apply(&mut s, &initial, vec![]);
    let idle = review(&mut s);
    assert!(std::ptr::eq(initial.input(), idle.input()));
    let assignment = claim(&mut s, "one", "take");
    apply(&mut s, &idle, vec![]);
    let running = review(&mut s);
    assert_eq!(running.input().graph.tasks[&task].status, Status::Running);
    assert_eq!(running.input().executions.len(), 1);
    s.renew_lease(slave("one", "renew"), &assignment.binding)
        .unwrap();
    assert!(matches!(
        s.claim_task(slave("waiting", "poll")).unwrap(),
        Claim::Wait { .. }
    ));
    assert_eq!(claim(&mut s, "one", "resume").binding, assignment.binding);
    assert!(s.list_failed_tasks(admin("failures")).unwrap().is_empty());
    apply(&mut s, &running, vec![]);
    let renewed = review(&mut s);
    assert!(std::ptr::eq(running.input(), renewed.input()));
    clock.set(101);
    apply(&mut s, &renewed, vec![]);
    let expired = review(&mut s);
    assert_eq!(
        expired.input().executions[0].outcome.as_deref(),
        Some("EXPIRED")
    );
    assert_eq!(expired.input().graph.tasks[&task].status, Status::Pending);
    apply(&mut s, &expired, vec![new_node("other", &[])]);
    let edited = review(&mut s);
    assert_eq!(edited.input().graph.tasks.len(), 2);
    assert_eq!(edited.input().task_history.len(), 2);
    apply(&mut s, &edited, vec![]);
}

#[test]
fn a_failure_list_that_reclaims_a_lease_invalidates_the_review() {
    let clock = Clock::default();
    let mut s = clock.open(":memory:");
    let id = add(&mut s, "task", b"true", &[]);
    claim(&mut s, "worker", "take");
    let running = review(&mut s);
    apply(&mut s, &running, vec![]);

    clock.set(101);
    assert!(s.list_failed_tasks(admin("list")).unwrap().is_empty());
    let pending = review(&mut s);
    assert_eq!(pending.input().graph.tasks[&id].status, Status::Pending);
    assert_eq!(
        pending.input().executions[0].outcome.as_deref(),
        Some("EXPIRED")
    );
    apply(&mut s, &pending, vec![]);
}

#[test]
fn node_scoped_occ_update_node_and_retry_node_work_across_unrelated_graph_edits() {
    let clock = Clock::default();
    let mut s = clock.open(":memory:");
    let failed_id = add(&mut s, "broken", b"{\"v\":1}", &[]);
    let pending_id = add(&mut s, "downstream", b"{\"v\":1}", &[&failed_id]);

    // Fail `broken` via help_request so it stops auto-retrying.
    let a = claim(&mut s, "worker", "c1");
    s.deliver_task(
        slave("worker", "f1"),
        &a.binding,
        &Outcome::Failure {
            reason: "needs hint".into(),
            help_request: Some("what param?".into()),
        },
    )
    .unwrap();

    // Start a maintenance review snapshot BEFORE an unrelated task is added.
    let job = review(&mut s);
    let _unrelated = add(&mut s, "unrelated-branch", b"true", &[]);

    // Strict (default) proposal is rejected with StaleGraph because graph_version advanced.
    let strict = MaintenanceProposal {
        operations: vec![Operation::RetryNode {
            task_id: failed_id.clone(),
            extra_attempts: Some(2),
            hint: Some("use param X".into()),
        }],
        relied_on: vec![],
        artifacts: vec![],
        node_scoped: false,
    };
    assert_eq!(
        s.finish_maintenance(&job, Some(&strict)).unwrap(),
        MaintenanceResult::Discarded(Rejection::StaleGraph)
    );

    // Start another snapshot, advance graph_version on an unrelated branch, then commit with node_scoped=true.
    let job2 = review(&mut s);
    let _unrelated2 = add(&mut s, "unrelated-branch-2", b"true", &[]);

    let relaxed = MaintenanceProposal {
        operations: vec![
            Operation::RetryNode {
                task_id: failed_id.clone(),
                extra_attempts: Some(2),
                hint: Some("use param X".into()),
            },
            Operation::UpdateNode {
                task_id: pending_id.clone(),
                name: Some("Updated Downstream".into()),
                payload: Some(b"{\"v\":2}".to_vec()),
                scope: None,
                timeout_ms: Some(15_000),
                priority: Some(50),
                tags: Some(vec!["fast".into()]),
            },
        ],
        relied_on: vec![],
        artifacts: vec![],
        node_scoped: true,
    };
    assert!(matches!(
        s.finish_maintenance(&job2, Some(&relaxed)).unwrap(),
        MaintenanceResult::Applied { .. }
    ));

    // Verify `failed_id` is now PENDING and receives the retry_hint on claim.
    let retried = claim(&mut s, "worker", "c2");
    assert_eq!(retried.binding.task_id, failed_id);
    assert_eq!(retried.retry_hint.as_deref(), Some("use param X"));
    assert_eq!(retried.attempt_limit, 2);

    // Verify `pending_id` has updated name, payload, timeout_ms, priority, and tags.
    let details = s.get_task(admin("show-updated"), &pending_id).unwrap();
    assert_eq!(details.name.as_deref(), Some("Updated Downstream"));
    assert_eq!(details.payload, b"{\"v\":2}");
    assert_eq!(details.timeout_ms, Some(15_000));
    assert_eq!(details.priority, 50);
    assert_eq!(details.tags, vec!["fast"]);
}
