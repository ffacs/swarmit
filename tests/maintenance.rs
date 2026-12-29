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
            task: NewTask {
                payload: b"null".to_vec(),
                depends_on: deps.iter().map(|s| s.to_string()).collect(),
                scope: vec![],
            },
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
    let state = s.project_status(admin("state"), None).unwrap();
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
    let before = s.project_status(admin("before"), None).unwrap();
    let job = review(&mut s);
    let result = apply(
        &mut s,
        &job,
        vec![new_node("local", &[]), edge("local", &c), edge(&b, &a)],
    );
    assert_eq!(result, MaintenanceResult::Discarded(Rejection::Cycle));
    assert_eq!(before, s.project_status(admin("after"), None).unwrap());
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
    let r = s
        .submit_requirement(admin("new"), "v1")
        .unwrap()
        .requirement_id;
    let a = add(&mut s, "a", b"1", &[]);
    let job = review(&mut s);
    let b = add(&mut s, "b", b"2", &[]);
    assert_eq!(
        apply(&mut s, &job, vec![remove(&a)]),
        MaintenanceResult::Discarded(Rejection::StaleGraph)
    );
    let job = review(&mut s);
    s.revise_requirement(admin("edit"), &r, 1, "v2").unwrap();
    let proposal = MaintenanceProposal {
        operations: vec![remove(&b)],
        requirements: vec![r],
        ..Default::default()
    };
    assert_eq!(
        s.finish_maintenance(&job, Some(&proposal)).unwrap(),
        MaintenanceResult::Discarded(Rejection::StaleRequirement)
    );
    let job = review(&mut s);
    assert_eq!(job.input().requirements[0].history.len(), 2);
    let active = claim(&mut s, "somebody", "active");
    assert!(matches!(
        apply(&mut s, &job, vec![remove(&b)]),
        MaintenanceResult::Applied { .. }
    ));
    let state = s.project_status(admin("s"), None).unwrap();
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
    let before = s.project_status(admin("s"), None).unwrap();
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
    assert_eq!(s.project_status(admin("after"), None).unwrap(), before);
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
    assert!(
        !s.project_status(admin("state"), None)
            .unwrap()
            .project_complete
    );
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
    let state = s.project_status(admin("status"), None).unwrap();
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
    let before = s.project_status(admin("s"), None).unwrap();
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
    assert_eq!(s.project_status(admin("s"), None).unwrap(), before);
    drop(s);
    let mut s = clock.open(&file);
    assert_eq!(s.project_status(admin("s"), None).unwrap(), before);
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
fn adoption_reusing_a_task_invalidates_decisions_made_before_it_was_linked() {
    let mut s = Clock::default().open(":memory:");
    let a = add(&mut s, "a", b"0", &[]);
    let requirement_id = s
        .submit_requirement(admin("new"), "use existing work")
        .unwrap()
        .requirement_id;
    let planner = s.start_planning("survey").unwrap().unwrap();
    let job = review(&mut s);
    s.adopt_plan(
        &planner,
        &Plan {
            reuse: vec![a.clone()],
            ..Default::default()
        },
    )
    .unwrap();
    let proposal = MaintenanceProposal {
        operations: vec![remove(&a)],
        requirements: vec![requirement_id],
        ..Default::default()
    };
    assert_eq!(
        s.finish_maintenance(&job, Some(&proposal)).unwrap(),
        MaintenanceResult::Discarded(Rejection::StaleRequirement)
    );
    let status = s.project_status(admin("verify"), None).unwrap();
    assert_eq!(status.graph_version, 1);
    assert!(!status.project_complete);
    assert_eq!(status.requirements[0].current.active_task_ids, [a.as_str()]);
    assert_eq!(claim(&mut s, "runner", "claim").binding.task_id, a);
}

#[test]
fn a_new_requirement_protects_its_reused_leaf_but_not_an_unrelated_one() {
    for keep in [true, false] {
        let mut s = Clock::default().open(":memory:");
        let a = add(&mut s, "a", b"0", &[]);
        let b = add(&mut s, "b", b"1", &[]);
        let job = review(&mut s);
        assert!(job.input().requirements.is_empty());
        s.submit_requirement(admin("new"), "use existing work")
            .unwrap();
        let planner = s.start_planning("survey").unwrap().unwrap();
        s.adopt_plan(
            &planner,
            &Plan {
                reuse: vec![a.clone()],
                ..Default::default()
            },
        )
        .unwrap();
        let result = apply(&mut s, &job, vec![remove(if keep { &a } else { &b })]);
        if keep {
            assert_eq!(
                result,
                MaintenanceResult::Discarded(Rejection::StaleRequirement)
            );
        } else {
            assert!(matches!(result, MaintenanceResult::Applied { .. }));
        }
        assert_eq!(claim(&mut s, "runner", "claim").binding.task_id, a);
    }
}

#[test]
fn ordered_edits_cannot_create_tombstones_or_edit_as_yet_undeclared_endpoints() {
    let mut s = Clock::default().open(":memory:");
    let a = add(&mut s, "a", b"1", &[]);
    let before = s.project_status(admin("before"), None).unwrap();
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
        assert_eq!(s.project_status(admin("after"), None).unwrap(), before);
    }
    let job = review(&mut s);
    assert!(matches!(
        apply(&mut s, &job, vec![new_node("x", &[]), edge("x", &a)]),
        MaintenanceResult::Applied { .. }
    ));
}
