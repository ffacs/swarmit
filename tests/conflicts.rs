mod common;

use common::*;
use std::collections::BTreeMap;
use swarmit::store::*;

fn plan_next(s: &mut Store) {
    let job = s.start_planning("survey").unwrap().unwrap();
    assert!(matches!(
        s.adopt_plan(&job, &Plan::default()).unwrap(),
        PlanningResult::Planned { .. }
    ));
}

fn goals(s: &mut Store) -> [String; 3] {
    [
        "Include all quotes",
        "Omit private comments",
        "Show only counts",
    ]
    .map(|goal| {
        let id = s
            .submit_requirement(admin(goal), goal)
            .unwrap()
            .requirement_id;
        plan_next(s);
        id
    })
}

fn report(ids: &[&str], question: &str) -> ConflictReport {
    ConflictReport {
        requirement_ids: ids.iter().map(|s| s.to_string()).collect(),
        question: question.into(),
    }
}

fn review(s: &mut Store, reports: Vec<ConflictReport>) -> MaintenanceResult {
    let job = s.start_maintenance("survey").unwrap().unwrap();
    let proposal = MaintenanceProposal {
        conflicts: reports,
        ..Default::default()
    };
    s.finish_maintenance(&job, Some(&proposal)).unwrap()
}

#[test]
fn questions_survive_reviews_restart_and_lost_replies_until_a_related_revision() {
    let file = tempfile::NamedTempFile::new().unwrap();
    let clock = Clock::default();
    let mut s = clock.open(&file);
    let [a, b, c] = goals(&mut s);
    let question = "Which comments are approved?";
    let versions = BTreeMap::from([(a.clone(), 1), (b.clone(), 1)]);
    assert!(
        s.project_status(admin("before"), None)
            .unwrap()
            .project_complete
    );
    review(&mut s, vec![report(&[&a, &b], question)]);
    let job = s.start_maintenance("survey").unwrap().unwrap();
    assert_eq!(job.input().pending_conflicts.len(), 1);
    let proposal = MaintenanceProposal {
        conflicts: vec![report(&[&b, &a], question)],
        ..Default::default()
    };
    let applied = s.finish_maintenance(&job, Some(&proposal)).unwrap();
    drop(s);
    let mut s = clock.open(&file);
    assert_eq!(
        s.finish_maintenance(&job, Some(&proposal)).unwrap(),
        applied
    );
    let state = s
        .project_status(
            Call {
                role: Role::Member,
                ..admin("read")
            },
            None,
        )
        .unwrap();
    assert_eq!(state.graph_version, 0);
    assert!(!state.project_complete);
    assert_eq!(
        state.pending_decisions,
        [Decision::Conflict(Conflict {
            versions: versions.clone(),
            question: question.into()
        })]
    );
    let blocked = s.claim_task(slave("slave", "poll")).unwrap();
    assert_eq!(
        blocked,
        Claim::Blocked {
            conflicting_requirements: vec![versions],
            failed_requirements: vec![],
            blockers: vec![],
            retry_after_ms: 10_000,
        }
    );
    s.revise_requirement(admin("other"), &c, 1, "Use a bar chart")
        .unwrap();
    plan_next(&mut s);
    assert_eq!(s.claim_task(slave("slave", "same")).unwrap(), blocked);
    s.revise_requirement(admin("clarify"), &a, 1, "Use only approved comments")
        .unwrap();
    assert_eq!(s.claim_task(slave("slave", "poll")).unwrap(), blocked);
    assert!(matches!(
        s.claim_task(slave("slave", "wait")).unwrap(),
        Claim::Wait { .. }
    ));
    plan_next(&mut s);
    assert_eq!(
        s.claim_task(slave("slave", "fresh")).unwrap(),
        Claim::Complete
    );
    let status = s.project_status(admin("resolved"), None).unwrap();
    assert!(status.project_complete);
    assert!(status.pending_decisions.is_empty());
}

#[test]
fn independent_work_runs_and_only_questions_naming_the_edited_version_expire() {
    let mut s = Clock::default().open(":memory:");
    let [a, b, c] = goals(&mut s);
    review(
        &mut s,
        vec![report(&[&a, &b], "First?"), report(&[&b, &c], "Second?")],
    );
    let task = add(&mut s, "independent", b"123", &[]);
    let active = claim(&mut s, "runner", "one");
    assert_eq!(active.binding.task_id, task);
    success(&mut s, "runner", "done", &active, b"true");
    s.revise_requirement(admin("revise"), &a, 1, "Only approved quotes")
        .unwrap();
    plan_next(&mut s);
    let state = s.project_status(admin("status"), None).unwrap();
    assert_eq!(
        state.pending_decisions,
        [Decision::Conflict(Conflict {
            versions: BTreeMap::from([(b, 1), (c, 1)]),
            question: "Second?".into()
        })]
    );
    assert!(!state.project_complete);
}

#[test]
fn malformed_stale_and_rolled_back_batches_leave_no_pending_questions() {
    let mut s = Clock::default().open(":memory:");
    let [a, b, _] = goals(&mut s);
    for invalid in [
        report(&[&a], "Only one?"),
        report(&[&a, &a], "Duplicate?"),
        report(&[&a, &b], " "),
    ] {
        assert_eq!(
            review(&mut s, vec![report(&[&a, &b], "Valid?"), invalid]),
            MaintenanceResult::Discarded(Rejection::InvalidConflict)
        );
    }
    assert_eq!(
        review(&mut s, vec![report(&[&a, "other-project"], "Missing?")]),
        MaintenanceResult::Discarded(Rejection::MissingRequirement)
    );
    let task = add(&mut s, "x", b"true", &[]);
    let job = s.start_maintenance("survey").unwrap().unwrap();
    let mut proposal = MaintenanceProposal {
        operations: vec![Operation::AddEdge {
            task_id: task.clone(),
            depends_on: task,
        }],
        conflicts: vec![report(&[&a, &b], "Question?")],
        ..Default::default()
    };
    assert_eq!(
        s.finish_maintenance(&job, Some(&proposal)).unwrap(),
        MaintenanceResult::Discarded(Rejection::Cycle)
    );
    let job = s.start_maintenance("survey").unwrap().unwrap();
    s.revise_requirement(admin("edit"), &a, 1, "Edited while reviewing")
        .unwrap();
    proposal.operations.clear();
    assert_eq!(
        s.finish_maintenance(&job, Some(&proposal)).unwrap(),
        MaintenanceResult::Discarded(Rejection::StaleRequirement)
    );
    assert!(
        s.project_status(admin("state"), None)
            .unwrap()
            .pending_decisions
            .is_empty()
    );
}

#[test]
fn invalid_or_uncommitted_edits_cannot_close_a_decision() {
    let file = tempfile::NamedTempFile::new().unwrap();
    let clock = Clock::default();
    let mut s = clock.open(&file);
    let [a, b, _] = goals(&mut s);
    review(&mut s, vec![report(&[&a, &b], "Question?")]);
    let before = s.project_status(admin("original"), None).unwrap();
    assert_eq!(before.pending_decisions.len(), 1);
    let unauthorized = Call {
        role: Role::Member,
        caller: "another-member",
        ..admin("unauthorized")
    };
    assert!(matches!(
        s.revise_requirement(unauthorized, &a, 1, "Unauthorized revision"),
        Err(Error::Forbidden)
    ));
    assert!(matches!(
        s.revise_requirement(admin("blank"), &a, 1, "   "),
        Err(Error::Rejected(Rejection::BlankGoal))
    ));
    assert!(matches!(
        s.revise_requirement(admin("stale"), &a, 2, "change"),
        Err(Error::Rejected(Rejection::StaleRequirement))
    ));
    assert_eq!(before, s.project_status(admin("after"), None).unwrap());
    let other = Call {
        project: "unrelated",
        ..admin("read")
    };
    let other = s.project_status(other, None).unwrap();
    assert!(other.pending_decisions.is_empty() && other.project_complete);
    drop(s);
    rusqlite::Connection::open(&file)
        .unwrap()
        .execute_batch(
            "CREATE TRIGGER fail BEFORE INSERT ON receipts WHEN NEW.method='ReviseRequirement'
         BEGIN SELECT RAISE(ABORT, 'storage unavailable'); END;",
        )
        .unwrap();
    let mut s = clock.open(&file);
    assert!(matches!(
        s.revise_requirement(admin("update"), &a, 1, "correction"),
        Err(Error::Database(_))
    ));
    drop(s);
    let mut s = clock.open(&file);
    assert_eq!(s.project_status(admin("after"), None).unwrap(), before);
}
