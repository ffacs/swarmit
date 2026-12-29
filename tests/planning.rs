mod common;
use common::*;
use swarmit::store::*;

fn due(store: &mut Store) -> PlanningJob {
    store
        .start_planning("survey")
        .unwrap()
        .expect("planning due")
}

fn execution() -> PlanFailure {
    PlanFailure::Execution("invalid graph".into())
}

fn conflict() -> PlanFailure {
    PlanFailure::Conflict("referenced node changed".into())
}

#[test]
fn backoff_and_failures_survive_restart_and_require_the_exact_open_failure() {
    let file = tempfile::NamedTempFile::new().unwrap();
    let clock = Clock::default();
    let mut store = clock.open(&file);
    let id = store
        .submit_requirement(admin("new"), "Count")
        .unwrap()
        .requirement_id;
    let first = due(&mut store);
    assert_eq!(first.input().goal, "Count");
    assert_eq!(first.input().previous_goal, None);
    assert!(store.start_planning("survey").unwrap().is_none());
    assert_eq!(
        store.planning_failed(&first, execution()).unwrap(),
        PlanningResult::RetryAt(1000)
    );
    assert_eq!(
        store.planning_failed(&first, execution()).unwrap(),
        PlanningResult::Superseded
    );
    assert!(matches!(
        store.claim_task(slave("s", "idle")),
        Ok(Claim::Wait { .. })
    ));
    clock.set(999);
    assert!(store.start_planning("survey").unwrap().is_none());
    clock.set(1000);
    let second = due(&mut store);
    assert_eq!(second.input().last_error.as_deref(), Some("invalid graph"));
    assert_eq!(
        store.planning_failed(&second, execution()).unwrap(),
        PlanningResult::RetryAt(3000)
    );
    drop(store);

    let mut store = clock.open(&file);
    assert!(store.start_planning("survey").unwrap().is_none());
    clock.set(3000);
    let third = due(&mut store);
    assert_eq!(third.input().failures, 2);
    let PlanningResult::Failed { failure_id } = store.planning_failed(&third, execution()).unwrap()
    else {
        panic!()
    };
    drop(store);
    let mut store = clock.open(&file);
    assert!(store.start_planning("survey").unwrap().is_none());
    let status = store.project_status(admin("status"), None).unwrap();
    assert_eq!(
        status.requirements[0].current.failure_id.as_ref(),
        Some(&failure_id)
    );
    assert!(matches!(
        store.retry_planning(
            Call {
                role: Role::Member,
                ..admin("retry")
            },
            &id,
            1,
            &failure_id
        ),
        Err(Error::Forbidden)
    ));
    assert!(matches!(
        store.retry_planning(admin("wrong"), &id, 2, &failure_id),
        Err(Error::Rejected(Rejection::StaleFailure))
    ));
    let reopened = store
        .retry_planning(admin("retry"), &id, 1, &failure_id)
        .unwrap();
    assert!(matches!(
        store.retry_planning(admin("absent"), "unknown", 1, &failure_id),
        Err(Error::Rejected(Rejection::MissingRequirement))
    ));
    assert_eq!(reopened.state, PlanningState::PendingPlan);
    let mut new_id = None;
    for i in 0..3 {
        let job = due(&mut store);
        assert_eq!(job.input().failures, 0);
        assert_eq!(job.input().conflicts, i);
        match store.planning_failed(&job, conflict()).unwrap() {
            PlanningResult::RetryAt(at) => clock.set(at),
            PlanningResult::Failed { failure_id } => new_id = Some(failure_id),
            other => panic!("unexpected {other:?}"),
        }
    }
    let new_id = new_id.unwrap();
    assert_ne!(failure_id, new_id);
    assert_eq!(
        store
            .retry_planning(admin("retry"), &id, 1, &failure_id)
            .unwrap(),
        reopened
    );
    assert!(matches!(
        store.retry_planning(admin("late"), &id, 1, &failure_id),
        Err(Error::Rejected(Rejection::StaleFailure))
    ));
    assert!(
        matches!(store.claim_task(slave("s","blocked")),Ok(Claim::Blocked {failed_requirements,..})
        if failed_requirements[0].reason == PlanningBlockReason::ConsecutiveConflicts)
    );
    assert!(store.start_planning("survey").unwrap().is_none());
    store
        .revise_requirement(admin("revision"), &id, 1, "Revise")
        .unwrap();
    assert!(matches!(
        store.retry_planning(admin("too late"), &id, 1, &new_id),
        Err(Error::Rejected(Rejection::StaleFailure))
    ));
    drop(store);
    let db = rusqlite::Connection::open(&file).unwrap();
    let counts: (u32, u32) = db
        .query_row(
            "SELECT count(*),count(reopened_by) FROM planning_errors",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    assert_eq!(counts, (6, 1));
}

#[test]
fn non_conflict_breaks_the_streak_without_resetting_execution_failures() {
    let clock = Clock::default();
    let mut store = clock.open(":memory:");
    store.submit_requirement(admin("submit"), "Goal").unwrap();
    for (failures, conflicts, error) in [
        (0, 0, execution()),
        (1, 0, conflict()),
        (1, 1, conflict()),
        (1, 2, execution()),
        (2, 0, conflict()),
    ] {
        let job = due(&mut store);
        assert_eq!(
            (job.input().failures, job.input().conflicts),
            (failures, conflicts)
        );
        let PlanningResult::RetryAt(at) = store.planning_failed(&job, error).unwrap() else {
            panic!()
        };
        clock.set(at);
    }
    let job = due(&mut store);
    assert!(matches!(
        store.planning_failed(&job, execution()),
        Ok(PlanningResult::Failed { .. })
    ));
}

#[test]
fn interruption_reissues_a_ticket_and_revision_invalidates_it() {
    let file = tempfile::NamedTempFile::new().unwrap();
    let clock = Clock::default();
    let mut store = clock.open(&file);
    let id = store
        .submit_requirement(admin("submit"), "First")
        .unwrap()
        .requirement_id;
    let initial = due(&mut store);
    store.planning_failed(&initial, execution()).unwrap();
    clock.set(1000);
    let interrupted = due(&mut store);
    drop(store);
    let mut store = clock.open(&file);
    let replacement = due(&mut store);
    assert_eq!(replacement.input().failures, 1);
    assert_eq!(
        store.planning_failed(&interrupted, execution()).unwrap(),
        PlanningResult::Superseded
    );
    store
        .revise_requirement(admin("edit"), &id, 1, "Second")
        .unwrap();
    assert_eq!(
        store.planning_failed(&replacement, execution()).unwrap(),
        PlanningResult::Superseded
    );
    let latest = due(&mut store);
    assert_eq!(latest.input().version, 2);
    assert_eq!(latest.input().failures, 0);
    assert_eq!(latest.input().previous_goal.as_deref(), Some("First"));
    assert_eq!(latest.input().goal, "Second");
}

#[test]
fn one_retry_does_not_hold_up_an_independent_requirement() {
    let mut store = Clock::default().open(":memory:");
    for goal in ["a", "b"] {
        store.submit_requirement(admin(goal), goal).unwrap();
    }
    let a = due(&mut store);
    store.planning_failed(&a, execution()).unwrap();
    assert_eq!(due(&mut store).input().goal, "b");
    assert!(store.start_planning("elsewhere").unwrap().is_none());
}

#[test]
fn failed_retry_receipt_preserves_the_open_failure_and_both_counts() {
    let file = tempfile::NamedTempFile::new().unwrap();
    let clock = Clock::default();
    let mut store = clock.open(&file);
    let id = store
        .submit_requirement(admin("start"), "Goal")
        .unwrap()
        .requirement_id;
    for result in [execution(), conflict(), conflict()] {
        let job = due(&mut store);
        let PlanningResult::RetryAt(when) = store.planning_failed(&job, result).unwrap() else {
            panic!()
        };
        clock.set(when);
    }
    let job = due(&mut store);
    let PlanningResult::Failed { failure_id } = store.planning_failed(&job, conflict()).unwrap()
    else {
        panic!()
    };
    drop(store);
    rusqlite::Connection::open(&file)
        .unwrap()
        .execute_batch(
            "CREATE TRIGGER fail BEFORE INSERT ON receipts WHEN NEW.method='RetryPlanning'
         BEGIN SELECT RAISE(ABORT,'retry failed'); END;",
        )
        .unwrap();
    let mut store = clock.open(&file);
    assert!(matches!(
        store.retry_planning(admin("retry"), &id, 1, &failure_id),
        Err(Error::Database(_))
    ));
    assert!(store.start_planning("survey").unwrap().is_none());
    drop(store);
    let db = rusqlite::Connection::open(&file).unwrap();
    let counts: (u32, u32, Option<String>) = db
        .query_row(
            "SELECT v.failures,v.conflicts,e.reopened_by FROM current_requirements v
         JOIN planning_errors e USING(failure_id) WHERE v.state='PLAN_FAILED'",
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .unwrap();
    assert_eq!(counts, (1, 3, None));
    db.execute_batch("DROP TRIGGER fail").unwrap();
    drop(db);
    let mut store = clock.open(&file);
    store
        .retry_planning(admin("retry"), &id, 1, &failure_id)
        .unwrap();
    drop(store);
    let mut store = clock.open(&file);
    let retry = due(&mut store);
    assert_eq!((retry.input().failures, retry.input().conflicts), (0, 0));
    assert_eq!(
        retry.input().last_error.as_deref(),
        Some("referenced node changed")
    );
    assert!(matches!(
        store.planning_failed(&retry, conflict()),
        Ok(PlanningResult::RetryAt(_))
    ));
}
