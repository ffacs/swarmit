use swarmit::schedule::{Dependency, Schedule, ScheduleError, Status, Status::*, Task};

fn task(id: &str, creation_order: u64, status: Status) -> Task {
    Task {
        id: id.into(),
        creation_order,
        status,
    }
}

fn edge(from: &str, to: &str) -> Dependency {
    Dependency {
        task_id: to.into(),
        depends_on: from.into(),
    }
}

#[test]
fn empty_project_has_no_ready_work() {
    let mut schedule = Schedule::rebuild([], []).unwrap();
    assert_eq!(schedule.next_ready(), None);
    assert_eq!(
        schedule.apply_claim("missing"),
        Err(ScheduleError::UnknownTask("missing".into()))
    );
}

#[test]
fn tied_roots_and_invalid_deliveries_preserve_queue_order() {
    let mut schedule = Schedule::rebuild(
        [
            task("z", 1, Pending),
            task("a", 1, Pending),
            task("gone", 2, Replaced),
            task("failed", 3, Failed),
        ],
        [],
    )
    .unwrap();
    for id in ["gone", "missing"] {
        assert_eq!(
            schedule.apply_success(id),
            Err(ScheduleError::UnknownTask(id.into()))
        );
    }
    assert_eq!(
        schedule.apply_success("failed"),
        Err(ScheduleError::NotRunning("failed".into()))
    );
    schedule.apply_claim("a").unwrap();
    assert_eq!(schedule.next_ready(), Some("z"));
}

#[test]
fn rejects_a_snapshot_where_a_task_started_before_its_prerequisite_finished() {
    for status in [Running, Done] {
        assert_eq!(
            Schedule::rebuild(
                [task("a", 1, Pending), task("b", 2, status)],
                [edge("a", "b")],
            )
            .unwrap_err(),
            ScheduleError::UnfinishedPrerequisites("b".into()),
        );
    }
}

#[test]
fn survey_join_is_released_once_in_either_completion_order() {
    for (first, second) in [("count", "pick"), ("pick", "count")] {
        let mut schedule = Schedule::rebuild(
            [
                task("writer", 4, Pending),
                task("pick", 3, Pending),
                task("count", 2, Pending),
                task("prepare", 1, Pending),
            ],
            [
                edge("count", "writer"),
                edge("pick", "writer"),
                edge("prepare", "pick"),
                edge("prepare", "count"),
            ],
        )
        .unwrap();
        assert_eq!(schedule.next_ready(), Some("prepare"));
        schedule.apply_claim("prepare").unwrap();
        assert_eq!(schedule.next_ready(), None);
        schedule.apply_success("prepare").unwrap();
        assert_eq!(schedule.node("writer").unwrap().remaining, 2);
        schedule.apply_claim("count").unwrap();
        schedule.apply_claim("pick").unwrap();
        for _ in 0..2 {
            schedule.apply_success(first).unwrap();
            assert_eq!(schedule.node("writer").unwrap().remaining, 1);
            assert_eq!(schedule.next_ready(), None);
        }
        schedule.apply_success(second).unwrap();
        schedule.apply_success(second).unwrap();
        assert_eq!(schedule.node("writer").unwrap().remaining, 0);
        assert_eq!(schedule.next_ready(), Some("writer"));
        schedule.apply_claim("writer").unwrap();
        assert_eq!(schedule.next_ready(), None);
    }
}

#[test]
fn restart_excludes_history_and_preserves_live_blockers() {
    let mut schedule = Schedule::rebuild(
        [
            task("prepare", 1, Done),
            task("old", 2, Replaced),
            task("removed", 3, Deleted),
            task("writer", 4, Pending),
            task("count", 5, Done),
            task("pick", 6, Running),
            task("failed", 7, Failed),
            task("waiting", 8, Pending),
            task("independent", 9, Pending),
        ],
        [
            edge("prepare", "old"),
            edge("old", "writer"),
            edge("prepare", "removed"),
            edge("prepare", "count"),
            edge("prepare", "pick"),
            edge("pick", "writer"),
            edge("count", "writer"),
            edge("failed", "waiting"),
        ],
    )
    .unwrap();
    assert!(schedule.node("old").is_none());
    assert!(schedule.node("removed").is_none());
    let mut children: Vec<_> = schedule.dependents("prepare").collect();
    children.sort_unstable();
    assert_eq!(children, ["count", "pick"]);
    let writer = schedule.node("writer").unwrap();
    assert_eq!(writer.dependencies, ["count".into(), "pick".into()].into());
    assert_eq!(writer.remaining, 1);
    assert_eq!(schedule.node("waiting").unwrap().remaining, 1);
    assert_eq!(schedule.next_ready(), Some("independent"));

    // A redelivery after restart must not count the same output twice.
    schedule.apply_success("count").unwrap();
    assert_eq!(schedule.node("writer").unwrap().remaining, 1);
    assert_eq!(schedule.next_ready(), Some("independent"));

    // The writer predates both the replacement tasks and the ready root.
    schedule.apply_success("pick").unwrap();
    assert_eq!(schedule.node("pick").unwrap().status, Done);
    assert_eq!(schedule.next_ready(), Some("writer"));
    schedule.apply_claim("writer").unwrap();
    schedule.apply_claim("independent").unwrap();
    assert_eq!(schedule.next_ready(), None);
}

#[test]
fn peeking_and_rejected_transitions_preserve_the_head() {
    let mut schedule =
        Schedule::rebuild([task("a", 2, Pending), task("z", 1, Pending)], []).unwrap();
    assert_eq!(schedule.next_ready(), Some("z"));
    assert_eq!(schedule.next_ready(), Some("z"));
    assert_eq!(
        schedule.apply_claim("a"),
        Err(ScheduleError::NotQueueHead("a".into()))
    );
    assert_eq!(
        schedule.apply_success("z"),
        Err(ScheduleError::NotRunning("z".into()))
    );
    assert_eq!(schedule.node("z").unwrap().status, Pending);
    schedule.apply_claim("z").unwrap();
    assert_eq!(schedule.node("z").unwrap().status, Running);
    assert_eq!(schedule.next_ready(), Some("a"));
}

#[test]
fn malformed_rows_do_not_produce_a_schedule() {
    let tasks = || [task("a", 1, Done), task("b", 2, Pending)];
    assert_eq!(
        Schedule::rebuild([task("a", 1, Deleted), task("a", 2, Pending)], []).unwrap_err(),
        ScheduleError::DuplicateTask("a".into()),
    );
    for invalid in [edge("missing", "a"), edge("a", "missing")] {
        assert_eq!(
            Schedule::rebuild(tasks(), [invalid]).unwrap_err(),
            ScheduleError::UnknownTask("missing".into()),
        );
    }
    assert_eq!(
        Schedule::rebuild(tasks(), [edge("a", "b"), edge("a", "b")]).unwrap_err(),
        ScheduleError::DuplicateDependency(edge("a", "b")),
    );
}

#[test]
fn cycles_are_invalid_even_in_a_completed_component() {
    for edges in [vec![edge("a", "a")], vec![edge("a", "b"), edge("b", "a")]] {
        assert_eq!(
            Schedule::rebuild(
                [
                    task("a", 1, Done),
                    task("b", 2, Done),
                    task("root", 3, Pending)
                ],
                edges,
            )
            .unwrap_err(),
            ScheduleError::Cycle,
        );
    }
}
