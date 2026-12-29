mod common;
use common::*;
use swarmit::store::*;

fn task(id: &str, deps: &[&str]) -> ProposedTask {
    ProposedTask {
        id: id.into(),
        task: NewTask {
            depends_on: deps.iter().map(|d| d.to_string()).collect(),
            payload: format!(" \"{id}\" ").into_bytes(),
            scope: vec![],
        },
    }
}

fn plan(tasks: Vec<ProposedTask>) -> Plan {
    Plan {
        tasks,
        ..Plan::default()
    }
}

fn begin(store: &mut Store) -> PlanningJob {
    store.start_planning("survey").unwrap().unwrap()
}

#[test]
fn survey_plan_publishes_one_batch_and_survives_replay_and_restart() {
    let file = tempfile::NamedTempFile::new().unwrap();
    let clock = Clock::default();
    let mut store = clock.open(&file);
    let id = store
        .submit_requirement(admin("submit"), "Survey")
        .unwrap()
        .requirement_id;
    let job = begin(&mut store);
    assert!(job.input().graph.tasks.is_empty());
    let proposal = plan(vec![
        task("writer", &["count", "pick"]),
        task("count", &[]),
        task("pick", &[]),
    ]);
    assert!(matches!(
        store.claim_task(slave("s1", "before")),
        Ok(Claim::Wait { .. })
    ));
    let result = store.adopt_plan(&job, &proposal).unwrap();
    let PlanningResult::Planned { mapping } = &result else {
        panic!()
    };
    assert_eq!(mapping.len(), 3);
    drop(store);
    let mut store = clock.open(&file);
    assert_eq!(store.adopt_plan(&job, &proposal).unwrap(), result);
    assert!(store.start_planning("survey").unwrap().is_none());
    let status = store.project_status(admin("status"), Some(&id)).unwrap();
    assert_eq!(status.graph_version, 1);
    assert_eq!(status.tasks.len(), 3);
    assert_eq!(status.requirements[0].current.state, PlanningState::Planned);
    assert_eq!(status.requirements[0].current.task_ids.len(), 3);
    let count = claim(&mut store, "s1", "count");
    let pick = claim(&mut store, "s2", "pick");
    assert_eq!(count.binding.task_id, mapping["count"]);
    assert_eq!(pick.binding.task_id, mapping["pick"]);
    success(&mut store, "s2", "quotes", &pick, b"null");
    assert_eq!(store.schedule("survey").unwrap().next_ready(), None);
    success(&mut store, "s1", "counts", &count, b"9007199254740993");
    let writer = claim(&mut store, "s1", "writer");
    assert_eq!(writer.binding.task_id, mapping["writer"]);
    assert_eq!(writer.inputs.len(), 2);
    assert_eq!(writer.payload, br#" "writer" "#);
    success(&mut store, "s1", "done", &writer, b"true");
    assert!(
        store
            .project_status(admin("status"), None)
            .unwrap()
            .project_complete
    );
    store
        .revise_requirement(admin("edit"), &id, 1, "Reuse")
        .unwrap();
    let revised = begin(&mut store);
    assert_eq!(
        revised.input().graph.tasks[&mapping["count"]]
            .outputs
            .as_deref(),
        Some(b"9007199254740993".as_slice())
    );
    let reuse = Plan {
        reuse: vec![mapping["count"].clone()],
        ..Plan::default()
    };
    assert!(matches!(
        store.adopt_plan(&revised, &reuse),
        Ok(PlanningResult::Planned { .. })
    ));
    let view = store.project_status(admin("next"), Some(&id)).unwrap();
    assert_eq!(view.graph_version, 1);
    assert!(view.project_complete);
    assert_eq!(
        view.requirements[0].current.task_ids,
        std::slice::from_ref(&mapping["count"])
    );
    assert_eq!(view.requirements[0].history[0].task_ids.len(), 3);
}

#[test]
fn only_referenced_versions_invalidate_a_plan_and_renewal_is_harmless() {
    let clock = Clock::default();
    let mut store = clock.open(":memory:");
    let root = add(&mut store, "manual", b"0", &[]);
    store.submit_requirement(admin("submit"), "Goal").unwrap();
    let old = begin(&mut store);
    let claim1 = claim(&mut store, "s", "start");
    let tasks = plan(vec![task("writer", &[&root])]);
    assert_eq!(
        store.adopt_plan(&old, &tasks).unwrap(),
        PlanningResult::RetryAt(1000)
    );
    clock.set(1000);
    let next = begin(&mut store);
    assert_eq!(next.input().conflicts, 1);
    assert_eq!(next.input().failures, 0);
    assert_eq!(next.input().graph.graph_version, 1);
    add(&mut store, "unrelated", b"7", &[]);
    // The original attempt expired. Its reclamation, not elapsed wall time,
    // changes the referenced task version.
    let current = claim(&mut store, "s", "replace");
    assert_ne!(current.binding.lease_id, claim1.binding.lease_id);
    let PlanningResult::RetryAt(at) = store.adopt_plan(&next, &tasks).unwrap() else {
        panic!()
    };
    clock.set(at);
    let reassigned = claim(&mut store, "s", "live");
    let updated = begin(&mut store);
    store
        .renew_lease(slave("s", "renew"), &reassigned.binding)
        .unwrap();
    add(&mut store, "one more", b"0", &[]);
    let PlanningResult::Planned { mapping } = store.adopt_plan(&updated, &tasks).unwrap() else {
        panic!()
    };
    let graph = store.schedule("survey").unwrap();
    assert_eq!(graph.node(&mapping["writer"]).unwrap().remaining, 1);
    success(&mut store, "s", "publish", &reassigned, b"1");
    assert_eq!(
        store
            .schedule("survey")
            .unwrap()
            .node(&mapping["writer"])
            .unwrap()
            .remaining,
        0
    );
    assert_eq!(
        store
            .project_status(admin("view"), None)
            .unwrap()
            .graph_version,
        4
    );
}

#[test]
fn cyclic_and_unknown_references_consume_validation_budget_without_partial_tasks() {
    let clock = Clock::default();
    let mut store = clock.open(":memory:");
    let id = store
        .submit_requirement(admin("submit"), "Goal")
        .unwrap()
        .requirement_id;
    for (i, bad) in [
        plan(vec![task("a", &[]), task("b", &["c"]), task("c", &["b"])]),
        plan(vec![task("a", &["missing"])]),
        plan(vec![task("a", &[]), task("a", &[])]),
    ]
    .into_iter()
    .enumerate()
    {
        let job = begin(&mut store);
        assert_eq!(job.input().failures, i as u32);
        let result = store.adopt_plan(&job, &bad).unwrap();
        if let PlanningResult::RetryAt(at) = result {
            clock.set(at);
        }
        let status = store.project_status(admin("read"), Some(&id)).unwrap();
        assert!(status.tasks.is_empty());
        assert_eq!(status.graph_version, 0);
        assert!(status.requirements[0].current.task_ids.is_empty());
        if i == 2 {
            assert_eq!(
                status.requirements[0].current.state,
                PlanningState::PlanFailed
            );
        }
    }
}

#[test]
fn changed_requirement_discards_a_plan_and_a_commit_error_is_recoverable() {
    let file = tempfile::NamedTempFile::new().unwrap();
    let mut store = Store::open(&file).unwrap();
    let id = store
        .submit_requirement(admin("submit"), "Old")
        .unwrap()
        .requirement_id;
    let old = begin(&mut store);
    store
        .revise_requirement(admin("edit"), &id, 1, "New")
        .unwrap();
    let proposal = plan(vec![task("a", &[])]);
    assert_eq!(
        store.adopt_plan(&old, &proposal).unwrap(),
        PlanningResult::Superseded
    );
    drop(store);
    rusqlite::Connection::open(&file).unwrap().execute_batch(
        "CREATE TRIGGER fail BEFORE INSERT ON adopted_plans BEGIN SELECT RAISE(ABORT, 'failed commit'); END;"
    ).unwrap();
    let mut store = Store::open(&file).unwrap();
    let current = begin(&mut store);
    assert!(matches!(
        store.adopt_plan(&current, &proposal),
        Err(Error::Database(_))
    ));
    assert_eq!(store.schedule("survey").unwrap().next_ready(), None);
    drop(store);
    rusqlite::Connection::open(&file)
        .unwrap()
        .execute_batch("DROP TRIGGER fail")
        .unwrap();
    let mut store = Store::open(&file).unwrap();
    let latest = begin(&mut store);
    assert_eq!(latest.input().failures, 0);
    assert_eq!(latest.input().graph.graph_version, 0);
    assert!(latest.input().graph.tasks.is_empty());
    assert!(matches!(
        store.adopt_plan(&latest, &proposal),
        Ok(PlanningResult::Planned { .. })
    ));
}

#[test]
fn read_only_artifact_inputs_constrain_only_the_referenced_revision() {
    let file = tempfile::NamedTempFile::new().unwrap();
    let clock = Clock::default();
    let mut store = clock.open(&file);
    store.submit_requirement(admin("submit"), "Goal").unwrap();
    store
        .configure_project(
            "survey",
            &["data", "other"].map(|id| Artifact {
                id: id.into(),
                kind: ArtifactKind::File,
                revision: None,
                uri: None,
            }),
        )
        .unwrap();
    drop(store);
    rusqlite::Connection::open(&file).unwrap().execute_batch(
        "CREATE TRIGGER publish AFTER INSERT ON tasks BEGIN
            UPDATE artifacts SET revision=NEW.task_id WHERE artifact_id=CASE WHEN NEW.payload=x'31' THEN 'data' ELSE 'other' END;
         END;"
    ).unwrap();
    let mut store = clock.open(&file);
    let job = begin(&mut store);
    let p = Plan {
        artifacts: vec!["data".into()],
        ..plan(vec![task("result", &[])])
    };
    add(&mut store, "one", b"1", &[]);
    assert_eq!(
        store.adopt_plan(&job, &p).unwrap(),
        PlanningResult::RetryAt(1000)
    );
    clock.set(1000);
    let refreshed = begin(&mut store);
    assert!(refreshed.input().graph.artifacts["data"].revision.is_some());
    add(&mut store, "two", b"2", &[]);
    assert!(matches!(
        store.adopt_plan(&refreshed, &p),
        Ok(PlanningResult::Planned { .. })
    ));
}

#[test]
fn mixed_local_and_existing_dependencies_unlock_once_in_either_order() {
    for external_first in [false, true] {
        let mut store = Store::open(":memory:").unwrap();
        let id = add(&mut store, "manual", b"0", &[]);
        let external = claim(&mut store, "s1", "external");
        store.submit_requirement(admin("goal"), "Combine").unwrap();
        let job = begin(&mut store);
        let p = plan(vec![task("join", &["local", &id]), task("local", &[])]);
        let PlanningResult::Planned { mapping } = store.adopt_plan(&job, &p).unwrap() else {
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
fn explicit_no_work_plan_marks_only_the_requirement_without_changing_graph_version() {
    let mut store = Store::open(":memory:").unwrap();
    store
        .submit_requirement(admin("goal"), "Check whether any work remains")
        .unwrap();
    let job = begin(&mut store);
    assert!(
        matches!(store.adopt_plan(&job,&plan(vec![])),Ok(PlanningResult::Planned{mapping}) if mapping.is_empty())
    );
    let status = store.project_status(admin("read"), None).unwrap();
    assert_eq!(status.requirements[0].current.state, PlanningState::Planned);
    assert!(status.requirements[0].current.task_ids.is_empty());
    assert_eq!(status.graph_version, 0);
    assert!(status.project_complete);
}

#[test]
fn missing_references_and_self_loops_use_the_validation_budget() {
    let clock = Clock::default();
    let mut store = clock.open(":memory:");
    let id = add(&mut store, "manual", b"0", &[]);
    store.submit_requirement(admin("submit"), "Goal").unwrap();
    let before = begin(&mut store);
    claim(&mut store, "s", "start");
    let invalid = plan(vec![task("consumer", &[&id, "zzz-missing"])]);
    assert_eq!(
        store.adopt_plan(&before, &invalid).unwrap(),
        PlanningResult::RetryAt(1000)
    );
    clock.set(1000);
    let second = begin(&mut store);
    assert_eq!((second.input().failures, second.input().conflicts), (1, 0));
    let cycle = plan(vec![task("self", &["self"])]);
    assert_eq!(
        store.adopt_plan(&second, &cycle).unwrap(),
        PlanningResult::RetryAt(3000)
    );
    clock.set(3000);
    let next = begin(&mut store);
    assert_eq!(next.input().failures, 2);
    assert_eq!(next.input().graph.tasks.len(), 1);
}
