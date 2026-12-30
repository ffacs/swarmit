mod common;

use common::*;
use swarmit::{schedule::Status, store::*};

fn source(id: &str, revision: &str) -> Artifact {
    Artifact {
        id: id.into(),
        kind: ArtifactKind::Git,
        revision: Some(revision.into()),
        uri: Some(format!("file:///shared/{id}.git")),
    }
}

fn csv() -> Artifact {
    Artifact {
        id: "counts".into(),
        kind: ArtifactKind::File,
        revision: None,
        uri: None,
    }
}

fn task(s: &mut Store, name: &str, scope: &[(&str, Access)], deps: &[&str]) -> String {
    s.add_task(
        admin(name),
        &NewTask {
            depends_on: deps.iter().map(|d| d.to_string()).collect(),
            payload: b"true".to_vec(),
            scope: scope
                .iter()
                .map(|(id, access)| Grant {
                    id: id.to_string(),
                    access: *access,
                    paths: vec![],
                })
                .collect(),
        },
    )
    .unwrap()
    .task_id
}

fn change(a: &Assignment, id: &str, revision: &str) -> ArtifactChange {
    let pin = a.artifacts.iter().find(|pin| pin.id == id).unwrap();
    ArtifactChange {
        id: id.into(),
        base_revision: pin.base_revision.clone(),
        result_revision: revision.into(),
        uri: match pin.kind {
            ArtifactKind::File => format!("file:///shared/{id}/{revision}.csv"),
            ArtifactKind::Git => pin.uri.clone().unwrap(),
        },
        paths: vec![],
    }
}

fn publish(
    s: &mut Store,
    a: &Assignment,
    caller: &str,
    request: &str,
    changes: &[ArtifactChange],
) -> Result<Delivered> {
    s.deliver_with(
        slave(caller, request),
        &a.binding,
        &Outcome::Success {
            outputs: b"true".to_vec(),
        },
        &DeliveryExtras {
            snapshot_id: Some(a.snapshot_id.clone()),
            artifacts: changes.to_vec(),
            ..Default::default()
        },
    )
}

#[test]
fn admin_result_keeps_the_original_publication_when_the_head_advances() {
    let mut s = Store::open(":memory:").unwrap();
    s.configure_project("survey", &[source("docs", "v1")])
        .unwrap();
    let first = task(&mut s, "edit", &[("docs", Access::Write)], &[]);
    task(&mut s, "edit-again", &[("docs", Access::Write)], &[&first]);
    let mut saved = Vec::new();
    for revision in ["v2", "v3"] {
        let lease = claim(&mut s, "worker", revision);
        let mut next = change(&lease, "docs", revision);
        next.paths = vec!["report.md".into()];
        saved.push(publish(&mut s, &lease, "worker", revision, &[next]).unwrap());
    }
    let result = s.get_task_result(admin("review"), &first).unwrap();
    assert_eq!(result.delivery_id, saved[0].delivery_id);
    assert_eq!(result.integrated_revision, saved[0].integrated_revision);
    assert_ne!(result.integrated_revision, saved[1].integrated_revision);
    assert_eq!(result.artifacts.len(), 1);
    let published = &result.artifacts[0];
    assert_eq!(published.id, "docs");
    assert_eq!(published.base_revision.as_deref(), Some("v1"));
    assert_eq!(published.result_revision, "v2");
    assert_eq!(published.paths, ["report.md"]);
    let json = String::from_utf8(result.encode_json().unwrap()).unwrap();
    assert!(!json.contains("file:///") && !json.contains("uri"));
    let member = Call {
        role: Role::Member,
        ..admin("review")
    };
    assert!(matches!(
        s.get_task_result(member, &first),
        Err(Error::Forbidden)
    ));
    let other = Call {
        project: "other",
        ..admin("review")
    };
    assert!(matches!(
        s.get_task_result(other, &first),
        Err(Error::Rejected(Rejection::MissingTask))
    ));
}

#[test]
fn independent_writes_merge_while_an_earlier_read_stays_pinned() {
    let temp = tempfile::NamedTempFile::new().unwrap();
    let clock = Clock::default();
    let mut s = clock.open(&temp);
    let seeds = [source("backend", "A1"), source("frontend", "F0")];
    let s1 = s.configure_project("survey", &seeds).unwrap();
    let b = task(&mut s, "b", &[("backend", Access::Write)], &[]);
    let c = task(
        &mut s,
        "c",
        &[("backend", Access::Read), ("frontend", Access::Write)],
        &[],
    );
    let d = task(
        &mut s,
        "d",
        &[("backend", Access::Read), ("frontend", Access::Read)],
        &[&b, &c],
    );
    let backend = claim(&mut s, "one", "backend");
    let frontend = claim(&mut s, "two", "frontend");
    assert_eq!(backend.snapshot_id, s1);
    assert_eq!(frontend.snapshot_id, s1);
    let first = publish(
        &mut s,
        &backend,
        "one",
        "done",
        &[change(&backend, "backend", "B1")],
    )
    .unwrap();
    let s2 = first.integrated_revision.unwrap();
    assert_ne!(s2, s1);
    assert_eq!(s.schedule("survey").unwrap().node(&d).unwrap().remaining, 1);
    drop(s);
    let mut s = clock.open(&temp);
    assert_eq!(s.configure_project("survey", &seeds).unwrap(), s2);
    assert_eq!(claim(&mut s, "two", "frontend"), frontend);
    let writes = [change(&frontend, "frontend", "C1")];
    let second = publish(&mut s, &frontend, "two", "done", &writes).unwrap();
    let s3 = second.integrated_revision.clone().unwrap();
    assert_ne!(s3, s2);
    drop(s);
    let mut s = clock.open(&temp);
    assert_eq!(
        publish(&mut s, &frontend, "two", "done", &writes).unwrap(),
        second
    );
    assert!(matches!(
        publish(&mut s, &frontend, "two", "done", &[]),
        Err(Error::Rejected(Rejection::RequestConflict))
    ));
    let package = claim(&mut s, "three", "package");
    assert_eq!(package.binding.task_id, d);
    assert_eq!(package.snapshot_id, s3);
    assert_eq!(package.artifacts[0].base_revision.as_deref(), Some("B1"));
    assert_eq!(package.artifacts[1].base_revision.as_deref(), Some("C1"));
    assert_eq!(package.inputs.len(), 2);
    let read = publish(&mut s, &package, "three", "end", &[]).unwrap();
    assert_eq!(read.integrated_revision.as_deref(), Some(s3.as_str()));
    assert_eq!(s.project_status(admin("status")).unwrap().graph_version, 3);
    assert_eq!(
        s.claim_task(slave("idle", "done")).unwrap(),
        Claim::Complete
    );
    let job = s.start_maintenance("survey").unwrap().unwrap();
    let execution = job
        .input()
        .executions
        .iter()
        .find(|e| e.task_id == c)
        .unwrap();
    assert_eq!(execution.snapshot_id.as_deref(), Some(s1.as_str()));
    assert_eq!(execution.integrated_revision.as_deref(), Some(s3.as_str()));
    drop(s);
    let db = rusqlite::Connection::open(&temp).unwrap();
    let count: i64 = db
        .query_row("SELECT count(*) FROM integration_snapshots", [], |r| {
            r.get(0)
        })
        .unwrap();
    assert_eq!(count, 3);
}

#[test]
fn one_conflicting_base_withholds_every_change_and_retry_takes_a_fresh_snapshot() {
    let mut s = Clock::default().open(":memory:");
    s.configure_project("survey", &[source("api", "A1"), csv()])
        .unwrap();
    task(&mut s, "first", &[("counts", Access::Write)], &[]);
    let target = task(
        &mut s,
        "other",
        &[("api", Access::Write), ("counts", Access::Write)],
        &[],
    );
    let next = add(&mut s, "consumer", b"0", &[&target]);
    let winner = claim(&mut s, "one", "one");
    let other = claim(&mut s, "two", "two");
    let first = publish(
        &mut s,
        &winner,
        "one",
        "done",
        &[change(&winner, "counts", "r1")],
    )
    .unwrap();
    let changes = [change(&other, "api", "A2"), change(&other, "counts", "r2")];
    let conflict = publish(&mut s, &other, "two", "done", &changes).unwrap();
    assert_eq!(conflict.status, Status::Pending);
    assert!(conflict.integrated_revision.is_none());
    assert_eq!(
        s.schedule("survey").unwrap().node(&next).unwrap().remaining,
        1
    );
    let retry = claim(&mut s, "three", "retry");
    assert_eq!(retry.binding.task_id, target);
    assert_eq!(retry.snapshot_id, first.integrated_revision.unwrap());
    assert!(
        retry
            .last_failure
            .as_ref()
            .unwrap()
            .reason
            .contains("counts")
    );
    assert_eq!(retry.artifacts[0].base_revision.as_deref(), Some("A1"));
    assert_eq!(retry.artifacts[1].base_revision.as_deref(), Some("r1"));
    assert_eq!(
        publish(&mut s, &other, "two", "done", &changes).unwrap(),
        conflict
    );
    assert!(matches!(
        publish(&mut s, &other, "two", "late", &changes),
        Err(Error::Rejected(Rejection::LeaseLost))
    ));
    let committed = publish(
        &mut s,
        &retry,
        "three",
        "ok",
        &[change(&retry, "api", "A2"), change(&retry, "counts", "r3")],
    )
    .unwrap();
    let consumer = claim(&mut s, "one", "next");
    assert_eq!(consumer.binding.task_id, next);
    assert_eq!(consumer.inputs[&target], b"true");
    assert_eq!(consumer.snapshot_id, committed.integrated_revision.unwrap());
}

#[test]
fn a_conflict_on_the_last_attempt_is_reviewable_after_restart() {
    let temp = tempfile::NamedTempFile::new().unwrap();
    let open = || {
        Store::open_with_clock(
            &temp,
            LeasePolicy {
                max_attempts: 1,
                duration_ms: 100,
            },
            || 0,
        )
        .unwrap()
    };
    let mut s = open();
    s.configure_project("survey", &[csv()]).unwrap();
    task(&mut s, "winner", &[("counts", Access::Write)], &[]);
    let loser = task(&mut s, "loser", &[("counts", Access::Write)], &[]);
    let a = claim(&mut s, "one", "claim");
    let b = claim(&mut s, "two", "claim");
    publish(&mut s, &a, "one", "publish", &[change(&a, "counts", "r1")]).unwrap();
    let failed = publish(&mut s, &b, "two", "publish", &[change(&b, "counts", "r2")]).unwrap();
    assert_eq!(failed.status, Status::Failed);
    drop(s);
    let mut s = open();
    let list = s.list_failed_tasks(admin("failed")).unwrap();
    assert_eq!(list.len(), 1);
    assert_eq!(list[0].task_id, loser);
    assert!(list[0].failure.reason.contains("conflict"));
    assert_eq!(list[0].attempts_used, 1);
    assert_eq!(list[0].failure.help_request, None);
}

#[test]
fn invalid_updates_preserve_the_lease_and_cannot_escape_path_grants() {
    let mut s = Clock::default().open(":memory:");
    s.configure_project("survey", &[source("api", "A1"), csv()])
        .unwrap();
    s.add_task(
        admin("scoped"),
        &NewTask {
            payload: b"null".to_vec(),
            depends_on: vec![],
            scope: vec![
                Grant {
                    id: "api".into(),
                    access: Access::Write,
                    paths: vec!["src".into()],
                },
                Grant {
                    id: "counts".into(),
                    access: Access::Read,
                    paths: vec![],
                },
            ],
        },
    )
    .unwrap();
    let a = claim(&mut s, "one", "claim");
    let mut valid = change(&a, "api", "A2");
    valid.paths = vec!["src/books.rs".into()];
    for (index, paths) in [
        vec![],
        vec!["src2/books.rs"],
        vec!["src/../outside"],
        vec!["src/f", "docs"],
    ]
    .into_iter()
    .enumerate()
    {
        let mut bad = valid.clone();
        bad.paths = paths.into_iter().map(String::from).collect();
        assert!(matches!(
            publish(&mut s, &a, "one", &format!("bad-{index}"), &[bad]),
            Err(Error::Rejected(Rejection::InvalidScope))
        ));
    }
    assert!(matches!(
        publish(&mut s, &a, "one", "readonly", &[change(&a, "counts", "r1")]),
        Err(Error::Rejected(Rejection::InvalidScope))
    ));
    assert!(matches!(
        publish(
            &mut s,
            &a,
            "one",
            "duplicate",
            &[valid.clone(), valid.clone()]
        ),
        Err(Error::Rejected(Rejection::InvalidRevision))
    ));
    let mut invalid = valid.clone();
    invalid.base_revision = None;
    assert!(matches!(
        publish(&mut s, &a, "one", "wrong-base", &[invalid]),
        Err(Error::Rejected(Rejection::WrongSnapshot))
    ));
    let mut invalid = valid.clone();
    invalid.uri = "file:///other.git".into();
    assert!(matches!(
        publish(&mut s, &a, "one", "wrong-uri", &[invalid]),
        Err(Error::Rejected(Rejection::InvalidRevision))
    ));
    let failure = Outcome::Failure {
        reason: "invalid".into(),
        help_request: None,
    };
    assert!(matches!(
        s.deliver_task(slave("one", "missing"), &a.binding, &failure),
        Err(Error::Rejected(Rejection::WrongSnapshot))
    ));
    assert!(matches!(
        s.deliver_with(
            slave("one", "invalid-fields"),
            &a.binding,
            &failure,
            &DeliveryExtras {
                snapshot_id: Some(a.snapshot_id.clone()),
                artifacts: vec![valid.clone()],
                ..Default::default()
            }
        ),
        Err(Error::Rejected(Rejection::InvalidDelivery))
    ));
    let mut wrong = DeliveryExtras {
        snapshot_id: Some("other".into()),
        ..Default::default()
    };
    assert!(matches!(
        s.deliver_with(slave("one", "wrong-snapshot"), &a.binding, &failure, &wrong),
        Err(Error::Rejected(Rejection::WrongSnapshot))
    ));
    wrong.snapshot_id = Some(a.snapshot_id.clone());
    assert!(matches!(
        s.deliver_with(slave("one", "wrong-snapshot"), &a.binding, &failure, &wrong),
        Err(Error::Rejected(Rejection::RequestConflict))
    ));
    assert_eq!(claim(&mut s, "one", "valid"), a);
    assert_eq!(
        publish(&mut s, &a, "one", "corrected", &[valid])
            .unwrap()
            .status,
        Status::Done
    );
}

#[test]
fn a_late_database_error_rolls_back_snapshot_result_receipt_and_release() {
    let temp = tempfile::NamedTempFile::new().unwrap();
    let clock = Clock::default();
    let mut s = clock.open(&temp);
    let before = s.configure_project("survey", &[csv()]).unwrap();
    let id = task(&mut s, "file", &[("counts", Access::Write)], &[]);
    let next = add(&mut s, "consumer", b"true", &[&id]);
    let a = claim(&mut s, "one", "a");
    let changes = [change(&a, "counts", "r1")];
    drop(s);
    rusqlite::Connection::open(&temp)
        .unwrap()
        .execute_batch(
            "CREATE TRIGGER fail BEFORE INSERT ON receipts WHEN NEW.method='DeliverTask'
         BEGIN SELECT RAISE(ABORT,'storage unavailable'); END;",
        )
        .unwrap();
    let mut s = clock.open(&temp);
    assert!(matches!(
        publish(&mut s, &a, "one", "publish", &changes),
        Err(Error::Database(_))
    ));
    assert_eq!(
        s.schedule("survey").unwrap().node(&next).unwrap().remaining,
        1
    );
    assert_eq!(s.configure_project("survey", &[]).unwrap(), before);
    let job = s.start_maintenance("survey").unwrap().unwrap();
    assert_eq!(job.input().graph.artifacts["counts"].revision, None);
    assert_eq!(job.input().graph.tasks[&id].outputs, None);
    drop(s);
    rusqlite::Connection::open(&temp)
        .unwrap()
        .execute_batch("DROP TRIGGER fail")
        .unwrap();
    let mut s = clock.open(&temp);
    assert_eq!(claim(&mut s, "one", "a"), a);
    let receipt = publish(&mut s, &a, "one", "publish", &changes).unwrap();
    assert_eq!(receipt.status, Status::Done);
    assert_ne!(receipt.integrated_revision, Some(before));
    assert_eq!(claim(&mut s, "two", "fresh").binding.task_id, next);
}

#[test]
fn a_new_file_version_cannot_rebind_any_earlier_revision_or_reuse_its_location() {
    let mut s = Clock::default().open(":memory:");
    let file = Artifact {
        revision: Some("r0".into()),
        uri: Some("file:///shared/counts/r0.csv".into()),
        ..csv()
    };
    s.configure_project("survey", &[file]).unwrap();
    for index in 1..=3 {
        task(
            &mut s,
            &format!("task{index}"),
            &[("counts", Access::Write)],
            &[],
        );
        let active = claim(&mut s, "runner", &format!("claim{index}"));
        let valid = change(&active, "counts", &format!("r{index}"));
        for earlier in 0..index {
            let old = change(&active, "counts", &format!("r{earlier}"));
            let wrong_uri = ArtifactChange {
                uri: old.uri.clone(),
                ..valid.clone()
            };
            let wrong_id = ArtifactChange {
                result_revision: old.result_revision,
                ..valid.clone()
            };
            for (i, bad) in [wrong_uri, wrong_id].into_iter().enumerate() {
                assert!(matches!(
                    publish(
                        &mut s,
                        &active,
                        "runner",
                        &format!("bad{index}-{earlier}-{i}"),
                        &[bad]
                    ),
                    Err(Error::Rejected(Rejection::InvalidRevision))
                ));
            }
        }
        publish(
            &mut s,
            &active,
            "runner",
            &format!("publish{index}"),
            &[valid],
        )
        .unwrap();
    }
}

#[test]
fn invalid_file_metadata_wins_over_a_racing_write_on_either_resource() {
    for rival in ["api", "counts"] {
        let mut s = Clock::default().open(":memory:");
        s.configure_project("survey", &[csv(), source("api", "A1")])
            .unwrap();
        task(&mut s, "initial", &[("counts", Access::Write)], &[]);
        let init = claim(&mut s, "init", "init");
        publish(
            &mut s,
            &init,
            "init",
            "init",
            &[change(&init, "counts", "r0")],
        )
        .unwrap();
        task(&mut s, "rival", &[(rival, Access::Write)], &[]);
        task(
            &mut s,
            "both",
            &[("api", Access::Write), ("counts", Access::Write)],
            &[],
        );
        let first = claim(&mut s, "one", "claim");
        let both = claim(&mut s, "two", "claim");
        publish(
            &mut s,
            &first,
            "one",
            "rival",
            &[change(&first, rival, "winner")],
        )
        .unwrap();
        let api = change(&both, "api", "A2");
        let mut counts = change(&both, "counts", "r1");
        counts.uri = "file:///shared/counts/r0.csv".into();
        assert!(matches!(
            publish(&mut s, &both, "two", "invalid", &[api.clone(), counts]),
            Err(Error::Rejected(Rejection::InvalidRevision))
        ));
        assert_eq!(claim(&mut s, "two", "still-running"), both);
        let corrected = publish(
            &mut s,
            &both,
            "two",
            "corrected",
            &[api, change(&both, "counts", "r1")],
        )
        .unwrap();
        assert_eq!(corrected.status, Status::Pending);
    }
}

#[test]
fn a_mapping_invented_by_a_concurrent_creator_is_a_real_conflict() {
    let mut s = Clock::default().open(":memory:");
    s.configure_project("survey", &[csv()]).unwrap();
    for id in ["first", "second"] {
        task(&mut s, id, &[("counts", Access::Write)], &[]);
    }
    let a = claim(&mut s, "a", "get");
    let b = claim(&mut s, "b", "get");
    publish(&mut s, &a, "a", "done", &[change(&a, "counts", "r1")]).unwrap();
    let mut later = change(&b, "counts", "r1");
    later.uri = "file:///shared/counts/other.csv".into();
    let conflict = publish(&mut s, &b, "b", "done", &[later]).unwrap();
    assert_eq!(conflict.status, Status::Pending);
    let retry = claim(&mut s, "b", "retry");
    assert_ne!(retry.binding.lease_id, b.binding.lease_id);
    assert_eq!(retry.artifacts[0].base_revision.as_deref(), Some("r1"));
}

#[test]
fn only_a_referenced_revision_change_expires_maintenance() {
    for referenced in [true, false] {
        let mut s = Clock::default().open(":memory:");
        s.configure_project("survey", &[source("api", "A1"), csv()])
            .unwrap();
        task(&mut s, "count", &[("counts", Access::Write)], &[]);
        let leaf = add(&mut s, "old", b"0", &[]);
        let a = claim(&mut s, "one", "claim");
        let job = s.start_maintenance("survey").unwrap().unwrap();
        publish(&mut s, &a, "one", "publish", &[change(&a, "counts", "r1")]).unwrap();
        let proposal = MaintenanceProposal {
            operations: vec![Operation::RemoveNode {
                task_id: leaf.clone(),
            }],
            artifacts: vec![if referenced { "counts" } else { "api" }.into()],
            ..Default::default()
        };
        let result = s.finish_maintenance(&job, Some(&proposal)).unwrap();
        if referenced {
            assert_eq!(
                result,
                MaintenanceResult::Discarded(Rejection::StaleArtifact)
            );
            assert_eq!(
                s.schedule("survey").unwrap().next_ready(),
                Some(leaf.as_str())
            );
        } else {
            assert!(matches!(result, MaintenanceResult::Applied { .. }));
            assert!(s.schedule("survey").unwrap().next_ready().is_none());
        }
    }
}

#[test]
fn an_existing_file_revision_can_be_restored_at_its_original_location() {
    let mut s = Clock::default().open(":memory:");
    s.configure_project("survey", &[csv()]).unwrap();
    for (i, rev) in ["r1", "r2", "r1"].iter().enumerate() {
        task(
            &mut s,
            &format!("writer{i}"),
            &[("counts", Access::Write)],
            &[],
        );
        let a = claim(&mut s, "one", &format!("claim{i}"));
        let delivered = publish(
            &mut s,
            &a,
            "one",
            &format!("commit{i}"),
            &[change(&a, "counts", rev)],
        )
        .unwrap();
        assert_eq!(delivered.status, Status::Done);
    }
    task(&mut s, "reader", &[("counts", Access::Read)], &[]);
    let a = claim(&mut s, "one", "read");
    assert_eq!(a.artifacts[0].base_revision.as_deref(), Some("r1"));
    assert_eq!(
        a.artifacts[0].uri.as_deref(),
        Some("file:///shared/counts/r1.csv")
    );
    let mut wrong = change(&a, "counts", "r3");
    wrong.base_revision = None;
    assert!(matches!(
        publish(&mut s, &a, "one", "bad", &[wrong]),
        Err(Error::Rejected(Rejection::InvalidScope))
    ));
}

#[test]
fn a_worker_cannot_choose_a_repository_for_an_unpublished_git_artifact() {
    let mut s = Clock::default().open(":memory:");
    s.configure_project(
        "survey",
        &[Artifact {
            id: "repo".into(),
            kind: ArtifactKind::Git,
            revision: None,
            uri: None,
        }],
    )
    .unwrap();
    task(&mut s, "writer", &[("repo", Access::Write)], &[]);
    let a = claim(&mut s, "one", "claim");
    let untrusted = ArtifactChange {
        id: "repo".into(),
        base_revision: None,
        result_revision: "head".into(),
        uri: "file:///other.git".into(),
        paths: vec![],
    };
    assert!(matches!(
        publish(&mut s, &a, "one", "bad", &[untrusted]),
        Err(Error::Rejected(Rejection::InvalidRevision))
    ));
    assert_eq!(a, claim(&mut s, "one", "same"));
}
