mod common;

use common::*;
use swarmit::store::*;

fn file(id: &str, revision: Option<&str>) -> Artifact {
    Artifact {
        id: id.into(),
        kind: ArtifactKind::File,
        revision: revision.map(Into::into),
        uri: revision.map(|r| format!("file:///shared/{id}/{r}.csv")),
    }
}

fn repo(id: &str, revision: &str) -> Artifact {
    Artifact {
        id: id.into(),
        kind: ArtifactKind::Git,
        revision: Some(revision.into()),
        uri: Some(format!("file:///shared/{id}.git")),
    }
}

fn grant(id: &str, access: Access) -> Grant {
    Grant {
        id: id.into(),
        access,
        paths: vec![],
    }
}

fn task(scope: Vec<Grant>) -> NewTask {
    NewTask {
        payload: br#"{"read":"other","uri":"file:///shared/private.csv"}"#.to_vec(),
        scope,
        depends_on: vec![],
    }
}

#[test]
fn a_lease_pins_only_granted_inputs_and_replay_never_follows_a_new_head() {
    let temp = tempfile::NamedTempFile::new().unwrap();
    let clock = Clock::default();
    let mut s = clock.open(&temp);
    let seeds = [
        file("responses", Some("r1")),
        file("counts", None),
        repo("other", "other1"),
    ];
    let s1 = s.configure_project("survey", &seeds).unwrap();
    assert_eq!(s.configure_project("survey", &seeds).unwrap(), s1);
    let scope = vec![
        grant("responses", Access::Read),
        grant("counts", Access::Read),
        grant("counts", Access::Write),
    ];
    s.add_task(admin("count"), &task(scope.clone())).unwrap();
    let a = claim(&mut s, "one", "first");
    assert_eq!(a.snapshot_id, s1);
    assert_eq!(a.scope, scope);
    assert_eq!(
        a.artifacts,
        [
            PinnedArtifact {
                id: "responses".into(),
                kind: ArtifactKind::File,
                base_revision: Some("r1".into()),
                uri: Some("file:///shared/responses/r1.csv".into())
            },
            PinnedArtifact {
                id: "counts".into(),
                kind: ArtifactKind::File,
                base_revision: None,
                uri: None
            },
        ]
    );
    let s2 = s
        .configure_project("survey", &[repo("library", "A1")])
        .unwrap();
    assert_ne!(s2, s1);
    assert_eq!(claim(&mut s, "one", "retry"), a);
    drop(s);
    let mut s = clock.open(&temp);
    assert_eq!(claim(&mut s, "one", "first"), a);
    assert_eq!(s.configure_project("survey", &seeds).unwrap(), s2);
    clock.set(100);
    let b = claim(&mut s, "two", "expired");
    assert_eq!(b.snapshot_id, s2);
    assert_ne!(b.binding.lease_id, a.binding.lease_id);
    assert_eq!(b.artifacts, a.artifacts);
    assert_eq!(
        s.project_status(admin("current"), None)
            .unwrap()
            .graph_version,
        1
    );
}

#[test]
fn a_configuration_error_rolls_back_other_additions_and_never_changes_existing_sources() {
    let mut s = Clock::default().open(":memory:");
    let original = repo("backend", "A1");
    let head = s
        .configure_project("survey", std::slice::from_ref(&original))
        .unwrap();
    let mut invalid = file("data", Some("r1"));
    invalid.uri = None;
    for incorrect in [
        vec![invalid],
        vec![file("invalid\0id", None)],
        vec![repo("backend", "B1")],
        vec![file("backend", Some("A1"))],
        vec![file("new", None), file("new", None)],
    ] {
        let mut batch = vec![file("frontend", None)];
        batch.extend(incorrect);
        assert!(matches!(
            s.configure_project("survey", &batch),
            Err(Error::Rejected(Rejection::InvalidArtifact))
        ));
        assert_eq!(s.configure_project("survey", &[]).unwrap(), head);
    }
    let job = s.start_maintenance("survey").unwrap().unwrap();
    assert_eq!(job.input().graph.artifacts.len(), 1);
    assert_eq!(
        job.input().graph.artifacts["backend"].kind,
        ArtifactKind::Git
    );
    s.finish_maintenance(&job, None).unwrap();
    s.add_task(admin("no-scope"), &task(vec![])).unwrap();
    assert!(claim(&mut s, "one", "root").artifacts.is_empty());
    s.configure_project("other", &[file("frontend", None)])
        .unwrap();
    assert!(matches!(
        s.add_task(admin("other"), &task(vec![grant("frontend", Access::Read)])),
        Err(Error::Rejected(Rejection::InvalidScope))
    ));
}

#[test]
fn a_scoped_file_cannot_silently_widen_a_partial_grant() {
    let mut s = Clock::default().open(":memory:");
    s.configure_project("survey", &[file("file", Some("r1")), repo("repo", "A1")])
        .unwrap();
    let mut part = grant("file", Access::Write);
    part.paths = vec!["part".into()];
    assert!(matches!(
        s.add_task(
            admin("file"),
            &task(vec![grant("file", Access::Read), part.clone()])
        ),
        Err(Error::Rejected(Rejection::InvalidScope))
    ));
    part.id = "repo".into();
    s.add_task(admin("repo"), &task(vec![part])).unwrap();
    let worker = claim(&mut s, "one", "repo");
    assert_eq!(worker.artifacts[0].kind, ArtifactKind::Git);
    assert_eq!(worker.artifacts[0].base_revision.as_deref(), Some("A1"));
}

#[test]
fn a_failed_pin_leaves_the_ready_head_and_attempt_budget_untouched() {
    let temp = tempfile::NamedTempFile::new().unwrap();
    let clock = Clock::default();
    let mut s = clock.open(&temp);
    let id = add(&mut s, "task", b"1", &[]);
    drop(s);
    rusqlite::Connection::open(&temp)
        .unwrap()
        .execute_batch(
            "CREATE TRIGGER fail BEFORE INSERT ON attempt_snapshots
         BEGIN SELECT RAISE(ABORT,'storage unavailable'); END;",
        )
        .unwrap();
    let mut s = clock.open(&temp);
    assert!(matches!(
        s.claim_task(slave("one", "claim")),
        Err(Error::Database(_))
    ));
    assert_eq!(
        s.schedule("survey").unwrap().next_ready(),
        Some(id.as_str())
    );
    drop(s);
    let db = rusqlite::Connection::open(&temp).unwrap();
    let attempts: i64 = db
        .query_row("SELECT count(*) FROM attempts", [], |r| r.get(0))
        .unwrap();
    assert_eq!(attempts, 0);
    db.execute_batch("DROP TRIGGER fail").unwrap();
    drop(db);
    let mut s = clock.open(&temp);
    assert_eq!(claim(&mut s, "one", "claim").binding.task_id, id);
}

#[test]
fn upgrade_only_backfills_unversioned_attempts_and_never_repins_a_missing_record() {
    let temp = tempfile::NamedTempFile::new().unwrap();
    let clock = Clock::default();
    let mut s = clock.open(&temp);
    add(&mut s, "task", b"1", &[]);
    let before = claim(&mut s, "one", "claim");
    drop(s);
    rusqlite::Connection::open(&temp).unwrap().execute_batch(
        "DROP TABLE attempt_snapshots; DROP TABLE integration_snapshots; PRAGMA user_version=0;"
    ).unwrap();
    let mut s = clock.open(&temp);
    let upgraded = claim(&mut s, "one", "claim");
    assert_eq!(before.binding, upgraded.binding);
    assert!(upgraded.artifacts.is_empty());
    drop(s);
    rusqlite::Connection::open(&temp)
        .unwrap()
        .execute_batch("DELETE FROM attempt_snapshots")
        .unwrap();
    assert!(matches!(
        Store::open_with_clock(&temp, LeasePolicy::default(), || 0),
        Err(Error::MissingSnapshot)
    ));
}

#[test]
fn a_legacy_repository_needs_its_trusted_kind_before_scoped_leases_can_resume() {
    use std::collections::BTreeMap;
    for live in [true, false] {
        let temp = tempfile::NamedTempFile::new().unwrap();
        let mut s = Store::open(&temp).unwrap();
        let original = repo("backend", "A1");
        s.configure_project("survey", std::slice::from_ref(&original))
            .unwrap();
        let mut read = grant("backend", Access::Read);
        read.paths = vec!["api/books.yaml".into()];
        s.add_task(admin("work"), &task(vec![read.clone()]))
            .unwrap();
        let old = live.then(|| claim(&mut s, "runner", "claim"));
        drop(s);
        rusqlite::Connection::open(&temp)
            .unwrap()
            .execute_batch(
                "DROP TABLE attempt_snapshots;
             DROP TABLE integration_snapshots;
             DROP VIEW current_artifacts;
             DROP TABLE artifact_sources;
             PRAGMA user_version=0;",
            )
            .unwrap();
        assert!(matches!(
            Store::open(&temp),
            Err(Error::MissingSource { .. })
        ));
        let project = |seeds| BTreeMap::from([("survey".into(), seeds)]);
        let wrong_kind = Artifact {
            kind: ArtifactKind::File,
            ..original.clone()
        };
        assert!(matches!(
            Store::open_configured(&temp, LeasePolicy::default(), &project(vec![wrong_kind])),
            Err(Error::Rejected(Rejection::InvalidScope))
        ));
        assert!(matches!(
            Store::open_configured(
                &temp,
                LeasePolicy::default(),
                &project(vec![repo("backend", "wrong")])
            ),
            Err(Error::Rejected(Rejection::InvalidArtifact))
        ));
        let new = file("counts", None);
        let mut s = Store::open_configured(
            &temp,
            LeasePolicy::default(),
            &project(vec![original.clone(), new.clone()]),
        )
        .unwrap();
        let restored = claim(&mut s, "runner", "claim");
        if let Some(old) = old {
            assert_eq!(old.binding, restored.binding);
        }
        assert_eq!(restored.scope, [read]);
        assert_eq!(restored.artifacts.len(), 1);
        assert_eq!(restored.artifacts[0].kind, ArtifactKind::Git);
        assert_eq!(restored.artifacts[0].base_revision.as_deref(), Some("A1"));
        drop(s);
        let db = rusqlite::Connection::open(&temp).unwrap();
        let changes: Vec<u8> = db
            .query_row(
                "SELECT changes FROM integration_snapshots ORDER BY publication_order LIMIT 1",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(
            serde_json::from_slice::<Vec<Artifact>>(&changes).unwrap(),
            [original, new]
        );
    }
}
