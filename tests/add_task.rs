use rusqlite::Connection;
use swarmit::schedule::Status;
use swarmit::store::*;

fn admin(request_id: &str) -> Call<'_> {
    Call {
        project: "survey",
        caller: "owner",
        role: Role::Admin,
        request_id,
    }
}

fn task(payload: &[u8]) -> NewTask {
    NewTask {
        payload: payload.into(),
        depends_on: vec![],
        scope: vec![],
    }
}

#[test]
fn json_is_opaque_and_retained_byte_for_byte() {
    let file = tempfile::NamedTempFile::new().unwrap();
    let mut store = Store::open(file.path()).unwrap();
    let values: &[&[u8]] = &[
        br#"{"status":"DONE","depends_on":["x"],"scope":true}"#,
        b" [1, 2] ",
        br#""hello""#,
        b"9007199254740993",
        b"1e1000",
        b"true",
        b"null",
    ];
    for (i, value) in values.iter().enumerate() {
        let created = store.add_task(admin(&i.to_string()), &task(value)).unwrap();
        assert_eq!(created.status, Status::Pending);
        assert!(
            store
                .schedule("survey")
                .unwrap()
                .node(&created.task_id)
                .unwrap()
                .dependencies
                .is_empty()
        );
    }
    drop(store);
    let db = Connection::open(file.path()).unwrap();
    let stored = db
        .prepare("SELECT payload FROM tasks ORDER BY creation_order")
        .unwrap()
        .query_map([], |r| r.get::<_, Vec<u8>>(0))
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap();
    assert_eq!(stored, values);
}

#[test]
fn streamed_fingerprints_match_existing_receipts_across_buffer_boundaries() {
    use sha2::{Digest, Sha256};
    let file = tempfile::NamedTempFile::new().unwrap();
    let mut store = Store::open(file.path()).unwrap();
    let value = task(format!("  \"{}\"\n", "测试".repeat(8192)).as_bytes());
    let created = store.add_task(admin("large"), &value).unwrap();
    drop(store);
    let db = Connection::open(file.path()).unwrap();
    let stored: Vec<u8> = db
        .query_row(
            "SELECT fingerprint FROM receipts WHERE method='AddTask' AND request_id='large'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(
        stored,
        Sha256::digest(serde_json::to_vec(&value).unwrap()).as_slice()
    );
    drop(db);
    let mut store = Store::open(file.path()).unwrap();
    assert_eq!(store.add_task(admin("large"), &value).unwrap(), created);
}

#[test]
fn replay_survives_restart_and_checks_current_permissions_first() {
    let file = tempfile::NamedTempFile::new().unwrap();
    let mut store = Store::open(file.path()).unwrap();
    let root = store.add_task(admin("root"), &task(b"null")).unwrap();
    let mut child = task(b"true");
    child.depends_on.push(root.task_id.clone());
    let created = store.add_task(admin("child"), &child).unwrap();
    drop(store);
    let mut store = Store::open(file.path()).unwrap();
    assert_eq!(store.add_task(admin("child"), &child).unwrap(), created);
    let demoted = Call {
        role: Role::Member,
        ..admin("child")
    };
    assert!(matches!(
        store.add_task(demoted, &child),
        Err(Error::Forbidden)
    ));
    child.payload.push(b' ');
    assert!(matches!(
        store.add_task(admin("child"), &child),
        Err(Error::Rejected(Rejection::RequestConflict))
    ));
    let schedule = store.schedule("survey").unwrap();
    assert_eq!(schedule.next_ready(), Some(root.task_id.as_str()));
    assert_eq!(schedule.node(&created.task_id).unwrap().remaining, 1);
    drop(store);
    let db = Connection::open(file.path()).unwrap();
    let versions: (i64, i64) = db
        .query_row(
            "SELECT graph_version, (SELECT count(*) FROM tasks) FROM projects",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    assert_eq!(versions, (2, 2));
}

#[test]
fn bad_json_is_rejected_and_rejections_are_durable() {
    let file = tempfile::NamedTempFile::new().unwrap();
    let mut store = Store::open(file.path()).unwrap();
    let invalid: &[&[u8]] = &[
        b"",
        b"  ",
        b"{} []",
        b"[1,]",
        b"\"\xff\"",
        b"01",
        b"1.",
        b"{",
        b"\0",
    ];
    for (i, value) in invalid.iter().enumerate() {
        assert!(matches!(
            store.add_task(admin(&i.to_string()), &task(value)),
            Err(Error::Rejected(Rejection::InvalidPayload))
        ));
    }
    drop(store);
    let mut store = Store::open(file.path()).unwrap();
    assert!(matches!(
        store.add_task(admin("0"), &task(b"null")),
        Err(Error::Rejected(Rejection::RequestConflict))
    ));
    assert!(store.schedule("survey").is_none());
}

#[test]
fn projects_callers_and_dependencies_are_isolated() {
    let mut store = Store::open(":memory:").unwrap();
    let root = store.add_task(admin("a"), &task(b"0")).unwrap();
    let other = Call {
        project: "other",
        ..admin("a")
    };
    let mut child = task(b"1");
    child.depends_on.push(root.task_id.clone());
    assert!(matches!(
        store.add_task(other, &child),
        Err(Error::Rejected(Rejection::MissingPrerequisite(_)))
    ));
    assert!(store.schedule("other").is_none());
    let second = Call {
        caller: "another",
        ..admin("a")
    };
    assert_ne!(store.add_task(second, &task(b"0")).unwrap(), root);
    child.depends_on.push(root.task_id);
    assert!(matches!(
        store.add_task(admin("dup"), &child),
        Err(Error::Rejected(Rejection::DuplicatePrerequisite(_)))
    ));
    let mut unknown = task(b"null");
    unknown.scope.push(Grant {
        id: "missing".into(),
        access: Access::Read,
        paths: vec![],
    });
    assert!(matches!(
        store.add_task(admin("scope"), &unknown),
        Err(Error::Rejected(Rejection::InvalidScope))
    ));
}

#[test]
fn receipt_write_failure_rolls_back_everything_and_allows_retry() {
    let file = tempfile::NamedTempFile::new().unwrap();
    drop(Store::open(file.path()).unwrap());
    Connection::open(file.path()).unwrap().execute_batch(
        "CREATE TRIGGER fail BEFORE INSERT ON receipts BEGIN SELECT RAISE(ABORT, 'disk failure'); END;"
    ).unwrap();
    let mut store = Store::open(file.path()).unwrap();
    assert!(matches!(
        store.add_task(admin("r"), &task(b"1")),
        Err(Error::Database(_))
    ));
    assert!(store.schedule("survey").is_none());
    drop(store);
    let db = Connection::open(file.path()).unwrap();
    db.execute_batch("DROP TRIGGER fail").unwrap();
    drop(db);
    let mut store = Store::open(file.path()).unwrap();
    assert!(store.schedule("survey").is_none());
    let root = store.add_task(admin("r"), &task(b"1")).unwrap();
    assert_eq!(
        store.schedule("survey").unwrap().next_ready(),
        Some(root.task_id.as_str())
    );
}

#[test]
fn rejected_request_stays_rejected_after_an_artifact_is_registered() {
    let file = tempfile::NamedTempFile::new().unwrap();
    let mut store = Store::open(file.path()).unwrap();
    let mut scoped = task(b"null");
    scoped.scope.push(Grant {
        id: "responses".into(),
        access: Access::Read,
        paths: vec!["raw/data.csv".into()],
    });
    scoped.scope.push(Grant {
        id: "responses".into(),
        access: Access::Write,
        paths: vec!["clean/data.csv".into()],
    });
    assert!(matches!(
        store.add_task(admin("first"), &scoped),
        Err(Error::Rejected(Rejection::InvalidScope))
    ));
    store
        .configure_project(
            "survey",
            &[Artifact {
                id: "responses".into(),
                kind: ArtifactKind::Git,
                revision: Some("A1".into()),
                uri: Some("file:///shared/responses.git".into()),
            }],
        )
        .unwrap();
    drop(store);
    let mut store = Store::open(file.path()).unwrap();
    assert!(matches!(
        store.add_task(admin("first"), &scoped),
        Err(Error::Rejected(Rejection::InvalidScope))
    ));
    let added = store.add_task(admin("fresh"), &scoped).unwrap();
    assert_eq!(
        store.schedule("survey").unwrap().next_ready(),
        Some(added.task_id.as_str())
    );
    for invalid in ["../other", ".git", "raw/.GiT/config", "./data", "a//b"] {
        scoped.scope[1].paths = vec![invalid.into()];
        assert!(matches!(
            store.add_task(admin(invalid), &scoped),
            Err(Error::Rejected(Rejection::InvalidScope))
        ));
    }
}

#[test]
fn retired_tasks_cannot_be_used_as_prerequisites_after_restart() {
    let file = tempfile::NamedTempFile::new().unwrap();
    let mut store = Store::open(file.path()).unwrap();
    let a = store.add_task(admin("a"), &task(b"0")).unwrap();
    let b = store.add_task(admin("b"), &task(b"1")).unwrap();
    drop(store);
    let db = Connection::open(file.path()).unwrap();
    db.execute(
        "UPDATE tasks SET status='DELETED' WHERE task_id=?1",
        [&a.task_id],
    )
    .unwrap();
    db.execute(
        "UPDATE tasks SET status='REPLACED' WHERE task_id=?1",
        [&b.task_id],
    )
    .unwrap();
    drop(db);
    let mut store = Store::open(file.path()).unwrap();
    for id in [a.task_id, b.task_id] {
        let mut child = task(b"2");
        child.depends_on.push(id.clone());
        assert!(matches!(store.add_task(admin(&id), &child),
            Err(Error::Rejected(Rejection::MissingPrerequisite(missing))) if missing == id));
    }
    assert_eq!(store.schedule("survey").unwrap().next_ready(), None);
}

#[test]
fn optional_names_are_public_bounded_and_do_not_change_legacy_receipts() {
    let file = tempfile::NamedTempFile::new().unwrap();
    let mut s = Store::open(file.path()).unwrap();
    let body = task(br#"{"private":"sensitive instructions"}"#);
    let original = s.add_task(admin("original"), &body).unwrap();
    drop(s);
    // Reopen a database without the optional names table.
    Connection::open(file.path())
        .unwrap()
        .execute("DROP TABLE task_names", [])
        .unwrap();
    let mut s = Store::open(file.path()).unwrap();
    assert_eq!(s.add_task(admin("original"), &body).unwrap(), original);
    for (i, name) in ["", "  ", "one\ntwo", &"项".repeat(121)]
        .into_iter()
        .enumerate()
    {
        assert!(matches!(
            s.add_named_task(admin(&i.to_string()), &body, Some(name)),
            Err(Error::Rejected(Rejection::InvalidName))
        ));
    }
    let name = "项".repeat(120);
    let named = s
        .add_named_task(admin("named"), &body, Some(&name))
        .unwrap();
    assert!(matches!(
        s.add_task(admin("named"), &body),
        Err(Error::Rejected(Rejection::RequestConflict))
    ));
    s.delete_task(admin("remove"), &named.task_id, None)
        .unwrap();
    drop(s);
    let mut s = Store::open(file.path()).unwrap();
    let status = s
        .project_status(Call {
            role: Role::Member,
            ..admin("read")
        })
        .unwrap();
    assert_eq!(status.tasks.len(), 2);
    assert!(status.tasks[0].name.is_none());
    assert_eq!(status.tasks[1].status, Status::Deleted);
    assert_eq!(status.tasks[1].name.as_ref(), Some(&name));
    assert!(
        !serde_json::to_string(&status)
            .unwrap()
            .contains("sensitive")
    );
    assert_eq!(
        s.get_task(admin("show"), &named.task_id).unwrap().name,
        Some(name)
    );
}
