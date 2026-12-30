mod common;
use common::*;
use swarmit::schedule::Status;
use swarmit::store::*;

fn child(id: &str, deps: &[&str]) -> ProposedTask {
    ProposedTask {
        id: id.to_owned(),
        name: None,
        task: NewTask {
            depends_on: deps.iter().map(|s| s.to_string()).collect(),
            payload: format!(" \"{id}\" ").into_bytes(),
            scope: vec![],
        },
        options: Default::default(),
    }
}

fn split(
    store: &mut Store,
    binding: &Binding,
    request: &str,
    tasks: Vec<ProposedTask>,
) -> Result<Delivered> {
    store.deliver_task(slave("s", request), binding, &Outcome::Split { tasks })
}

#[test]
fn export_after_a_split_rebuilds_new_prerequisites_before_older_successors() {
    let mut s = Store::open(":memory:").unwrap();
    let parent = add(&mut s, "parent", b"null", &[]);
    let last = add(&mut s, "last", b"42", &[&parent]);
    let work = claim(&mut s, "s", "parent");
    let ids = split(
        &mut s,
        &work.binding,
        "split",
        vec![child("b", &["a"]), child("a", &[])],
    )
    .unwrap()
    .replacements;
    let first = claim(&mut s, "s", "first");
    s.deliver_task(
        slave("s", "ask"),
        &first.binding,
        &Outcome::Failure {
            reason: "source missing".into(),
            help_request: Some("Which source?".into()),
        },
    )
    .unwrap();
    let export = s.export_task(admin("export"), &ids["a"]).unwrap();
    assert_eq!(
        export.add_order,
        [ids["a"].clone(), ids["b"].clone(), last.clone()]
    );
    assert_eq!(export.tasks[2].depends_on, [ids["b"].clone()]);
    assert_eq!(export.tasks[2].node_version, 2);
    assert!(matches!(
        s.export_task(admin("old"), &parent),
        Err(Error::Rejected(Rejection::MissingTask))
    ));

    for (id, task) in export.delete_order.iter().zip(export.tasks.iter().rev()) {
        s.delete_task(admin(id), id, Some(task.node_version))
            .unwrap();
    }
    let mut replacements = std::collections::HashMap::<String, String>::new();
    for task in export.tasks {
        let saved = s
            .add_task(
                admin(&task.task_id),
                &NewTask {
                    payload: task.payload,
                    scope: task.scope,
                    depends_on: task
                        .depends_on
                        .iter()
                        .map(|id| replacements[id].clone())
                        .collect(),
                },
            )
            .unwrap();
        replacements.insert(task.task_id, saved.task_id);
    }
    let new_last = s.get_task(admin("inspect"), &replacements[&last]).unwrap();
    assert_eq!(new_last.depends_on, [replacements[&ids["b"]].clone()]);
}

#[test]
fn out_of_order_split_inherits_current_edges_and_replay_preserves_ids() {
    let file = tempfile::NamedTempFile::new().unwrap();
    let clock = Clock::default();
    let mut store = clock.open(&file);
    let a = add(&mut store, "a", b"0", &[]);
    let b = add(&mut store, "b", b"1", &[&a]);
    let c = add(&mut store, "c", b"2", &[&a]);
    let d = add(&mut store, "d", b"3", &[&b, &c]);
    let root = claim(&mut store, "s", "a");
    success(&mut store, "s", "a", &root, b" 9007199254740993 ");
    let parent = claim(&mut store, "s", "b");
    let other = claim(&mut store, "s2", "c");
    let e = add(&mut store, "e", b"4", &[&b]);
    store
        .renew_lease(slave("s", "renew"), &parent.binding)
        .unwrap();
    let proposal = || vec![child("y", &["x"]), child("x", &[]), child("z", &[])];
    let reply = split(&mut store, &parent.binding, "split", proposal()).unwrap();
    assert_eq!(reply.status, Status::Replaced);
    let ids = &reply.replacements;
    let graph = store.schedule("survey").unwrap();
    assert!(graph.node(&b).is_none());
    assert_eq!(graph.node(&d).unwrap().remaining, 3);
    assert_eq!(graph.node(&e).unwrap().remaining, 2);
    assert_eq!(
        graph.node(&d).unwrap().dependencies,
        [ids["y"].clone(), ids["z"].clone(), c.clone()].into()
    );
    drop(store);
    let mut store = clock.open(&file);
    assert_eq!(
        split(&mut store, &parent.binding, "split", proposal()).unwrap(),
        reply
    );
    let mut altered = proposal();
    altered[0].task.payload.push(b' ');
    assert!(matches!(
        split(&mut store, &parent.binding, "split", altered),
        Err(Error::Rejected(Rejection::RequestConflict))
    ));
    assert!(matches!(
        store.deliver_task(
            slave("s", "late"),
            &parent.binding,
            &Outcome::Success {
                outputs: b"0".into()
            }
        ),
        Err(Error::Rejected(Rejection::LeaseLost))
    ));
    let x = claim(&mut store, "s", "x");
    let z = claim(&mut store, "s3", "z");
    assert_eq!(x.binding.task_id, ids["x"]);
    assert_eq!(z.binding.task_id, ids["z"]);
    assert_eq!(x.inputs, parent.inputs);
    assert_eq!(z.inputs, parent.inputs);
    assert_eq!(x.payload, br#" "x" "#);
    success(&mut store, "s", "x", &x, b"1");
    let y = claim(&mut store, "s", "y");
    assert_eq!(y.inputs, [(ids["x"].clone(), b"1".to_vec())].into());
    success(&mut store, "s", "y", &y, b"2");
    success(&mut store, "s3", "z", &z, b"3");
    assert_eq!(
        store.schedule("survey").unwrap().next_ready(),
        Some(e.as_str())
    );
    success(&mut store, "s2", "c", &other, b"4");
    let joined = claim(&mut store, "s", "d");
    assert_eq!(joined.binding.task_id, d);
    assert_eq!(
        joined.inputs,
        [
            (ids["y"].clone(), b"2".to_vec()),
            (ids["z"].clone(), b"3".to_vec()),
            (c, b"4".to_vec())
        ]
        .into()
    );
    drop(store);
    let db = rusqlite::Connection::open(&file).unwrap();
    let versions: (u64, u64, u64) = db
        .query_row(
            "SELECT graph_version,(SELECT node_version FROM tasks WHERE task_id=?1),
         (SELECT count(*) FROM replacements) FROM projects",
            [e],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .unwrap();
    assert_eq!(versions, (6, 2, 3));
}

#[test]
fn invalid_children_roll_back_every_change_and_leave_the_lease_live() {
    let mut store = Store::open(":memory:").unwrap();
    let root = add(&mut store, "root", b"42", &[]);
    let original = claim(&mut store, "s", "claim");
    let mut malformed = child("bad", &[]);
    malformed.task.payload = b"[1,]".to_vec();
    for (i, (proposal, expected)) in [
        (vec![], Rejection::EmptySplit),
        (
            vec![child("a", &[]), child("a", &[])],
            Rejection::InvalidLocalId("a".into()),
        ),
        (vec![child("a", &[]), malformed], Rejection::InvalidPayload),
        (
            vec![child("a", &[&root])],
            Rejection::MissingPrerequisite(root.clone()),
        ),
        (
            vec![child("a", &["b"]), child("b", &["a"])],
            Rejection::Cycle,
        ),
        (vec![child("a", &["a"])], Rejection::Cycle),
        (
            vec![child("a", &[]), child("b", &["a", "a"])],
            Rejection::DuplicatePrerequisite("a".into()),
        ),
    ]
    .into_iter()
    .enumerate()
    {
        assert!(
            matches!(split(&mut store,&original.binding,&format!("bad-{i}"),proposal),Err(Error::Rejected(e)) if e==expected)
        );
        assert_eq!(claim(&mut store, "s", "claim"), original);
        assert_eq!(store.schedule("survey").unwrap().next_ready(), None);
    }
    let result = split(
        &mut store,
        &original.binding,
        "corrected",
        vec![child("a", &[])],
    )
    .unwrap();
    let single = claim(&mut store, "s", "single");
    assert!(single.inputs.is_empty());
    assert_eq!(single.binding.task_id, result.replacements["a"]);
}

#[test]
fn replacement_references_follow_nested_success_but_not_deletion() {
    for delete in [false, true] {
        let file = tempfile::NamedTempFile::new().unwrap();
        let clock = Clock::default();
        let mut store = clock.open(&file);
        let p = add(&mut store, "p", b"0", &[]);
        let q = add(&mut store, "q", b"1", &[]);
        let parent = add(&mut store, "t", b"2", &[&p, &q]);
        for (name, output) in [("p", b"0"), ("q", b"1")] {
            let a = claim(&mut store, "s", name);
            success(&mut store, "s", name, &a, output);
        }
        let original = claim(&mut store, "s", "t");
        let first = split(
            &mut store,
            &original.binding,
            "split",
            vec![child("one", &[]), child("two", &[])],
        )
        .unwrap();
        let one = claim(&mut store, "s", "one");
        assert_eq!(one.inputs, original.inputs);
        success(&mut store, "s", "one", &one, b"null");
        let two = claim(&mut store, "s", "two");
        assert_eq!(two.inputs, original.inputs);
        let nested = split(
            &mut store,
            &two.binding,
            "split2",
            vec![child("inner", &[])],
        )
        .unwrap();
        drop(store);
        let count = || {
            rusqlite::Connection::open(&file)
                .unwrap()
                .query_row(
                    "SELECT count(*) FROM input_refs WHERE consumer_id IN (?1,?2)",
                    [&parent, &first.replacements["two"]],
                    |r| r.get::<_, u32>(0),
                )
                .unwrap()
        };
        assert_eq!(count(), 4);
        let mut store = clock.open(&file);
        if delete {
            store
                .delete_task(admin("delete"), &nested.replacements["inner"], None)
                .unwrap();
        } else {
            let final_job = claim(&mut store, "s", "inner");
            assert_eq!(final_job.inputs, original.inputs);
            success(&mut store, "s", "inner", &final_job, b"0");
        }
        drop(store);
        assert_eq!(count(), if delete { 4 } else { 0 });
        drop(clock.open(&file));
        assert_eq!(count(), if delete { 4 } else { 0 });
    }
}

#[test]
fn children_cannot_widen_parent_path_or_access() {
    let file = tempfile::NamedTempFile::new().unwrap();
    let mut store = Store::open(&file).unwrap();
    store
        .configure_project(
            "survey",
            &[Artifact {
                id: "repo".into(),
                kind: ArtifactKind::Git,
                revision: Some("A1".into()),
                uri: Some("file:///shared/repo.git".into()),
            }],
        )
        .unwrap();
    let scoped = |access, paths: Vec<&str>| {
        let mut c = child("x", &[]);
        c.task.scope.push(Grant {
            id: "repo".into(),
            access,
            paths: paths.into_iter().map(str::to_owned).collect(),
        });
        c
    };
    let mut parent = scoped(Access::Read, vec!["src"]).task;
    parent
        .scope
        .extend(scoped(Access::Read, vec!["doc"]).task.scope);
    parent
        .scope
        .extend(scoped(Access::Write, vec!["out"]).task.scope);
    store.add_task(admin("a"), &parent).unwrap();
    let task = claim(&mut store, "s", "a");
    for (i, rejected) in [
        scoped(Access::Write, vec!["src"]),
        scoped(Access::Read, vec!["src2"]),
        scoped(Access::Read, vec!["out"]),
        scoped(Access::Read, vec!["src/"]),
        scoped(Access::Read, vec!["src/."]),
        scoped(Access::Read, vec![]),
    ]
    .into_iter()
    .enumerate()
    {
        assert!(matches!(
            split(
                &mut store,
                &task.binding,
                &format!("bad-{i}"),
                vec![rejected]
            ),
            Err(Error::Rejected(Rejection::InvalidScope))
        ));
    }
    let ok = scoped(Access::Read, vec!["src/lib.rs", "doc/index.md"]);
    split(&mut store, &task.binding, "ok", vec![ok.clone()]).unwrap();
    assert_eq!(claim(&mut store, "s", "new").scope, ok.task.scope);
}

#[test]
fn split_receipt_failure_preserves_parent_edges_lease_and_versions() {
    let file = tempfile::NamedTempFile::new().unwrap();
    let clock = Clock::default();
    let mut store = clock.open(&file);
    let root = add(&mut store, "root", b"0", &[]);
    let successor = add(&mut store, "child", b"1", &[&root]);
    let original = claim(&mut store, "s", "start");
    drop(store);
    rusqlite::Connection::open(&file)
        .unwrap()
        .execute_batch(
            "CREATE TRIGGER fail BEFORE INSERT ON receipts WHEN NEW.method='DeliverTask'
         BEGIN SELECT RAISE(ABORT,'failed receipt'); END;",
        )
        .unwrap();
    let mut store = clock.open(&file);
    let proposal = || {
        vec![
            child("writer", &["left", "right"]),
            child("right", &[]),
            child("left", &[]),
        ]
    };
    assert!(matches!(
        split(&mut store, &original.binding, "request", proposal()),
        Err(Error::Database(_))
    ));
    assert_eq!(store.schedule("survey").unwrap().next_ready(), None);
    assert_eq!(
        store
            .schedule("survey")
            .unwrap()
            .node(&successor)
            .unwrap()
            .dependencies,
        [root.clone()].into()
    );
    drop(store);
    let db = rusqlite::Connection::open(&file).unwrap();
    let counts: (u64, u64, u64, u64) = db
        .query_row(
            "SELECT graph_version,(SELECT count(*) FROM tasks),(SELECT count(*) FROM replacements),
         (SELECT node_version FROM tasks WHERE task_id=?1) FROM projects",
            [&successor],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
        )
        .unwrap();
    assert_eq!(counts, (2, 2, 0, 1));
    db.execute_batch("DROP TRIGGER fail").unwrap();
    drop(db);
    let mut store = clock.open(&file);
    assert_eq!(claim(&mut store, "s", "start"), original);
    let reply = split(&mut store, &original.binding, "request", proposal()).unwrap();
    let ids = reply.replacements;
    let graph = store.schedule("survey").unwrap();
    assert_eq!(
        graph.node(&successor).unwrap().dependencies,
        [ids["writer"].clone()].into()
    );
    let right = claim(&mut store, "s", "right");
    let left = claim(&mut store, "s2", "left");
    success(&mut store, "s", "right", &right, b"1");
    assert_eq!(store.schedule("survey").unwrap().next_ready(), None);
    success(&mut store, "s2", "left", &left, b"2");
    let writer = claim(&mut store, "s", "writer");
    assert_eq!(writer.binding.task_id, ids["writer"]);
    assert_eq!(writer.inputs.len(), 2);
    success(&mut store, "s", "writer", &writer, b"3");
    assert_eq!(
        store.schedule("survey").unwrap().next_ready(),
        Some(successor.as_str())
    );
}
