use serde_json::{Value, json};
use std::{sync::mpsc, time::Duration};
use swarmit::{
    access::{AccessError, Authority, ConfigError, Credential, Gateway},
    store::{NewTask, Rejection, Role, Store},
    writer::{Writer, WriterThread},
};

fn credential(value: &str) -> Credential {
    Credential::from_token(value).unwrap()
}

fn user(id: &str, token: &str, roles: &[(&str, &str)]) -> Value {
    let grants = roles
        .iter()
        .map(|(project, role)| json!({"project_id":project,"role":role}))
        .collect::<Vec<_>>();
    json!({"id":id,"token_sha256":credential(token).sha256(),"grants":grants})
}

fn list(users: &[Value]) -> Vec<u8> {
    serde_json::to_vec(&json!({"principals":users})).unwrap()
}

fn config(role: &str) -> Vec<u8> {
    list(&[
        user(
            "owner",
            "opaque-owner",
            &[("survey", role), ("library", "member")],
        ),
        user("member", "opaque-user", &[("survey", "member")]),
        user("agent", "opaque-slave", &[("survey", "slave")]),
    ])
}

fn authority() -> Authority {
    Authority::new(["survey".into(), "library".into()], &config("admin")).unwrap()
}

async fn setup() -> (Authority, Gateway, Writer, WriterThread) {
    let authority = authority();
    let (writer, thread) = Writer::start(|| Store::open(":memory:")).await.unwrap();
    (
        authority.clone(),
        Gateway::new(writer.clone(), authority),
        writer,
        thread,
    )
}

fn task() -> NewTask {
    NewTask {
        payload: b"false".to_vec(),
        depends_on: vec![],
        scope: vec![],
    }
}

#[test]
fn require_one_bearer_credential_and_keep_it_out_of_debug_output() {
    let token = Credential::from_headers([b"bEaReR  ab-.~_+/X==".as_slice()]).unwrap();
    assert_eq!(token, credential("ab-.~_+/X=="));
    let debug = format!("{token:?}");
    assert!(!debug.contains("ab-."));
    assert!(!debug.contains(token.sha256()));
    for headers in [
        vec![],
        vec![b"Basic body".as_slice()],
        vec![b"Bearer "],
        vec![b"Bearer ="],
        vec![b"Bearer ok\n"],
        vec![b"Bearer ok", b"Bearer ok"],
        vec![b"Bearer a, Bearer b"],
        vec![b"Bearer a=a"],
        vec![b"Bearer \xff"],
    ] {
        assert!(matches!(
            Credential::from_headers(headers),
            Err(AccessError::Unauthenticated)
        ));
    }
}

#[tokio::test]
async fn one_identity_has_project_specific_roles_and_no_access_outside_its_grants() {
    let (_, gateway, _, owner) = setup().await;
    let admin = credential("opaque-owner");
    let survey = gateway
        .authorize(&admin, "survey", "id", Role::Member)
        .unwrap();
    assert_eq!(survey.caller(), "owner");
    assert_eq!(survey.role(), Role::Admin);
    assert_eq!(survey.project(), "survey");
    assert_eq!(
        gateway
            .authorize(&admin, "library", "id", Role::Member)
            .unwrap()
            .role(),
        Role::Member
    );
    assert!(matches!(
        gateway.authorize(&admin, "library", "id", Role::Admin),
        Err(AccessError::Forbidden)
    ));
    assert!(matches!(
        gateway.authorize(&admin, "survey", " ", Role::Member),
        Err(AccessError::InvalidIdentity)
    ));
    assert!(matches!(
        gateway.authorize(&admin, "survey", "id", Role::Slave),
        Err(AccessError::Forbidden)
    ));
    assert!(matches!(
        gateway.authorize(&credential("opaque-slave"), "survey", "id", Role::Member),
        Err(AccessError::Forbidden)
    ));
    for project in ["library", "unknown"] {
        assert!(matches!(
            gateway.authorize(&credential("opaque-user"), project, "id", Role::Member),
            Err(AccessError::Forbidden)
        ));
    }
    assert!(matches!(
        gateway.authorize(&credential("invalid"), "survey", "id", Role::Admin),
        Err(AccessError::Unauthenticated)
    ));
    owner.shutdown().await.unwrap();
}

#[tokio::test]
async fn invalid_replacements_are_atomic_and_a_valid_empty_list_revokes_every_binding() {
    let (authority, gateway, _, owner) = setup().await;
    let active = gateway
        .authorize(&credential("opaque-owner"), "survey", "id", Role::Admin)
        .unwrap();
    let dup = user("a", "token", &[("survey", "admin")]);
    for bytes in [
        list(&[dup.clone(), user("a", "other", &[])]),
        list(&[dup.clone(), user("b", "token", &[])]),
        list(&[user(
            "a",
            "token",
            &[("survey", "member"), ("survey", "admin")],
        )]),
        list(&[user("a", "token", &[("survey", "owner")])]),
        list(&[user("", "token", &[])]),
        list(&[json!({"id":"a","token_sha256":"not-a-digest","grants":[]})]),
        list(&[json!({"id":"a","token":"opaque-owner","grants":[]})]),
        br#"[[]]"#.to_vec(),
        br#"{"principals":[],"principals":[]}"#.to_vec(),
        list(&[json!(["a", credential("token").sha256(), []])]),
        list(&[
            json!({"id":"a","token_sha256":credential("token").sha256(),"grants":[["survey","admin"]]}),
        ]),
    ] {
        let failure = authority.replace(&bytes).unwrap_err();
        assert!(matches!(failure, ConfigError::Invalid));
        assert!(!format!("{failure:?}").contains("opaque-owner"));
        active.check().unwrap();
    }
    assert!(matches!(
        authority.replace(&list(&[user("a", "token", &[("other", "admin")])])),
        Err(ConfigError::Project)
    ));
    active.check().unwrap();
    authority.replace(&list(&[])).unwrap();
    assert!(matches!(active.check(), Err(AccessError::Unauthenticated)));
    owner.shutdown().await.unwrap();
}

#[tokio::test]
async fn a_demoted_user_cannot_replay_a_private_list_or_another_members_edit() {
    let (authority, gateway, _, owner) = setup().await;
    let admin = credential("opaque-owner");
    let read = gateway
        .authorize(&admin, "survey", "list", Role::Admin)
        .unwrap();
    read.execute(|s, c| s.list_failed_tasks(c)).await.unwrap();
    let accepted = gateway
        .authorize(&credential("opaque-user"), "survey", "submit", Role::Member)
        .unwrap()
        .execute(|s, c| s.submit_requirement(c, "first"))
        .await
        .unwrap();
    let id = accepted.requirement_id;
    let first = id.clone();
    gateway
        .authorize(&admin, "survey", "edit", Role::Member)
        .unwrap()
        .execute(move |s, c| s.revise_requirement(c, &first, 1, "second"))
        .await
        .unwrap();
    authority.replace(&config("member")).unwrap();
    assert!(matches!(
        read.execute(|s, c| s.list_failed_tasks(c)).await,
        Err(AccessError::Forbidden)
    ));
    assert!(matches!(
        gateway.authorize(&admin, "survey", "list", Role::Admin),
        Err(AccessError::Forbidden)
    ));
    let fresh = gateway
        .authorize(&admin, "survey", "edit", Role::Member)
        .unwrap();
    assert!(matches!(
        fresh
            .execute(move |s, c| s.revise_requirement(c, &id, 1, "second"))
            .await,
        Err(AccessError::Forbidden)
    ));
    let state = fresh
        .execute(|s, c| s.project_status(c, None))
        .await
        .unwrap();
    assert_eq!(state.requirements[0].current.version, 2);
    owner.shutdown().await.unwrap();
}

#[tokio::test]
async fn permissions_are_rechecked_after_queueing_and_before_sending_committed_data() {
    let (authority, gateway, writer, owner) = setup().await;
    let token = credential("opaque-owner");
    let queued = gateway
        .authorize(&token, "survey", "queued", Role::Admin)
        .unwrap();
    let (release, gate) = mpsc::channel();
    let (entered, ready) = tokio::sync::oneshot::channel();
    let handle = writer.clone();
    let hold = tokio::spawn(async move {
        handle
            .call(move |_| {
                entered.send(()).unwrap();
                gate.recv_timeout(Duration::from_secs(5)).unwrap();
                Ok(())
            })
            .await
    });
    ready.await.unwrap();
    let pending = queued.execute(|s, c| s.add_task(c, &task()));
    tokio::pin!(pending);
    assert!(
        tokio::time::timeout(Duration::from_millis(15), &mut pending)
            .await
            .is_err()
    );
    authority.replace(&config("member")).unwrap();
    release.send(()).unwrap();
    hold.await.unwrap().unwrap();
    assert!(matches!(pending.await, Err(AccessError::Forbidden)));
    assert!(
        gateway
            .authorize(&token, "survey", "read", Role::Member)
            .unwrap()
            .execute(|s, c| s.project_status(c, None))
            .await
            .unwrap()
            .tasks
            .is_empty()
    );

    authority.replace(&config("admin")).unwrap();
    let active = gateway
        .authorize(&token, "survey", "in-progress", Role::Admin)
        .unwrap();
    let (release, gate) = mpsc::channel();
    let (entered, ready) = tokio::sync::oneshot::channel();
    let sending = tokio::spawn(async move {
        active
            .execute(move |s, c| {
                let created = s.add_task(c, &task())?;
                entered.send(()).unwrap();
                gate.recv_timeout(Duration::from_secs(5)).unwrap();
                Ok(created)
            })
            .await
    });
    ready.await.unwrap();
    authority.replace(&list(&[])).unwrap();
    release.send(()).unwrap();
    assert!(matches!(
        sending.await.unwrap(),
        Err(AccessError::Unauthenticated)
    ));
    authority.replace(&config("admin")).unwrap();
    let replay = gateway
        .authorize(&token, "survey", "in-progress", Role::Admin)
        .unwrap();
    let created = replay.execute(|s, c| s.add_task(c, &task())).await.unwrap();
    let state = replay
        .execute(|s, c| s.project_status(c, None))
        .await
        .unwrap();
    assert_eq!(state.tasks.len(), 1);
    assert_eq!(state.tasks[0].task_id, created.task_id);
    let mut changed = task();
    changed.payload = b"true".to_vec();
    assert!(matches!(
        replay.execute(move |s, c| s.add_task(c, &changed)).await,
        Err(AccessError::Rejected(Rejection::RequestConflict))
    ));
    owner.shutdown().await.unwrap();
}

#[tokio::test]
async fn token_rotation_preserves_the_stable_caller_and_reassignment_invalidates_old_bindings() {
    let (authority, gateway, _, owner) = setup().await;
    let old = credential("opaque-owner");
    let before = gateway
        .authorize(&old, "survey", "edit", Role::Member)
        .unwrap();
    let original = before
        .execute(|store, call| store.submit_requirement(call, "one"))
        .await
        .unwrap();
    authority
        .replace(&list(&[user("owner", "new-owner", &[("survey", "admin")])]))
        .unwrap();
    assert!(matches!(before.check(), Err(AccessError::Unauthenticated)));
    let token = credential("new-owner");
    let rotated = gateway
        .authorize(&token, "survey", "edit", Role::Member)
        .unwrap();
    let replay = rotated
        .execute(|store, call| store.submit_requirement(call, "one"))
        .await
        .unwrap();
    assert_eq!(original, replay);
    authority
        .replace(&list(&[user(
            "another",
            "new-owner",
            &[("survey", "admin")],
        )]))
        .unwrap();
    assert!(matches!(rotated.check(), Err(AccessError::Forbidden)));
    let new_user = gateway
        .authorize(&token, "survey", "edit", Role::Member)
        .unwrap();
    let separate = new_user
        .execute(|store, call| store.submit_requirement(call, "one"))
        .await
        .unwrap();
    assert_ne!(original.requirement_id, separate.requirement_id);
    owner.shutdown().await.unwrap();
}

#[tokio::test]
async fn promotion_does_not_upgrade_a_pending_member_request_and_blank_projects_are_invalid() {
    let (authority, gateway, _, owner) = setup().await;
    let key = credential("opaque-owner");
    assert!(matches!(
        gateway.authorize(&key, "  ", "id", Role::Member),
        Err(AccessError::InvalidIdentity)
    ));
    assert!(matches!(
        gateway.authorize(&credential("unknown"), "  ", "id", Role::Member),
        Err(AccessError::Unauthenticated)
    ));
    authority.replace(&config("member")).unwrap();
    let member = gateway
        .authorize(&key, "survey", "id", Role::Member)
        .unwrap();
    authority.replace(&config("admin")).unwrap();
    assert_eq!(
        member.execute(|_, c| Ok(c.role)).await.unwrap(),
        Role::Member
    );
    assert!(matches!(
        member.execute(|s, c| s.list_failed_tasks(c)).await,
        Err(AccessError::Forbidden)
    ));
    authority.replace(&config("slave")).unwrap();
    assert!(matches!(member.check(), Err(AccessError::Forbidden)));
    owner.shutdown().await.unwrap();
}
