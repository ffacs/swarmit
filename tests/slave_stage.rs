mod common;
#[path = "common/grpc.rs"]
mod grpc;
#[path = "common/prepared.rs"]
mod prepared;
#[path = "common/slave.rs"]
mod slave;
#[path = "common/service.rs"]
mod support;

use prepared::{Assigned, local};
use slave::*;
use std::{fs, sync::Arc};
use swarmit::{
    artifact,
    slave::Error,
    store::{Claim, Outcome},
};
use tokio_util::sync::CancellationToken;

fn ids(names: &[&str]) -> Vec<String> {
    names.iter().map(|name| name.to_string()).collect()
}

#[tokio::test]
async fn a_mixed_snapshot_publishes_only_the_selected_changes_after_delivery() {
    let f = Assigned::new().await;
    let (work, context) = f.prepare().await;
    let cancel = CancellationToken::new();
    let backend = local(&work, &context, "backend");
    let frontend = local(&work, &context, "frontend");
    let changes = work
        .stage_artifacts(ids(&["edit", "backend", "frontend"]), &cancel)
        .await
        .unwrap();
    assert!(changes.is_empty());
    fs::write(local(&work, &context, "../counts"), b"18").unwrap();
    fs::write(local(&work, &context, "blind"), b"replacement").unwrap();
    fs::write(local(&work, &context, "edit"), b"unselected").unwrap();
    fs::remove_file(backend.join("api/examples")).unwrap();
    fs::create_dir(frontend.join("src")).unwrap();
    fs::write(frontend.join("src/search"), b"query").unwrap();
    let order = ids(&["frontend", "../counts", "backend", "blind"]);
    let changes = work.stage_artifacts(order.clone(), &cancel).await.unwrap();
    assert_eq!(
        changes
            .iter()
            .map(|item| item.id.clone())
            .collect::<Vec<_>>(),
        order
    );
    assert_eq!(changes[0].paths, ["src/search"]);
    assert!(changes[1].base_revision.is_none());
    assert_eq!(changes[2].paths, ["api/examples"]);
    for change in &changes {
        let pin = f
            .task
            .artifacts
            .iter()
            .find(|pin| pin.id == change.id)
            .unwrap();
        assert_eq!(change.base_revision, pin.base_revision);
        f.shared
            .verify_change("survey", pin, &f.task.scope, change, &cancel)
            .unwrap();
    }
    let peer = remote(&f.live, "next").await;
    assert!(matches!(
        peer.claim("still-private").await.unwrap(),
        Claim::Wait { .. }
    ));
    assert_eq!(take(&f.worker, "claim").await.task, *f.task);
    // Changing or deleting the sandbox after staging can't change the revisions.
    fs::write(local(&work, &context, "../counts"), b"21").unwrap();
    work.close().await.unwrap();
    let submit = f
        .worker
        .delivery(
            "publish",
            &f.task,
            Outcome::Success {
                outputs: b"true".to_vec(),
            },
            vec![],
            changes,
        )
        .unwrap();
    let receipt = submit.send().await.unwrap();
    assert_eq!(submit.send().await.unwrap(), receipt);
    let successor = take(&peer, "inspect").await.task;
    assert_eq!(
        Some(&successor.snapshot_id),
        receipt.integrated_revision.as_ref()
    );
    assert_ne!(successor.snapshot_id, f.task.snapshot_id);
    let (work, request) = peer
        .prepare_inputs(
            Arc::new(successor),
            &f.scratch,
            Some(f.shared.clone()),
            &cancel,
        )
        .await
        .unwrap();
    let context = serde_json::from_str(&request.context).unwrap();
    assert_eq!(
        fs::read(local(&work, &context, "../counts")).unwrap(),
        b"18"
    );
    assert_eq!(
        fs::read(local(&work, &context, "blind")).unwrap(),
        b"replacement"
    );
    assert_eq!(fs::read(local(&work, &context, "edit")).unwrap(), b"edit");
    let back = local(&work, &context, "backend");
    assert!(!back.join("api/examples").exists());
    assert_eq!(fs::read(back.join("api/books.yaml")).unwrap(), b"title");
    for repo in ["backend", "frontend"] {
        assert_eq!(
            fs::read(local(&work, &context, repo).join("other")).unwrap(),
            b"not readable"
        );
    }
    assert_eq!(
        fs::read(local(&work, &context, "frontend").join("src/search")).unwrap(),
        b"query"
    );
    work.close().await.unwrap();
    f.close().await;
}

#[tokio::test]
async fn invalid_selections_and_cancelled_staging_leave_the_assignment_intact() {
    let f = Assigned::new().await;
    let (work, ctx) = f.prepare().await;
    let token = CancellationToken::new();
    let counts = local(&work, &ctx, "../counts");
    assert!(matches!(
        work.stage_artifacts(ids(&["../counts"]), &token).await,
        Err(Error::InvalidOutput)
    ));
    fs::write(counts, b"data").unwrap();
    let shared = f.root.path().join("shared");
    let initial = fs::read_dir(&shared).unwrap().count();
    for second in ["../counts", "unassigned", "responses", "file-1", "../other"] {
        assert!(matches!(
            work.stage_artifacts(ids(&["../counts", second]), &token)
                .await,
            Err(Error::InvalidDelivery(_))
        ));
        assert_eq!(fs::read_dir(&shared).unwrap().count(), initial);
    }
    let stopped = CancellationToken::new();
    stopped.cancel();
    assert!(matches!(
        work.stage_artifacts(ids(&["../counts"]), &stopped).await,
        Err(Error::Cancelled)
    ));
    assert_eq!(fs::read_dir(&shared).unwrap().count(), initial);
    let repo = local(&work, &ctx, "frontend");
    assert!(matches!(
        work.stage_artifacts(ids(&["../counts", "blind"]), &token)
            .await,
        Err(Error::InvalidOutput)
    ));
    fs::remove_dir(&repo).unwrap();
    for as_file in [false, true] {
        if as_file {
            fs::write(&repo, b"wrong kind").unwrap();
        }
        assert!(matches!(
            work.stage_artifacts(ids(&["../counts", "frontend"]), &token)
                .await,
            Err(Error::InvalidOutput)
        ));
    }
    assert_eq!(fs::read_dir(&shared).unwrap().count(), initial);
    fs::remove_file(&repo).unwrap();
    fs::create_dir(&repo).unwrap();
    fs::write(repo.join("outsider"), b"invalid").unwrap();
    assert!(matches!(
        work.stage_artifacts(ids(&["../counts", "frontend"]), &token)
            .await,
        Err(Error::Artifact(artifact::Error::InvalidScope))
    ));
    assert_eq!(take(&f.worker, "claim").await.task, *f.task);
    fs::remove_file(repo.join("outsider")).unwrap();
    let corrected = work
        .stage_artifacts(ids(&["../counts", "frontend"]), &token)
        .await
        .unwrap();
    assert_eq!(corrected.len(), 1);
    assert_eq!(corrected[0].id, "../counts");
    work.close().await.unwrap();
    f.close().await;
}

#[cfg(unix)]
#[tokio::test]
async fn staging_rejects_substituted_file_and_repository_links() {
    use std::os::unix::fs::symlink;
    let f = Assigned::new().await;
    let (work, ctx) = f.prepare().await;
    let token = CancellationToken::new();
    let outside = f.root.path().join("outside");
    fs::create_dir(&outside).unwrap();
    fs::create_dir(outside.join("src")).unwrap();
    fs::write(outside.join("src/answer"), b"outside").unwrap();
    let file = local(&work, &ctx, "../counts");
    symlink(outside.join("src/answer"), &file).unwrap();
    assert!(matches!(
        work.stage_artifacts(ids(&["../counts"]), &token).await,
        Err(Error::InvalidOutput)
    ));
    fs::remove_file(&file).unwrap();
    fs::hard_link(outside.join("src/answer"), &file).unwrap();
    assert!(matches!(
        work.stage_artifacts(ids(&["../counts"]), &token).await,
        Err(Error::InvalidOutput)
    ));
    let repo = local(&work, &ctx, "frontend");
    fs::remove_dir(&repo).unwrap();
    symlink(&outside, &repo).unwrap();
    assert!(matches!(
        work.stage_artifacts(ids(&["frontend"]), &token).await,
        Err(Error::InvalidOutput)
    ));
    work.close().await.unwrap();
    assert_eq!(fs::read(outside.join("src/answer")).unwrap(), b"outside");
    f.close().await;
}
