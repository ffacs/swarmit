use super::*;
use prost::Message;
use rpc::{claim_task_response::Result as Poll, wait_for_task_response::Result as Event};
use std::collections::BTreeSet;
use tokio::sync::{Notify, watch};
use tonic::codegen::BoxStream;

fn instance_id(metadata: &MetadataMap) -> Result<Option<String>, Status> {
    let mut values = metadata.get_all(INSTANCE_ID).iter();
    let Some(value) = values.next() else {
        return Ok(None);
    };
    let invalid = || Status::invalid_argument("expected one UUID in swarmit-instance-id");
    if values.next().is_some() {
        return Err(invalid());
    }
    let id = uuid::Uuid::try_parse_ascii(value.as_bytes()).map_err(|_| invalid())?;
    Ok(Some(id.to_string()))
}

// Forward a selected wakeup if the stream disappears or loses permission
// before the writer can settle the claim.
#[derive(Default)]
struct Handoff(Option<Arc<Notify>>);

impl Drop for Handoff {
    fn drop(&mut self) {
        if let Some(ready) = &self.0 {
            ready.notify_one();
        }
    }
}

struct DispatchStream {
    auth: Authorized,
    instance: Option<String>,
    capabilities: Arc<BTreeSet<String>>,
    access: watch::Receiver<()>,
    shutdown: CancellationToken,
    limit: usize,
    last: Option<Event>,
    idle: Option<store::Idle>,
}

impl DispatchStream {
    async fn next(mut self) -> Result<Option<(rpc::WaitForTaskResponse, Self)>, Status> {
        loop {
            let mut wake = Handoff::default();
            if self.last.is_some() {
                let Some(mut idle) = self.idle.take() else {
                    // The ID now has a receipt, including when preparation
                    // failed because the assignment exceeded the limit.
                    return Ok(None);
                };
                let expiry = async {
                    match idle.expiry {
                        Some(end) => tokio::time::sleep_until(end.into()).await,
                        None => std::future::pending().await,
                    }
                };
                tokio::pin!(expiry);
                loop {
                    tokio::select! {
                        biased;
                        _ = self.shutdown.cancelled() => return Err(Status::unavailable("Master stopping")),
                        _ = self.access.changed() => self.auth.check()?,
                        result = idle.changes.changed() => {
                            result.map_err(|_| Status::unavailable("writer stopped"))?;
                            break;
                        }
                        _ = idle.ready.notified() => {
                            wake.0 = Some(idle.ready.clone());
                            break;
                        }
                        _ = &mut expiry => break,
                    }
                }
            }
            let limit = self.limit;
            let instance = self.instance.clone();
            let capabilities = self.capabilities.clone();
            let (claim, idle) = self
                .auth
                .execute(move |s, c| {
                    s.dispatch_with_capabilities(c, &capabilities, |s| {
                        dispatch_response(s, c, instance.as_deref(), &capabilities, limit)
                    })
                })
                .await?;
            wake.0 = None;
            self.idle = idle;
            let event = match claim {
                store::Claim::Assigned(dispatch) => Event::Assigned(dispatch),
                store::Claim::Wait { .. } => Event::Wait(rpc::Wait::default()),
                store::Claim::Complete => Event::Complete(rpc::Complete {}),
                store::Claim::Blocked { blockers, .. } => {
                    Event::Blocked(blocked(blockers, 0, limit))
                }
            };
            if self.last.as_ref() != Some(&event) {
                self.auth.check()?;
                self.last = Some(event.clone());
                return Ok(Some((
                    rpc::WaitForTaskResponse {
                        result: Some(event),
                    },
                    self,
                )));
            }
        }
    }
}

impl Master {
    pub async fn wait_for_task(
        &self,
        request: Request<rpc::WaitForTaskRequest>,
    ) -> Result<Response<BoxStream<rpc::WaitForTaskResponse>>, Status> {
        self.wait_with_capacity(request, Ok(self.response_limit))
    }

    pub(super) fn wait_with_capacity(
        &self,
        request: Request<rpc::WaitForTaskRequest>,
        capacity: Result<usize, Status>,
    ) -> Result<Response<BoxStream<rpc::WaitForTaskResponse>>, Status> {
        let instance = instance_id(request.metadata());
        let (auth, body) =
            self.request(request, Role::Slave, |r| (&r.project_id, &r.request_id))?;
        self.require_capacity(capacity)?;
        let capabilities = Arc::new(body.capabilities.into_iter().collect());
        let stream = DispatchStream {
            instance: instance?,
            capabilities,
            access: auth.access_changes(),
            auth,
            shutdown: self.shutdown.clone(),
            limit: self.response_limit,
            last: None,
            idle: None,
        };
        Ok(Response::new(Box::pin(futures_util::stream::try_unfold(
            stream,
            DispatchStream::next,
        ))))
    }

    pub async fn claim_task(
        &self,
        request: Request<rpc::ClaimTaskRequest>,
    ) -> Result<Response<rpc::ClaimTaskResponse>, Status> {
        self.claim_with_capacity(request, Ok(self.response_limit))
            .await
    }

    pub(super) async fn claim_with_capacity(
        &self,
        request: Request<rpc::ClaimTaskRequest>,
        capacity: Result<usize, Status>,
    ) -> Result<Response<rpc::ClaimTaskResponse>, Status> {
        let instance = instance_id(request.metadata());
        let (auth, body) =
            self.request(request, Role::Slave, |r| (&r.project_id, &r.request_id))?;
        let instance = instance?;
        let capabilities: BTreeSet<String> = body.capabilities.into_iter().collect();
        // Reject an incompatible Slave before it joins the queue, even
        // when the first task happens to be small. All admitted Slaves
        // must be able to take the oldest task in creation order.
        self.require_capacity(capacity)?;
        let limit = self.response_limit;
        let claim = auth
            .execute(move |s, c| claim_response(s, c, instance.as_deref(), &capabilities, limit))
            .await?;
        let result = match claim {
            store::Claim::Assigned(reply) => return Ok(Response::new(reply)),
            store::Claim::Wait { retry_after_ms } => Poll::Wait(rpc::Wait { retry_after_ms }),
            store::Claim::Complete => Poll::Complete(rpc::Complete {}),
            store::Claim::Blocked {
                blockers,
                retry_after_ms,
            } => Poll::Blocked(blocked(blockers, retry_after_ms, limit)),
        };
        auth.check()?;
        Ok(Response::new(rpc::ClaimTaskResponse {
            result: Some(result),
        }))
    }

    pub async fn renew_lease(
        &self,
        request: Request<rpc::RenewLeaseRequest>,
    ) -> Result<Response<rpc::RenewLeaseResponse>, Status> {
        let (auth, body) =
            self.request(request, Role::Slave, |r| (&r.project_id, &r.request_id))?;
        let binding = store::Binding {
            task_id: body.task_id,
            lease_id: body.lease_id,
        };
        let progress = store::Progress {
            message: body.progress_message,
            percent: body.progress_percent,
        };
        let (lease, observed_at) = auth
            .execute(move |s, c| {
                let p = (!progress.is_empty()).then_some(&progress);
                Ok((
                    s.renew_lease_with_progress(c, &binding, p)?,
                    s.observed_at(),
                ))
            })
            .await?;
        Ok(Response::new(rpc::RenewLeaseResponse {
            lease_id: lease.lease_id,
            expires_at: lease.expires_at,
            observed_at,
        }))
    }
}

// Both response envelopes use field 3. Account for its length prefix as
// well as each repeated message. Only shorten the wire view, never receipts.
fn blocked(blockers: Vec<store::Blocker>, retry_after_ms: u32, limit: usize) -> rpc::Blocked {
    use prost::encoding::{encoded_len_varint, message};

    let mut reply = rpc::Blocked {
        retry_after_ms,
        ..Default::default()
    };
    let mut size = reply.encoded_len();
    let count = blockers.len();
    for blocker in blockers {
        let item = blocker.into();
        size += message::encoded_len(1, &item);
        // Reserve the two bytes of truncated=true until the last entry.
        let body = size
            + if reply.blockers.len() + 1 < count {
                2
            } else {
                0
            };
        if 1 + encoded_len_varint(body as u64) + body > limit {
            reply.truncated = true;
            break;
        }
        reply.blockers.push(item);
    }
    reply
}

impl From<store::Blocker> for rpc::Blocker {
    fn from(blocker: store::Blocker) -> Self {
        Self {
            task_id: blocker.task_id,
            reason: blocker.reason,
        }
    }
}

// Only ClaimTask materializes the potentially large inline values. Account
// for the same Protobuf fields and worst-case timestamps before committing
// the dispatch, so an oversized head cannot strand a lease.
fn dispatch_response(
    s: &mut store::Store,
    call: store::Call<'_>,
    instance: Option<&str>,
    capabilities: &BTreeSet<String>,
    limit: usize,
) -> store::Result<store::Claim<rpc::Dispatch>> {
    use prost::encoding::{btree_map, string};

    s.claim_with_capabilities(
        call,
        instance,
        capabilities,
        limit,
        |task: store::Assignment<usize>, _| {
            let (meta, payload, inputs) = assignment(call.project, task);
            let size = meta.encoded_len()
                + bytes_len(6, payload)
                + btree_map::encoded_len(
                    string::encoded_len,
                    |tag, n| bytes_len(tag, *n),
                    7,
                    &inputs,
                );
            if bytes_len(1, size) > limit {
                return Err(store::Error::AssignmentTooLarge);
            }
            Ok(rpc::Dispatch {
                task_id: meta.task_id,
                lease_id: meta.lease_id,
            })
        },
    )
}

fn bytes_len(tag: u32, size: usize) -> usize {
    prost::encoding::key_len(tag) + prost::encoding::encoded_len_varint(size as u64) + size
}

fn claim_response(
    s: &mut store::Store,
    call: store::Call<'_>,
    instance: Option<&str>,
    capabilities: &BTreeSet<String>,
    limit: usize,
) -> store::Result<store::Claim<rpc::ClaimTaskResponse>> {
    s.claim_with_capabilities(call, instance, capabilities, limit, |task, now| {
        let expiry = task.expires_at;
        let (mut assigned, payload, inputs) = assignment(call.project, task);
        assigned.payload = payload;
        assigned.inputs = inputs;
        if bytes_len(1, assigned.encoded_len()) > limit {
            return Err(store::Error::AssignmentTooLarge);
        }
        assigned.observed_at = now;
        assigned.expires_at = expiry;
        Ok(rpc::ClaimTaskResponse {
            result: Some(Poll::Assigned(Box::new(assigned))),
        })
    })
}

// Reserve the largest varints for the timestamps, including on replay.
fn assignment<Data>(
    project: &str,
    task: store::Assignment<Data>,
) -> (
    rpc::Assignment,
    Data,
    std::collections::BTreeMap<String, Data>,
) {
    let meta = rpc::Assignment {
        project_id: project.into(),
        task_id: task.binding.task_id,
        lease_id: task.binding.lease_id,
        observed_at: -1,
        expires_at: -1,
        snapshot_id: task.snapshot_id,
        input_attachments: task
            .input_attachments
            .into_iter()
            .map(|(id, files)| {
                (
                    id,
                    rpc::AttachmentList {
                        attachments: files.into_iter().map(Into::into).collect(),
                    },
                )
            })
            .collect(),
        scope: task.scope.into_iter().map(Into::into).collect(),
        artifacts: task.artifacts.into_iter().map(Into::into).collect(),
        last_failure: task.last_failure.map(Into::into),
        retry_hint: task.retry_hint,
        timeout_ms: task.timeout_ms,
        name: task.name,
        attempt_no: task.attempt_no,
        attempt_limit: task.attempt_limit,
        ..Default::default()
    };
    (meta, task.payload, task.inputs)
}

impl From<store::Grant> for rpc::Grant {
    fn from(grant: store::Grant) -> Self {
        let access = match grant.access {
            store::Access::Read => rpc::Access::Read,
            store::Access::Write => rpc::Access::Write,
        };
        Self {
            id: grant.id,
            access: access.into(),
            paths: grant.paths,
        }
    }
}

impl From<store::PinnedArtifact> for rpc::PinnedArtifact {
    fn from(pin: store::PinnedArtifact) -> Self {
        let kind = match pin.kind {
            store::ArtifactKind::File => rpc::ArtifactKind::File,
            store::ArtifactKind::Git => rpc::ArtifactKind::Git,
        };
        Self {
            id: pin.id,
            kind: kind.into(),
            base_revision: pin.base_revision,
            uri: pin.uri,
        }
    }
}

impl From<store::Attachment> for rpc::Attachment {
    fn from(file: store::Attachment) -> Self {
        Self {
            attachment_id: file.attachment_id,
            name: file.name,
            size_bytes: file.size_bytes,
            sha256: file.sha256,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use store::{Call, Claim, NewTask, Outcome, Store};

    fn call(role: Role, request_id: &str) -> Call<'_> {
        Call {
            project: "survey",
            caller: if role == Role::Slave {
                "worker"
            } else {
                "owner"
            },
            role,
            request_id,
        }
    }

    #[test]
    fn dispatch_sizes_match_encoded_claims_at_varint_boundaries() {
        let mut store = Store::open(":memory:").unwrap();
        let mut parents = Vec::new();
        for len in [127, 128, 16383, 16384] {
            let key = len.to_string();
            let id = store
                .add_task(
                    call(Role::Admin, &key),
                    &NewTask {
                        payload: b"null".to_vec(),
                        depends_on: vec![],
                        scope: vec![],
                    },
                )
                .unwrap()
                .task_id;
            let worker = call(Role::Slave, &key);
            let Claim::Assigned(task) = store.claim_task(worker).unwrap() else {
                panic!()
            };
            store
                .deliver_task(
                    worker,
                    &task.binding,
                    &Outcome::Success {
                        outputs: format!(r#""{}""#, "x".repeat(len - 2)).into_bytes(),
                    },
                )
                .unwrap();
            parents.push(id);
        }
        store
            .add_task(
                call(Role::Admin, "join"),
                &NewTask {
                    payload: format!(r#""{}""#, "y".repeat(126)).into_bytes(),
                    depends_on: parents,
                    scope: vec![],
                },
            )
            .unwrap();
        let key = call(Role::Slave, "join");
        let Claim::Assigned(assignment) =
            dispatch_response(&mut store, key, None, &BTreeSet::new(), usize::MAX).unwrap()
        else {
            panic!()
        };
        let Claim::Assigned(mut reply) =
            claim_response(&mut store, key, None, &BTreeSet::new(), usize::MAX).unwrap()
        else {
            panic!()
        };
        let Some(Poll::Assigned(task)) = &mut reply.result else {
            panic!()
        };
        assert_eq!(task.lease_id, assignment.lease_id);
        assert_eq!(task.inputs.len(), 4);
        task.expires_at = -1;
        task.observed_at = -1;
        let exact = reply.encoded_len();
        assert!(matches!(
            dispatch_response(&mut store, key, None, &BTreeSet::new(), exact - 1),
            Err(store::Error::AssignmentTooLarge)
        ));
        assert_eq!(
            dispatch_response(&mut store, key, None, &BTreeSet::new(), exact).unwrap(),
            Claim::Assigned(assignment)
        );
    }

    #[test]
    fn lowered_server_limit_does_not_undo_an_observed_expiry_on_clock_rollback() {
        use std::sync::{
            Arc,
            atomic::{AtomicI64, Ordering},
        };
        let clock = Arc::new(AtomicI64::new(0));
        let now = clock.clone();
        let mut s = Store::open_with_clock(
            ":memory:",
            store::LeasePolicy {
                duration_ms: 100,
                max_attempts: 2,
            },
            move || now.load(Ordering::Relaxed),
        )
        .unwrap();
        s.add_task(
            call(Role::Admin, "early"),
            &NewTask {
                depends_on: vec![],
                scope: vec![],
                payload: b"null".to_vec(),
            },
        )
        .unwrap();
        let early = Call {
            caller: "other",
            ..call(Role::Slave, "one")
        };
        let Claim::Assigned(task) = s.claim_task(early).unwrap() else {
            panic!()
        };
        clock.store(50, Ordering::Relaxed);
        s.add_task(
            call(Role::Admin, "large"),
            &NewTask {
                depends_on: vec![],
                scope: vec![],
                payload: format!(r#""{}""#, "x".repeat(1200)).into_bytes(),
            },
        )
        .unwrap();
        let Claim::Assigned(large) = s.claim_task(call(Role::Slave, "one")).unwrap() else {
            panic!()
        };
        clock.store(100, Ordering::Relaxed);
        let claim = call(Role::Slave, "two");
        assert!(matches!(
            claim_response(&mut s, claim, None, &BTreeSet::new(), 1024),
            Err(store::Error::AssignmentTooLarge)
        ));
        clock.store(99, Ordering::Relaxed);
        assert!(matches!(
            s.renew_lease(early, &task.binding),
            Err(store::Error::Rejected(store::Rejection::LeaseLost))
        ));
        let Claim::Assigned(next) = s.claim_task(claim).unwrap() else {
            panic!()
        };
        assert_eq!(next, large);
        assert_eq!(next.expires_at, 150);
    }

    #[test]
    fn unusable_head_is_blocked_even_when_only_the_envelope_exceeds_the_master_limit() {
        let mut s = Store::open(":memory:").unwrap();
        let id = s
            .add_task(
                call(Role::Admin, "single"),
                &NewTask {
                    depends_on: vec![],
                    scope: vec![],
                    payload: format!(r#""{}""#, "x".repeat(1000)).into_bytes(),
                },
            )
            .unwrap()
            .task_id;
        let key = call(Role::Slave, "blocked");
        let result = claim_response(&mut s, key, None, &BTreeSet::new(), 1024).unwrap();
        let Claim::Blocked { blockers, .. } = &result else {
            panic!()
        };
        assert_eq!(blockers[0].task_id, id);
        assert_eq!(
            claim_response(&mut s, key, None, &BTreeSet::new(), 2048).unwrap(),
            result
        );
        assert_eq!(s.schedule("survey").unwrap().next_ready(), None);
    }

    #[test]
    fn a_lower_limit_preserves_the_existing_fan_in_lease_and_input_bindings() {
        let mut s = Store::open_with_clock(
            ":memory:",
            store::LeasePolicy {
                duration_ms: 100,
                max_attempts: 1,
            },
            || 0,
        )
        .unwrap();
        let mut add = |key: &str, depends_on| {
            s.add_task(
                call(Role::Admin, key),
                &NewTask {
                    depends_on,
                    payload: b"true".to_vec(),
                    scope: vec![],
                },
            )
            .unwrap()
            .task_id
        };
        let roots = vec![add("a", vec![]), add("b", vec![])];
        let child = add("join", roots.clone());
        for key in ["a", "b"] {
            let Claim::Assigned(task) = s.claim_task(call(Role::Slave, key)).unwrap() else {
                panic!()
            };
            let outputs = format!(r#""{}""#, "x".repeat(600)).into_bytes();
            s.deliver_task(
                call(Role::Slave, key),
                &task.binding,
                &Outcome::Success { outputs },
            )
            .unwrap();
        }
        let request = call(Role::Slave, "joined");
        let Claim::Assigned(reply) =
            claim_response(&mut s, request, None, &BTreeSet::new(), 2048).unwrap()
        else {
            panic!()
        };
        let Some(Poll::Assigned(a)) = reply.result.as_ref() else {
            panic!()
        };
        assert_eq!((a.observed_at, a.expires_at), (0, 100));
        assert_eq!(a.task_id, child);
        assert_eq!(a.inputs.len(), 2);
        // A lower limit after restarting the Master cannot revoke a live
        // lease, on either a replay or a new request by the same holder.
        for key in [request, call(Role::Slave, "reuse")] {
            for limit in [1024, 1250] {
                assert!(matches!(
                    claim_response(&mut s, key, None, &BTreeSet::new(), limit),
                    Err(store::Error::AssignmentTooLarge)
                ));
            }
        }
        assert_eq!(
            claim_response(&mut s, request, None, &BTreeSet::new(), 2048).unwrap(),
            Claim::Assigned(reply)
        );
    }
}
