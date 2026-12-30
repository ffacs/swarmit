use super::*;
use prost::Message;

fn parse(tasks: &mut Vec<rpc::BatchTask>) -> Result<Vec<store::BatchTask>, store::Rejection> {
    // Leave the original message intact until the full envelope is valid.
    let scopes = tasks
        .iter()
        .map(|task| {
            if task.payload.is_none() {
                return Err(store::Rejection::InvalidPayload);
            }
            scope(&task.scope)
        })
        .collect::<Result<Vec<_>, _>>()?;
    Ok(std::mem::take(tasks)
        .into_iter()
        .zip(scopes)
        .map(|(node, scope)| store::BatchTask {
            id: node.id,
            task: store::NewTask {
                payload: node.payload.expect("checked presence"),
                scope,
                depends_on: node.depends_on,
            },
        })
        .collect())
}

fn capacity(master: usize, peer: usize) -> impl FnOnce(&store::BatchCreated) -> store::Result<()> {
    move |receipt| {
        use prost::encoding::{btree_map, string::encoded_len, uint64};
        let bytes = uint64::encoded_len(1, &receipt.graph_version)
            + btree_map::encoded_len(encoded_len, encoded_len, 2, &receipt.mapping);
        if bytes > master {
            return Err(store::Rejection::BatchTooLarge.into());
        }
        if bytes > peer {
            // A client may retry the same key with a larger receive limit.
            return Err(store::Error::BatchResponseTooLarge);
        }
        Ok(())
    }
}

impl Master {
    pub async fn add_tasks(
        &self,
        request: Request<rpc::AddTasksRequest>,
    ) -> Result<Response<rpc::AddTasksResponse>, Status> {
        let peer = transport::receive_limit(request.metadata());
        let (auth, mut body) =
            self.request(request, Role::Admin, |r| (&r.project_id, &r.request_id))?;
        let peer = peer?;
        let check = capacity(self.response_limit, peer);
        let saved = match parse(&mut body.tasks) {
            Ok(tasks) => {
                auth.execute(move |s, c| s.add_tasks_checked(c, &tasks, check))
                    .await?
            }
            Err(reason) => {
                let digest = rejected_digest(body).await?;
                auth.execute(move |s, c| s.reject_batch(c, "AddTasks", digest, reason))
                    .await?
            }
        };
        let reply = rpc::AddTasksResponse {
            graph_version: saved.graph_version,
            mapping: saved.mapping,
        };
        auth.check()?;
        if reply.encoded_len() > peer.min(self.response_limit) {
            return Err(Status::resource_exhausted(
                "recorded batch mapping exceeds the response limit",
            ));
        }
        Ok(Response::new(reply))
    }
}
