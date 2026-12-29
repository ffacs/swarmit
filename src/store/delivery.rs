use std::collections::BTreeMap;

use super::*;

#[derive(Debug, Serialize, Deserialize)]
#[serde(
    tag = "outcome",
    rename_all = "SCREAMING_SNAKE_CASE",
    deny_unknown_fields
)]
pub enum Outcome {
    Success {
        outputs: Vec<u8>,
    },
    Failure {
        reason: String,
        help_request: Option<String>,
    },
}

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Delivered {
    pub delivery_id: String,
    pub status: Status,
}

impl Store {
    pub fn deliver_task(
        &mut self,
        call: Call<'_>,
        binding: &Binding,
        outcome: &Outcome,
    ) -> Result<Delivered> {
        let receipt = self.write(
            call,
            Role::Slave,
            "DeliverTask",
            &(binding, outcome),
            |db, _, now| {
                leases::live_expiry(db, call, binding, now)?;
                let delivery_id = uuid::Uuid::new_v4().to_string();
                let (outputs, release) = match outcome {
                    Outcome::Success { outputs } => {
                        if !tasks::valid_json(outputs) {
                            return Err(Rejection::InvalidOutputs.into());
                        }
                        db.execute(
                            "UPDATE attempts SET ended_at=?3, outcome='SUCCESS'
                             WHERE project_id=?1 AND lease_id=?2",
                            params![call.project, binding.lease_id, now],
                        )?;
                        db.execute(
                            "UPDATE tasks SET status='DONE',node_version=node_version+1
                             WHERE project_id=?1 AND task_id=?2",
                            [call.project, &binding.task_id],
                        )?;
                        (Some(outputs), None)
                    }
                    Outcome::Failure { reason, help_request } => {
                        let update = failures::report(db, call.project, binding, now, reason, help_request.as_deref())?;
                        (None, Some(update))
                    }
                };
                let status = release.as_ref().map_or(Status::Done, |change| change.status);
                db.execute(
                    "INSERT INTO deliveries(project_id, delivery_id, task_id, lease_id, status, outputs)
                     SELECT project_id,?2,task_id,?4,status,?5 FROM tasks WHERE project_id=?1 AND task_id=?3",
                    params![call.project, delivery_id, binding.task_id, binding.lease_id, outputs],
                )?;
                Ok((
                    Delivered { delivery_id, status },
                    move |schedule: &mut Schedule| {
                        if let Some(update) = release {
                            update.publish(call.project, schedule);
                        } else {
                            schedule.apply_success(&binding.task_id).expect("committed task was running");
                        }
                    },
                ))
            },
        )?;
        // The delivery and its receipt are already durable. Replaying after a
        // cleanup error can finish this step without publishing anything twice.
        if receipt.status == Status::Done {
            try_cleanup_inputs(&self.db, call.project, Some(&binding.task_id));
        }
        Ok(receipt)
    }
}

/// Bind in the claim transaction, preserving earlier bindings across retries.
/// A missing successful delivery violates the NOT NULL constraint and rolls
/// the claim back instead of returning a partial set of inputs.
pub(super) fn bind_inputs(db: &Connection, project: &str, consumer: &str) -> Result<()> {
    db.execute(
        "INSERT INTO input_refs(project_id, consumer_id, producer_id, delivery_id)
         SELECT e.project_id, e.task_id, e.depends_on, d.delivery_id
         FROM current_edges e LEFT JOIN deliveries d
           ON d.project_id=e.project_id AND d.task_id=e.depends_on AND d.status='DONE'
         WHERE e.project_id=?1 AND e.task_id=?2
         ON CONFLICT(project_id, consumer_id, producer_id) DO NOTHING",
        [project, consumer],
    )?;
    Ok(())
}

/// A retained binding to an old dependency does not grant access. Only
/// direct edges in the current assignment determine which results are sent.
pub(super) fn current_inputs(
    db: &Connection,
    project: &str,
    consumer: &str,
) -> Result<BTreeMap<String, Vec<u8>>> {
    Ok(db
        .prepare(
            "SELECT e.depends_on, d.outputs FROM current_edges e
         LEFT JOIN input_refs i ON i.project_id=e.project_id AND i.consumer_id=e.task_id
             AND i.producer_id=e.depends_on
         LEFT JOIN deliveries d ON d.project_id=i.project_id AND d.delivery_id=i.delivery_id
         WHERE e.project_id=?1 AND e.task_id=?2",
        )?
        .query_map([project, consumer], |row| Ok((row.get(0)?, row.get(1)?)))?
        .collect::<rusqlite::Result<_>>()?)
}

pub(super) fn try_cleanup_inputs(db: &Connection, project: &str, consumer: Option<&str>) {
    if let Err(error) = cleanup_inputs(db, project, consumer) {
        tracing::warn!(project_id = project, task_id = consumer, %error, "input cleanup deferred");
    }
}

fn cleanup_inputs(db: &Connection, project: &str, consumer: Option<&str>) -> Result<()> {
    if let Some(id) = consumer {
        db.execute(
            "DELETE FROM input_refs WHERE project_id=?1 AND consumer_id=?2
             AND EXISTS (SELECT 1 FROM tasks WHERE project_id=?1 AND task_id=?2 AND status='DONE')",
            [project, id],
        )?;
    } else {
        db.execute(
            "DELETE FROM input_refs WHERE project_id=?1 AND consumer_id IN
                (SELECT task_id FROM tasks WHERE project_id=?1 AND status='DONE')",
            [project],
        )?;
    }
    Ok(())
}
