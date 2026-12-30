use std::collections::BTreeMap;

use super::*;

mod check;
pub use check::{CheckedDelivery, DeliveryPreflight, RevisionCheck};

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
    Split {
        tasks: Vec<ProposedTask>,
    },
}

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Delivered {
    #[serde(default)]
    pub integrated_revision: Option<String>,
    pub delivery_id: String,
    pub status: Status,
    #[serde(default)]
    pub replacements: BTreeMap<String, String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DeliveryExtras {
    pub snapshot_id: Option<String>,
    #[serde(default)]
    pub artifacts: Vec<ArtifactChange>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub attachment_ids: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub diagnostics: Option<String>,
}

// Preserve the exact fingerprint of existing two-field submissions.
#[derive(Serialize)]
#[serde(untagged)]
enum Request<'a> {
    Basic(&'a Binding, &'a Outcome),
    Extended(&'a Binding, &'a Outcome, &'a DeliveryExtras),
}

enum Publication {
    Success,
    Release(failures::Release),
    Replace(Schedule),
}

struct Submission<'a> {
    binding: &'a Binding,
    outcome: &'a Outcome,
    extras: &'a DeliveryExtras,
    shared: Option<&'a Shared>,
    files: Result<()>,
    revisions: Result<()>,
}

impl Store {
    /// The transport could not express this envelope as exactly one Outcome.
    /// Keep a receipt for all fields, even conflicting or unknown values.
    pub(crate) fn reject_delivery(
        &mut self,
        call: Call<'_>,
        binding: &Binding,
        digest: [u8; 32],
        reason: Rejection,
    ) -> Result<Delivered> {
        self.write::<_, fn(&mut Schedule)>(
            call,
            Role::Slave,
            "DeliverTask",
            &digest,
            |db, _, now| {
                leases::live_expiry(db, call, binding, now)?;
                Err(reason.into())
            },
        )
    }

    pub fn deliver_task(
        &mut self,
        call: Call<'_>,
        binding: &Binding,
        outcome: &Outcome,
    ) -> Result<Delivered> {
        self.deliver_with(call, binding, outcome, &DeliveryExtras::default())
    }

    pub fn deliver_with(
        &mut self,
        call: Call<'_>,
        binding: &Binding,
        outcome: &Outcome,
        extras: &DeliveryExtras,
    ) -> Result<Delivered> {
        // Metadata-only stores support trusted local integrations. A Master
        // with shared storage must present the result of verify_change.
        let revisions = if self.shared.is_some()
            && !extras.artifacts.is_empty()
            && matches!(outcome, Outcome::Success { .. })
        {
            call.authorize(Role::Slave)?;
            if !self.has_delivery_receipt(call)? {
                return Err(Error::SharedUnavailable);
            }
            Err(Error::SharedUnavailable)
        } else {
            Ok(())
        };
        self.deliver_checked(call, binding, outcome, extras, revisions)
    }

    fn deliver_checked(
        &mut self,
        call: Call<'_>,
        binding: &Binding,
        outcome: &Outcome,
        extras: &DeliveryExtras,
        revisions: Result<()>,
    ) -> Result<Delivered> {
        let files = if matches!(outcome, Outcome::Success { .. }) {
            self.inspect_uploads(call, binding, &extras.attachment_ids)
        } else {
            Ok(())
        };
        let shared = self.shared.clone();
        self.record_delivery(
            call,
            Submission {
                binding,
                outcome,
                extras,
                shared: shared.as_deref(),
                files,
                revisions,
            },
            |_| Ok(()),
        )
    }

    /// A split can have a small request and a much larger permanent ID
    /// mapping. Validate its actual receipt inside the delivery savepoint.
    pub(crate) fn deliver_split(
        &mut self,
        call: Call<'_>,
        binding: &Binding,
        tasks: Vec<ProposedTask>,
        extras: &DeliveryExtras,
        check: impl FnOnce(&Delivered) -> Result<()>,
    ) -> Result<Delivered> {
        let shared = self.shared.clone();
        self.record_delivery(
            call,
            Submission {
                binding,
                outcome: &Outcome::Split { tasks },
                extras,
                shared: shared.as_deref(),
                files: Ok(()),
                revisions: Ok(()),
            },
            check,
        )
    }

    fn record_delivery(
        &mut self,
        call: Call<'_>,
        submission: Submission<'_>,
        check: impl FnOnce(&Delivered) -> Result<()>,
    ) -> Result<Delivered> {
        let Submission {
            binding,
            outcome,
            extras,
            ..
        } = submission;
        let request = if extras == &DeliveryExtras::default() {
            Request::Basic(binding, outcome)
        } else {
            Request::Extended(binding, outcome, extras)
        };
        let receipt = self.write(
            call,
            Role::Slave,
            "DeliverTask",
            &request,
            |db, schedule, now| {
                let (receipt, publication) = stage(db, schedule, call, submission, now)?;
                check(&receipt)?;
                Ok((receipt, move |schedule: &mut Schedule| match publication {
                    Publication::Success => {
                        schedule
                            .apply_success(&binding.task_id)
                            .expect("committed task was running");
                    }
                    Publication::Release(update) => update.publish(call.project, schedule),
                    Publication::Replace(children) => {
                        schedule.apply_split(&binding.task_id, children)
                    }
                }))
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

fn assigned(
    db: &Connection,
    project: &str,
    binding: &Binding,
    outcome: &Outcome,
    extras: &DeliveryExtras,
) -> Result<Vec<PinnedArtifact>> {
    // Splits publish no artifacts. Unscoped attempts also retain a snapshot
    // through their binding but need not echo an ID for a JSON-only result.
    let (assigned, pins) = artifacts::pinned(db, project, &binding.lease_id)?;
    let require_id = !pins.is_empty() && !matches!(outcome, Outcome::Split { .. });
    if extras
        .snapshot_id
        .as_ref()
        .map_or(require_id, |given| given != &assigned)
    {
        return Err(Rejection::WrongSnapshot.into());
    }
    Ok(pins)
}

fn stage(
    db: &Connection,
    schedule: Option<&Schedule>,
    call: Call<'_>,
    submission: Submission<'_>,
    now: i64,
) -> Result<(Delivered, Publication)> {
    let Submission {
        binding,
        outcome,
        extras,
        shared,
        files,
        revisions,
    } = submission;
    let project = call.project;
    leases::live_expiry(db, call, binding, now)?;
    if !matches!(outcome, Outcome::Success { .. })
        && (!extras.artifacts.is_empty() || !extras.attachment_ids.is_empty())
    {
        return Err(Rejection::InvalidDelivery.into());
    }
    if !matches!(outcome, Outcome::Failure { .. }) && extras.diagnostics.is_some() {
        return Err(Rejection::InvalidDelivery.into());
    }
    const MAX_DIAGNOSTICS_BYTES: usize = 16 * 1024;
    if let Some(diag) = &extras.diagnostics
        && diag.len() > MAX_DIAGNOSTICS_BYTES
    {
        return Err(Rejection::InvalidDelivery.into());
    }
    let pins = assigned(db, project, binding, outcome, extras)?;
    let delivery_id = uuid::Uuid::new_v4().to_string();
    let mut replacements = BTreeMap::new();
    let mut integrated_revision = None;
    let mut published_changes = Vec::new();
    let (outputs, publication) = match outcome {
        Outcome::Success { outputs } => {
            if !crate::json::valid(outputs) {
                return Err(Rejection::InvalidOutputs.into());
            }
            attachments::check_selection(db, call, binding, &extras.attachment_ids)?;
            files?;
            revisions?;
            match integration::integrate(db, shared, project, binding, &pins, extras)? {
                integration::Integration::Conflict(reason) => {
                    let update = failures::report(db, project, binding, now, &reason, None)?;
                    (None, Publication::Release(update))
                }
                integration::Integration::Published { snapshot, changes } => {
                    db.execute(
                        "UPDATE attempts SET ended_at=?3, outcome='SUCCESS'
                         WHERE project_id=?1 AND lease_id=?2",
                        params![project, binding.lease_id, now],
                    )?;
                    db.execute(
                        "UPDATE tasks SET status='DONE',node_version=node_version+1
                         WHERE project_id=?1 AND task_id=?2",
                        [project, &binding.task_id],
                    )?;
                    let graph = schedule.ok_or(Rejection::MissingTask)?;
                    for child in graph.dependents(&binding.task_id) {
                        if graph
                            .node(child)
                            .is_some_and(|n| n.status == Status::Pending && n.remaining == 1)
                        {
                            metrics::enqueue(db, project, child)?;
                        }
                    }
                    split::finish_branch(db, project, &binding.task_id)?;
                    integrated_revision = Some(snapshot);
                    published_changes = changes;
                    (Some(outputs), Publication::Success)
                }
            }
        }
        Outcome::Failure {
            reason,
            help_request,
        } => {
            let update =
                failures::report(db, project, binding, now, reason, help_request.as_deref())?;
            if let Some(diag) = &extras.diagnostics
                && !diag.trim().is_empty()
            {
                db.execute(
                    "INSERT INTO attempt_diagnostics(project_id, lease_id, diagnostics)
                     VALUES (?1, ?2, ?3)
                     ON CONFLICT(project_id, lease_id) DO UPDATE SET diagnostics=excluded.diagnostics",
                    params![project, binding.lease_id, diag],
                )?;
            }
            (None, Publication::Release(update))
        }
        Outcome::Split { tasks } => {
            let (mapping, next) = split::replace(
                db,
                project,
                schedule.ok_or(Rejection::MissingTask)?,
                binding,
                tasks,
                now,
            )?;
            replacements = mapping;
            (None, Publication::Replace(next))
        }
    };
    let status = db.query_row(
        "INSERT INTO deliveries(project_id, delivery_id, task_id, lease_id, status, outputs)
         SELECT project_id,?2,task_id,?4,status,?5 FROM tasks WHERE project_id=?1 AND task_id=?3
         RETURNING status",
        params![
            project,
            delivery_id,
            binding.task_id,
            binding.lease_id,
            outputs
        ],
        |r| r.get(0),
    )?;
    if let Some(snapshot) = &integrated_revision {
        integration::record(db, project, &delivery_id, snapshot, &published_changes)?;
        attachments::bind(db, project, &delivery_id, &extras.attachment_ids)?;
    }
    Ok((
        Delivered {
            delivery_id,
            status,
            integrated_revision,
            replacements,
        },
        publication,
    ))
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
pub(super) fn current_inputs<Data: leases::InlineData>(
    db: &Connection,
    project: &str,
    consumer: &str,
    mut budget: usize,
) -> Result<BTreeMap<String, Data>> {
    let mut query = db.prepare(
        "SELECT e.depends_on, CASE WHEN ?3 THEN length(d.outputs) ELSE d.outputs END
         FROM current_edges e
         LEFT JOIN input_refs i ON i.project_id=e.project_id AND i.consumer_id=e.task_id
             AND i.producer_id=e.depends_on
         LEFT JOIN deliveries d ON d.project_id=i.project_id AND d.delivery_id=i.delivery_id
         WHERE e.project_id=?1 AND e.task_id=?2",
    )?;
    let mut rows = query.query(params![project, consumer, Data::LENGTH_ONLY])?;
    let mut inputs = BTreeMap::new();
    while let Some(row) = rows.next()? {
        let data: Data = row.get(1)?;
        budget = budget
            .checked_sub(data.byte_len())
            .ok_or(Error::AssignmentTooLarge)?;
        inputs.insert(row.get(0)?, data);
    }
    Ok(inputs)
}

pub(super) fn try_cleanup_inputs(db: &Connection, project: &str, consumer: Option<&str>) {
    if let Err(error) = cleanup_inputs(db, project, consumer) {
        tracing::warn!(project_id = project, task_id = consumer, %error, "input cleanup deferred");
    }
}

fn cleanup_inputs(db: &Connection, project: &str, consumer: Option<&str>) -> Result<()> {
    if let Some(id) = consumer {
        // Keep the recursive row on the outside of the join so SQLite looks
        // up a single (project_id, child_id) at each level of a deep split.
        db.execute(
            "WITH RECURSIVE finished(id) AS (
                SELECT ?2
                UNION ALL SELECT r.parent_id FROM finished f CROSS JOIN replacements r ON r.child_id=f.id
                WHERE r.project_id=?1 AND r.branch_done=1 AND NOT EXISTS (
                    SELECT 1 FROM replacements s WHERE s.project_id=?1
                    AND s.parent_id=r.parent_id AND s.branch_done=0)
             )
             DELETE FROM input_refs WHERE project_id=?1 AND consumer_id IN (SELECT id FROM finished)",
            [project,id],
        )?;
    } else {
        let has_refs: bool = db
            .prepare_cached("SELECT EXISTS(SELECT 1 FROM input_refs WHERE project_id=?1)")?
            .query_row([project], |r| r.get(0))?;
        if !has_refs {
            return Ok(());
        }
        db.execute(
            "DELETE FROM input_refs WHERE project_id=?1 AND consumer_id IN (
                SELECT task_id FROM tasks WHERE project_id=?1 AND status='DONE'
                UNION SELECT parent_id FROM replacements WHERE project_id=?1
                      GROUP BY parent_id HAVING min(branch_done)=1
             )",
            [project],
        )?;
    }
    Ok(())
}
