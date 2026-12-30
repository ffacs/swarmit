//! Capture the project graph and verify the inputs behind maintenance decisions.
use std::collections::{BTreeMap, BTreeSet};

use super::*;

#[derive(Debug, Serialize, Default)]
pub struct GraphView {
    pub graph_version: u64,
    pub tasks: BTreeMap<String, TaskView>,
    pub artifacts: BTreeMap<String, ArtifactView>,
}

/// Task data is stored as bytes. For the agent protocol build a
/// [`crate::agent::AgentRequest`] and call its `encode` method.
#[derive(Debug, Serialize)]
pub struct TaskView {
    pub node_version: u64,
    pub status: Status,
    #[serde(serialize_with = "json_value")]
    pub payload: Vec<u8>,
    pub scope: Vec<Grant>,
    pub depends_on: Vec<String>,
    #[serde(
        skip_serializing_if = "Option::is_none",
        serialize_with = "json_result"
    )]
    pub outputs: Option<Vec<u8>>,
}

// The graph is an agent view. Internal receipts continue to fingerprint
// the original bytes, including any surrounding whitespace.
pub(super) fn json_value<S: serde::Serializer>(
    bytes: &[u8],
    serializer: S,
) -> std::result::Result<S::Ok, S::Error> {
    serializer.serialize_bytes(bytes)
}

fn json_result<S: serde::Serializer>(
    value: &Option<Vec<u8>>,
    serializer: S,
) -> std::result::Result<S::Ok, S::Error> {
    match value {
        Some(bytes) => json_value(bytes, serializer),
        None => serializer.serialize_none(),
    }
}

#[derive(Debug, Serialize)]
pub struct ArtifactView {
    pub kind: ArtifactKind,
    pub revision: Option<String>,
    pub uri: Option<String>,
}

impl GraphView {
    pub(super) fn capture(db: &Connection, project: &str) -> Result<Self> {
        let graph_version = db.query_row(
            "SELECT graph_version FROM projects WHERE project_id=?1",
            [project],
            |r| r.get(0),
        )?;
        let mut tasks = BTreeMap::new();
        let mut stmt=db.prepare(
            "SELECT t.task_id,t.node_version,t.status,t.payload,t.scope,d.outputs
             FROM tasks t LEFT JOIN deliveries d ON d.project_id=t.project_id AND d.task_id=t.task_id
             AND d.status='DONE' WHERE t.project_id=?1 AND t.status NOT IN ('DELETED','REPLACED')"
        )?;
        let mut rows = stmt.query([project])?;
        while let Some(r) = rows.next()? {
            tasks.insert(
                r.get::<_, String>(0)?,
                TaskView {
                    node_version: r.get(1)?,
                    status: r.get(2)?,
                    payload: r.get(3)?,
                    scope: serde_json::from_slice(&r.get::<_, Vec<u8>>(4)?)?,
                    depends_on: Vec::new(),
                    outputs: r.get(5)?,
                },
            );
        }
        let mut stmt=db.prepare(
            "SELECT task_id,depends_on FROM current_edges WHERE project_id=?1 ORDER BY task_id,depends_on"
        )?;
        let mut rows = stmt.query([project])?;
        while let Some(r) = rows.next()? {
            let id: String = r.get(0)?;
            tasks
                .get_mut(&id)
                .expect("active target")
                .depends_on
                .push(r.get(1)?);
        }
        let artifacts = db
            .prepare(
                "SELECT artifact_id,revision,uri,kind FROM current_artifacts WHERE project_id=?1",
            )?
            .query_map([project], |r| {
                Ok((
                    r.get(0)?,
                    ArtifactView {
                        kind: r.get(3)?,
                        revision: r.get(1)?,
                        uri: r.get(2)?,
                    },
                ))
            })?
            .collect::<rusqlite::Result<_>>()?;
        Ok(Self {
            graph_version,
            tasks,
            artifacts,
        })
    }

    pub(super) fn check(
        &self,
        db: &Connection,
        project: &str,
        nodes: &BTreeSet<&str>,
        artifacts: &BTreeSet<&str>,
    ) -> Result<()> {
        // Check unknown references before stale versions regardless of ID order.
        for &id in nodes {
            if !self.tasks.contains_key(id) {
                return Err(Rejection::MissingPrerequisite(id.to_owned()).into());
            }
        }
        if artifacts.iter().any(|id| !self.artifacts.contains_key(*id)) {
            return Err(Rejection::InvalidScope.into());
        }
        let mut lookup = db.prepare_cached(
            "SELECT node_version FROM tasks WHERE project_id=?1 AND task_id=?2
             AND status NOT IN ('DELETED','REPLACED')",
        )?;
        for &id in nodes {
            let expected = &self.tasks[id];
            if lookup
                .query_row([project, id], |r| r.get::<_, u64>(0))
                .optional()?
                != Some(expected.node_version)
            {
                return Err(Rejection::StaleNode.into());
            }
        }
        let mut lookup = db.prepare_cached(
            "SELECT revision FROM artifacts WHERE project_id=?1 AND artifact_id=?2",
        )?;
        for &id in artifacts {
            let expected = &self.artifacts[id];
            // No artifact, an unpublished artifact and a published revision are distinct.
            let revision = lookup
                .query_row([project, id], |r| r.get::<_, Option<String>>(0))
                .optional()?;
            if revision.as_ref() != Some(&expected.revision) {
                return Err(Rejection::StaleArtifact.into());
            }
        }
        Ok(())
    }
}
