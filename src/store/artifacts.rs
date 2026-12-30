//! The current integration head is independent of the task graph. Keep a
//! history of changes and a separate, scope-filtered record for each attempt.
use std::collections::HashSet;

use super::*;

mod recovery;
pub(super) use recovery::{check_migration, verify_additions, verify_required};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ArtifactKind {
    File,
    Git,
}

impl ArtifactKind {
    fn as_str(self) -> &'static str {
        match self {
            Self::File => "file",
            Self::Git => "git",
        }
    }
}

impl rusqlite::types::FromSql for ArtifactKind {
    fn column_result(value: rusqlite::types::ValueRef<'_>) -> rusqlite::types::FromSqlResult<Self> {
        match value.as_str()? {
            "file" => Ok(Self::File),
            "git" => Ok(Self::Git),
            _ => Err(rusqlite::types::FromSqlError::InvalidType),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Artifact {
    pub id: String,
    pub kind: ArtifactKind,
    pub revision: Option<String>,
    pub uri: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct PinnedArtifact {
    pub id: String,
    pub kind: ArtifactKind,
    pub base_revision: Option<String>,
    pub uri: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ArtifactSummary {
    pub id: String,
    pub kind: ArtifactKind,
    pub revision: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProjectArtifacts {
    pub project_id: String,
    pub observed_at: i64,
    pub artifacts: Vec<ArtifactSummary>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ArtifactRegistered {
    pub project_id: String,
    pub artifact: ArtifactSummary,
    pub created: bool,
}

#[derive(Debug, Clone)]
pub(crate) struct ArtifactLocation {
    pub shared: std::sync::Arc<Shared>,
    pub kind: ArtifactKind,
    pub revision: String,
    pub uri: String,
}

impl Store {
    /// Administrator-only lookup of a registered artifact's shared storage
    /// location for remote bounded file previews and Git diffs.
    pub(crate) fn inspect_artifact(
        &self,
        call: Call<'_>,
        artifact_id: &str,
        requested_revision: Option<&str>,
    ) -> Result<ArtifactLocation> {
        call.authorize(Role::Admin)?;
        if artifact_id.trim().is_empty() {
            return Err(Rejection::InvalidScope.into());
        }
        let shared = self.shared.clone().ok_or(Error::SharedUnavailable)?;
        let row: Option<(ArtifactKind, Option<String>, Option<String>)> = self
            .db
            .prepare_cached(
                "SELECT kind, revision, uri FROM current_artifacts
                 WHERE project_id=?1 AND artifact_id=?2",
            )?
            .query_row([call.project, artifact_id], |r| {
                Ok((r.get(0)?, r.get(1)?, r.get(2)?))
            })
            .optional()?;
        let (kind, head_rev, head_uri) = row.ok_or(Rejection::InvalidScope)?;
        let revision = match requested_revision {
            Some(rev) if !rev.trim().is_empty() => rev.to_owned(),
            Some(_) => return Err(Rejection::InvalidRevision.into()),
            None => head_rev.ok_or(Rejection::InvalidRevision)?,
        };
        let uri = match kind {
            ArtifactKind::Git => head_uri.ok_or(Rejection::InvalidRevision)?,
            ArtifactKind::File => {
                if requested_revision.is_none() {
                    head_uri.ok_or(Rejection::InvalidRevision)?
                } else {
                    let from_pub: Option<String> = self
                        .db
                        .prepare_cached(
                            "SELECT uri FROM artifact_publications
                             WHERE project_id=?1 AND artifact_id=?2 AND result_revision=?3
                             LIMIT 1",
                        )?
                        .query_row([call.project, artifact_id, &revision], |r| r.get(0))
                        .optional()?;
                    match from_pub {
                        Some(u) => u,
                        None => self
                            .db
                            .prepare_cached(
                                "SELECT initial_uri FROM artifact_sources
                                 WHERE project_id=?1 AND artifact_id=?2 AND initial_revision=?3",
                            )?
                            .query_row([call.project, artifact_id, &revision], |r| r.get(0))
                            .optional()?
                            .flatten()
                            .ok_or(Rejection::InvalidRevision)?,
                    }
                }
            }
        };
        Ok(ArtifactLocation {
            shared,
            kind,
            revision,
            uri,
        })
    }

    /// Live member-visible listing of registered artifacts without storage URIs.
    pub fn list_artifacts(&mut self, call: Call<'_>) -> Result<ProjectArtifacts> {
        call.authorize(Role::Member)?;
        let observed_at = self.reclaim_due(call.project)?;
        let db = self.db.transaction()?;
        let mut stmt = db.prepare_cached(
            "SELECT artifact_id,kind,revision FROM current_artifacts
             WHERE project_id=?1 ORDER BY artifact_id",
        )?;
        let artifacts = stmt
            .query_map([call.project], |row| {
                Ok(ArtifactSummary {
                    id: row.get(0)?,
                    kind: row.get(1)?,
                    revision: row.get(2)?,
                })
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        drop(stmt);
        db.commit()?;
        Ok(ProjectArtifacts {
            project_id: call.project.to_owned(),
            observed_at,
            artifacts,
        })
    }

    /// Trusted Master configuration. Registration is additive. Reopening with
    /// an original seed must never overwrite a revision published since then.
    pub fn configure_project(&mut self, project: &str, seeds: &[Artifact]) -> Result<String> {
        // Startup only. Check new sources before opening a write transaction.
        if let Some(shared) = &self.shared {
            verify_additions(&self.db, shared, project, seeds, &CancellationToken::new())?;
        }
        let tx = self.db.transaction()?;
        let snapshot = register(&tx, project, seeds, false)?;
        tx.commit()?;
        self.maintenance_inputs.remove(project);
        self.schedules.entry(project.to_owned()).or_default();
        Ok(snapshot)
    }

    pub(crate) fn shared_storage(&self) -> Option<std::sync::Arc<Shared>> {
        self.shared.clone()
    }

    /// Administrator-only runtime registration of a new File or empty Git
    /// artifact. Idempotent by `(project, caller, request_id)`.
    pub fn register_artifact(
        &mut self,
        call: Call<'_>,
        seed: &Artifact,
    ) -> Result<ArtifactRegistered> {
        let project = call.project.to_owned();
        let artifact = seed.clone();
        let result = self.write(
            call,
            Role::Admin,
            "RegisterArtifact",
            seed,
            move |db, _, _| {
                validate_sources(&project, std::slice::from_ref(&artifact))?;
                let exists: bool = db.query_row(
                    "SELECT EXISTS(SELECT 1 FROM artifacts WHERE project_id=?1 AND artifact_id=?2)",
                    params![&project, &artifact.id],
                    |r| r.get(0),
                )?;
                if exists {
                    return Err(Rejection::InvalidArtifact.into());
                }
                register(db, &project, std::slice::from_ref(&artifact), false)?;
                Ok((
                    ArtifactRegistered {
                        project_id: project,
                        artifact: ArtifactSummary {
                            id: artifact.id,
                            kind: artifact.kind,
                            revision: artifact.revision,
                        },
                        created: true,
                    },
                    |_schedule: &mut Schedule| {},
                ))
            },
        )?;
        self.maintenance_inputs.remove(call.project);
        Ok(result)
    }
}

fn validate_sources(project: &str, seeds: &[Artifact]) -> Result<()> {
    if project.trim().is_empty() {
        return Err(Error::InvalidIdentity);
    }
    let mut seen = HashSet::new();
    for seed in seeds {
        if !seen.insert(&seed.id)
            || seed.id.trim().is_empty()
            || seed.id.contains('\0')
            || (seed.revision.is_some() && seed.uri.is_none())
            || (seed.kind == ArtifactKind::File && seed.revision.is_none() && seed.uri.is_some())
            || seed
                .revision
                .iter()
                .chain(&seed.uri)
                .any(|value| value.trim().is_empty() || value.contains('\0'))
        {
            return Err(Rejection::InvalidArtifact.into());
        }
    }
    Ok(())
}

pub(super) fn register(
    tx: &Connection,
    project: &str,
    seeds: &[Artifact],
    legacy: bool,
) -> Result<String> {
    validate_sources(project, seeds)?;
    tx.execute(
        "INSERT OR IGNORE INTO projects(project_id) VALUES (?1)",
        [project],
    )?;
    let mut added = Vec::new();
    for seed in seeds {
        if tx.execute(
            "INSERT INTO artifacts(project_id,artifact_id,revision,uri) VALUES (?1,?2,?3,?4)
                 ON CONFLICT DO NOTHING",
            params![project, seed.id, seed.revision, seed.uri],
        )? == 0
        {
            let matches: bool = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM artifact_sources
                     WHERE project_id=?1 AND artifact_id=?2 AND kind=?3
                     AND initial_revision IS ?4 AND initial_uri IS ?5)",
                params![
                    project,
                    seed.id,
                    seed.kind.as_str(),
                    seed.revision,
                    seed.uri
                ],
                |r| r.get(0),
            )?;
            if matches {
                continue;
            }
            // A pre-snapshot database only recorded the revision and
            // location. Accept its explicit kind only for an exact match.
            if !legacy
                || !tx.query_row(
                    "SELECT EXISTS(SELECT 1 FROM artifacts a
                     LEFT JOIN artifact_sources s USING(project_id,artifact_id)
                     WHERE a.project_id=?1 AND a.artifact_id=?2 AND s.kind IS NULL
                     AND a.revision IS ?3 AND a.uri IS ?4)",
                    params![project, seed.id, seed.revision, seed.uri],
                    |r| r.get::<_, bool>(0),
                )?
            {
                return Err(Rejection::InvalidArtifact.into());
            }
        }
        tx.execute(
            "INSERT INTO artifact_sources(project_id,artifact_id,kind,initial_revision,initial_uri)
                 VALUES (?1,?2,?3,?4,?5)",
            params![
                project,
                seed.id,
                seed.kind.as_str(),
                seed.revision,
                seed.uri
            ],
        )?;
        added.push(seed.clone());
    }
    // A first snapshot is a complete baseline, including migrated resources.
    if added.is_empty()
        || !tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM integration_snapshots WHERE project_id=?1)",
            [project],
            |r| r.get::<_, bool>(0),
        )?
    {
        head(tx, project)
    } else {
        advance(tx, project, &added)
    }
}

pub(super) fn advance(db: &Connection, project: &str, changes: &[Artifact]) -> Result<String> {
    let id = uuid::Uuid::new_v4().to_string();
    db.execute(
        "INSERT INTO integration_snapshots(project_id,snapshot_id,changes) VALUES (?1,?2,?3)",
        params![project, id, serde_json::to_vec(changes)?],
    )?;
    Ok(id)
}

pub(super) fn head(db: &Connection, project: &str) -> Result<String> {
    let current = db
        .query_row(
            "SELECT snapshot_id FROM integration_snapshots
         WHERE project_id=?1 ORDER BY publication_order DESC LIMIT 1",
            [project],
            |r| r.get(0),
        )
        .optional()?;
    match current {
        Some(id) => Ok(id),
        None => {
            let mut stmt = db.prepare(
                "SELECT artifact_id,kind,revision,uri FROM current_artifacts WHERE project_id=?1
                 ORDER BY artifact_id",
            )?;
            let initial = stmt
                .query_map([project], |row| {
                    Ok(Artifact {
                        id: row.get(0)?,
                        kind: row.get(1)?,
                        revision: row.get(2)?,
                        uri: row.get(3)?,
                    })
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            advance(db, project, &initial)
        }
    }
}

pub(super) fn pin(db: &Connection, project: &str, task: &str, lease: &str) -> Result<()> {
    let scope: Vec<u8> = db.query_row(
        "SELECT scope FROM tasks WHERE project_id=?1 AND task_id=?2",
        [project, task],
        |r| r.get(0),
    )?;
    let scope: Vec<Grant> = serde_json::from_slice(&scope)?;
    let mut pins = Vec::new();
    let mut seen = HashSet::new();
    let mut lookup = db.prepare_cached(
        "SELECT kind,revision,uri FROM current_artifacts WHERE project_id=?1 AND artifact_id=?2",
    )?;
    for grant in &scope {
        if seen.insert(&grant.id) {
            pins.push(lookup.query_row([project, &grant.id], |r| {
                Ok(PinnedArtifact {
                    id: grant.id.clone(),
                    kind: r.get(0)?,
                    base_revision: r.get(1)?,
                    uri: r.get(2)?,
                })
            })?);
        }
    }
    let snapshot = head(db, project)?;
    db.execute(
        "INSERT INTO attempt_snapshots(project_id,lease_id,snapshot_id,artifacts) VALUES (?1,?2,?3,?4)",
        params![project,lease,snapshot,serde_json::to_vec(&pins)?],
    )?;
    Ok(())
}

pub(super) fn pinned(
    db: &Connection,
    project: &str,
    lease: &str,
) -> Result<(String, Vec<PinnedArtifact>)> {
    let (id, pins) = db
        .query_row(
            "SELECT snapshot_id,artifacts FROM attempt_snapshots
         WHERE project_id=?1 AND lease_id=?2",
            [project, lease],
            |r| Ok((r.get(0)?, r.get::<_, Vec<u8>>(1)?)),
        )
        .optional()?
        .ok_or(Error::MissingSnapshot)?;
    Ok((id, serde_json::from_slice(&pins)?))
}

pub(super) fn recover(db: &Connection, project: &str, legacy: bool) -> Result<()> {
    let missing=db.query_row(
        "SELECT a.artifact_id FROM artifacts a LEFT JOIN artifact_sources s USING(project_id,artifact_id)
         WHERE a.project_id=?1 AND s.kind IS NULL LIMIT 1",
        [project],|r|r.get(0),
    ).optional()?;
    if let Some(id) = missing {
        return Err(Error::MissingSource {
            project: project.into(),
            id,
        });
    }
    if legacy {
        // Never turn a path-limited legacy repository grant into access to
        // a whole file, even when a supplied URI and revision happen to match.
        let mut scopes = db.prepare(
            "SELECT DISTINCT scope FROM tasks WHERE project_id=?1
             AND status IN ('PENDING','RUNNING','FAILED')",
        )?;
        let mut rows = scopes.query([project])?;
        while let Some(row) = rows.next()? {
            let grants: Vec<Grant> = serde_json::from_slice(&row.get::<_, Vec<u8>>(0)?)?;
            tasks::check_scope(db, project, &grants)?;
        }
    }
    let mut active = db.prepare(
        "SELECT a.task_id,a.lease_id FROM attempts a
         LEFT JOIN attempt_snapshots s USING(project_id,lease_id)
         LEFT JOIN integration_snapshots i USING(project_id,snapshot_id)
         WHERE a.project_id=?1 AND a.ended_at IS NULL AND i.snapshot_id IS NULL",
    )?;
    let rows = active
        .query_map([project], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    for (task, lease) in rows {
        if !legacy {
            return Err(Error::MissingSnapshot);
        }
        // Earlier databases had no way to publish revisions. Only those can
        // be upgraded from their initial state without changing live inputs.
        pin(db, project, &task, &lease)?;
    }
    Ok(())
}
