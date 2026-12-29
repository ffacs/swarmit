//! Incompatible goals are a decision for the project members. A revision
//! supersedes exactly the questions that cited the edited version.
use std::collections::BTreeMap;

use super::*;

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ConflictReport {
    pub requirement_ids: Vec<String>,
    pub question: String,
}

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Conflict {
    pub versions: BTreeMap<String, u64>,
    pub question: String,
}

pub(super) fn record(
    db: &Connection,
    input: &MaintenanceInput,
    reports: &[ConflictReport],
) -> Result<()> {
    if reports.is_empty() {
        return Ok(());
    }
    let reviewed: HashMap<_, _> = input
        .requirements
        .iter()
        .map(|r| (&r.requirement_id, r.current.version))
        .collect();
    for report in reports {
        let question = report.question.trim();
        let mut versions = BTreeMap::new();
        for id in &report.requirement_ids {
            let version = reviewed.get(id).ok_or(Rejection::MissingRequirement)?;
            versions.insert(id, *version);
        }
        if versions.len() < 2
            || versions.len() != report.requirement_ids.len()
            || question.is_empty()
        {
            return Err(Rejection::InvalidConflict.into());
        }
        // A canonical, ordered version map deduplicates repeated timer reports.
        db.execute(
            "INSERT INTO requirement_conflicts(project_id,versions,question) VALUES (?1,?2,?3)
             ON CONFLICT DO NOTHING",
            params![
                input.project_id,
                serde_json::to_string(&versions)?,
                question
            ],
        )?;
    }
    Ok(())
}

pub(super) fn supersede(
    db: &Connection,
    project: &str,
    id: &str,
    version: u64,
    now: i64,
) -> Result<()> {
    db.execute(
        "UPDATE requirement_conflicts SET superseded_at=?4
         WHERE project_id=?1 AND superseded_at IS NULL AND EXISTS (
            SELECT 1 FROM json_each(versions) WHERE key=?2 AND value=?3
         )",
        params![project, id, version, now],
    )?;
    Ok(())
}

pub(super) fn pending(db: &Connection, project: &str) -> Result<Vec<Conflict>> {
    let mut query = db.prepare_cached(
        "SELECT versions,question FROM requirement_conflicts
         WHERE project_id=?1 AND superseded_at IS NULL ORDER BY versions,question",
    )?;
    let mut rows = query.query([project])?;
    let mut out = Vec::new();
    while let Some(row) = rows.next()? {
        out.push(Conflict {
            versions: serde_json::from_str(&row.get::<_, String>(0)?)?,
            question: row.get(1)?,
        });
    }
    Ok(out)
}

pub(super) fn blocked(db: &Connection, project: &str) -> Result<Vec<BTreeMap<String, u64>>> {
    let mut query = db.prepare_cached(
        "SELECT DISTINCT versions FROM requirement_conflicts
         WHERE project_id=?1 AND superseded_at IS NULL ORDER BY versions",
    )?;
    let mut rows = query.query([project])?;
    let mut out = Vec::new();
    while let Some(row) = rows.next()? {
        out.push(serde_json::from_str(&row.get::<_, String>(0)?)?);
    }
    Ok(out)
}
