use std::collections::HashSet;

use super::*;

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Hash)]
#[serde(rename_all = "lowercase")]
pub enum Access {
    Read,
    Write,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Grant {
    pub id: String,
    pub access: Access,
    #[serde(default)]
    pub paths: Vec<String>,
}

#[derive(Debug, Serialize)]
pub struct NewTask {
    pub depends_on: Vec<String>,
    /// The original Protobuf bytes. Empty means absent, b"null" is a value.
    pub payload: Vec<u8>,
    pub scope: Vec<Grant>,
}

#[derive(Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct TaskCreated {
    pub task_id: String,
    pub status: Status,
}

pub(super) fn valid_json(bytes: &[u8]) -> bool {
    std::str::from_utf8(bytes)
        .is_ok_and(|s| serde_json::from_str::<&serde_json::value::RawValue>(s).is_ok())
}

fn check_scope(db: &Connection, project: &str, grants: &[Grant]) -> Result<()> {
    let mut seen = HashSet::new();
    for grant in grants {
        if !seen.insert((&grant.id, grant.access))
            || grant.id.trim().is_empty()
            || grant.paths.iter().any(|path| {
                path.contains(['\\', '\0'])
                    || path.split('/').any(|part| matches!(part, "" | "." | ".."))
            })
            || !db.query_row(
                "SELECT EXISTS(SELECT 1 FROM artifacts WHERE project_id=?1 AND artifact_id=?2)",
                [project, &grant.id],
                |r| r.get::<_, bool>(0),
            )?
        {
            return Err(Rejection::InvalidScope.into());
        }
    }
    Ok(())
}

impl Store {
    pub fn add_task(&mut self, call: Call<'_>, task: &NewTask) -> Result<TaskCreated> {
        self.write(call, Role::Admin, "AddTask", task, |db, schedule, _| {
            if !valid_json(&task.payload) {
                return Err(Rejection::InvalidPayload.into());
            }
            check_scope(db, call.project, &task.scope)?;
            let mut seen = HashSet::new();
            for id in &task.depends_on {
                if !seen.insert(id) {
                    return Err(Rejection::DuplicatePrerequisite(id.clone()).into());
                }
                // The scheduling index excludes DELETED and REPLACED history.
                if schedule.and_then(|s| s.node(id)).is_none() {
                    return Err(Rejection::MissingPrerequisite(id.clone()).into());
                }
            }
            let id = uuid::Uuid::new_v4().to_string();
            db.execute(
                "INSERT INTO projects(project_id, graph_version) VALUES (?1,1)
                 ON CONFLICT(project_id) DO UPDATE SET graph_version=graph_version+1",
                [call.project],
            )?;
            let order = db.query_row(
                "INSERT INTO tasks(project_id, task_id, payload, scope, status)
                 VALUES (?1,?2,?3,?4,'PENDING') RETURNING creation_order",
                params![
                    call.project,
                    id,
                    task.payload,
                    serde_json::to_vec(&task.scope)?
                ],
                |row| row.get(0),
            )?;
            for dep in &task.depends_on {
                db.execute(
                    "INSERT INTO dependencies(project_id, task_id, depends_on) VALUES (?1,?2,?3)",
                    [call.project, &id, dep],
                )?;
            }
            Ok((
                TaskCreated {
                    task_id: id.clone(),
                    status: Status::Pending,
                },
                move |schedule: &mut Schedule| schedule.apply_add(id, order, &task.depends_on),
            ))
        })
    }
}
