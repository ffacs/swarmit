use super::*;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum PlanningState {
    PendingPlan,
    Planning,
    PlanFailed,
    Planned,
}

impl rusqlite::types::FromSql for PlanningState {
    fn column_result(value: rusqlite::types::ValueRef<'_>) -> rusqlite::types::FromSqlResult<Self> {
        match value.as_str()? {
            "PENDING_PLAN" => Ok(Self::PendingPlan),
            "PLANNING" => Ok(Self::Planning),
            "PLAN_FAILED" => Ok(Self::PlanFailed),
            "PLANNED" => Ok(Self::Planned),
            _ => Err(rusqlite::types::FromSqlError::InvalidType),
        }
    }
}

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct AcceptedRequirement {
    pub requirement_id: String,
    pub requirement_version: u64,
    pub state: PlanningState,
}

fn insert_version(
    db: &Connection,
    call: Call<'_>,
    id: String,
    version: u64,
    goal: &str,
    now: i64,
) -> Result<AcceptedRequirement> {
    if goal.trim().is_empty() {
        return Err(Rejection::BlankGoal.into());
    }
    // The current PENDING_PLAN row itself is the durable unit of pending work.
    db.execute(
        "INSERT INTO requirement_versions(project_id,requirement_id,version,goal,author,created_at)
         VALUES (?1,?2,?3,?4,?5,?6)",
        params![call.project, id, version, goal, call.caller, now],
    )?;
    Ok(AcceptedRequirement {
        requirement_id: id,
        requirement_version: version,
        state: PlanningState::PendingPlan,
    })
}

impl Store {
    pub fn submit_requirement(
        &mut self,
        call: Call<'_>,
        goal: &str,
    ) -> Result<AcceptedRequirement> {
        let notify = self.planning_notification(call.project);
        self.write(
            call,
            Role::Member,
            "SubmitRequirement",
            &goal,
            |db, _, now| {
                let id = uuid::Uuid::new_v4().to_string();
                db.execute(
                    "INSERT OR IGNORE INTO projects(project_id) VALUES (?1)",
                    [call.project],
                )?;
                db.execute(
                    "INSERT INTO requirements(project_id,requirement_id,submitter,current_version)
                 VALUES (?1,?2,?3,1)",
                    [call.project, &id, call.caller],
                )?;
                Ok((insert_version(db, call, id, 1, goal, now)?, notify))
            },
        )
    }

    pub fn revise_requirement(
        &mut self,
        call: Call<'_>,
        id: &str,
        expected_version: u64,
        goal: &str,
    ) -> Result<AcceptedRequirement> {
        let notify = self.planning_notification(call.project);
        self.write_checked(
            call, Role::Member, "ReviseRequirement", &(id, expected_version, goal),
            |db| {
                // A demoted administrator cannot replay an edit of another user's goal.
                if call.role != Role::Admin && db.query_row(
                    "SELECT EXISTS(SELECT 1 FROM requirements
                     WHERE project_id=?1 AND requirement_id=?2 AND submitter<>?3)",
                    [call.project, id, call.caller], |r| r.get::<_,bool>(0),
                )? {
                    return Err(Error::Forbidden);
                }
                Ok(())
            },
            |db, _, now| {
                let current = db.query_row(
                    "SELECT current_version FROM requirements WHERE project_id=?1 AND requirement_id=?2",
                    [call.project, id], |r| r.get::<_,u64>(0),
                ).optional()?.ok_or(Rejection::MissingRequirement)?;
                if current != expected_version {
                    return Err(Rejection::StaleRequirement.into());
                }
                conflicts::supersede(db,call.project,id,current,now)?;
                db.execute(
                    "UPDATE requirement_versions SET state='PENDING_PLAN', invocation_id=NULL
                     WHERE project_id=?1 AND requirement_id=?2 AND version=?3 AND state='PLANNING'",
                    params![call.project, id, current],
                )?;
                db.execute(
                    "UPDATE requirements SET current_version=current_version+1
                     WHERE project_id=?1 AND requirement_id=?2",
                    [call.project, id],
                )?;
                Ok((insert_version(db,call,id.to_owned(),current+1,goal,now)?, notify))
            },
        )
    }
}
