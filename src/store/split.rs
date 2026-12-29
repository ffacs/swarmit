use std::collections::BTreeMap;

use super::*;

/// Record a completed branch in the success transaction. Only the last child
/// can complete its parent's branch. Neither deletion nor replacement itself
/// satisfies this condition. A partial index avoids scanning all siblings.
pub(super) fn finish_branch(db: &Connection, project: &str, task: &str) -> Result<()> {
    let mut child = task.to_owned();
    while let Some(parent) = db
        .query_row(
            "UPDATE replacements SET branch_done=1
         WHERE project_id=?1 AND child_id=?2 AND branch_done=0 RETURNING parent_id",
            [project, &child],
            |r| r.get::<_, String>(0),
        )
        .optional()?
    {
        let waiting: bool = db.query_row(
            "SELECT EXISTS(SELECT 1 FROM replacements WHERE project_id=?1 AND parent_id=?2 AND branch_done=0)",
            [project, &parent], |r| r.get(0),
        )?;
        if waiting {
            break;
        }
        child = parent;
    }
    Ok(())
}

/// A path grant includes that path and its descendants, with a component
/// boundary. An empty path list means the whole artifact. Read and write
/// permissions are independent and can each span several grants.
fn covers(scope: &[Grant], child: &Grant) -> bool {
    let matching = scope
        .iter()
        .filter(|p| p.id == child.id && p.access == child.access);
    if matching.clone().any(|grant| grant.paths.is_empty()) {
        return true;
    }
    !child.paths.is_empty()
        && child.paths.iter().all(|path| {
            matching.clone().flat_map(|p| &p.paths).any(|prefix| {
                path == prefix
                    || path
                        .strip_prefix(prefix)
                        .is_some_and(|tail| tail.starts_with('/'))
            })
        })
}

/// Run inside the delivery savepoint after the current lease and its bound
/// node version have been verified. Only the final graph may be published.
pub(super) fn replace(
    db: &Connection,
    project: &str,
    schedule: &Schedule,
    binding: &Binding,
    children: &[ProposedTask],
    now: i64,
) -> Result<(BTreeMap<String, String>, Schedule)> {
    if children.is_empty() {
        return Err(Rejection::EmptySplit.into());
    }
    let parent = &binding.task_id;
    let original = schedule.node(parent).ok_or(Rejection::MissingTask)?;
    let scope: Vec<u8> = db.query_row(
        "SELECT scope FROM tasks WHERE project_id=?1 AND task_id=?2",
        [project, parent],
        |r| r.get(0),
    )?;
    let scope: Vec<Grant> = serde_json::from_slice(&scope)?;

    // Allocate all permanent IDs before resolving any edge. A writer can be
    // listed before both of its producers in the Worker's proposal.
    let mut mapping = BTreeMap::new();
    let mut nodes = Vec::with_capacity(children.len());
    for child in children {
        if child.id.trim().is_empty() || mapping.contains_key(&child.id) {
            return Err(Rejection::InvalidLocalId(child.id.clone()).into());
        }
        tasks::validate(db, project, &child.task)?;
        if child.task.scope.iter().any(|c| !covers(&scope, c)) {
            return Err(Rejection::InvalidScope.into());
        }
        let (id, creation_order) = tasks::insert_node(db, project, &child.task)?;
        nodes.push(Task {
            id: id.clone(),
            creation_order,
            status: Status::Pending,
        });
        db.execute(
            "INSERT INTO replacements(project_id,parent_id,local_id,child_id) VALUES (?1,?2,?3,?4)",
            [project, parent, &child.id, &id],
        )?;
        mapping.insert(child.id.clone(), id);
    }

    let mut edges = Vec::new();
    for child in children {
        let id = &mapping[&child.id];
        if child.task.depends_on.is_empty() {
            for dep in &original.dependencies {
                tasks::connect(db, project, dep, id)?;
            }
        }
        for local in &child.task.depends_on {
            let dep = mapping
                .get(local)
                .ok_or_else(|| Rejection::MissingPrerequisite(local.clone()))?;
            tasks::connect(db, project, dep, id)?;
            edges.push(Dependency {
                task_id: id.clone(),
                depends_on: dep.clone(),
            });
        }
    }
    // A cycle crossing the new boundary would contract to a cycle through
    // the old parent. Only internal edges can introduce a new cycle.
    let subgraph = match Schedule::rebuild(nodes, edges) {
        Err(ScheduleError::Cycle) => return Err(Rejection::Cycle.into()),
        other => other?,
    };
    let exits: Vec<_> = subgraph.leaves().collect();
    // Successors may have been added since the claim. Bump each target only
    // once for the replacement of its direct prerequisite set.
    for successor in schedule.dependents(parent) {
        for exit in &exits {
            tasks::connect(db, project, exit, successor)?;
        }
        db.execute(
            "UPDATE tasks SET node_version=node_version+1 WHERE project_id=?1 AND task_id=?2",
            [project, successor],
        )?;
    }
    // current_edges and Schedule both exclude historical edges touching the parent.
    db.execute(
        "UPDATE tasks SET status='REPLACED',node_version=node_version+1
         WHERE project_id=?1 AND task_id=?2",
        [project, parent],
    )?;
    db.execute(
        "UPDATE attempts SET ended_at=?3,outcome='SPLIT' WHERE project_id=?1 AND lease_id=?2",
        params![project, binding.lease_id, now],
    )?;
    tasks::bump_graph(db, project)?;
    Ok((mapping, subgraph))
}
