use std::collections::BTreeSet;

use super::*;

#[derive(Debug, Serialize)]
pub struct TaskExport {
    pub project_id: String,
    pub graph_version: u64,
    pub root_task_id: String,
    pub failure: Failure,
    pub tasks: Vec<TaskDetails>,
    pub delete_order: Vec<String>,
    pub add_order: Vec<String>,
}

impl TaskExport {
    pub fn encode_json(&self) -> serde_json::Result<Vec<u8>> {
        crate::json::encode(self)
    }
}

impl Store {
    pub fn export_task(&mut self, call: Call<'_>, root: &str) -> Result<TaskExport> {
        call.authorize(Role::Admin)?;
        self.reclaim_due(call.project)?;
        // The same writer owns both the committed graph and this transaction.
        let graph = self
            .schedules
            .get(call.project)
            .ok_or(Rejection::MissingTask)?;
        let node = graph.node(root).ok_or(Rejection::MissingTask)?;
        if node.status != Status::Failed {
            return Err(Rejection::StaleFailure.into());
        }
        let add_order = rebuild_order(graph, root);
        let db = self.db.transaction()?;
        let graph_version = db.query_row(
            "SELECT graph_version FROM projects WHERE project_id=?1",
            [call.project],
            |r| r.get(0),
        )?;
        let failure =
            failures::last_failure(&db, call.project, root)?.ok_or(Rejection::StaleFailure)?;
        let tasks = add_order
            .iter()
            .map(|id| TaskDetails::load(&db, call.project, id))
            .collect::<Result<_>>()?;
        db.commit()?;
        Ok(TaskExport {
            project_id: call.project.to_owned(),
            graph_version,
            root_task_id: root.to_owned(),
            failure,
            tasks,
            delete_order: add_order.iter().rev().cloned().collect(),
            add_order,
        })
    }
}

// Count only edges inside the affected subgraph. A join must wait for all
// its affected parents, even if it is also a direct child of the failed root.
fn rebuild_order(graph: &Schedule, root: &str) -> Vec<String> {
    let mut pending = vec![root];
    let mut incoming = HashMap::new();
    while let Some(id) = pending.pop() {
        for child in graph.dependents(id) {
            let count = incoming.entry(child).or_insert(0usize);
            if *count == 0 {
                pending.push(child);
            }
            *count += 1;
        }
    }
    let mut ready = BTreeSet::from([(0, root)]);
    let mut order = Vec::with_capacity(incoming.len() + 1);
    while let Some((_, id)) = ready.pop_first() {
        order.push(id.to_owned());
        for child in graph.dependents(id) {
            let count = incoming.get_mut(child).expect("counted successor");
            *count -= 1;
            if *count == 0 {
                let node = graph.node(child).expect("active successor");
                ready.insert((node.creation_order, child));
            }
        }
    }
    order
}
