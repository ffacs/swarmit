//! Only the new subgraph can introduce a cycle. Validate its edges and
//! publish nodes in dependency order without reloading the project.
use super::*;

#[derive(Clone, Debug, Serialize)]
pub struct BatchTask {
    pub id: String,
    pub task: NewTask,
}

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BatchCreated {
    pub graph_version: u64,
    pub mapping: BTreeMap<String, String>,
}

impl Store {
    pub fn add_tasks(&mut self, call: Call<'_>, tasks: &[BatchTask]) -> Result<BatchCreated> {
        self.add_tasks_checked(call, tasks, |_| Ok(()))
    }

    pub(crate) fn add_tasks_checked(
        &mut self,
        call: Call<'_>,
        tasks: &[BatchTask],
        check: impl FnOnce(&BatchCreated) -> Result<()>,
    ) -> Result<BatchCreated> {
        self.write(call, Role::Admin, "AddTasks", &tasks, |db, graph, _| {
            let mut exists = db.prepare_cached(
                "SELECT EXISTS(SELECT 1 FROM tasks WHERE project_id=?1 AND task_id=?2)",
            )?;
            for task in tasks {
                if exists.query_row([call.project, &task.id], |r| r.get::<_, bool>(0))? {
                    return Err(Rejection::InvalidLocalId(task.id.clone()).into());
                }
            }
            let (receipt, nodes) = stage(db, call.project, graph, tasks)?;
            check(&receipt)?;
            Ok((receipt, move |graph: &mut Schedule| publish(graph, nodes)))
        })
    }

    pub(crate) fn reject_batch(
        &mut self,
        call: Call<'_>,
        method: &'static str,
        digest: [u8; 32],
        reason: Rejection,
    ) -> Result<BatchCreated> {
        self.write::<_, fn(&mut Schedule)>(call, Role::Admin, method, &digest, |_, _, _| {
            Err(reason.into())
        })
    }
}

struct Pending {
    id: String,
    creation_order: u64,
    depends_on: Vec<String>,
}

fn publish(graph: &mut Schedule, nodes: Vec<Pending>) {
    for node in nodes {
        graph.apply_add(node.id, node.creation_order, &node.depends_on);
    }
}

fn stage(
    db: &Connection,
    project: &str,
    graph: Option<&Schedule>,
    tasks: &[BatchTask],
) -> Result<(BatchCreated, Vec<Pending>)> {
    if tasks.is_empty() {
        return Err(Rejection::InvalidBatch.into());
    }
    tasks::bump_graph(db, project)?;
    let graph_version = db.query_row(
        "SELECT graph_version FROM projects WHERE project_id=?1",
        [project],
        |r| r.get(0),
    )?;
    let mut indices = HashMap::with_capacity(tasks.len());
    let mut mapping = BTreeMap::new();
    let mut orders = Vec::with_capacity(tasks.len());
    for (index, node) in tasks.iter().enumerate() {
        if node.id.trim().is_empty() || indices.insert(node.id.as_str(), index).is_some() {
            return Err(Rejection::InvalidLocalId(node.id.clone()).into());
        }
        tasks::validate(db, project, &node.task)?;
        let (id, order) = tasks::insert_node(db, project, &node.task)?;
        mapping.insert(node.id.clone(), id);
        orders.push(order);
    }

    // Preserve creation order for the ready queue, even for forward references.
    let mut incoming = vec![0usize; tasks.len()];
    let mut children = vec![Vec::new(); tasks.len()];
    let mut ready = Vec::new();
    for (index, node) in tasks.iter().enumerate() {
        for dep in &node.task.depends_on {
            if let Some(&parent) = indices.get(dep.as_str()) {
                incoming[index] += 1;
                children[parent].push(index);
            } else if graph.and_then(|s| s.node(dep)).is_none() {
                return Err(Rejection::MissingPrerequisite(dep.clone()).into());
            }
        }
        if incoming[index] == 0 {
            ready.push(index);
        }
    }
    let mut nodes = Vec::with_capacity(tasks.len());
    while let Some(index) = ready.pop() {
        let node = &tasks[index];
        let id = mapping[&node.id].clone();
        let mut depends_on = Vec::with_capacity(node.task.depends_on.len());
        for dep in &node.task.depends_on {
            let source = mapping.get(dep).unwrap_or(dep);
            tasks::connect(db, project, source, &id)?;
            depends_on.push(source.clone());
        }
        nodes.push(Pending {
            id,
            creation_order: orders[index],
            depends_on,
        });
        for &child in &children[index] {
            incoming[child] -= 1;
            if incoming[child] == 0 {
                ready.push(child);
            }
        }
    }
    if nodes.len() != tasks.len() {
        return Err(Rejection::Cycle.into());
    }
    Ok((
        BatchCreated {
            graph_version,
            mapping,
        },
        nodes,
    ))
}
