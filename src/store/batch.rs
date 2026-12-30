//! Only the new subgraph can introduce a cycle. Validate its edges and
//! publish nodes in dependency order without reloading the project.
use super::*;

#[derive(Clone, Debug, Serialize)]
pub struct BatchTask {
    pub id: String,
    pub task: NewTask,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(default, skip_serializing_if = "TaskOptions::is_default")]
    pub options: TaskOptions,
}

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BatchCreated {
    pub graph_version: u64,
    pub mapping: BTreeMap<String, String>,
}

#[derive(Clone, Debug, Serialize)]
pub struct Rebuild {
    pub root_task_id: String,
    pub graph_version: u64,
    pub node_versions: BTreeMap<String, u64>,
    pub tasks: Vec<BatchTask>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub replace_subgraph: bool,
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
            let (receipt, nodes) = stage(db, call.project, graph, None, tasks)?;
            check(&receipt)?;
            Ok((receipt, move |graph: &mut Schedule| publish(graph, nodes)))
        })
    }

    pub fn rebuild_tasks(&mut self, call: Call<'_>, plan: &Rebuild) -> Result<BatchCreated> {
        self.rebuild_tasks_checked(call, plan, |_| Ok(()))
    }

    pub(crate) fn rebuild_tasks_checked(
        &mut self,
        call: Call<'_>,
        plan: &Rebuild,
        check: impl FnOnce(&BatchCreated) -> Result<()>,
    ) -> Result<BatchCreated> {
        self.write(call, Role::Admin, "RebuildTasks", plan, |db, graph, _| {
            let graph = graph.ok_or(Rejection::MissingTask)?;
            let retired = plan.retire(db, call.project, graph)?;
            let retired_set: std::collections::HashSet<&str> =
                retired.iter().map(String::as_str).collect();
            if plan.replace_subgraph {
                let mut exists = db.prepare_cached(
                    "SELECT EXISTS(SELECT 1 FROM tasks WHERE project_id=?1 AND task_id=?2)",
                )?;
                for task in &plan.tasks {
                    if !retired_set.contains(task.id.as_str())
                        && exists.query_row([call.project, &task.id], |r| r.get::<_, bool>(0))?
                    {
                        return Err(Rejection::InvalidLocalId(task.id.clone()).into());
                    }
                }
            }
            let (receipt, nodes) = stage(
                db,
                call.project,
                Some(graph),
                Some(&retired_set),
                &plan.tasks,
            )?;
            check(&receipt)?;
            Ok((receipt, move |graph: &mut Schedule| {
                graph.retire_blocked(&retired);
                publish(graph, nodes);
            }))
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

impl Rebuild {
    // Always derive membership from the committed graph. The caller cannot
    // omit a join or retire an unrelated task by editing the exported order.
    fn retire(&self, db: &Connection, project: &str, graph: &Schedule) -> Result<Vec<String>> {
        let version: u64 = db.query_row(
            "SELECT graph_version FROM projects WHERE project_id=?1",
            [project],
            |r| r.get(0),
        )?;
        if version != self.graph_version {
            return Err(Rejection::StaleGraph.into());
        }
        let root = graph
            .node(&self.root_task_id)
            .ok_or(Rejection::MissingTask)?;
        if root.status != Status::Failed {
            return Err(Rejection::StaleFailure.into());
        }
        let order = export::rebuild_order(graph, &self.root_task_id);
        if self.node_versions.len() != order.len()
            || (!self.replace_subgraph && self.tasks.iter().map(|node| &node.id).ne(&order))
        {
            return Err(Rejection::InvalidBatch.into());
        }
        let mut retire = db.prepare_cached(
            "UPDATE tasks SET status='DELETED',node_version=node_version+1
             WHERE project_id=?1 AND task_id=?2 AND node_version=?3 AND status=?4",
        )?;
        for id in order.iter().rev() {
            let version = *self.node_versions.get(id).ok_or(Rejection::InvalidBatch)?;
            let status = if id == &self.root_task_id {
                "FAILED"
            } else {
                "PENDING"
            };
            if version > i64::MAX as u64
                || retire.execute(params![project, id, version, status])? != 1
            {
                return Err(Rejection::StaleNode.into());
            }
        }
        Ok(order)
    }
}

struct Pending {
    id: String,
    creation_order: u64,
    depends_on: Vec<String>,
    priority: i32,
    tags: std::collections::BTreeSet<String>,
}

fn publish(graph: &mut Schedule, nodes: Vec<Pending>) {
    for node in nodes {
        graph.apply_add_with_scheduling(
            node.id,
            node.creation_order,
            &node.depends_on,
            node.priority,
            node.tags,
        );
    }
}

fn stage(
    db: &Connection,
    project: &str,
    graph: Option<&Schedule>,
    retired: Option<&std::collections::HashSet<&str>>,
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
        tasks::validate_options(&node.options)?;
        let (id, order) = tasks::insert_node(db, project, &node.task)?;
        tasks::insert_name(db, project, &id, node.name.as_deref())?;
        tasks::insert_options(db, project, &id, &node.options)?;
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
            } else if retired.is_some_and(|set| set.contains(dep.as_str()))
                || graph.and_then(|s| s.node(dep)).is_none()
            {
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
        metrics::added(db, project, graph, &id, &depends_on)?;
        let tags = tasks::validate_tags(&node.options.tags)?;
        nodes.push(Pending {
            id,
            creation_order: orders[index],
            depends_on,
            priority: node.options.priority,
            tags,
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
