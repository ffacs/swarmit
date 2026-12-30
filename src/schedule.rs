//! Scheduling projection of one project's committed tasks and dependencies.
//!
//! The project writer owns this index. It checks leases and versions outside
//! the index, then publishes each change here only after the transaction commits.

use std::cmp::Reverse;
use std::collections::{BTreeSet, HashMap};
use std::fmt;

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum Status {
    Pending,
    Running,
    Done,
    Failed,
    Replaced,
    Deleted,
}

impl Status {
    fn is_retired(self) -> bool {
        matches!(self, Self::Replaced | Self::Deleted)
    }
}

/// The scheduling fields of a task row. Payloads never influence readiness.
#[derive(Debug)]
pub struct Task {
    pub id: String,
    pub creation_order: u64,
    pub status: Status,
}

/// A direct edge from `depends_on` to `task_id`.
#[derive(Debug, PartialEq, Eq)]
pub struct Dependency {
    pub task_id: String,
    pub depends_on: String,
}

#[derive(Debug, PartialEq, Eq)]
pub enum ScheduleError {
    DuplicateTask(String),
    UnknownTask(String),
    DuplicateDependency(Dependency),
    Cycle,
    UnfinishedPrerequisites(String),
    NotQueueHead(String),
    NotRunning(String),
}

impl fmt::Display for ScheduleError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::DuplicateTask(id) => write!(f, "duplicate task {id}"),
            Self::UnknownTask(id) => write!(f, "unknown task {id}"),
            Self::DuplicateDependency(edge) => {
                write!(
                    f,
                    "duplicate dependency {} -> {}",
                    edge.depends_on, edge.task_id
                )
            }
            Self::Cycle => f.write_str("cycle in task dependencies"),
            Self::UnfinishedPrerequisites(id) => {
                write!(f, "task {id} started with unfinished prerequisites")
            }
            Self::NotQueueHead(id) => write!(f, "task {id} is not at the ready queue head"),
            Self::NotRunning(id) => write!(f, "task {id} is not running"),
        }
    }
}

impl std::error::Error for ScheduleError {}

#[derive(Debug)]
pub struct Node {
    pub creation_order: u64,
    pub priority: i32,
    pub tags: BTreeSet<String>,
    pub status: Status,
    pub dependencies: BTreeSet<String>,
    /// Number of direct prerequisites that have not reached DONE.
    pub remaining: usize,
}

impl Node {
    fn is_ready(&self) -> bool {
        self.status == Status::Pending && self.remaining == 0
    }

    pub(crate) fn matches(&self, capabilities: &BTreeSet<String>) -> bool {
        self.tags.is_empty() || self.tags.is_subset(capabilities)
    }

    fn ready_key(&self, id: String) -> (Reverse<i32>, u64, String) {
        (Reverse(self.priority), self.creation_order, id)
    }
}

#[derive(Debug, Default)]
pub struct Schedule {
    nodes: HashMap<String, Node>,
    dependents: HashMap<String, Vec<String>>,
    // Ordered by highest priority first, then earliest creation_order, then task ID.
    ready: BTreeSet<(Reverse<i32>, u64, String)>,
}

impl Schedule {
    /// Rebuild from a single project snapshot in arbitrary row order. Include
    /// retired tasks if the input contains their historical edges. Such edges
    /// are ignored before checking uniqueness in the active graph. Task ID
    /// breaks ties if two rows have the same creation order.
    pub fn rebuild(
        tasks: impl IntoIterator<Item = Task>,
        dependencies: impl IntoIterator<Item = Dependency>,
    ) -> Result<Self, ScheduleError> {
        let mut nodes = HashMap::new();
        for task in tasks {
            let node = Node {
                creation_order: task.creation_order,
                priority: 0,
                tags: BTreeSet::new(),
                status: task.status,
                dependencies: BTreeSet::new(),
                remaining: 0,
            };
            if nodes.insert(task.id.clone(), node).is_some() {
                return Err(ScheduleError::DuplicateTask(task.id));
            }
        }

        let mut dependents: HashMap<String, Vec<String>> = HashMap::new();
        for edge in dependencies {
            let status = nodes
                .get(&edge.depends_on)
                .ok_or_else(|| ScheduleError::UnknownTask(edge.depends_on.clone()))?
                .status;
            let target = nodes
                .get_mut(&edge.task_id)
                .ok_or_else(|| ScheduleError::UnknownTask(edge.task_id.clone()))?;
            if status.is_retired() || target.status.is_retired() {
                continue;
            }
            if !target.dependencies.insert(edge.depends_on.clone()) {
                return Err(ScheduleError::DuplicateDependency(edge));
            }
            target.remaining += usize::from(status != Status::Done);
            dependents
                .entry(edge.depends_on)
                .or_default()
                .push(edge.task_id);
        }
        nodes.retain(|_, node| !node.status.is_retired());
        let mut schedule = Self {
            nodes,
            dependents,
            ready: BTreeSet::new(),
        };
        schedule.check_acyclic()?;
        for (id, node) in &schedule.nodes {
            if matches!(node.status, Status::Running | Status::Done) && node.remaining != 0 {
                return Err(ScheduleError::UnfinishedPrerequisites(id.clone()));
            }
        }
        schedule.ready = schedule
            .nodes
            .iter()
            .filter(|(_, node)| node.is_ready())
            .map(|(id, node)| node.ready_key(id.clone()))
            .collect();
        Ok(schedule)
    }

    pub(crate) fn set_scheduling(&mut self, id: &str, priority: i32, tags: BTreeSet<String>) {
        let Some(node) = self.nodes.get_mut(id) else {
            return;
        };
        let was_ready = node.is_ready();
        if was_ready {
            self.ready.remove(&node.ready_key(id.to_owned()));
        }
        node.priority = priority;
        node.tags = tags;
        if was_ready {
            self.ready.insert(node.ready_key(id.to_owned()));
        }
    }

    // Kahn's algorithm needs the full indegree, even for completed tasks.
    fn check_acyclic(&self) -> Result<(), ScheduleError> {
        let mut indegrees = HashMap::new();
        let mut roots = Vec::new();
        for (id, node) in &self.nodes {
            if node.dependencies.is_empty() {
                roots.push(id);
            } else {
                indegrees.insert(id, node.dependencies.len());
            }
        }
        while let Some(id) = roots.pop() {
            for child in self.dependents.get(id).into_iter().flatten() {
                let degree = indegrees
                    .get_mut(child)
                    .expect("successor has an incoming edge");
                *degree -= 1;
                if *degree == 0 {
                    roots.push(child);
                    indegrees.remove(child);
                }
            }
        }
        if indegrees.is_empty() {
            Ok(())
        } else {
            Err(ScheduleError::Cycle)
        }
    }

    pub fn node(&self, id: &str) -> Option<&Node> {
        self.nodes.get(id)
    }

    pub fn dependents(&self, id: &str) -> impl Iterator<Item = &str> {
        self.dependents
            .get(id)
            .into_iter()
            .flatten()
            .map(String::as_str)
    }

    /// O(1), without reserving work. An empty queue alone does not imply completion.
    pub fn next_ready(&self) -> Option<&str> {
        self.ready.first().map(|(_, _, id)| id.as_str())
    }

    /// Return the highest-priority ready task whose required tags are satisfied
    /// by `capabilities`.
    pub(crate) fn next_ready_for(&self, capabilities: &BTreeSet<String>) -> Option<&str> {
        self.ready
            .iter()
            .find(|(_, _, id)| self.nodes[id].matches(capabilities))
            .map(|(_, _, id)| id.as_str())
    }

    pub(crate) fn has_tagged_ready(&self) -> bool {
        self.ready
            .iter()
            .any(|(_, _, id)| !self.nodes[id].tags.is_empty())
    }

    pub(crate) fn ready_count(&self) -> usize {
        self.ready.len()
    }

    pub(crate) fn apply_add_with_scheduling(
        &mut self,
        id: String,
        creation_order: u64,
        deps: &[String],
        priority: i32,
        tags: BTreeSet<String>,
    ) {
        let node = Node {
            creation_order,
            priority,
            tags,
            status: Status::Pending,
            dependencies: deps.iter().cloned().collect(),
            remaining: deps
                .iter()
                .filter(|p| self.nodes[*p].status != Status::Done)
                .count(),
        };
        for dep in deps {
            self.dependents
                .entry(dep.clone())
                .or_default()
                .push(id.clone());
        }
        if node.is_ready() {
            self.ready.insert(node.ready_key(id.clone()));
        }
        self.nodes.insert(id, node);
    }

    /// Retire an already validated leaf without satisfying any dependency.
    pub(crate) fn apply_delete(&mut self, id: &str) {
        let node = self.nodes.remove(id).expect("deleted task exists");
        debug_assert!(self.dependents(id).next().is_none());
        self.dependents.remove(id);
        if node.is_ready() {
            self.ready.remove(&node.ready_key(id.to_owned()));
        }
        for prerequisite in node.dependencies {
            let children = self
                .dependents
                .get_mut(&prerequisite)
                .expect("edge is indexed");
            children.retain(|child| child != id);
            if children.is_empty() {
                self.dependents.remove(&prerequisite);
            }
        }
    }

    /// The failed root and all descendants are off the ready queue. Remove
    /// internal edges wholesale and filter each outside parent's list once.
    pub(crate) fn retire_blocked(&mut self, ids: &[String]) {
        let mut parents = std::collections::HashSet::new();
        for id in ids {
            let node = self.nodes.remove(id).expect("reviewed task exists");
            debug_assert!(!node.is_ready());
            parents.extend(node.dependencies);
            self.dependents.remove(id);
        }
        for parent in parents {
            if let Some(children) = self.dependents.get_mut(&parent) {
                children.retain(|child| self.nodes.contains_key(child));
                if children.is_empty() {
                    self.dependents.remove(&parent);
                }
            }
        }
    }

    pub(crate) fn leaves(&self) -> impl Iterator<Item = &str> {
        self.nodes
            .keys()
            .filter(|id| !self.dependents.contains_key(*id))
            .map(String::as_str)
    }

    /// Splice a validated all-PENDING subgraph into the current indexes.
    /// Every entry is ready because the parent's prerequisites were DONE.
    pub(crate) fn apply_split(&mut self, parent: &str, mut children: Schedule) {
        let original = self.nodes.remove(parent).expect("split parent exists");
        debug_assert_eq!(original.status, Status::Running);
        for dep in original.dependencies {
            let targets = self.dependents.get_mut(&dep).expect("parent edge exists");
            targets.retain(|id| id != parent);
            for (_, _, entry) in &children.ready {
                targets.push(entry.clone());
                children
                    .nodes
                    .get_mut(entry)
                    .expect("entry exists")
                    .dependencies
                    .insert(dep.clone());
            }
        }
        if let Some(successors) = self.dependents.remove(parent) {
            // Each target loses one unfinished input and gains every exit.
            let exits: Vec<_> = children.leaves().map(str::to_owned).collect();
            for id in &successors {
                let task = self.nodes.get_mut(id).expect("successor exists");
                task.dependencies.remove(parent);
                task.dependencies.extend(exits.iter().cloned());
                task.remaining = task.remaining - 1 + exits.len();
            }
            for exit in exits {
                children.dependents.insert(exit, successors.clone());
            }
        }
        self.merge(children);
    }

    fn merge(&mut self, mut batch: Schedule) {
        self.nodes.extend(batch.nodes);
        self.dependents.extend(batch.dependents);
        self.ready.append(&mut batch.ready);
    }

    /// Publish a newly committed claim. A rolled-back claim needs no action.
    pub fn apply_claim(&mut self, id: &str) -> Result<(), ScheduleError> {
        let head = self.next_ready() == Some(id);
        let node = self
            .nodes
            .get_mut(id)
            .ok_or_else(|| ScheduleError::UnknownTask(id.to_owned()))?;
        if !head {
            return Err(ScheduleError::NotQueueHead(id.to_owned()));
        }
        self.ready.remove(&node.ready_key(id.to_owned()));
        node.status = Status::Running;
        Ok(())
    }

    /// Publish a committed claim for a Slave with specific capabilities.
    pub(crate) fn apply_claim_matching(
        &mut self,
        id: &str,
        capabilities: &BTreeSet<String>,
    ) -> Result<(), ScheduleError> {
        let head = self.next_ready_for(capabilities) == Some(id);
        let node = self
            .nodes
            .get_mut(id)
            .ok_or_else(|| ScheduleError::UnknownTask(id.to_owned()))?;
        if !head {
            return Err(ScheduleError::NotQueueHead(id.to_owned()));
        }
        self.ready.remove(&node.ready_key(id.to_owned()));
        node.status = Status::Running;
        Ok(())
    }

    /// Failures do not satisfy any outgoing edge. A retry keeps its place
    /// relative to the other tasks by retaining its original creation order.
    pub(crate) fn apply_release(&mut self, id: String, status: Status) {
        let node = self.nodes.get_mut(&id).expect("released task exists");
        debug_assert_eq!(node.status, Status::Running);
        debug_assert!(matches!(status, Status::Pending | Status::Failed));
        node.status = status;
        if node.is_ready() {
            let key = node.ready_key(id);
            self.ready.insert(key);
        }
    }

    /// Re-open a FAILED task in place without disturbing downstream dependents.
    pub(crate) fn apply_retry(&mut self, id: String) {
        let node = self.nodes.get_mut(&id).expect("retried task exists");
        debug_assert_eq!(node.status, Status::Failed);
        node.status = Status::Pending;
        if node.is_ready() {
            let key = node.ready_key(id);
            self.ready.insert(key);
        }
    }

    /// Check whether making `target` depend on any node in `new_deps` would
    /// introduce a cycle (either self-loop or depending on a descendant).
    pub(crate) fn creates_cycle(&self, target: &str, new_deps: &[String]) -> bool {
        if new_deps.is_empty() {
            return false;
        }
        let wanted: std::collections::HashSet<&str> = new_deps.iter().map(String::as_str).collect();
        if wanted.contains(target) {
            return true;
        }
        let mut stack = vec![target];
        let mut visited = std::collections::HashSet::from([target]);
        while let Some(cur) = stack.pop() {
            for child in self.dependents(cur) {
                if wanted.contains(child) {
                    return true;
                }
                if visited.insert(child) {
                    stack.push(child);
                }
            }
        }
        false
    }

    /// Replace a PENDING node's direct prerequisites in place and reconcile
    /// its readiness in the queue.
    pub(crate) fn apply_update_deps(&mut self, id: &str, new_deps: &[String]) {
        let was_ready = self.nodes[id].is_ready();
        let old_deps =
            std::mem::take(&mut self.nodes.get_mut(id).expect("task exists").dependencies);
        for old in old_deps {
            if let Some(children) = self.dependents.get_mut(&old) {
                children.retain(|child| child != id);
                if children.is_empty() {
                    self.dependents.remove(&old);
                }
            }
        }
        let remaining = new_deps
            .iter()
            .filter(|dep| self.nodes[*dep].status != Status::Done)
            .count();
        for dep in new_deps {
            self.dependents
                .entry(dep.clone())
                .or_default()
                .push(id.to_owned());
        }
        let node = self.nodes.get_mut(id).expect("task exists");
        node.dependencies = new_deps.iter().cloned().collect();
        node.remaining = remaining;
        let now_ready = node.is_ready();
        let key = node.ready_key(id.to_owned());
        if was_ready && !now_ready {
            self.ready.remove(&key);
        } else if !was_ready && now_ready {
            self.ready.insert(key);
        }
    }

    /// Publish a committed success once, updating only direct successors.
    pub fn apply_success(&mut self, id: &str) -> Result<(), ScheduleError> {
        let node = self
            .nodes
            .get_mut(id)
            .ok_or_else(|| ScheduleError::UnknownTask(id.to_owned()))?;
        match node.status {
            Status::Done => return Ok(()),
            Status::Running => node.status = Status::Done,
            _ => return Err(ScheduleError::NotRunning(id.to_owned())),
        }
        for child in self.dependents.get(id).into_iter().flatten() {
            let target = self.nodes.get_mut(child).expect("successor exists");
            target.remaining -= 1;
            if target.is_ready() {
                let key = target.ready_key(child.clone());
                self.ready.insert(key);
            }
        }
        Ok(())
    }
}
