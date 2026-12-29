//! Use Serde for JSON syntax and token boundaries. Keep the original slices
//! of payloads and outputs, including numbers outside Rust's numeric range.
//! No field name (including a serializer's internal key) is reserved in them.
use std::collections::BTreeMap;

use serde::de::{DeserializeOwned, IgnoredAny};

use super::{AgentError, AgentResult, AgentRole, Result, WorkerResult};
use crate::store::{Grant, MaintenanceProposal, NewTask, Operation, Outcome, Plan, ProposedTask};

fn decode<T: DeserializeOwned>(part: &'static str, text: &str) -> Result<T> {
    serde_json::from_str(text).map_err(|error| AgentError::Json {
        part,
        line: error.line(),
        column: error.column(),
    })
}

/// Called only on already validated JSON. The stream offset lets us keep a
/// whole nested value intact while decoding just its surrounding envelope.
fn next<'a, T: DeserializeOwned>(remaining: &mut &'a str) -> Result<(T, &'a str)> {
    let text = remaining.trim_start();
    let mut stream = serde_json::Deserializer::from_str(text).into_iter::<T>();
    let value = stream.next().ok_or(AgentError::Object)??;
    let (raw, rest) = text.split_at(stream.byte_offset());
    *remaining = rest.trim_start();
    Ok((value, raw))
}

fn array<'a, T>(raw: &'a str, decode: impl Fn(&'a str) -> Result<T>) -> Result<Vec<T>> {
    let mut rest = raw
        .strip_prefix('[')
        .and_then(|s| s.strip_suffix(']'))
        .ok_or(AgentError::Array)?
        .trim();
    let mut values = vec![];
    while !rest.is_empty() {
        let (_, entry) = next::<IgnoredAny>(&mut rest)?;
        if !entry.starts_with('{') {
            return Err(AgentError::Object);
        }
        values.push(decode(entry)?);
        if !rest.is_empty() {
            rest = rest.strip_prefix(',').ok_or(AgentError::Array)?;
        }
    }
    Ok(values)
}

struct Fields<'a>(BTreeMap<String, &'a str>);

impl<'a> Fields<'a> {
    fn read(raw: &'a str) -> Result<Self> {
        let mut rest = raw
            .strip_prefix('{')
            .and_then(|s| s.strip_suffix('}'))
            .ok_or(AgentError::Object)?
            .trim();
        let mut fields = BTreeMap::new();
        while !rest.is_empty() {
            let (key, _) = next::<String>(&mut rest)?;
            rest = rest.strip_prefix(':').ok_or(AgentError::Object)?;
            let (_, value) = next::<IgnoredAny>(&mut rest)?;
            if fields.insert(key, value).is_some() {
                return Err(AgentError::Unexpected);
            }
            if !rest.is_empty() {
                rest = rest.strip_prefix(',').ok_or(AgentError::Object)?;
            }
        }
        Ok(Self(fields))
    }

    fn take(&mut self, name: &'static str) -> Result<&'a str> {
        self.0.remove(name).ok_or(AgentError::Missing(name))
    }

    fn require<T: DeserializeOwned>(&mut self, name: &'static str) -> Result<T> {
        decode(name, self.take(name)?)
    }

    fn optional<T: DeserializeOwned>(&mut self, name: &'static str) -> Result<Option<T>> {
        self.0.remove(name).map(|s| decode(name, s)).transpose()
    }

    fn ids(&mut self, name: &'static str) -> Result<Vec<String>> {
        Ok(self.optional(name)?.unwrap_or_default())
    }

    fn finish<T>(self, result: T) -> Result<T> {
        if !self.0.is_empty() {
            return Err(AgentError::Unexpected);
        }
        Ok(result)
    }
}

fn proposed(raw: &str) -> Result<ProposedTask> {
    let mut fields = Fields::read(raw)?;
    let node = ProposedTask {
        id: fields.require("id")?,
        task: NewTask {
            payload: fields.take("payload")?.as_bytes().to_vec(),
            depends_on: fields.require("depends_on")?,
            scope: array(fields.0.remove("scope").unwrap_or("[]"), |s| {
                decode::<Grant>("scope entry", s)
            })?,
        },
    };
    fields.finish(node)
}

fn operation(raw: &str) -> Result<Operation> {
    let mut fields = Fields::read(raw)?;
    if fields.require::<String>("op")? == "ADD_NODE" {
        let node = proposed(fields.take("node")?)?;
        fields.finish(Operation::AddNode { node })
    } else {
        decode("operation", raw)
    }
}

fn worker(mut fields: Fields<'_>) -> Result<WorkerResult> {
    let mut files = vec![];
    let mut artifacts = vec![];
    let outcome = match fields.require::<String>("outcome")?.as_str() {
        "SUCCESS" => {
            files = fields.ids("files")?;
            artifacts = fields.ids("artifacts")?;
            Outcome::Success {
                outputs: fields.take("outputs")?.as_bytes().to_vec(),
            }
        }
        "FAILURE" => {
            let reason: String = fields.require("reason")?;
            let help_request: Option<String> = fields.optional("help_request")?;
            if reason.trim().is_empty()
                || help_request.as_deref().is_some_and(|q| q.trim().is_empty())
            {
                return Err(AgentError::InvalidFailure);
            }
            Outcome::Failure {
                reason,
                help_request,
            }
        }
        "SPLIT" => Outcome::Split {
            tasks: array(fields.take("tasks")?, proposed)?,
        },
        _ => return Err(AgentError::Outcome),
    };
    fields.finish(WorkerResult {
        outcome,
        files,
        artifacts,
    })
}

impl AgentResult {
    /// Decode the role-specific envelope. The writer validates the proposed
    /// graph, permissions and live versions before any state changes.
    pub fn parse(role: AgentRole, bytes: &[u8]) -> Result<Self> {
        let text = std::str::from_utf8(bytes).map_err(|_| AgentError::Object)?;
        serde_json::from_str::<IgnoredAny>(text)?;
        let mut fields = Fields::read(text.trim())?;
        match role {
            AgentRole::Planner => {
                let plan = Plan {
                    tasks: array(fields.take("tasks")?, proposed)?,
                    reuse: fields.ids("reuse")?,
                    relied_on: fields.ids("relied_on")?,
                    artifacts: fields.ids("artifacts")?,
                };
                fields.finish(Self::Planner(plan))
            }
            AgentRole::Maintainer => {
                let review = MaintenanceProposal {
                    operations: array(fields.take("operations")?, operation)?,
                    conflicts: array(fields.0.remove("conflicts").unwrap_or("[]"), |s| {
                        decode("conflict", s)
                    })?,
                    relied_on: fields.ids("relied_on")?,
                    requirements: fields.ids("requirements")?,
                    artifacts: fields.ids("artifacts")?,
                };
                fields.finish(Self::Maintainer(review))
            }
            AgentRole::Worker => Ok(Self::Worker(worker(fields)?)),
        }
    }
}
