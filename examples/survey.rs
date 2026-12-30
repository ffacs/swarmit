//! A deterministic process for both roles in the local survey example.
use std::{
    collections::{BTreeMap, BTreeSet},
    fs, io,
};

use anyhow::{Context, Result, ensure};
use serde::Deserialize;
use serde_json::{Value, json};

#[derive(Deserialize)]
#[serde(tag = "action", rename_all = "lowercase")]
enum Task {
    Count { responses: Vec<(String, String)> },
    Brief,
}

fn worker(context: &Value) -> Result<Value> {
    match serde_json::from_value(context["payload"].clone())? {
        Task::Count { responses } => {
            let mut people = BTreeMap::<String, BTreeSet<String>>::new();
            for (id, step) in responses {
                people.entry(step).or_default().insert(id);
            }
            let counts: BTreeMap<_, _> = people
                .into_iter()
                .map(|(step, ids)| (step, ids.len()))
                .collect();
            Ok(json!({"outcome":"SUCCESS","outputs":{"respondents_by_step":counts}}))
        }
        Task::Brief => {
            let inputs = context["inputs"].as_object().context("missing inputs")?;
            ensure!(inputs.len() == 1, "brief needs one count task");
            let counts = inputs.values().next().unwrap()["respondents_by_step"]
                .as_object()
                .context("expected respondent counts")?;
            let mut report = String::from("Signup difficulties by step\n");
            for (step, count) in counts {
                report.push_str(&format!("{step}: {count}\n"));
            }
            fs::write("brief.txt", report)?;
            Ok(json!({"outcome":"SUCCESS","outputs":{"steps":counts.len()},"files":["brief.txt"]}))
        }
    }
}

fn main() -> Result<()> {
    let request: Value = serde_json::from_reader(io::stdin().lock())?;
    let response = match request["role"].as_str() {
        Some("maintainer") => json!({"operations":[]}),
        Some("worker") => worker(&request["context"]).unwrap_or_else(|error| {
            json!({
                "outcome":"FAILURE",
                "reason":error.to_string(),
                "help_request":"Please check the survey action, responses and prerequisites."
            })
        }),
        _ => anyhow::bail!("unknown agent role"),
    };
    serde_json::to_writer(io::stdout().lock(), &response)?;
    Ok(())
}
