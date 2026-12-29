//! Check the assignment envelope before a Worker or any file transfer sees
//! it. All identifiers and filenames remain data, never local paths.
use std::collections::{BTreeMap, HashMap, HashSet};

use super::*;
use crate::json;
use store::{ArtifactKind, Assignment, Attachment, Binding, Failure, Grant, PinnedArtifact};

pub(super) fn decode(project: &str, task: rpc::Assignment) -> Result<Assignment> {
    if task.project_id != project
        || [&task.task_id, &task.lease_id, &task.snapshot_id]
            .iter()
            .any(|s| s.trim().is_empty())
    {
        return Err(Error::InvalidReply("assignment identity"));
    }
    if !json::valid(&task.payload)
        || task.inputs.iter().any(|(producer, input)| {
            producer.trim().is_empty() || producer == &task.task_id || !json::valid(input)
        })
    {
        return Err(Error::InvalidReply("task payload or input"));
    }
    let scope = service::scope(&task.scope).map_err(|_| Error::InvalidReply("access mode"))?;
    let artifacts = pins(&scope, task.artifacts)?;

    let mut input_attachments = BTreeMap::new();
    let mut ids = HashSet::new();
    for (producer, list) in task.input_attachments {
        if !task.inputs.contains_key(&producer) || list.attachments.is_empty() {
            return Err(Error::InvalidReply("attachment producer"));
        }
        let mut names = HashSet::new();
        let mut files = Vec::new();
        for a in list.attachments {
            if a.attachment_id.trim().is_empty()
                || !ids.insert(a.attachment_id.clone())
                || !store::valid_attachment_name(&a.name)
                || !names.insert(a.name.clone())
                || a.sha256.len() != 64
                || !a.sha256.bytes().all(|b| b.is_ascii_hexdigit())
                || a.size_bytes > i64::MAX as u64
            {
                return Err(Error::InvalidReply("attachment descriptor"));
            }
            files.push(Attachment {
                attachment_id: a.attachment_id,
                name: a.name,
                size_bytes: a.size_bytes,
                sha256: a.sha256.to_ascii_lowercase(),
            });
        }
        input_attachments.insert(producer, files);
    }
    Ok(Assignment {
        binding: Binding {
            task_id: task.task_id,
            lease_id: task.lease_id,
        },
        expires_at: task.expires_at,
        snapshot_id: task.snapshot_id,
        artifacts,
        payload: task.payload,
        inputs: task.inputs,
        input_attachments,
        scope,
        last_failure: task.last_failure.map(|f| Failure {
            reason: f.reason,
            help_request: f.help_request,
        }),
        guidance: task.guidance,
    })
}

fn pins(scope: &[Grant], wire: Vec<rpc::PinnedArtifact>) -> Result<Vec<PinnedArtifact>> {
    // Multiple read/write grants can cover one pinned revision.
    let mut expected = HashMap::new();
    for grant in scope {
        if grant.id.trim().is_empty()
            || grant.id.contains('\0')
            || grant.paths.iter().any(|p| !store::valid_path(p))
        {
            return Err(Error::InvalidReply("artifact scope"));
        }
        *expected.entry(grant.id.as_str()).or_insert(false) |= !grant.paths.is_empty();
    }
    let mut out = Vec::new();
    for pin in wire {
        let has_paths = expected
            .remove(pin.id.as_str())
            .ok_or(Error::InvalidReply("duplicate or unauthorized artifact"))?;
        let kind = match pin.kind() {
            rpc::ArtifactKind::File if !has_paths => ArtifactKind::File,
            rpc::ArtifactKind::Git => ArtifactKind::Git,
            _ => return Err(Error::InvalidReply("artifact kind or file scope")),
        };
        if (pin.base_revision.is_some() && pin.uri.is_none())
            || (kind == ArtifactKind::File && pin.base_revision.is_none() && pin.uri.is_some())
            || pin
                .base_revision
                .iter()
                .chain(&pin.uri)
                .any(|s| s.trim().is_empty() || s.contains('\0'))
        {
            return Err(Error::InvalidReply("artifact base or location"));
        }
        out.push(PinnedArtifact {
            id: pin.id,
            kind,
            base_revision: pin.base_revision,
            uri: pin.uri,
        });
    }
    if !expected.is_empty() {
        return Err(Error::InvalidReply("missing artifact"));
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn value() -> rpc::Assignment {
        let file = rpc::Attachment {
            attachment_id: "chart".into(),
            name: "counts.svg".into(),
            size_bytes: 7,
            sha256: "a".repeat(64),
        };
        rpc::Assignment {
            project_id: "survey".into(),
            task_id: "report".into(),
            lease_id: "lease".into(),
            snapshot_id: "S1".into(),
            payload: b"true".to_vec(),
            inputs: BTreeMap::from([("count".into(), b"9007199254740993".to_vec())]),
            input_attachments: BTreeMap::from([(
                "count".into(),
                rpc::AttachmentList {
                    attachments: vec![file],
                },
            )]),
            scope: [rpc::Access::Read, rpc::Access::Write]
                .map(|access| rpc::Grant {
                    id: "report".into(),
                    access: access.into(),
                    paths: vec!["public".into()],
                })
                .into(),
            artifacts: vec![rpc::PinnedArtifact {
                id: "report".into(),
                kind: rpc::ArtifactKind::Git.into(),
                uri: Some("file:///example".into()),
                base_revision: Some("abc".into()),
            }],
            ..Default::default()
        }
    }

    #[test]
    fn inconsistent_inputs_never_reach_a_workspace() {
        let parsed = decode("survey", value()).unwrap();
        assert_eq!(parsed.inputs["count"], b"9007199254740993");
        assert_eq!(parsed.scope.len(), 2);
        assert_eq!(parsed.artifacts.len(), 1);
        let invalid: &[fn(&mut rpc::Assignment)] = &[
            |a| a.project_id.clear(),
            |a| a.lease_id.clear(),
            |a| a.snapshot_id.clear(),
            |a| a.payload.clear(),
            |a| a.inputs.clear(),
            |a| a.inputs.get_mut("count").unwrap().push(b'!'),
            |a| {
                a.input_attachments.get_mut("count").unwrap().attachments[0].name = "../file".into()
            },
            |a| {
                a.input_attachments.get_mut("count").unwrap().attachments[0]
                    .sha256
                    .clear()
            },
            |a| {
                let list = &mut a.input_attachments.get_mut("count").unwrap().attachments;
                list.push(list[0].clone());
            },
            |a| a.scope[0].access = 100,
            |a| a.scope[1].paths.push("../private".into()),
            |a| a.artifacts[0].kind = 99,
            |a| a.artifacts[0].kind = rpc::ArtifactKind::File.into(),
            |a| a.artifacts[0].id = "other".into(),
            |a| a.artifacts[0].uri = None,
            |a| a.artifacts.clear(),
            |a| a.artifacts.push(a.artifacts[0].clone()),
        ];
        for change in invalid {
            let mut sample = value();
            change(&mut sample);
            assert!(matches!(
                decode("survey", sample),
                Err(Error::InvalidReply(_))
            ));
        }
    }
}
