use prost::Message;
use prost_types::FileDescriptorSet;
use std::collections::BTreeMap;
use swarmit::rpc::*;

fn roundtrip<T: Message + Default>(message: T) -> T {
    T::decode(message.encode_to_vec().as_slice()).unwrap()
}

#[test]
fn contract_has_every_operation_and_only_four_streams_with_no_caller_claims() {
    let schema = FileDescriptorSet::decode(
        include_bytes!(concat!(env!("OUT_DIR"), "/swarmit.bin")).as_slice(),
    )
    .unwrap();
    let file = schema
        .file
        .iter()
        .find(|f| f.package() == "swarmit.v1")
        .unwrap();
    let service = file
        .service
        .iter()
        .find(|s| s.name() == "MasterService")
        .unwrap();
    let names = [
        "ListProjects",
        "GetProjectStatus",
        "WaitForStatus",
        "GetProjectMetrics",
        "GetProjectActivity",
        "ListArtifacts",
        "RegisterArtifact",
        "ReadArtifactFile",
        "GetArtifactDiff",
        "GetTask",
        "GetTaskHistory",
        "ExportTask",
        "GetTaskResult",
        "DownloadTaskAttachment",
        "AddTask",
        "AddTasks",
        "RebuildTasks",
        "DeleteTask",
        "CancelTask",
        "RetryTask",
        "UpdateTask",
        "TriggerMaintenance",
        "ListFailedTasks",
        "WaitForTask",
        "ClaimTask",
        "DeliverTask",
        "RenewLease",
        "UploadAttachment",
        "DownloadAttachment",
    ];
    assert_eq!(service.method.len(), names.len());
    for (name, removed) in [
        ("GetProjectStatusRequest", &[3][..]),
        ("GetProjectStatusResponse", &[6][..]),
        ("Decision", &[1, 2][..]),
        ("Blocked", &[2, 3][..]),
        ("FailedTask", &[7][..]),
        ("Assignment", &[12][..]),
    ] {
        let message = file.message_type.iter().find(|m| m.name() == name).unwrap();
        for number in removed {
            assert!(
                message
                    .reserved_range
                    .iter()
                    .any(|r| (r.start()..r.end()).contains(number))
            );
        }
    }
    for name in names {
        let method = service.method.iter().find(|m| m.name() == name).unwrap();
        assert_eq!(method.input_type(), format!(".swarmit.v1.{name}Request"));
        let output = match name {
            "UploadAttachment" => "Attachment".into(),
            "DownloadAttachment" | "DownloadTaskAttachment" => "AttachmentChunk".into(),
            _ => format!("{name}Response"),
        };
        assert_eq!(method.output_type(), format!(".swarmit.v1.{output}"));
        assert_eq!(method.client_streaming(), name == "UploadAttachment");
        assert_eq!(
            method.server_streaming(),
            matches!(
                name,
                "WaitForTask" | "DownloadAttachment" | "DownloadTaskAttachment"
            )
        );
        let identity = if name == "UploadAttachment" {
            "UploadHeader".into()
        } else {
            format!("{name}Request")
        };
        let request = file
            .message_type
            .iter()
            .find(|m| m.name() == identity)
            .unwrap();
        let fields = request.field.iter().map(|f| f.name()).collect::<Vec<_>>();
        if name == "ListProjects" {
            assert!(fields.contains(&"request_id"));
        } else {
            assert!(fields.contains(&"project_id") && fields.contains(&"request_id"));
        }
        assert!(!fields.contains(&"role") && !fields.contains(&"caller_id"));
    }
}

#[test]
fn protobuf_preserves_presence_json_bytes_and_incompatible_delivery_fields_for_validation() {
    for payload in [
        None,
        Some(vec![]),
        Some(b"null".to_vec()),
        Some(b"  9007199254740993\n".to_vec()),
        Some(vec![0xff]),
    ] {
        let input = AddTaskRequest {
            payload: payload.clone(),
            ..Default::default()
        };
        assert_eq!(roundtrip(input).payload, payload);
        let mixed = DeliverTaskRequest {
            outcome: Outcome::Failure.into(),
            outputs: payload.clone(),
            help_request: Some(String::new()),
            reason: Some("failed".into()),
            attachment_ids: vec!["b".into(), "a".into()],
            tasks: vec![ProposedTask {
                id: "q".into(),
                payload: payload.clone(),
                ..Default::default()
            }],
            ..Default::default()
        };
        let result = roundtrip(mixed.clone());
        assert_eq!(result, mixed);
    }
    for version in [None, Some(0), Some(u64::MAX)] {
        let delete = DeleteTaskRequest {
            expected_node_version: version,
            ..Default::default()
        };
        assert_eq!(roundtrip(delete).expected_node_version, version);
    }
}

#[test]
fn distinct_producers_and_delivery_order_are_preserved_in_assignments() {
    let attachment = |id: &str| Attachment {
        attachment_id: id.into(),
        name: "result.csv".into(),
        size_bytes: 1u64 << 40,
        sha256: "0".repeat(64),
    };
    let assignment = Assignment {
        payload: b"true".to_vec(),
        inputs: BTreeMap::from([
            ("A".into(), b" null ".to_vec()),
            ("B".into(), br#"{"n":9007199254740993}"#.to_vec()),
        ]),
        input_attachments: BTreeMap::from([
            (
                "A".into(),
                AttachmentList {
                    attachments: vec![
                        attachment("z"),
                        Attachment {
                            attachment_id: "a".into(),
                            name: "two.csv".into(),
                            ..attachment("a")
                        },
                    ],
                },
            ),
            (
                "B".into(),
                AttachmentList {
                    attachments: vec![attachment("q")],
                },
            ),
        ]),
        scope: vec![Grant {
            id: "repo".into(),
            access: Access::Write.into(),
            paths: vec!["src".into()],
        }],
        artifacts: vec![PinnedArtifact {
            id: "repo".into(),
            kind: ArtifactKind::Git.into(),
            base_revision: None,
            uri: Some("file:///repo".into()),
        }],
        last_failure: Some(Failure {
            reason: "gap".into(),
            help_request: None,
        }),
        ..Default::default()
    };
    let response = ClaimTaskResponse {
        result: Some(claim_task_response::Result::Assigned(Box::new(assignment))),
    };
    assert_eq!(roundtrip(response.clone()), response);
}

#[test]
fn distinguish_a_zero_byte_chunk_from_a_missing_message_or_header() {
    use upload_attachment_request::Part;
    for part in [
        None,
        Some(Part::Chunk(vec![])),
        Some(Part::Chunk(vec![0xff, 0, 0x20])),
        Some(Part::Header(UploadHeader::default())),
    ] {
        let message = UploadAttachmentRequest { part };
        assert_eq!(roundtrip(message.clone()), message);
    }
}

#[test]
fn client_server_and_streaming_trait_are_generated() {
    use master_service_client::MasterServiceClient;
    use master_service_server::{MasterService, MasterServiceServer};
    use tonic::{codegen::BoxStream, transport::Channel};

    let _client = MasterServiceClient::<Channel>::new;
    let _server: Option<MasterServiceServer<()>> = None;
    let _service: Option<
        &dyn MasterService<
            WaitForTaskStream = BoxStream<WaitForTaskResponse>,
            DownloadTaskAttachmentStream = BoxStream<AttachmentChunk>,
            DownloadAttachmentStream = BoxStream<AttachmentChunk>,
        >,
    > = None;
    assert_eq!(
        <MasterServiceServer<()> as tonic::server::NamedService>::NAME,
        "swarmit.v1.MasterService"
    );
}
