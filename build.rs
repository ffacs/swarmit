use std::{env, io, path::PathBuf};

fn main() -> io::Result<()> {
    println!("cargo:rerun-if-changed=proto/swarmit.proto");
    println!("cargo:rerun-if-env-changed=PROTOC");
    let out = PathBuf::from(env::var_os("OUT_DIR").expect("Cargo build directory"));
    tonic_prost_build::configure()
        .btree_map(".")
        .message_attribute(
            ".swarmit.v1.GetProjectMetricsResponse",
            "#[derive(serde::Serialize)]",
        )
        .message_attribute(
            ".swarmit.v1.ListFailedTasksResponse",
            "#[derive(serde::Serialize)]",
        )
        .message_attribute(".swarmit.v1.FailedTask", "#[derive(serde::Serialize)]")
        .message_attribute(".swarmit.v1.Failure", "#[derive(serde::Serialize)]")
        .boxed(".swarmit.v1.ClaimTaskResponse.result.assigned")
        .file_descriptor_set_path(out.join("swarmit.bin"))
        .compile_protos(&["proto/swarmit.proto"], &["proto"])
}
