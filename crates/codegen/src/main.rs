//! Regenerates the Perfetto protobuf bindings in `crates/tracing-perfetto/src/generated/` from
//! `protos/`.
//!
//! The bindings are committed so that building `tracing-perfetto` needs neither `protoc` nor a
//! build script.
//! Run `task protos` after changing `protos/perfetto_trace.proto` or bumping `prost`.

use std::path::Path;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    // This crate lives in `crates/codegen/`, two levels below the workspace root.
    let root = Path::new(env!("CARGO_MANIFEST_DIR"))
        .ancestors()
        .nth(2)
        .ok_or("codegen must live in crates/ of the tracing-perfetto workspace")?;
    let protos = root.join("protos");

    prost_build::Config::new()
        .format(true)
        .out_dir(root.join("crates/tracing-perfetto/src/generated"))
        .compile_protos(&[protos.join("perfetto_trace.proto")], &[protos])?;
    Ok(())
}
