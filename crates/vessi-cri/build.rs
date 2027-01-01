use std::path::PathBuf;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let manifest_dir = PathBuf::from(std::env::var("CARGO_MANIFEST_DIR")?);
    let cri_proto_root = manifest_dir.join("../../proto/cri/v1");
    let cri_proto_file = cri_proto_root.join("api.proto");
    let ownership_proto_root = manifest_dir.join("../../proto/vessi/v1");
    let ownership_proto_file = ownership_proto_root.join("ownership.proto");

    println!("cargo::rerun-if-changed={}", cri_proto_file.display());
    println!("cargo::rerun-if-changed={}", ownership_proto_file.display());

    let protoc = protoc_bin_vendored::protoc_bin_path()?;
    // SAFETY: build scripts run single-threaded before compiling the crate.
    unsafe {
        std::env::set_var("PROTOC", protoc);
    }

    tonic_prost_build::configure()
        .build_server(true)
        .build_client(true)
        .compile_protos(
            &[cri_proto_file, ownership_proto_file],
            &[cri_proto_root, ownership_proto_root],
        )?;

    Ok(())
}
