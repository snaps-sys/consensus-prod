use tonic_prost_build::Config;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("cargo:rerun-if-changed=proto/inference.proto");
    println!("cargo:rerun-if-changed=proto/coordinator.proto");
    let config = Config::new();
    tonic_prost_build::configure().compile_with_config(
        config,
        &["proto/inference.proto", "proto/coordinator.proto"],
        &["proto"],
    )?;
    Ok(())
}
