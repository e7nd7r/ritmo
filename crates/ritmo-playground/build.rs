fn main() -> Result<(), Box<dyn std::error::Error>> {
    tonic_build::configure()
        .build_server(true)
        .build_client(true) // Needed for bench command
        .compile_protos(&["proto/playground.proto"], &["proto"])?;
    Ok(())
}
