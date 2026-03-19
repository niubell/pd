fn main() {
    let protoc = protoc_bin_vendored::protoc_bin_path().expect("failed to find protoc");
    std::env::set_var("PROTOC", protoc);

    tonic_build::configure()
        .build_client(true)
        .compile_protos(&["proto/pdpb.proto", "proto/tsopb.proto"], &["proto"])
        .expect("failed to compile protos");
}
