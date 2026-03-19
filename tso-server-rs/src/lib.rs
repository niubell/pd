//! Keyspace-group-aware Rust implementation of the PD TSO microservice.

pub mod codec;
pub mod config;
pub mod logging;
pub mod oracle;
pub mod path;
pub mod server;

/// Generated protobuf types compatible with PD TSO service.
pub mod proto {
    pub mod pdpb {
        tonic::include_proto!("pdpb");
    }

    pub mod tsopb {
        tonic::include_proto!("tsopb");
    }
}
