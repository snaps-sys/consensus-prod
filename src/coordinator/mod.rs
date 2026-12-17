pub mod server;

pub use server::CoordinatorService;
pub use v1::coordinator_server::CoordinatorServer;

#[allow(clippy::all, clippy::pedantic)]
pub mod v1 {
    tonic::include_proto!("coordinator.v1");
}
