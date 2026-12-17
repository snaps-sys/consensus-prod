pub mod actor;
pub mod callback;
pub mod cut;
pub mod http_callback;
pub mod input;
pub mod pool;

pub use actor::{Broker, BrokerConfig};
pub use callback::{CallbackError, CallbackEvent, CallbackFuture, VisionCallback};
pub use cut::{CutError, CutPoint, CutTable};
pub use http_callback::{HttpVisionCallback, UrlError};
pub use pool::WorkerPool;

use std::fmt;
use std::num::NonZeroU16;

#[derive(Debug, Clone, PartialEq)]
pub enum BrokerError {
    DuplicateWorker(NonZeroU16),
    InvalidConfig,
    Cut(CutError),
}

impl fmt::Display for BrokerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::DuplicateWorker(worker_id) => write!(f, "duplicate worker id {worker_id}"),
            Self::InvalidConfig => f.write_str("broker config is invalid"),
            Self::Cut(error) => write!(f, "cut table error: {error}"),
        }
    }
}

impl std::error::Error for BrokerError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Cut(error) => Some(error),
            Self::DuplicateWorker(_) | Self::InvalidConfig => None,
        }
    }
}
