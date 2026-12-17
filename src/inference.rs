use crate::error::ValidationError;
use crate::types::outcome::{Failure, InferenceResult};
use hyper_util::rt::TokioIo;
use std::fmt;
use std::io;
use std::num::NonZeroU16;
use std::path::{Path, PathBuf};
use std::time::Duration;
use tokio::net::UnixStream;
use tonic::transport::{Channel, Endpoint};
use tonic::{Code, Request, Status};
use tower::service_fn;

#[allow(clippy::all, clippy::pedantic)]
pub mod v1 {
    tonic::include_proto!("inference.v1");
}

pub const MAX_MESSAGE_SIZE: usize = 64 << 20;
pub const INFERENCE_SERVICE: &str = "inference.v1.Inference";

const FLOAT32_BYTES: usize = 4;

fn tensor_bytes(shape: &[i64]) -> Option<usize> {
    if shape.is_empty() {
        return None;
    }
    let mut elements = 1usize;
    for &dim in shape {
        let dim = usize::try_from(dim).ok()?;
        if dim == 0 {
            return None;
        }
        elements = elements.checked_mul(dim)?;
    }
    elements.checked_mul(FLOAT32_BYTES)
}

fn validate_tensor(dtype: i32, shape: &[i64], payload_len: usize) -> Result<(), &'static str> {
    if dtype != v1::DType::DtypeFloat32 as i32 {
        return Err("dtype is not float32");
    }
    let Some(expected) = tensor_bytes(shape) else {
        return Err("shape is invalid");
    };
    if payload_len != expected {
        return Err("payload length does not match shape");
    }
    Ok(())
}

#[derive(Debug)]
pub enum InferenceError {
    Transport(tonic::transport::Error),
    Status(Status),
    NotServing,
    InvalidRequest(&'static str),
    InvalidResponse(&'static str),
    InvalidResult(ValidationError),
}

impl fmt::Display for InferenceError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Transport(error) => write!(f, "worker transport failed: {error}"),
            Self::Status(status) => write!(f, "worker rpc failed: {status}"),
            Self::NotServing => f.write_str("worker is not serving"),
            Self::InvalidRequest(reason) => write!(f, "invalid worker request: {reason}"),
            Self::InvalidResponse(reason) => write!(f, "invalid worker response: {reason}"),
            Self::InvalidResult(error) => write!(f, "invalid inference result: {error}"),
        }
    }
}

impl std::error::Error for InferenceError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Transport(error) => Some(error),
            Self::Status(status) => Some(status),
            Self::InvalidResult(error) => Some(error),
            _ => None,
        }
    }
}

impl InferenceError {
    /// maps terminal worker faults to a job failure reason; `None` is retryable.
    #[must_use]
    pub fn failure(&self) -> Option<Failure> {
        match self {
            Self::Status(status) => match status.code() {
                Code::InvalidArgument => Some(Failure::InvalidInput),
                Code::DeadlineExceeded
                | Code::Unavailable
                | Code::Cancelled
                | Code::Aborted
                | Code::ResourceExhausted
                | Code::Unknown => None,
                _ => Some(Failure::InternalError),
            },
            Self::InvalidRequest(_) => Some(Failure::InvalidInput),
            Self::InvalidResponse(_) | Self::InvalidResult(_) => Some(Failure::InternalError),
            Self::Transport(_) | Self::NotServing => None,
        }
    }
}

/// validated worker response; result is present for full-model and second-part responses.
#[derive(Debug)]
pub struct ValidatedInferResponse {
    pub response: v1::InferResponse,
    pub result: Option<InferenceResult>,
}

pub struct WorkerClient {
    worker_id: NonZeroU16,
    socket_path: PathBuf,
    channel: Channel,
    client: v1::inference_client::InferenceClient<Channel>,
}

impl WorkerClient {
    /// # Errors
    /// returns a transport error when the unix connection fails.
    pub async fn connect(
        worker_id: NonZeroU16,
        socket_path: impl Into<PathBuf>,
    ) -> Result<Self, InferenceError> {
        let socket_path = socket_path.into();
        let connector_path = socket_path.clone();
        let channel = Endpoint::from_static("http://[::]:50051")
            .connect_with_connector(service_fn(move |_| {
                let path = connector_path.clone();
                async move {
                    let stream = UnixStream::connect(path).await?;
                    Ok::<_, io::Error>(TokioIo::new(stream))
                }
            }))
            .await
            .map_err(InferenceError::Transport)?;
        let client = v1::inference_client::InferenceClient::new(channel.clone())
            .max_decoding_message_size(MAX_MESSAGE_SIZE)
            .max_encoding_message_size(MAX_MESSAGE_SIZE);
        Ok(Self {
            worker_id,
            socket_path,
            channel,
            client,
        })
    }

    #[must_use]
    pub fn worker_id(&self) -> NonZeroU16 {
        self.worker_id
    }

    #[must_use]
    pub fn socket_path(&self) -> &Path {
        &self.socket_path
    }

    /// # Errors
    /// returns a status error, not-serving error, or transport error.
    pub async fn check_health(
        &self,
        service: &str,
        timeout: Duration,
    ) -> Result<(), InferenceError> {
        let mut client = tonic_health::pb::health_client::HealthClient::new(self.channel.clone());
        let mut request = Request::new(tonic_health::pb::HealthCheckRequest {
            service: service.to_owned(),
        });
        request.set_timeout(timeout);
        let response = client
            .check(request)
            .await
            .map_err(InferenceError::Status)?
            .into_inner();
        if response.status == tonic_health::pb::health_check_response::ServingStatus::Serving as i32
        {
            Ok(())
        } else {
            Err(InferenceError::NotServing)
        }
    }

    /// calls the worker and validates the request tensor, echoed request id, and result.
    ///
    /// # Errors
    /// returns a transport or worker status error, or an invalid request, response, or result.
    pub async fn infer(
        &self,
        request: v1::InferRequest,
        timeout: Duration,
    ) -> Result<ValidatedInferResponse, InferenceError> {
        if request.request_id == 0 {
            return Err(InferenceError::InvalidRequest("request id is zero"));
        }
        let part_is_second = request.part == v1::Part::Second as i32;
        if request.cut != 0 && request.part != v1::Part::First as i32 && !part_is_second {
            return Err(InferenceError::InvalidRequest("part is invalid"));
        }
        validate_tensor(request.dtype, &request.shape, request.payload.len())
            .map_err(InferenceError::InvalidRequest)?;
        let request_id = request.request_id;
        let expects_result = request.cut == 0 || part_is_second;
        let mut tonic_request = Request::new(request);
        tonic_request.set_timeout(timeout);
        let mut client = self.client.clone();
        let response = client
            .infer(tonic_request)
            .await
            .map_err(InferenceError::Status)?
            .into_inner();
        if response.request_id != request_id {
            return Err(InferenceError::InvalidResponse("request id does not match"));
        }
        let result = if expects_result {
            let confidence = u8::try_from(response.confidence).map_err(|_| {
                InferenceError::InvalidResult(ValidationError::ConfidenceOutOfRange)
            })?;
            let result = InferenceResult::new(response.label, confidence)
                .map_err(InferenceError::InvalidResult)?;
            Some(result)
        } else {
            validate_tensor(response.dtype, &response.shape, response.payload.len())
                .map_err(InferenceError::InvalidResponse)?;
            None
        };
        Ok(ValidatedInferResponse { response, result })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn transient_statuses_are_retryable() {
        for code in [
            Code::DeadlineExceeded,
            Code::Unavailable,
            Code::Cancelled,
            Code::Aborted,
            Code::ResourceExhausted,
            Code::Unknown,
        ] {
            let error = InferenceError::Status(Status::new(code, "transient"));
            assert_eq!(error.failure(), None, "code {code:?} should be retryable");
        }
    }

    #[test]
    fn invalid_argument_maps_to_invalid_input() {
        let error = InferenceError::Status(Status::invalid_argument("bad request"));
        assert_eq!(error.failure(), Some(Failure::InvalidInput));
    }

    #[test]
    fn permanent_statuses_map_to_internal_error() {
        for code in [
            Code::Internal,
            Code::Unimplemented,
            Code::FailedPrecondition,
            Code::PermissionDenied,
            Code::Unauthenticated,
            Code::NotFound,
            Code::AlreadyExists,
            Code::OutOfRange,
            Code::DataLoss,
        ] {
            let error = InferenceError::Status(Status::new(code, "permanent"));
            assert_eq!(
                error.failure(),
                Some(Failure::InternalError),
                "code {code:?} should be terminal"
            );
        }
    }

    #[test]
    fn local_variants_map_to_matching_failures() {
        assert_eq!(InferenceError::NotServing.failure(), None);
        assert_eq!(
            InferenceError::InvalidRequest("reason").failure(),
            Some(Failure::InvalidInput)
        );
        assert_eq!(
            InferenceError::InvalidResponse("reason").failure(),
            Some(Failure::InternalError)
        );
        assert_eq!(
            InferenceError::InvalidResult(ValidationError::ConfidenceOutOfRange).failure(),
            Some(Failure::InternalError)
        );
    }
}
