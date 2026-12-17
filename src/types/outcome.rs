/// terminal inference result; decides which callback payload is sent.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Outcome {
    Success(InferenceResult),
    Failure(Failure),
}

/// owned apply receipt; each command returns a subset of these variants.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Reply {
    Created,
    Transitioned,
    Duplicate,
}

/// binary classifier output. confidence scale is not fixed yet; equality is compared across
/// nodes for `ResultConflict`.
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub struct InferenceResult {
    label: bool,
    confidence: u8,
}

impl InferenceResult {
    #[must_use]
    pub fn new(label: bool, confidence: u8) -> Self {
        Self { label, confidence }
    }
}

/// terminal broker failure reasons; transient worker errors stay local to the broker.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Failure {
    BadPath,
    InvalidInput,
    InternalError,
    RetryExhausted,
}
