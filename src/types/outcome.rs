/// terminal inference result; decides which callback payload is sent.
#[derive(Debug, Clone, PartialEq)]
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

/// binary classifier output; confidence is in 0..=1.
#[derive(Debug, Copy, Clone, PartialEq)]
pub struct InferenceResult {
    pub(crate) label: bool,
    pub(crate) confidence: f32,
}

impl InferenceResult {
    /// # Errors
    /// returns confidence out of range error when confidence is outside 0..=1 or NaN.
    pub fn new(label: bool, confidence: f32) -> Result<Self, crate::error::ValidationError> {
        if !(0.0..=1.0).contains(&confidence) {
            return Err(crate::error::ValidationError::ConfidenceOutOfRange);
        }
        Ok(Self { label, confidence })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::ValidationError;

    #[test]
    fn result_rejects_confidence_outside_unit_interval() {
        assert_eq!(
            InferenceResult::new(true, 1.1),
            Err(ValidationError::ConfidenceOutOfRange)
        );
        assert_eq!(
            InferenceResult::new(false, -0.1),
            Err(ValidationError::ConfidenceOutOfRange)
        );
        assert_eq!(
            InferenceResult::new(true, f32::NAN),
            Err(ValidationError::ConfidenceOutOfRange)
        );
        assert!(InferenceResult::new(true, 0.0).is_ok());
        assert!(InferenceResult::new(false, 1.0).is_ok());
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
