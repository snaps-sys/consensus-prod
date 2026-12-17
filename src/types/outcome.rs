use serde::{Deserialize, Serialize};

/// terminal inference result; decides which callback payload is sent.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Outcome {
    Success(InferenceResult),
    Failure(Failure),
}

/// terminal broker failure reasons; transient worker errors stay local to the broker.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Failure {
    BadPath,
    InvalidInput,
    InternalError,
    RetryExhausted,
}

impl std::fmt::Display for Failure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::BadPath => "BadPath",
            Self::InvalidInput => "InvalidInput",
            Self::InternalError => "InternalError",
            Self::RetryExhausted => "RetryExhausted",
        })
    }
}

/// owned apply receipt; each command returns a subset of these variants.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Reply {
    Created,
    Transitioned,
    Duplicate,
}

/// binary classifier output; confidence is in 1..=100.
#[derive(Debug, Copy, Clone, PartialEq, Eq, Serialize)]
pub struct InferenceResult {
    pub(crate) label: bool,
    pub(crate) confidence: u8,
}

#[derive(Deserialize)]
struct InferenceResultRaw {
    label: bool,
    confidence: u8,
}

impl<'de> Deserialize<'de> for InferenceResult {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let raw = InferenceResultRaw::deserialize(deserializer)?;
        Self::new(raw.label, raw.confidence).map_err(serde::de::Error::custom)
    }
}

impl InferenceResult {
    /// # Errors
    /// returns confidence out of range error when confidence is outside 1..=100.
    pub fn new(label: bool, confidence: u8) -> Result<Self, crate::error::ValidationError> {
        if !(1..=100).contains(&confidence) {
            return Err(crate::error::ValidationError::ConfidenceOutOfRange);
        }
        Ok(Self { label, confidence })
    }

    #[must_use]
    pub fn label(self) -> bool {
        self.label
    }

    #[must_use]
    pub fn confidence(self) -> u8 {
        self.confidence
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::ValidationError;

    #[test]
    fn result_rejects_confidence_outside_range() {
        assert_eq!(
            InferenceResult::new(true, 0),
            Err(ValidationError::ConfidenceOutOfRange)
        );
        assert_eq!(
            InferenceResult::new(false, 101),
            Err(ValidationError::ConfidenceOutOfRange)
        );
        assert!(InferenceResult::new(true, 1).is_ok());
        assert!(InferenceResult::new(false, 100).is_ok());
        assert!(
            serde_json::from_str::<InferenceResult>(r#"{"label":true,"confidence":0}"#).is_err()
        );
        assert!(
            serde_json::from_str::<InferenceResult>(r#"{"label":true,"confidence":101}"#).is_err()
        );
        assert!(
            serde_json::from_str::<InferenceResult>(r#"{"label":true,"confidence":100}"#).is_ok()
        );
    }
}
