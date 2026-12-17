use serde::{Deserialize, Serialize};
use std::num::{NonZeroU64, TryFromIntError};

/// newtype string id; equality is identity/dedup key.
macro_rules! id_type {
    ($name:ident) => {
        #[derive(Clone, Eq, PartialEq, Ord, PartialOrd, Hash, Debug, Serialize)]
        pub struct $name(String);

        impl<'de> Deserialize<'de> for $name {
            fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
            where
                D: serde::Deserializer<'de>,
            {
                let value = String::deserialize(deserializer)?;
                Self::new(value).ok_or_else(|| serde::de::Error::custom("empty id"))
            }
        }

        impl $name {
            #[must_use]
            pub fn new(value: String) -> Option<Self> {
                (!value.is_empty()).then_some(Self(value))
            }

            pub fn get(&self) -> &str {
                &self.0
            }
        }
    };
}

// object id in the photo backend.
id_type!(IncidentId);
// incident_id:photo_sha256 plus :attempt=N; retries after terminal failure use a new JobId.
id_type!(JobId);

/// nonzero raft log index, 1-based for entries.
#[derive(Debug, Copy, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct LogIndex(NonZeroU64);

impl LogIndex {
    #[must_use]
    pub fn new(index: NonZeroU64) -> Self {
        Self(index)
    }

    #[must_use]
    pub fn get(self) -> NonZeroU64 {
        self.0
    }
}

impl From<LogIndex> for u64 {
    fn from(index: LogIndex) -> Self {
        index.0.get()
    }
}

impl TryFrom<u64> for LogIndex {
    type Error = TryFromIntError;

    fn try_from(index: u64) -> Result<Self, Self::Error> {
        Ok(Self(NonZeroU64::try_from(index)?))
    }
}

/// raft term. term 0 only exists before any entry, so it is not representable.
#[derive(Debug, Copy, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct Term(NonZeroU64);

impl Term {
    #[must_use]
    pub fn new(term: NonZeroU64) -> Self {
        Self(term)
    }

    #[must_use]
    pub fn get(self) -> NonZeroU64 {
        self.0
    }
}

impl From<Term> for u64 {
    fn from(term: Term) -> Self {
        term.0.get()
    }
}

impl TryFrom<u64> for Term {
    type Error = TryFromIntError;

    fn try_from(term: u64) -> Result<Self, Self::Error> {
        Ok(Self(NonZeroU64::try_from(term)?))
    }
}

/// stored submit job log index; sent to workers as inference request id.
#[derive(Debug, Copy, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RequestId(LogIndex);

impl RequestId {
    #[must_use]
    pub fn get(self) -> LogIndex {
        self.0
    }
}

impl From<LogIndex> for RequestId {
    fn from(index: LogIndex) -> Self {
        Self(index)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn id_rejects_empty() {
        assert!(JobId::new(String::new()).is_none());
        assert!(IncidentId::new("incident".into()).is_some());
        assert!(serde_json::from_str::<JobId>("\"\"").is_err());
        assert!(serde_json::from_str::<JobId>("\"incident:hash\"").is_ok());
    }
}
