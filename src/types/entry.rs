use crate::id::{LogIndex, Term};
use std::num::NonZeroU16;

/// context of the command's own log entry; supplied by raft, never carried in the command payload.
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub struct EntryContext {
    term: Term,
    log_index: LogIndex,
}

impl EntryContext {
    #[must_use]
    pub fn new(term: Term, log_index: LogIndex) -> Self {
        Self { term, log_index }
    }

    #[must_use]
    pub fn term(self) -> Term {
        self.term
    }

    #[must_use]
    pub fn log_index(self) -> LogIndex {
        self.log_index
    }
}

/// workers assigned to the claim: `a` runs `PART_FIRST` or full model, `b` runs `PART_SECOND`.
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub struct Workers {
    a: Option<NonZeroU16>,
    b: Option<NonZeroU16>,
}

impl Workers {
    #[must_use]
    pub fn new(a: Option<NonZeroU16>, b: Option<NonZeroU16>) -> Self {
        Self { a, b }
    }
}

/// chosen cut `k*`, legal against `cuts.csv`; 0 means full model on one worker.
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub struct KCut {
    layer: u64,
}

impl KCut {
    #[must_use]
    pub fn new(layer: u64) -> Self {
        Self { layer }
    }
}

/// lease identity taken from the claiming `ClaimJob` entry's `EntryContext`.
/// term ordering gates higher-term reclaim; index breaks ties within a term.
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub struct LeaseToken {
    term: Term,
    index: LogIndex,
}

impl From<EntryContext> for LeaseToken {
    fn from(entry: EntryContext) -> Self {
        Self {
            term: entry.term,
            index: entry.log_index,
        }
    }
}
