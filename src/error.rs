/// apply transition errors; state is unchanged on any error.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ApplyError {
    FailureConflict,
    IdempotencyConflict,
    InvalidTransition,
    JobTerminal,
    LeaseConflict,
    NotFound,
    ResultConflict,
    StaleLease,
    StaleTerm,
}
