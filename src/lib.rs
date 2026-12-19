//! Consensus core: replicated job state machine, command types, and apply errors.

#![forbid(unsafe_code)]
#![warn(clippy::pedantic)]

pub mod broker;
pub mod consensus;
pub mod coordinator;
pub mod error;
pub mod id;
pub mod inference;
pub mod state;
pub mod trace;
pub mod types;
