//! How a correction to the record of finished work can end: a new score, or the
//! commit a campaign shipped at.
//!
//! A refusal is an answer about the request, so the database closure returns it
//! as a value and rolls back. Only a failed read or write is a database error,
//! and callers tell the two apart without reading any message.

use super::WorkGraphStoreError;
use crate::CoreStoreError;

/// Why a correction recorded nothing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CorrectionError<R> {
    /// The request was understood and refused for this reason.
    Refused(R),
    /// The store couldn't read or write. [`CoreStoreError::can_retry`] says
    /// whether the same request may simply be sent again.
    Fault(CoreStoreError),
}

impl<R: std::fmt::Display> std::fmt::Display for CorrectionError<R> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Refused(refusal) => refusal.fmt(f),
            // The same rendering as every other work-graph fault, so the reply
            // layer recognizes one that is safe to retry.
            Self::Fault(error) => write!(f, "{}", WorkGraphStoreError(error.to_string())),
        }
    }
}

impl<R: std::fmt::Debug + std::fmt::Display> std::error::Error for CorrectionError<R> {}

/// What stops a correction inside its database closure.
pub(super) enum Stop<R> {
    Refused(R),
    Driver(rusqlite::Error),
}

impl<R> From<rusqlite::Error> for Stop<R> {
    fn from(error: rusqlite::Error) -> Self {
        Self::Driver(error)
    }
}

/// The closure's result for the shared connection, which knows only database
/// errors as failures.
pub(super) fn closure_result<T, R>(result: Result<T, Stop<R>>) -> rusqlite::Result<Result<T, R>> {
    match result {
        Ok(value) => Ok(Ok(value)),
        Err(Stop::Refused(refusal)) => Ok(Err(refusal)),
        Err(Stop::Driver(error)) => Err(error),
    }
}

/// Join what the closure decided with what the connection reported.
pub(super) fn correction_result<T, R>(
    result: Result<Result<T, R>, CoreStoreError>,
) -> Result<T, CorrectionError<R>> {
    match result {
        Ok(Ok(value)) => Ok(value),
        Ok(Err(refusal)) => Err(CorrectionError::Refused(refusal)),
        Err(error) => Err(CorrectionError::Fault(error)),
    }
}

/// Reads shared with other operations return their refusals as
/// `InvalidParameterName`. Name such a refusal here, before it can pass for a
/// database fault.
pub(super) fn name_refusal<T, R>(
    result: rusqlite::Result<T>,
    refusal: impl FnOnce(String) -> R,
) -> Result<T, Stop<R>> {
    match result {
        Err(rusqlite::Error::InvalidParameterName(text)) => Err(Stop::Refused(refusal(text))),
        other => Ok(other?),
    }
}
