//! Describes why a request could not be accepted.

use std::fmt;

#[derive(Debug, PartialEq, Eq)]
/// An error raised when accepting a request.
pub enum AdmissionError {
    /// The request needs more cache slots than the total budget.
    CacheCapacityExceeded {
        /// The request ID.
        id: u64,
        /// The number of slots the request needs.
        required: usize,
        /// The total number of cache slots.
        capacity: usize,
    },
    /// Another outstanding request already has this ID.
    DuplicateRequest {
        /// The request ID.
        id: u64,
    },
}

impl fmt::Display for AdmissionError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::CacheCapacityExceeded {
                id,
                required,
                capacity,
            } => write!(
                f,
                "Request {id} needs {required} cache slots, but capacity is {capacity}"
            ),
            Self::DuplicateRequest { id } => {
                write!(f, "Request {id} already exists")
            }
        }
    }
}

impl std::error::Error for AdmissionError {}
