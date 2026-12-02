use std::fmt;

#[derive(Debug, PartialEq, Eq)]
pub enum AdmissionError {
    CacheCapacityExceeded {
        id: u64,
        required: usize,
        capacity: usize,
    },
    DuplicateRequest {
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
