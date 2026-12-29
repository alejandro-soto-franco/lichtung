/// Errors from reconstructing or linearizing a recorded causal log.
#[derive(thiserror::Error, Debug)]
pub enum ReplayError {
    #[error("recv event {0} has no matching emit (msg_id {1:?})")]
    MissingEmit(String, String),
    #[error("duplicate emit for msg_id {0}: a msg_id must have exactly one emit")]
    DuplicateEmit(String),
    #[error("duplicate event coordinate (actor {0}, seq {1}): each (actor, seq) must be unique")]
    DuplicateSeq(String, u64),
    #[error("causal inconsistency: edge {0} -> {1}, but their vclocks are not strictly ordered")]
    Inconsistent(String, String),
    #[error("invalid complete trace at {event}: {reason}")]
    InvalidCompleteTrace { event: String, reason: String },
    #[error("poset has a cycle; {0} events could not be scheduled")]
    Cycle(usize),
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
    #[error("json error: {0}")]
    Json(#[from] serde_json::Error),
}

impl From<lichtung_log::LogError> for ReplayError {
    fn from(e: lichtung_log::LogError) -> Self {
        match e {
            lichtung_log::LogError::Io(e) => ReplayError::Io(e),
            lichtung_log::LogError::Json(e) => ReplayError::Json(e),
        }
    }
}
