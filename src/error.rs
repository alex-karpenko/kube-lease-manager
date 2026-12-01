use crate::state::LeaseStateError;

/// Represents `kube-lease-manager` specific errors.
#[derive(thiserror::Error, Debug)]
pub enum LeaseManagerError {
    /// Error originated from the Kubernetes.
    #[error("Kube error: {0}")]
    KubeError(
        #[source]
        #[from]
        kube::Error,
    ),

    /// Internal state inconsistency detected.
    ///
    /// Usually the root cause is a bug.
    #[error("inconsistent LeaseManager state detected: {0}")]
    InconsistentState(String),

    /// Try to create a new `Lease` resource, but it already exists.
    #[error("Lease resource `{0}` already exists")]
    LeaseAlreadyExists(String),

    /// Try to use non-existent `Lease` resource.
    #[error("Lease resource `{0}` doesn't exist")]
    NonexistentLease(String),

    /// `LeaseManager` unable to send state to the control channel.
    #[error("Control channel error: {0}")]
    ControlChannelError(
        #[source]
        #[from]
        tokio::sync::watch::error::SendError<bool>,
    ),
}

impl From<LeaseStateError> for LeaseManagerError {
    fn from(value: LeaseStateError) -> Self {
        match value {
            // Conflicts are handled by retry loops; one escaping them is a bug, but not a reason to panic.
            LeaseStateError::LockConflict => {
                LeaseManagerError::InconsistentState("unexpected lock conflict escaped retry handling".into())
            }
            LeaseStateError::KubeError(err) => LeaseManagerError::KubeError(err),
            LeaseStateError::LeaseAlreadyExists(lease) => LeaseManagerError::LeaseAlreadyExists(lease),
            LeaseStateError::NonexistentLease(lease) => LeaseManagerError::NonexistentLease(lease),
            LeaseStateError::InconsistentState(err) => LeaseManagerError::InconsistentState(err),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lock_conflict_maps_to_inconsistent_state_without_panic() {
        let err = LeaseManagerError::from(LeaseStateError::LockConflict);
        assert!(
            matches!(&err, LeaseManagerError::InconsistentState(msg) if msg.contains("lock conflict")),
            "unexpected mapping: {err:?}"
        );
    }
}
