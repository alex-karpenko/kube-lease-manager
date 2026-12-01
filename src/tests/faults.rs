//! Test-only fault injection for [`LeaseState`](crate::state::LeaseState).
//!
//! Every `LeaseState::patch()` / `LeaseState::get()` call first consults its [`Faults`] queue:
//! a queued [`Fault`] can replace the API call with a synthetic error, or run some action
//! (e.g. a concurrent write by another client) right before the real call is made.
//! This makes conflict and error paths deterministic against a real API server.

use crate::state::LeaseStateError;
use k8s_openapi::{api::coordination::v1::Lease, serde_json};
use kube::{
    Api, Client,
    api::{Patch, PatchParams},
};
use std::{
    collections::VecDeque,
    fmt::Debug,
    future::Future,
    pin::Pin,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::time::Instant;

/// One-shot asynchronous action executed right before the real API call.
pub(crate) type Hook = Box<dyn FnOnce() -> Pin<Box<dyn Future<Output = ()> + Send>> + Send>;

/// A single injected behavior, consumed by exactly one intercepted call.
pub(crate) enum Fault {
    /// Consume a slot and perform the real call unchanged.
    Pass,
    /// Return a synthetic `409 Conflict` (as `LockConflict` for patches) without calling the API.
    Conflict,
    /// Return a synthetic `kube::Error::Api` with this code/reason without calling the API.
    Status { code: u16, reason: &'static str },
    /// Await the hook, then perform the real call.
    Before(Hook),
    /// Sleep, then perform the real call.
    Delay(Duration),
}

#[derive(Default)]
struct Inner {
    patch: VecDeque<Fault>,
    get: VecDeque<Fault>,
    patch_calls: usize,
    get_calls: usize,
    conflicts: usize,
    last_conflict_at: Option<Instant>,
}

/// Shared, cloneable fault queue and call counters of a single `LeaseState`.
#[derive(Clone, Default)]
pub(crate) struct Faults {
    inner: Arc<Mutex<Inner>>,
}

impl Debug for Faults {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let inner = self.inner.lock().unwrap();
        f.debug_struct("Faults")
            .field("patch_queued", &inner.patch.len())
            .field("get_queued", &inner.get.len())
            .field("patch_calls", &inner.patch_calls)
            .field("get_calls", &inner.get_calls)
            .field("conflicts", &inner.conflicts)
            .finish()
    }
}

impl Faults {
    /// Queue a fault for a subsequent `patch()` call.
    pub(crate) fn on_patch(&self, fault: Fault) {
        self.inner.lock().unwrap().patch.push_back(fault);
    }

    /// Queue a fault for a subsequent `get()` call.
    pub(crate) fn on_get(&self, fault: Fault) {
        self.inner.lock().unwrap().get.push_back(fault);
    }

    /// Number of `patch()` calls, injected or real.
    pub(crate) fn patch_calls(&self) -> usize {
        self.inner.lock().unwrap().patch_calls
    }

    /// Number of `get()` calls, injected or real.
    pub(crate) fn get_calls(&self) -> usize {
        self.inner.lock().unwrap().get_calls
    }

    /// Number of `LockConflict` results returned by `patch()`, injected or real.
    pub(crate) fn conflicts(&self) -> usize {
        self.inner.lock().unwrap().conflicts
    }

    /// Time of the most recent `LockConflict` returned by `patch()`.
    pub(crate) fn last_conflict_at(&self) -> Option<Instant> {
        self.inner.lock().unwrap().last_conflict_at
    }

    /// Record a `LockConflict` result of `patch()`.
    pub(crate) fn record_conflict(&self) {
        let mut inner = self.inner.lock().unwrap();
        inner.conflicts += 1;
        inner.last_conflict_at = Some(Instant::now());
    }

    /// Count a `patch()` call and apply the next queued fault, if any.
    /// `Some(err)` means: return this error instead of calling the API.
    pub(crate) async fn intercept_patch(&self) -> Option<LeaseStateError> {
        let fault = {
            let mut inner = self.inner.lock().unwrap();
            inner.patch_calls += 1;
            inner.patch.pop_front()
        };
        let result = Self::apply(fault, LeaseStateError::LockConflict).await;
        if matches!(result, Some(LeaseStateError::LockConflict)) {
            self.record_conflict();
        }
        result
    }

    /// Count a `get()` call and apply the next queued fault, if any.
    /// `Some(err)` means: return this error instead of calling the API.
    pub(crate) async fn intercept_get(&self) -> Option<LeaseStateError> {
        let fault = {
            let mut inner = self.inner.lock().unwrap();
            inner.get_calls += 1;
            inner.get.pop_front()
        };
        Self::apply(fault, status_error(409, "Conflict")).await
    }

    async fn apply(fault: Option<Fault>, conflict: LeaseStateError) -> Option<LeaseStateError> {
        match fault? {
            Fault::Pass => None,
            Fault::Conflict => Some(conflict),
            Fault::Status { code, reason } => Some(status_error(code, reason)),
            Fault::Before(hook) => {
                hook().await;
                None
            }
            Fault::Delay(duration) => {
                tokio::time::sleep(duration).await;
                None
            }
        }
    }
}

/// Build a `LeaseStateError::KubeError(kube::Error::Api(..))` with the specified code and reason.
pub(crate) fn status_error(code: u16, reason: &str) -> LeaseStateError {
    let status = kube::core::Status {
        code,
        reason: reason.to_string(),
        message: format!("injected fault: {code} {reason}"),
        ..Default::default()
    };
    LeaseStateError::KubeError(kube::Error::Api(Box::new(status)))
}

/// Hook that applies a Merge patch to the lease using a separate "external" field manager,
/// i.e. a concurrent write by somebody else.
pub(crate) fn external_patch_hook(client: Client, lease: &str, namespace: &str, patch: serde_json::Value) -> Hook {
    let lease = lease.to_string();
    let namespace = namespace.to_string();
    Box::new(move || {
        Box::pin(async move {
            let api = Api::<Lease>::namespaced(client, &namespace);
            let pp = PatchParams {
                field_manager: Some("external-writer".to_string()),
                ..Default::default()
            };
            api.patch(&lease, &pp, &Patch::Merge(&patch))
                .await
                .expect("external patch must succeed");
        })
    })
}
