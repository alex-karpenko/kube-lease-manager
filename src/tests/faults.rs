//! Test-only fault injection for [`LeaseState`](crate::state::LeaseState).
//!
//! Every `LeaseState::patch()` / `LeaseState::get()` call first consults its [`Faults`] queue:
//! a queued [`Fault`] can replace the API call with a synthetic error, or run some action
//! (e.g. a concurrent write by another client) right before the real call is made.
//! This makes conflict and error paths deterministic against a real API server.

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

/// One-shot rewrite of the Lease returned by the real API call.
pub(crate) type ResponseMap = Box<dyn FnOnce(&mut Lease) + Send>;

/// One-shot asynchronous action executed right after the real API call; its output replaces the response.
pub(crate) type AfterHook = Box<dyn FnOnce(Lease) -> Pin<Box<dyn Future<Output = Lease> + Send>> + Send>;

/// One-shot asynchronous action executed right before the real API call.
pub(crate) type Hook = Box<dyn FnOnce() -> Pin<Box<dyn Future<Output = ()> + Send>> + Send>;

/// A single injected behavior, consumed by exactly one intercepted call.
pub(crate) enum Fault {
    /// Consume a slot and perform the real call unchanged.
    Pass,
    /// Return a synthetic `409 Conflict` without calling the API.
    Conflict,
    /// Return a synthetic `kube::Error::Api` with this code/reason without calling the API.
    Status { code: u16, reason: &'static str },
    /// Await the hook, then perform the real call.
    Before(Hook),
    /// Sleep, then perform the real call.
    Delay(Duration),
    /// Perform the real call (the server applies it), then lose its response: return a connection error.
    LoseResponse,
    /// Perform the real call, then rewrite the returned Lease (e.g. like a mutating admission webhook would).
    MapResponse(ResponseMap),
    /// Perform the real call, then await the hook (e.g. another write to the server) and return its output.
    After(AfterHook),
}

#[derive(Default)]
struct Inner {
    patch: VecDeque<Fault>,
    get: VecDeque<Fault>,
    patch_calls: usize,
    get_calls: usize,
    conflicts: usize,
    last_conflict_at: Option<Instant>,
    lose_patch_response: bool,
    map_patch_response: Option<ResponseMap>,
    after_patch: Option<AfterHook>,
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
    /// `Some(err)` means: treat this error as the API response instead of calling the API
    /// (it goes through the same error mapping as a real response).
    pub(crate) async fn intercept_patch(&self) -> Option<kube::Error> {
        let fault = {
            let mut inner = self.inner.lock().unwrap();
            inner.patch_calls += 1;
            match inner.patch.pop_front() {
                Some(Fault::LoseResponse) => {
                    inner.lose_patch_response = true;
                    None
                }
                Some(Fault::MapResponse(map)) => {
                    inner.map_patch_response = Some(map);
                    None
                }
                Some(Fault::After(hook)) => {
                    inner.after_patch = Some(hook);
                    None
                }
                fault => fault,
            }
        };
        Self::apply(fault).await
    }

    /// Apply a pending [`Fault::LoseResponse`], [`Fault::MapResponse`] or [`Fault::After`]
    /// to the result of the real `patch()` call.
    pub(crate) async fn after_patch(&self, result: Result<Lease, kube::Error>) -> Result<Lease, kube::Error> {
        let hook = self.inner.lock().unwrap().after_patch.take();
        let result = match (hook, result) {
            (Some(hook), Ok(lease)) => Ok(hook(lease).await),
            (_, result) => result,
        };
        let mut inner = self.inner.lock().unwrap();
        if std::mem::take(&mut inner.lose_patch_response) {
            let reset = std::io::Error::new(std::io::ErrorKind::ConnectionReset, "injected fault: response lost");
            return Err(kube::Error::Service(Box::new(reset)));
        }
        match (inner.map_patch_response.take(), result) {
            (Some(map), Ok(mut lease)) => {
                map(&mut lease);
                Ok(lease)
            }
            (_, result) => result,
        }
    }

    /// Count a `get()` call and apply the next queued fault, if any.
    /// `Some(err)` means: treat this error as the API response instead of calling the API
    /// (it goes through the same error mapping as a real response).
    pub(crate) async fn intercept_get(&self) -> Option<kube::Error> {
        let fault = {
            let mut inner = self.inner.lock().unwrap();
            inner.get_calls += 1;
            inner.get.pop_front()
        };
        Self::apply(fault).await
    }

    async fn apply(fault: Option<Fault>) -> Option<kube::Error> {
        match fault? {
            Fault::Pass | Fault::LoseResponse | Fault::MapResponse(_) | Fault::After(_) => None,
            Fault::Conflict => Some(api_error(409, "Conflict")),
            Fault::Status { code, reason } => Some(api_error(code, reason)),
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

/// Build a `kube::Error::Api(..)` with the specified code and reason.
pub(crate) fn api_error(code: u16, reason: &str) -> kube::Error {
    let status = kube::core::Status {
        code,
        reason: reason.to_string(),
        message: format!("injected fault: {code} {reason}"),
        ..Default::default()
    };
    kube::Error::Api(Box::new(status))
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
