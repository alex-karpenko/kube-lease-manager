use crate::{DurationSeconds, LeaseCreateMode, LeaseParams, Result, manager::random_string};
use k8s_openapi::{
    api::coordination::v1::Lease, apimachinery::pkg::apis::meta::v1::MicroTime, jiff::Timestamp, serde::Serialize,
    serde_json,
};
use kube::{
    Api, Client,
    api::{ObjectMeta, Patch, PatchParams, PostParams},
};
use std::{
    fmt::Debug,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::time::Instant;
use tracing::{debug, trace};

/// Represents actual Lease state.
#[derive(Debug)]
pub(crate) struct LeaseState {
    /// namespaced kube::Api
    api: Api<Lease>,
    /// Name of the Lease object.
    lease_name: String,
    /// Identity of the current Lease holder, if it's locked now.
    pub(crate) holder: Option<String>,
    /// Time of the potential state expiration (monotonic), see [`contender_expiry`].
    pub(crate) expiry: Instant,
    /// Last observed term of the lease: `observed_at` is reset only when it changes.
    observed: Option<Observation>,
    /// Monotonic time of the first observation of the current `observed` term.
    observed_at: Instant,
    /// Transitions count.
    transitions: i32,
    /// Last observed resourceVersion, used for optimistic concurrency control.
    resource_version: Option<String>,
    /// Our confirmed leadership (identity and monotonic deadline), shared with the manager.
    pub(crate) leadership: Leadership,
    /// Test-only fault injection and call counters.
    #[cfg(test)]
    pub(crate) faults: crate::tests::faults::Faults,
}

/// Represents `kube-lease` specific errors.
#[derive(thiserror::Error, Debug)]
pub enum LeaseStateError {
    /// Error originated from the Kubernetes.
    #[error("Kube error: {0}")]
    KubeError(
        #[source]
        #[from]
        kube::Error,
    ),

    /// Conflict detected during locking attempt.
    #[error("lock conflict detected")]
    LockConflict,

    /// Try to create a new Lease, but it already exists.
    #[error("Lease resource `{0}` already exists")]
    LeaseAlreadyExists(String),

    /// Try to use non-existent Lease resource.
    #[error("Lease resource `{0}` doesn't exist")]
    NonexistentLease(String),

    /// Internal lease state inconsistency detected.
    ///
    /// Usually the root cause is a bug.
    #[error("inconsistent LeaseManager state detected: {0}")]
    InconsistentState(String),
}

/// What identifies a term of the lease for contenders: it changes on every acquisition (`leaseTransitions`),
/// renewal (`renewTime`) and recreation of the Lease (`uid`), but not on unrelated writes (e.g. annotations),
/// so an abandoned lease still expires.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Observation {
    uid: Option<String>,
    holder: Option<String>,
    renew_time: Option<MicroTime>,
    transitions: Option<i32>,
}

/// Consistent point-in-time view of the local lease state, taken under a single lock guard.
#[derive(Debug, Clone)]
pub(crate) struct LeaseSnapshot {
    /// Identity of the holder, if the lease is locked.
    pub(crate) holder: Option<String>,
    /// Whether the lease has expired at the time of the snapshot.
    pub(crate) expired: bool,
    /// Time of the potential state expiration (monotonic).
    pub(crate) expiry: Instant,
    /// Our confirmed leadership term `(confirmed_at, deadline)`, see [`Leadership`].
    pub(crate) leader_term: Option<(Instant, Instant)>,
}

/// Our confirmed leadership: the identity that holds the lease and the monotonic end of its leadership,
/// `t0 + duration`, where `t0` is the moment right before our last successful acquire/renew PATCH was sent.
///
/// It's shared between the [`LeaseState`] (which updates it) and the manager (which reads it),
/// so leadership can be checked and its deadline awaited without waiting for the state lock,
/// which is held across Kubernetes API calls.
///
/// A blocking `std::sync::Mutex` is intentional (as recommended by Tokio for short critical sections):
/// the guard is never held across an `.await`, every method only reads or replaces the guarded value
/// (a revocation also bumps the counter of a `watch` channel, which never blocks on its receivers),
/// so a worker thread can be blocked for nanoseconds at most. Lock order is always
/// "state lock → this mutex" (never the reverse), so it can't deadlock.
/// An async mutex would make the leadership checks wait again, which is what this type avoids.
///
/// Every revocation is also announced on a `tokio::sync::watch` channel (a revocation counter),
/// so pending operations bounded by the leadership can be woken up instead of acting on stale assumptions.
#[derive(Debug, Clone, Default)]
pub(crate) struct Leadership(Arc<LeadershipInner>);

/// Leadership confirmed by our own write.
#[derive(Debug)]
struct Confirmed {
    /// Identity that holds the lease.
    identity: String,
    /// Moment right before the confirming write was sent.
    confirmed_at: Instant,
    /// End of the leadership.
    deadline: Instant,
}

#[derive(Debug)]
struct LeadershipInner {
    confirmed: Mutex<Option<Confirmed>>,
    revocations: tokio::sync::watch::Sender<u64>,
}

impl Default for LeadershipInner {
    fn default() -> Self {
        Self {
            confirmed: Mutex::new(None),
            revocations: tokio::sync::watch::Sender::new(0),
        }
    }
}

impl Leadership {
    fn inner(&self) -> std::sync::MutexGuard<'_, Option<Confirmed>> {
        // The guarded value is always consistent, so a poisoned lock is safe to use.
        self.0.confirmed.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Announce a revocation or a shortened deadline to the pending operations.
    fn announce(&self) {
        self.0.revocations.send_modify(|count| *count = count.wrapping_add(1));
    }

    /// Clear the confirmed leadership (if any) and announce the revocation.
    fn clear(&self, inner: &mut Option<Confirmed>) {
        if inner.take().is_some() {
            self.announce();
        }
    }

    /// Record that `identity` has confirmed the lease by its own write sent at `confirmed_at`, valid until `deadline`.
    /// A deadline earlier than the previous one is announced to the pending operations (like a revocation).
    pub(crate) fn confirm(&self, identity: &str, confirmed_at: Instant, deadline: Instant) {
        let mut inner = self.inner();
        let earlier = inner.as_ref().is_some_and(|previous| deadline < previous.deadline);
        *inner = Some(Confirmed {
            identity: identity.to_string(),
            confirmed_at,
            deadline,
        });
        if earlier {
            self.announce();
        }
    }

    /// Forget the confirmed leadership.
    pub(crate) fn revoke(&self) {
        let mut inner = self.inner();
        self.clear(&mut inner);
    }

    /// Apply an observed record of the lease (`holder`, whether it has a renew time, its stored duration).
    /// An observation can only shorten or end our leadership, never extend it:
    /// - another holder, no renew time or no valid duration: revoke;
    /// - a stored duration shorter than confirmed: cap the deadline at `confirmed_at + duration`,
    ///   since contenders time out on what is stored.
    fn observe(&self, holder: Option<&str>, has_renew_time: bool, duration: Option<Duration>) {
        let mut inner = self.inner();
        let Some(confirmed) = inner.as_mut() else {
            return;
        };
        match duration {
            Some(duration) if holder == Some(confirmed.identity.as_str()) && has_renew_time => {
                if let Some(capped) = confirmed.confirmed_at.checked_add(duration)
                    && capped < confirmed.deadline
                {
                    confirmed.deadline = capped;
                    self.announce();
                }
            }
            _ => self.clear(&mut inner),
        }
    }

    /// Subscribe to revocations (and shortened deadlines): the receiver's `changed()` completes on the next one.
    pub(crate) fn revocations(&self) -> tokio::sync::watch::Receiver<u64> {
        self.0.revocations.subscribe()
    }

    /// Term `(confirmed_at, deadline)` of the confirmed leadership, if any.
    pub(crate) fn term(&self) -> Option<(Instant, Instant)> {
        self.inner()
            .as_ref()
            .map(|confirmed| (confirmed.confirmed_at, confirmed.deadline))
    }

    /// Deadline of the confirmed leadership, if any.
    pub(crate) fn deadline(&self) -> Option<Instant> {
        self.inner().as_ref().map(|confirmed| confirmed.deadline)
    }

    /// Whether `identity` holds a confirmed leadership whose deadline hasn't passed.
    pub(crate) fn is_valid(&self, identity: &str) -> bool {
        self.inner()
            .as_ref()
            .is_some_and(|confirmed| confirmed.identity == identity && Instant::now() < confirmed.deadline)
    }
}

/// A deterministic prefix for unknown lease holder identity for inconsistent lease specifications.
const INCONSISTENT_LEASE_HOLDER_IDENTITY_PREFIX: &str = "inconsistent-identity-";

/// Options to use for operations with lock.
///
/// The manager uses `Soft` only; `Force` (lock or release regardless of the current holder) is kept
/// for tests and for a possible future public force API.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) enum LeaseLockOpts {
    #[default]
    Soft,
    Force,
}

impl LeaseState {
    /// Constructor
    pub(crate) async fn new(
        client: Client,
        lease_name: impl Into<String>,
        namespace: &str,
        create_mode: LeaseCreateMode,
    ) -> Result<Self, LeaseStateError> {
        let api = Api::<Lease>::namespaced(client, namespace);

        let state = Self {
            api,
            lease_name: lease_name.into(),
            holder: None,
            expiry: Instant::now(),
            observed: None,
            observed_at: Instant::now(),
            transitions: 0,
            resource_version: None,
            leadership: Leadership::default(),
            #[cfg(test)]
            faults: Default::default(),
        };

        state.create(create_mode).await?;
        Ok(state)
    }

    /// Check if the current state is still valid.
    pub(crate) fn is_expired(&self) -> bool {
        Instant::now() >= self.expiry
    }

    /// Check if the current holder is the same as the `other` parameter.
    pub(crate) fn is_holder(&self, other: &str) -> bool {
        if let Some(holder) = &self.holder {
            holder == other
        } else {
            false
        }
    }

    /// Take a consistent snapshot of the local state.
    pub(crate) fn snapshot(&self) -> LeaseSnapshot {
        LeaseSnapshot {
            holder: self.holder.clone(),
            expired: self.is_expired(),
            expiry: self.expiry,
            leader_term: self.leadership.term(),
        }
    }

    /// Check if the current holder is set to something.
    pub(crate) fn is_locked(&self) -> bool {
        self.holder.is_some()
    }

    /// Retrieve the actual state from the cluster.
    pub(crate) async fn sync(&mut self, opts: LeaseLockOpts) -> Result<(), LeaseStateError> {
        // Never trust local state that has not been confirmed by the API server (no observed resourceVersion):
        // the expiry check alone is not enough, e.g. after a backward wall-clock step.
        if opts == LeaseLockOpts::Force || self.resource_version.is_none() || self.is_expired() {
            debug!(?opts, lease = %self.lease_name, "sync lease state");
            let result = self.get().await;

            // If the Lease doesn't exist - clear the state before exiting
            if let Err(LeaseStateError::NonexistentLease(_)) = &result {
                self.erase();
            }

            self.apply_lease(result?);
        }

        Ok(())
    }

    /// Forget everything observed about the Lease, including our leadership: it doesn't exist (anymore).
    fn erase(&mut self) {
        debug!(lease = %self.lease_name, "erasing state because lease doesn't exist");
        self.holder = None;
        self.transitions = 0;
        self.expiry = Instant::now();
        self.observed = None;
        self.resource_version = None;
        self.leadership.revoke();
    }

    /// Send our own write: like [`patch()`](Self::patch), but a confirmed absence of the Lease erases the state,
    /// and a conflict invalidates the rejected resourceVersion.
    async fn write(
        &mut self,
        params: &LeaseParams,
        patch: &Patch<serde_json::Value>,
    ) -> Result<Lease, LeaseStateError> {
        let result = self.patch(params, patch).await;
        match &result {
            Err(LeaseStateError::NonexistentLease(_)) => self.erase(),
            // The server rejected our resourceVersion: never reuse it, force a re-read before the next write.
            Err(LeaseStateError::LockConflict) => self.resource_version = None,
            _ => {}
        }
        result
    }

    /// Update the local state from an observed (normalized) Lease: a GET or PATCH response.
    fn apply_lease(&mut self, lease: Lease) {
        // Always capture the latest resourceVersion for OCC patches (an empty one is as good as none).
        self.resource_version = lease.metadata.resource_version.filter(|rv| !rv.is_empty());

        let uid = lease.metadata.uid;
        let spec = lease.spec.unwrap_or_else(|| {
            debug!(lease = %self.lease_name, "lease `spec` field is empty");
            Default::default()
        });

        let now_mono = Instant::now();
        let observation = Observation {
            uid,
            holder: spec.holder_identity.clone(),
            renew_time: spec.renew_time.clone(),
            transitions: spec.lease_transitions,
        };
        if self.observed.as_ref() != Some(&observation) {
            self.observed_at = now_mono;
        }

        // Missing renewTime or a non-positive duration means the lease is expired.
        let duration = spec
            .lease_duration_seconds
            .and_then(|d| u64::try_from(d).ok())
            .filter(|d| *d > 0)
            .map(Duration::from_secs);
        // An observed record can only shorten or end our leadership (e.g. somebody else holds the lease now).
        self.leadership
            .observe(spec.holder_identity.as_deref(), spec.renew_time.is_some(), duration);

        self.expiry = match (&spec.renew_time, duration) {
            (Some(_), Some(duration)) => contender_expiry(self.observed_at, duration),
            _ => now_mono,
        };

        self.observed = Some(observation);
        self.holder = spec.holder_identity;
        self.transitions = spec.lease_transitions.unwrap_or(0);
    }

    /// Last observed resourceVersion, required by every write (fail closed: never write unconditionally).
    fn observed_rv(&self) -> Result<&str, LeaseStateError> {
        self.resource_version
            .as_deref()
            .filter(|rv| !rv.is_empty())
            .ok_or_else(|| {
                LeaseStateError::InconsistentState(format!(
                    "resourceVersion of lease `{}` is unknown; refusing unconditional write",
                    self.lease_name
                ))
            })
    }

    pub(crate) async fn lock(&mut self, params: &LeaseParams, opts: LeaseLockOpts) -> Result<(), LeaseStateError> {
        // Soft skips the sync when local state is confirmed and not expired (holder-renewal path).
        // This is intentional: a successful PATCH returns the updated Lease, which keeps resource_version
        // current after each successful call. A stale RV from a concurrent write surfaces
        // as LockConflict, which the callers (changed() and release()) handle.
        //
        // On the orphan path `changed()` has just synced softly too, so an expired local state costs two GETs.
        // This is accepted: skipping this sync would make the acquisition decision on stale "expired" state
        // and turn successful takeovers into 409 conflicts.
        self.sync(opts).await?;

        let now = Timestamp::now();
        // For a renewal, the renew time we've last observed: the new one must be strictly later.
        let renewing = self.is_holder(&params.identity);
        let previous_renew_time = if renewing {
            self.observed.as_ref().and_then(|observed| observed.renew_time.clone())
        } else {
            None
        };
        let patch = if self.is_holder(&params.identity) {
            trace!("update our own lease");
            let previous = previous_renew_time.as_ref().map(|renew| renew.0);
            renew_patch(self.observed_rv()?, next_renew_time(now, previous), params.duration)
        } else if !self.is_locked() || self.is_expired() || opts == LeaseLockOpts::Force {
            // Acquire an orphaned or expired lease (or force re-lock a locked one) atomically in a single
            // conditional Merge patch: if anybody wrote the lease after our sync, the API server
            // rejects it with 409 → LockConflict. An expired local state always comes from a fresh GET
            // here (sync above re-reads expired state), so a valid foreign lock is never taken over softly.
            trace!(
                force = opts == LeaseLockOpts::Force,
                expired = self.is_expired(),
                "try to acquire lease"
            );
            acquire_patch(
                self.observed_rv()?,
                now,
                &params.identity,
                params.duration,
                self.transitions,
            )
        } else {
            return Ok(());
        };

        // Leadership is counted from the moment *before* the request was sent: the API server may
        // apply it at any point before the response arrives.
        let t0 = Instant::now();
        let lease = self.write(params, &patch).await?;
        // Confirm the leadership by what the API server has actually stored, not by what we've requested.
        let write = if renewing {
            Write::Renewal(previous_renew_time.as_ref())
        } else {
            Write::Acquisition(next_transitions(self.transitions))
        };
        let deadline = confirmed_deadline(
            t0,
            Duration::from_secs(params.duration),
            &lease,
            &params.identity,
            write,
        );
        match deadline {
            Some(deadline) => self.leadership.confirm(&params.identity, t0, deadline),
            None => self.leadership.revoke(),
        }
        self.apply_lease(lease);
        match deadline {
            Some(_) => Ok(()),
            None => Err(LeaseStateError::InconsistentState(format!(
                "lease `{}` was written, but the response doesn't confirm `{}` as its holder",
                self.lease_name, params.identity
            ))),
        }
    }

    pub(crate) async fn release(&mut self, params: &LeaseParams, opts: LeaseLockOpts) -> Result<(), LeaseStateError> {
        // Force-sync before release to guarantee we hold the latest resourceVersion.
        // Release is infrequent so the extra GET is acceptable.
        self.sync(LeaseLockOpts::Force).await?;

        if self.is_holder(&params.identity) || self.is_expired() || opts == LeaseLockOpts::Force {
            debug!(?params, ?opts, "release lock");
            let patch = release_patch(self.observed_rv()?);
            // Give up the leadership *before* sending the release: once sent, it may be applied even if we never
            // get the response, and another manager may acquire the lease. Only a new confirmed acquisition
            // or renewal can make us the leader again.
            self.leadership.revoke();
            let lease = self.write(params, &patch).await?;
            self.apply_lease(lease);
        }

        Ok(())
    }

    /// Patch the Lease, returning the updated (normalized) Lease from the response.
    pub(crate) async fn patch<P>(&self, params: &LeaseParams, patch: &Patch<P>) -> Result<Lease, LeaseStateError>
    where
        P: Serialize + Debug,
    {
        debug!(?patch, "patch lease");

        let params = PatchParams {
            field_manager: Some(params.field_manager()),
            ..Default::default()
        };

        #[cfg(test)]
        let injected = self.faults.intercept_patch().await;
        #[cfg(not(test))]
        let injected: Option<kube::Error> = None;
        let result = match injected {
            Some(err) => Err(err),
            None => self.api.patch(&self.lease_name, &params, patch).await,
        };
        #[cfg(test)]
        let result = self.faults.after_patch(result).await;

        match result {
            Ok(lease) => Ok(normalize(lease)),
            Err(kube::Error::Api(err)) if err.reason == "Conflict" && err.code == 409 => {
                debug!(error = ?err, "conflict detected while patching");
                #[cfg(test)]
                self.faults.record_conflict();
                Err(LeaseStateError::LockConflict)
            }
            Err(kube::Error::Api(err)) if err.code == 404 => {
                Err(LeaseStateError::NonexistentLease(self.lease_name.clone()))
            }
            Err(err) => Err(LeaseStateError::KubeError(err)),
        }
    }

    pub(crate) async fn get(&self) -> Result<Lease, LeaseStateError> {
        #[cfg(test)]
        let injected = self.faults.intercept_get().await;
        #[cfg(not(test))]
        let injected: Option<kube::Error> = None;
        let result = match injected {
            Some(err) => Err(err),
            None => self.api.get(&self.lease_name).await,
        };

        // Map error if it doesn't exist
        match result {
            Ok(lease) => Ok(normalize(lease)),
            Err(kube::Error::Api(err)) if err.code == 404 => {
                Err(LeaseStateError::NonexistentLease(self.lease_name.clone()))
            }
            Err(err) => Err(LeaseStateError::KubeError(err)),
        }
    }

    pub(crate) async fn create(&self, mode: LeaseCreateMode) -> Result<Lease, LeaseStateError> {
        let result = self.get().await;
        let pp = PostParams::default();
        let data = Lease {
            metadata: ObjectMeta {
                name: Some(self.lease_name.clone()),
                ..Default::default()
            },
            spec: Default::default(),
        };

        debug!(?mode, "create lease");
        match mode {
            LeaseCreateMode::AutoCreate => {
                // Get it and return ok if it exists,
                // Create if it doesn't exist
                if let Ok(lease) = result {
                    Ok(lease)
                } else if let Err(LeaseStateError::NonexistentLease(_)) = result {
                    // Try to create a new Lease resource,
                    // but don't panic if someone else created it while we're trying
                    match self.api.create(&pp, &data).await {
                        Ok(lease) => Ok(lease),
                        Err(kube::Error::Api(err)) if err.reason == "AlreadyExists" && err.code == 409 => {
                            self.get().await
                        }
                        Err(err) => Err(LeaseStateError::from(err)),
                    }
                } else {
                    result
                }
            }
            LeaseCreateMode::CreateNew => {
                // Get it and fail if it exists,
                // Create if else
                if result.is_ok() {
                    Err(LeaseStateError::LeaseAlreadyExists(self.lease_name.clone()))
                } else {
                    self.api.create(&pp, &data).await.map_err(LeaseStateError::from)
                }
            }
            LeaseCreateMode::UseExistent => {
                // Get it and fail if it doesn't exist
                result
            }
            #[cfg(test)]
            LeaseCreateMode::Ignore => Ok(data),
        }
    }
}

/// Expiry of a lease as seen by us: `observed_at + duration`, where `observed_at` is the monotonic time
/// we first saw the current term of the lease (see [`Observation`]; like client-go's `observedTime`).
///
/// The remote `renewTime` is compared for changes only, never with our wall clock, so clock skew between nodes
/// and wall-clock steps (in either direction) can't make a live lease look expired. The price is that a lease
/// is never considered expired before we've watched it unchanged for a full `duration`, even if it was
/// abandoned long before we started.
pub(crate) fn contender_expiry(observed_at: Instant, duration: Duration) -> Instant {
    // `duration` comes from an `i32` number of seconds, so the sum can't overflow on supported platforms;
    // keep the arithmetic checked anyway, falling back to "one duration from now", then to `observed_at`.
    observed_at
        .checked_add(duration)
        .or_else(|| Instant::now().checked_add(duration))
        .unwrap_or(observed_at)
}

/// Kind of our own write, for [`confirmed_deadline`].
#[derive(Debug, Clone, Copy)]
enum Write<'a> {
    /// A renewal: the stored renew time must be later than the `previous` one (if any).
    Renewal(Option<&'a MicroTime>),
    /// An acquisition: the stored `leaseTransitions` must be the value we've sent.
    Acquisition(i32),
}

/// Next value of `leaseTransitions`: wraps to 0 after `i32::MAX` instead of saturating, since contenders
/// detect a new term by a changed counter (see [`Observation`]).
fn next_transitions(current: i32) -> i32 {
    current.checked_add(1).unwrap_or(0)
}

/// Leadership deadline confirmed by the response of our own acquire/renew PATCH sent at `t0`:
/// `t0 + min(requested, stored duration)`, but only if the response shows `identity` as the holder
/// with a renew time and a positive duration. The API server (e.g. a mutating admission webhook) may store
/// something else than we've requested, and contenders time out on what is stored.
fn confirmed_deadline(
    t0: Instant,
    requested: Duration,
    response: &Lease,
    identity: &str,
    write: Write<'_>,
) -> Option<Instant> {
    let spec = response.spec.as_ref()?;
    if spec.holder_identity.as_deref() != Some(identity) {
        return None;
    }
    // Contenders detect a new term only by a changed observation (see [`Observation`]): a write the server didn't
    // store as sent (e.g. it kept the previous renewTime or counter) may be invisible to them and must not
    // confirm our leadership.
    let renew_time = spec.renew_time.as_ref()?;
    match write {
        Write::Renewal(Some(previous)) if renew_time.0 <= previous.0 => return None,
        Write::Acquisition(transitions) if spec.lease_transitions != Some(transitions) => return None,
        _ => {}
    }
    let stored = spec
        .lease_duration_seconds
        .and_then(|d| u64::try_from(d).ok())
        .filter(|d| *d > 0)
        .map(Duration::from_secs)?;
    t0.checked_add(requested.min(stored))
}

/// Renew time for our own renewal: `now` at the microsecond precision of the stored `MicroTime`,
/// but strictly later than the `previous` renew time. Contenders detect a renewal by a changed
/// `renewTime` (as part of the lease term, see [`Observation`]), so a renewal must never repeat the previous value
/// (e.g. after a clock step).
fn next_renew_time(now: Timestamp, previous: Option<Timestamp>) -> Timestamp {
    let now = Timestamp::from_microsecond(now.as_microsecond()).unwrap_or(now);
    match previous.and_then(|previous| {
        previous
            .checked_add(k8s_openapi::jiff::SignedDuration::from_micros(1))
            .ok()
    }) {
        Some(min) => now.max(min),
        None => now,
    }
}

/// Repair an inconsistent Lease (no holder, but renew/acquire time set): enforce a deterministic
/// unknown holder identity and erase the renew time, so the lease is seen as locked and already expired.
/// This logic depends on [`LeaseState::apply_lease`]: if that changes, this part may need to be updated as well.
fn normalize(mut lease: Lease) -> Lease {
    if let Some(spec) = lease.spec.as_mut()
        && spec.holder_identity.is_none()
        && (spec.renew_time.is_some() || spec.acquire_time.is_some())
    {
        spec.holder_identity = Some(format!(
            "{}{}",
            INCONSISTENT_LEASE_HOLDER_IDENTITY_PREFIX,
            random_string(6)
        ));
        spec.renew_time = None;
    }
    lease
}

/// Merge patch metadata carrying the `resourceVersion` precondition (optimistic concurrency control).
fn occ_metadata(rv: &str) -> serde_json::Value {
    serde_json::json!({ "resourceVersion": rv })
}

/// Conditional Merge patch that renews the lease of the current holder.
fn renew_patch(rv: &str, now: Timestamp, duration: DurationSeconds) -> Patch<serde_json::Value> {
    Patch::Merge(serde_json::json!({
        "metadata": occ_metadata(rv),
        "spec": {
            "renewTime": MicroTime(now),
            "leaseDurationSeconds": duration,
        },
    }))
}

/// Conditional Merge patch that makes `identity` the new holder of the lease.
fn acquire_patch(
    rv: &str,
    now: Timestamp,
    identity: &str,
    duration: DurationSeconds,
    current_transitions: i32,
) -> Patch<serde_json::Value> {
    Patch::Merge(serde_json::json!({
        "metadata": occ_metadata(rv),
        "spec": {
            "acquireTime": MicroTime(now),
            "renewTime": MicroTime(now),
            "holderIdentity": identity,
            "leaseDurationSeconds": duration,
            "leaseTransitions": next_transitions(current_transitions),
        },
    }))
}

/// Conditional Merge patch that clears the holder-related fields of the lease.
fn release_patch(rv: &str) -> Patch<serde_json::Value> {
    Patch::Merge(serde_json::json!({
        "metadata": occ_metadata(rv),
        "spec": {
            "acquireTime": null,
            "renewTime": null,
            "holderIdentity": null,
            "leaseDurationSeconds": null,
        },
    }))
}

#[cfg(test)]
mod tests {

    use super::*;
    use crate::tests::{LeaseDropper, TEST_NAMESPACE, faults::Fault, init, setup_inconsistent_lease, sleep_secs};
    use k8s_openapi::api::coordination::v1::LeaseSpec;
    use kube::api::DeleteParams;

    async fn setup_simple_leaders_vec(
        lease_name: &str,
        count: usize,
        create_lease: bool,
    ) -> (Vec<LeaseParams>, Vec<LeaseState>) {
        const LEASE_DURATION_SECONDS: DurationSeconds = 2;
        const LEASE_GRACE_SECONDS: DurationSeconds = 1;

        let client = init().await;
        let mut params = vec![];
        let mut states = vec![];

        for i in 0..count {
            let param = LeaseParams::new(format!("leader-{i}"), LEASE_DURATION_SECONDS, LEASE_GRACE_SECONDS);
            let state = LeaseState::new(client.clone(), lease_name, TEST_NAMESPACE, LeaseCreateMode::Ignore)
                .await
                .unwrap();

            params.push(param);
            states.push(state);
        }

        if create_lease {
            let _ = states[0].create(LeaseCreateMode::CreateNew).await.unwrap();
        }

        (params, states)
    }

    impl LeaseState {
        pub(crate) async fn delete(&self) -> Result<()> {
            let dp = DeleteParams::default();
            let _ = self.api.delete(&self.lease_name, &dp).await?;

            Ok(())
        }
    }

    #[tokio::test]
    #[ignore = "needs docker"]
    async fn rough_create_delete() {
        const LEASE_NAME: &str = "rough-create-delete-test";
        let _dropper = LeaseDropper::new(LEASE_NAME, TEST_NAMESPACE);

        let client = init().await;
        let state = LeaseState::new(client, LEASE_NAME, TEST_NAMESPACE, LeaseCreateMode::Ignore)
            .await
            .unwrap();

        let lease = state.create(LeaseCreateMode::CreateNew).await.unwrap();
        assert!(lease.spec.is_some());
        assert_eq!(lease.spec.unwrap(), LeaseSpec::default());

        state.delete().await.unwrap();
    }

    #[tokio::test]
    #[ignore = "needs docker"]
    async fn auto_create_with_existing_inconsistent_lease() {
        const LEASE_NAME: &str = "auto-create-with-existing-inconsistent-lease-test";
        let _dropper = LeaseDropper::new(LEASE_NAME, TEST_NAMESPACE);

        // Creating an inconsistent Lease first
        setup_inconsistent_lease(LEASE_NAME, Some(MicroTime(Timestamp::now())), None)
            .await
            .expect("Inconsistent Lease failed to get created as part of this test preparation. Please fix it.");

        let client = init().await;
        let state = LeaseState::new(client, LEASE_NAME, TEST_NAMESPACE, LeaseCreateMode::Ignore)
            .await
            .unwrap();

        let lease = state.create(LeaseCreateMode::AutoCreate).await.unwrap();
        assert!(lease.spec.is_some());
        let spec = lease.spec.unwrap();
        // Expect artificial holder identity and no renew time for immediate expiration
        assert!(spec.holder_identity.is_some());
        assert!(spec.renew_time.is_none());

        state.delete().await.unwrap();
    }

    #[tokio::test]
    #[ignore = "needs docker"]
    async fn use_existent_with_existing_inconsistent_lease() {
        const LEASE_NAME: &str = "use-existent-with-existing-inconsistent-lease-test";
        let _dropper = LeaseDropper::new(LEASE_NAME, TEST_NAMESPACE);

        // Creating an inconsistent Lease first
        setup_inconsistent_lease(LEASE_NAME, Some(MicroTime(Timestamp::now())), None)
            .await
            .expect("Inconsistent Lease failed to get created as part of this test preparation. Please fix it.");

        let client = init().await;
        let state = LeaseState::new(client, LEASE_NAME, TEST_NAMESPACE, LeaseCreateMode::Ignore)
            .await
            .unwrap();

        let lease = state.create(LeaseCreateMode::UseExistent).await.unwrap();
        assert!(lease.spec.is_some());
        let spec = lease.spec.unwrap();
        // Expect artificial holder identity and no renew time for immediate expiration
        assert!(spec.holder_identity.is_some());
        assert!(spec.renew_time.is_none());

        state.delete().await.unwrap();
    }

    #[tokio::test]
    #[ignore = "needs docker"]
    async fn simple_soft_lock_soft_release() {
        const LEASE_NAME: &str = "simple-soft-lock-soft-release-test";
        let _dropper = LeaseDropper::new(LEASE_NAME, TEST_NAMESPACE);

        let (params, mut states) = setup_simple_leaders_vec(LEASE_NAME, 1, true).await;

        // Lock
        states[0].lock(&params[0], LeaseLockOpts::Soft).await.unwrap();
        assert!(states[0].is_locked());
        assert!(states[0].is_holder(&params[0].identity));
        assert!(!states[0].is_expired());

        // Expire
        sleep_secs(params[0].duration).await;
        assert!(states[0].is_locked());
        assert!(states[0].is_holder(&params[0].identity));
        assert!(states[0].is_expired());

        // Release
        states[0].release(&params[0], LeaseLockOpts::Soft).await.unwrap();
        assert!(!states[0].is_locked());
        assert!(!states[0].is_holder(&params[0].identity));
        assert!(states[0].is_expired());

        states[0].delete().await.unwrap();
    }

    #[tokio::test]
    #[ignore = "needs docker"]
    async fn soft_lock_1st_soft_release_2nd() {
        const LEASE_NAME: &str = "soft-lock-1st-soft-release-2nd-test";
        let _dropper = LeaseDropper::new(LEASE_NAME, TEST_NAMESPACE);

        let (params, mut states) = setup_simple_leaders_vec(LEASE_NAME, 2, true).await;

        // Lock by 1st
        states[0].lock(&params[0], LeaseLockOpts::Soft).await.unwrap();
        states[1].sync(LeaseLockOpts::Force).await.unwrap();

        assert!(states[0].is_locked());
        assert!(states[0].is_holder(&params[0].identity));
        assert!(!states[0].is_expired());

        assert!(states[1].is_locked());
        assert!(!states[1].is_holder(&params[1].identity));
        assert!(states[1].is_holder(&params[0].identity));
        assert!(!states[1].is_expired());

        // Try to release by 2nd, unsuccessfully
        states[1].release(&params[1], LeaseLockOpts::Soft).await.unwrap();
        states[0].sync(LeaseLockOpts::Force).await.unwrap();

        assert!(states[0].is_locked());
        assert!(states[0].is_holder(&params[0].identity));
        assert!(!states[0].is_expired());

        assert!(states[1].is_locked());
        assert!(!states[1].is_holder(&params[1].identity));
        assert!(states[1].is_holder(&params[0].identity));
        assert!(!states[1].is_expired());

        // Expire
        sleep_secs(params[0].duration).await;
        assert!(states[0].is_expired());
        assert!(states[1].is_expired());

        // Try to release by 2nd, successfully
        states[1].release(&params[1], LeaseLockOpts::Soft).await.unwrap();
        states[0].sync(LeaseLockOpts::Force).await.unwrap();

        assert!(!states[0].is_locked());
        assert!(!states[0].is_holder(&params[0].identity));
        assert!(states[0].is_expired());

        assert!(!states[1].is_locked());
        assert!(!states[1].is_holder(&params[1].identity));
        assert!(!states[1].is_holder(&params[0].identity));
        assert!(states[1].is_expired());

        states[0].delete().await.unwrap();
    }

    #[tokio::test]
    #[ignore = "needs docker"]
    async fn soft_lock_1st_force_release_2nd() {
        const LEASE_NAME: &str = "soft-lock-1st-force-release-2nd-test";
        let _dropper = LeaseDropper::new(LEASE_NAME, TEST_NAMESPACE);

        let (params, mut states) = setup_simple_leaders_vec(LEASE_NAME, 2, true).await;

        // Lock by 1st
        states[0].lock(&params[0], LeaseLockOpts::Soft).await.unwrap();
        states[1].sync(LeaseLockOpts::Force).await.unwrap();

        assert!(states[0].is_locked());
        assert!(states[0].is_holder(&params[0].identity));
        assert!(!states[0].is_expired());

        assert!(states[1].is_locked());
        assert!(!states[1].is_holder(&params[1].identity));
        assert!(states[1].is_holder(&params[0].identity));
        assert!(!states[1].is_expired());

        // Try to release by 2nd, successfully
        states[1].release(&params[1], LeaseLockOpts::Force).await.unwrap();
        states[0].sync(LeaseLockOpts::Force).await.unwrap();

        assert!(!states[0].is_locked());
        assert!(!states[0].is_holder(&params[0].identity));
        assert!(states[0].is_expired());

        assert!(!states[1].is_locked());
        assert!(!states[1].is_holder(&params[1].identity));
        assert!(!states[1].is_holder(&params[0].identity));
        assert!(states[1].is_expired());

        states[0].delete().await.unwrap();
    }

    #[tokio::test]
    #[ignore = "needs docker"]
    async fn soft_lock_1st_soft_lock_2nd() {
        const LEASE_NAME: &str = "soft-lock-1st-soft-lock-2nd-test";
        let _dropper = LeaseDropper::new(LEASE_NAME, TEST_NAMESPACE);

        let (params, mut states) = setup_simple_leaders_vec(LEASE_NAME, 2, true).await;

        // Lock by 1st
        states[0].lock(&params[0], LeaseLockOpts::Soft).await.unwrap();
        states[1].sync(LeaseLockOpts::Force).await.unwrap();

        assert!(states[0].is_locked());
        assert!(states[0].is_holder(&params[0].identity));
        assert!(!states[0].is_expired());

        assert!(states[1].is_locked());
        assert!(!states[1].is_holder(&params[1].identity));
        assert!(states[1].is_holder(&params[0].identity));
        assert!(!states[1].is_expired());

        // Try to lock by 2nd, unsuccessfully
        states[1].lock(&params[1], LeaseLockOpts::Soft).await.unwrap();
        states[0].sync(LeaseLockOpts::Force).await.unwrap();

        assert!(states[0].is_locked());
        assert!(states[0].is_holder(&params[0].identity));
        assert!(!states[0].is_expired());

        assert!(states[1].is_locked());
        assert!(!states[1].is_holder(&params[1].identity));
        assert!(states[1].is_holder(&params[0].identity));
        assert!(!states[1].is_expired());

        // Expire
        sleep_secs(params[0].duration).await;
        assert!(states[0].is_expired());
        assert!(states[1].is_expired());

        // Lock by 2nd: the expired lease is taken over in a single write
        states[1].lock(&params[1], LeaseLockOpts::Soft).await.unwrap();
        states[0].sync(LeaseLockOpts::Force).await.unwrap();

        assert!(states[0].is_locked());
        assert!(!states[0].is_holder(&params[0].identity));
        assert!(states[0].is_holder(&params[1].identity));
        assert!(!states[0].is_expired());

        assert!(states[1].is_locked());
        assert!(states[1].is_holder(&params[1].identity));
        assert!(!states[1].is_expired());

        states[0].delete().await.unwrap();
    }

    #[tokio::test]
    #[ignore = "needs docker"]
    async fn unattended_soft_lock_1st_soft_lock_2nd() {
        const LEASE_NAME: &str = "unattended-soft-lock-1st-soft-lock-2nd-test";
        let _dropper = LeaseDropper::new(LEASE_NAME, TEST_NAMESPACE);

        let (params, mut states) = setup_simple_leaders_vec(LEASE_NAME, 2, true).await;

        // Lock by 1st and 2nd
        states[0].lock(&params[0], LeaseLockOpts::Soft).await.unwrap();
        states[1].lock(&params[1], LeaseLockOpts::Soft).await.unwrap();

        assert!(states[0].is_locked());
        assert!(states[0].is_holder(&params[0].identity));
        assert!(!states[0].is_expired());

        assert!(states[1].is_locked());
        assert!(!states[1].is_holder(&params[1].identity));
        assert!(states[1].is_holder(&params[0].identity));
        assert!(!states[1].is_expired());

        // Expire
        sleep_secs(params[0].duration).await;
        assert!(states[0].is_expired());
        assert!(states[1].is_expired());

        // Try to lock by 2nd and 1st
        states[0].lock(&params[0], LeaseLockOpts::Soft).await.unwrap();
        states[1].lock(&params[1], LeaseLockOpts::Soft).await.unwrap();

        assert!(states[0].is_locked());
        assert!(states[0].is_holder(&params[0].identity));
        assert!(!states[0].is_expired());

        assert!(states[1].is_locked());
        assert!(!states[1].is_holder(&params[1].identity));
        assert!(states[1].is_holder(&params[0].identity));
        assert!(!states[1].is_expired());

        states[0].delete().await.unwrap();
    }

    #[tokio::test]
    #[ignore = "needs docker"]
    async fn unattended_soft_lock_1st_force_lock_2nd() {
        const LEASE_NAME: &str = "unattended-soft-lock-1st-force-lock-2nd-test";
        let _dropper = LeaseDropper::new(LEASE_NAME, TEST_NAMESPACE);

        let (params, mut states) = setup_simple_leaders_vec(LEASE_NAME, 2, true).await;

        // Lock by 1st and 2nd
        states[0].lock(&params[0], LeaseLockOpts::Soft).await.unwrap();
        states[1].lock(&params[1], LeaseLockOpts::Soft).await.unwrap();

        assert!(states[0].is_locked());
        assert!(states[0].is_holder(&params[0].identity));
        assert!(!states[0].is_expired());

        assert!(states[1].is_locked());
        assert!(!states[1].is_holder(&params[1].identity));
        assert!(states[1].is_holder(&params[0].identity));
        assert!(!states[1].is_expired());

        // Don't expire
        sleep_secs(params[0].grace).await;
        assert!(!states[0].is_expired());
        assert!(!states[1].is_expired());

        // Try to lock by 2nd and 1st
        states[0].lock(&params[0], LeaseLockOpts::Soft).await.unwrap();
        states[1].lock(&params[1], LeaseLockOpts::Force).await.unwrap();
        states[0].sync(LeaseLockOpts::Force).await.unwrap();

        assert!(states[0].is_locked());
        assert!(!states[0].is_holder(&params[0].identity));
        assert!(!states[0].is_expired());

        assert!(states[1].is_locked());
        assert!(states[1].is_holder(&params[1].identity));
        assert!(!states[1].is_holder(&params[0].identity));
        assert!(!states[1].is_expired());

        states[0].delete().await.unwrap();
    }

    #[tokio::test]
    #[ignore = "needs docker"]
    async fn deleted_lease_state() {
        const LEASE_NAME: &str = "deleted-lease-state-test";
        let _dropper = LeaseDropper::new(LEASE_NAME, TEST_NAMESPACE);

        let (params, mut states) = setup_simple_leaders_vec(LEASE_NAME, 1, true).await;

        states[0].lock(&params[0], LeaseLockOpts::Soft).await.unwrap();
        states[0].delete().await.unwrap();

        let result = states[0].sync(LeaseLockOpts::Force).await;
        assert!(result.is_err());
        assert!(matches!(result.err().unwrap(), LeaseStateError::NonexistentLease(_)));
        assert!(states[0].holder.is_none());
        assert_eq!(states[0].transitions, 0);
        assert!(states[0].is_expired());
        assert!(
            states[0].resource_version.is_none(),
            "resource_version must be cleared after NonexistentLease"
        );
    }

    #[tokio::test]
    #[ignore = "needs docker"]
    async fn update_lease_with_conflict() {
        const LEASE_NAME: &str = "update-lease-with-conflict-test";
        let _dropper = LeaseDropper::new(LEASE_NAME, TEST_NAMESPACE);

        let (params, mut states) = setup_simple_leaders_vec(LEASE_NAME, 2, true).await;

        // Lock lease with states[0] and sync states[1] to the resulting resourceVersion.
        states[0].lock(&params[0], LeaseLockOpts::Soft).await.unwrap();
        states[1].sync(LeaseLockOpts::Force).await.unwrap();

        // Capture states[1]'s current resourceVersion (before states[0] renews).
        let stale_rv = states[1].resource_version.clone();

        // Advance the resourceVersion by having states[0] renew its lock.
        states[0].lock(&params[0], LeaseLockOpts::Soft).await.unwrap();

        // Now states[1] holds a stale resourceVersion; a Merge patch using it must conflict.
        let patch = acquire_patch(
            stale_rv.as_deref().unwrap(),
            Timestamp::now(),
            &params[1].identity,
            params[1].duration,
            states[1].transitions,
        );
        let result = states[1].patch(&params[1], &patch).await;
        assert!(result.is_err());
        assert!(matches!(result, Err(LeaseStateError::LockConflict)));

        states[0].delete().await.unwrap();
    }

    /// Verifies that a lock attempt based on a stale resourceVersion is rejected (no double acquisition).
    ///
    /// The interleaving is forced sequentially to make it deterministic.
    /// Both states sync to the same resourceVersion. State 0 acquires first (advancing the RV in
    /// K8s). State 1 then attempts to acquire with the now-stale RV — K8s must return 409
    /// → LockConflict. After state 1 re-syncs it correctly observes state 0 as the holder.
    ///
    /// This directly tests the OCC property that prevents double-acquisition of an orphaned lease.
    #[tokio::test]
    #[ignore = "needs docker"]
    async fn concurrent_soft_lock_occ_prevents_double_acquisition() {
        const LEASE_NAME: &str = "concurrent-soft-lock-occ-test";
        let _dropper = LeaseDropper::new(LEASE_NAME, TEST_NAMESPACE);

        let (params, mut states) = setup_simple_leaders_vec(LEASE_NAME, 2, true).await;

        // Both states observe the same resourceVersion for the orphaned lease.
        states[0].sync(LeaseLockOpts::Force).await.unwrap();
        states[1].sync(LeaseLockOpts::Force).await.unwrap();
        assert_eq!(
            states[0].resource_version, states[1].resource_version,
            "both must start with the same RV"
        );
        assert!(!states[0].is_locked());
        assert!(!states[1].is_locked());

        // Freeze states[1]'s local expiry so sync(Soft) is skipped inside lock(Soft),
        // preserving the stale RV. This replicates the race window: states[1] believes
        // it has fresh state while states[0] sneaks in ahead and advances the K8s RV.
        states[1].expiry = Instant::now() + Duration::from_secs(60);

        // States[0] acquires the orphaned lease — K8s RV advances.
        states[0].lock(&params[0], LeaseLockOpts::Soft).await.unwrap();
        assert!(states[0].is_holder(&params[0].identity));
        assert!(!states[0].is_expired());

        // States[1] tries to acquire with the now-stale RV (sync skipped due to fake expiry).
        // K8s must reject with 409 → LockConflict.
        let result = states[1].lock(&params[1], LeaseLockOpts::Soft).await;
        assert!(
            matches!(result, Err(LeaseStateError::LockConflict)),
            "stale-RV acquisition must fail with LockConflict, got: {result:?}"
        );

        // After re-sync, states[1] must see states[0] as the current holder.
        states[1].sync(LeaseLockOpts::Force).await.unwrap();
        assert!(states[1].is_holder(&params[0].identity));
        assert!(!states[1].is_expired());

        states[0].delete().await.unwrap();
    }

    /// F-01: a state that has never observed a resourceVersion must fetch the lease before any write,
    /// even when its local expiry looks fresh (e.g. after a backward wall-clock step).
    #[tokio::test]
    #[ignore = "needs docker"]
    async fn unsynced_state_never_writes_unconditionally() {
        const LEASE_NAME: &str = "unsynced-state-never-writes-unconditionally-test";
        let _dropper = LeaseDropper::new(LEASE_NAME, TEST_NAMESPACE);

        let (params, mut states) = setup_simple_leaders_vec(LEASE_NAME, 2, true).await;

        states[0].lock(&params[0], LeaseLockOpts::Soft).await.unwrap();
        assert!(states[0].is_holder(&params[0].identity));

        // Unsynced B whose local expiry is in the future: simulates a backward clock step.
        states[1].expiry = Instant::now() + Duration::from_secs(60);
        let get_calls_before = states[1].faults.get_calls();
        let result = states[1].lock(&params[1], LeaseLockOpts::Soft).await;
        assert!(result.is_ok(), "lock must not fail: {result:?}");
        assert_eq!(
            states[1].faults.get_calls() - get_calls_before,
            1,
            "B must read the lease before deciding"
        );
        assert_eq!(states[1].faults.patch_calls(), 0, "B must not write to a held lease");
        assert!(states[1].is_holder(&params[0].identity));

        states[0].sync(LeaseLockOpts::Force).await.unwrap();
        assert!(states[0].is_holder(&params[0].identity));

        states[0].delete().await.unwrap();
    }

    /// F-09: a pre-0.14 replica (SSA under the shared field manager name) cannot silently take over a lease
    /// written by the Merge/OCC protocol: the API server rejects its Apply with 409 field-manager conflict.
    #[tokio::test]
    #[ignore = "needs docker"]
    async fn ssa_apply_from_legacy_manager_conflicts_with_occ_holder() {
        const LEASE_NAME: &str = "ssa-apply-from-legacy-manager-test";
        let _dropper = LeaseDropper::new(LEASE_NAME, TEST_NAMESPACE);

        let (params, mut states) = setup_simple_leaders_vec(LEASE_NAME, 1, true).await;
        states[0].lock(&params[0], LeaseLockOpts::Soft).await.unwrap();

        let api = Api::<Lease>::namespaced(init().await, TEST_NAMESPACE);
        let patch = serde_json::json!({
            "apiVersion": "coordination.k8s.io/v1",
            "kind": "Lease",
            "spec": { "holderIdentity": "legacy" },
        });
        let result = api
            .patch(
                LEASE_NAME,
                &PatchParams::apply("kube-lease-manager-legacy"),
                &Patch::Apply(&patch),
            )
            .await;
        assert!(
            matches!(&result, Err(kube::Error::Api(s)) if s.code == 409),
            "legacy SSA must conflict, got: {result:?}"
        );

        states[0].sync(LeaseLockOpts::Force).await.unwrap();
        assert!(states[0].is_holder(&params[0].identity));

        states[0].delete().await.unwrap();
    }

    /// Review round 2, #6: a resourceVersion rejected with 409 must not be reused: the next lock re-reads first.
    #[tokio::test]
    #[ignore = "needs docker"]
    async fn rejected_resource_version_is_not_reused() {
        const LEASE_NAME: &str = "rejected-resource-version-is-not-reused-test";
        let _dropper = LeaseDropper::new(LEASE_NAME, TEST_NAMESPACE);

        let (params, mut states) = setup_simple_leaders_vec(LEASE_NAME, 1, true).await;
        states[0].lock(&params[0], LeaseLockOpts::Soft).await.unwrap();

        states[0].faults.on_patch(Fault::Conflict);
        let result = states[0].lock(&params[0], LeaseLockOpts::Soft).await;
        assert!(matches!(result, Err(LeaseStateError::LockConflict)), "got: {result:?}");

        // No refresh in between (e.g. it failed): the next attempt must not reuse the rejected version.
        let gets = states[0].faults.get_calls();
        states[0].lock(&params[0], LeaseLockOpts::Soft).await.unwrap();
        assert_eq!(states[0].faults.get_calls() - gets, 1, "must re-read before writing");
        assert!(states[0].is_holder(&params[0].identity));

        states[0].delete().await.unwrap();
    }

    /// Review round 2, #6: an empty resourceVersion (malformed response) is never used as a precondition.
    #[tokio::test]
    #[ignore = "needs docker"]
    async fn empty_resource_version_is_rejected() {
        const LEASE_NAME: &str = "empty-resource-version-is-rejected-test";
        let _dropper = LeaseDropper::new(LEASE_NAME, TEST_NAMESPACE);

        let (_params, mut states) = setup_simple_leaders_vec(LEASE_NAME, 1, true).await;
        let mut lease = states[0].get().await.unwrap();
        lease.metadata.resource_version = Some(String::new());
        states[0].apply_lease(lease);

        let result = states[0].observed_rv();
        assert!(
            matches!(result, Err(LeaseStateError::InconsistentState(_))),
            "got: {result:?}"
        );

        states[0].delete().await.unwrap();
    }

    /// F-16: a holder renewing before expiry costs exactly one PATCH and no GET.
    #[tokio::test]
    #[ignore = "needs docker"]
    async fn renew_costs_single_patch_without_get() {
        const LEASE_NAME: &str = "renew-costs-single-patch-without-get-test";
        let _dropper = LeaseDropper::new(LEASE_NAME, TEST_NAMESPACE);

        let (params, mut states) = setup_simple_leaders_vec(LEASE_NAME, 1, true).await;
        states[0].lock(&params[0], LeaseLockOpts::Soft).await.unwrap();
        assert!(!states[0].is_expired());

        let (gets, patches) = (states[0].faults.get_calls(), states[0].faults.patch_calls());
        states[0].lock(&params[0], LeaseLockOpts::Soft).await.unwrap();
        assert_eq!(
            states[0].faults.patch_calls() - patches,
            1,
            "renewal must be a single PATCH"
        );
        assert_eq!(states[0].faults.get_calls() - gets, 0, "renewal must not GET");
        assert!(states[0].is_holder(&params[0].identity));
        assert!(!states[0].is_expired());

        states[0].delete().await.unwrap();
    }

    /// F-16: a release by a non-holder of a live foreign lease costs exactly one GET and no PATCH.
    #[tokio::test]
    #[ignore = "needs docker"]
    async fn noop_release_costs_single_get() {
        const LEASE_NAME: &str = "noop-release-costs-single-get-test";
        let _dropper = LeaseDropper::new(LEASE_NAME, TEST_NAMESPACE);

        let (params, mut states) = setup_simple_leaders_vec(LEASE_NAME, 2, true).await;
        states[0].lock(&params[0], LeaseLockOpts::Soft).await.unwrap();

        let (gets, patches) = (states[1].faults.get_calls(), states[1].faults.patch_calls());
        states[1].release(&params[1], LeaseLockOpts::Soft).await.unwrap();
        assert_eq!(
            states[1].faults.get_calls() - gets,
            1,
            "no-op release must be a single GET"
        );
        assert_eq!(
            states[1].faults.patch_calls() - patches,
            0,
            "no-op release must not PATCH"
        );
        assert!(states[1].is_holder(&params[0].identity));

        states[0].delete().await.unwrap();
    }

    /// Review round 2, #1: a contender whose wall clock jumped forward (modelled by a holder's `renewTime`
    /// far in the past) must not take over a lease that it hasn't observed unchanged for a full duration.
    #[tokio::test]
    #[ignore = "needs docker"]
    async fn contender_does_not_take_over_after_wall_clock_jump() {
        const LEASE_NAME: &str = "contender-does-not-take-over-after-wall-clock-jump-test";
        let _dropper = LeaseDropper::new(LEASE_NAME, TEST_NAMESPACE);

        let (params, mut states) = setup_simple_leaders_vec(LEASE_NAME, 2, true).await;
        states[0].lock(&params[0], LeaseLockOpts::Soft).await.unwrap();

        // As seen by B, A renewed a minute ago: B's wall clock is a minute ahead.
        let api = Api::<Lease>::namespaced(init().await, TEST_NAMESPACE);
        let jumped = Timestamp::now() - k8s_openapi::jiff::SignedDuration::from_secs(60);
        let patch = serde_json::json!({ "spec": { "renewTime": MicroTime(jumped) } });
        api.patch(LEASE_NAME, &PatchParams::default(), &Patch::Merge(&patch))
            .await
            .unwrap();

        let patches = states[1].faults.patch_calls();
        states[1].lock(&params[1], LeaseLockOpts::Soft).await.unwrap();
        assert_eq!(states[1].faults.patch_calls() - patches, 0, "B must not write");
        assert!(states[1].is_holder(&params[0].identity), "A must stay the holder");
        assert!(
            !states[1].is_expired(),
            "A's lease must not look expired before B observed it for a duration"
        );

        states[0].delete().await.unwrap();
    }

    /// Review round 5, #1: a missed re-acquisition (same holder and renewTime, new `leaseTransitions`)
    /// restarts the observation.
    #[tokio::test]
    #[ignore = "needs docker"]
    async fn missed_reacquisition_restarts_observation() {
        assert_missed_reacquisition_restarts_observation("missed-reacquisition-restarts-observation-test", None).await;
    }

    /// Review round 6, #1: the same with `leaseTransitions` at `i32::MAX`: the counter must still change.
    #[tokio::test]
    #[ignore = "needs docker"]
    async fn missed_reacquisition_restarts_observation_at_max_transitions() {
        assert_missed_reacquisition_restarts_observation(
            "missed-reacquisition-at-max-transitions-test",
            Some(i32::MAX),
        )
        .await;
    }

    /// B observes A's first term, then misses A's release and re-acquisition, and the server stores the same
    /// renewTime for the new term. The new term must restart B's observation: A keeps its full new term.
    /// `initial_transitions` presets `leaseTransitions` before A's first acquisition.
    async fn assert_missed_reacquisition_restarts_observation(
        lease_name: &'static str,
        initial_transitions: Option<i32>,
    ) {
        let _dropper = LeaseDropper::new(lease_name, TEST_NAMESPACE);

        let (params, mut states) = setup_simple_leaders_vec(lease_name, 2, true).await;
        if let Some(transitions) = initial_transitions {
            let api = Api::<Lease>::namespaced(init().await, TEST_NAMESPACE);
            let patch = serde_json::json!({ "spec": { "leaseTransitions": transitions } });
            api.patch(lease_name, &PatchParams::default(), &Patch::Merge(&patch))
                .await
                .unwrap();
        }
        states[0].lock(&params[0], LeaseLockOpts::Soft).await.unwrap();
        states[1].sync(LeaseLockOpts::Force).await.unwrap(); // B observes A's first term
        let api = Api::<Lease>::namespaced(init().await, TEST_NAMESPACE);
        let first_renew_time = api.get(lease_name).await.unwrap().spec.unwrap().renew_time.unwrap();

        tokio::time::sleep(Duration::from_millis(1500)).await;

        // A releases and re-acquires; the server keeps the first renewTime. B doesn't see any of it.
        states[0].release(&params[0], LeaseLockOpts::Soft).await.unwrap();
        let restore = api.clone();
        states[0].faults.on_patch(Fault::After(Box::new(move |_lease: Lease| {
            Box::pin(async move {
                let patch = serde_json::json!({ "spec": { "renewTime": first_renew_time } });
                restore
                    .patch(lease_name, &PatchParams::default(), &Patch::Merge(&patch))
                    .await
                    .expect("restoring renewTime must succeed")
            })
        })));
        states[0].lock(&params[0], LeaseLockOpts::Soft).await.unwrap();
        assert!(states[0].leadership.is_valid(&params[0].identity));

        // B's next read shows the same holder and renewTime, but a new term: its observation must restart.
        tokio::time::sleep(Duration::from_millis(700)).await; // > 2 s since B's first observation
        let patches = states[1].faults.patch_calls();
        states[1].lock(&params[1], LeaseLockOpts::Soft).await.unwrap();
        assert_eq!(
            states[1].faults.patch_calls() - patches,
            0,
            "B must not take over A's new term"
        );
        assert!(states[1].is_holder(&params[0].identity));
        assert!(!states[1].is_expired());

        states[0].delete().await.unwrap();
    }

    /// Review round 5, #1: a Lease deleted and recreated with an identical spec (new UID) restarts the observation.
    #[tokio::test]
    #[ignore = "needs docker"]
    async fn recreated_lease_restarts_observation() {
        const LEASE_NAME: &str = "recreated-lease-restarts-observation-test";
        let _dropper = LeaseDropper::new(LEASE_NAME, TEST_NAMESPACE);

        let (params, mut states) = setup_simple_leaders_vec(LEASE_NAME, 2, true).await;
        states[0].lock(&params[0], LeaseLockOpts::Soft).await.unwrap();
        states[1].sync(LeaseLockOpts::Force).await.unwrap();
        let first_observed_at = states[1].observed_at;

        // Recreate the Lease with the same spec.
        let api = Api::<Lease>::namespaced(init().await, TEST_NAMESPACE);
        let spec = api.get(LEASE_NAME).await.unwrap().spec;
        api.delete(LEASE_NAME, &Default::default()).await.unwrap();
        let recreated = Lease {
            metadata: ObjectMeta {
                name: Some(LEASE_NAME.to_string()),
                ..Default::default()
            },
            spec,
        };
        api.create(&PostParams::default(), &recreated).await.unwrap();

        tokio::time::sleep(Duration::from_millis(100)).await;
        states[1].sync(LeaseLockOpts::Force).await.unwrap();
        assert!(
            states[1].observed_at > first_observed_at,
            "a recreated Lease must restart the observation"
        );

        states[0].delete().await.unwrap();
    }

    /// F-15: taking over an expired foreign lease is a single conditional write (no intermediate release).
    #[tokio::test]
    #[ignore = "needs docker"]
    async fn expired_lease_takeover_is_single_patch() {
        const LEASE_NAME: &str = "expired-lease-takeover-is-single-patch-test";
        let _dropper = LeaseDropper::new(LEASE_NAME, TEST_NAMESPACE);

        let (params, mut states) = setup_simple_leaders_vec(LEASE_NAME, 2, true).await;
        states[0].lock(&params[0], LeaseLockOpts::Soft).await.unwrap();
        let a_transitions = states[0].transitions;
        let a_acquire_time = states[0].get().await.unwrap().spec.unwrap().acquire_time;

        // B must watch the lease unchanged for a full duration before it may consider it expired.
        states[1].sync(LeaseLockOpts::Force).await.unwrap();
        sleep_secs(params[0].duration + 1).await;

        let patches = states[1].faults.patch_calls();
        states[1].lock(&params[1], LeaseLockOpts::Soft).await.unwrap();
        assert_eq!(
            states[1].faults.patch_calls() - patches,
            1,
            "takeover must be a single PATCH (a release + acquire would be two)"
        );
        assert!(states[1].is_holder(&params[1].identity));
        assert!(!states[1].is_expired());
        assert_eq!(states[1].transitions, a_transitions + 1);

        let spec = states[1].get().await.unwrap().spec.unwrap();
        assert_eq!(spec.holder_identity.as_deref(), Some(params[1].identity.as_str()));
        assert_ne!(
            spec.acquire_time, a_acquire_time,
            "acquire time must be reset by the takeover"
        );

        states[0].delete().await.unwrap();
    }

    /// F-19: the observation time (base of the observation bound) is reset only when the
    /// term (holder, renewTime, leaseTransitions, uid) changes, not on every sync or unrelated write.
    #[tokio::test]
    #[ignore = "needs docker"]
    async fn observation_time_resets_only_when_holder_or_renew_time_changes() {
        const LEASE_NAME: &str = "observation-time-resets-only-on-change-test";
        let _dropper = LeaseDropper::new(LEASE_NAME, TEST_NAMESPACE);

        let (params, mut states) = setup_simple_leaders_vec(LEASE_NAME, 2, true).await;
        states[0].lock(&params[0], LeaseLockOpts::Soft).await.unwrap();

        // First observation
        states[1].sync(LeaseLockOpts::Force).await.unwrap();
        let first_observed_at = states[1].observed_at;
        tokio::time::sleep(Duration::from_millis(200)).await;

        // Same pair: no reset
        states[1].sync(LeaseLockOpts::Force).await.unwrap();
        assert_eq!(states[1].observed_at, first_observed_at, "re-sync must not reset");

        // Unrelated write (new resourceVersion, same pair): no reset
        let api = Api::<Lease>::namespaced(init().await, TEST_NAMESPACE);
        let bump = serde_json::json!({ "metadata": { "annotations": { "test/bump": "1" } } });
        api.patch(LEASE_NAME, &PatchParams::default(), &Patch::Merge(&bump))
            .await
            .unwrap();
        states[1].sync(LeaseLockOpts::Force).await.unwrap();
        assert_eq!(
            states[1].observed_at, first_observed_at,
            "unrelated write must not reset"
        );

        // Holder renews (new renewTime): reset. The bump above made its resourceVersion stale, so re-sync first.
        states[0].sync(LeaseLockOpts::Force).await.unwrap();
        states[0].lock(&params[0], LeaseLockOpts::Soft).await.unwrap();
        states[1].sync(LeaseLockOpts::Force).await.unwrap();
        assert!(states[1].observed_at > first_observed_at, "renewal must reset");
        let renewed_observed_at = states[1].observed_at;
        tokio::time::sleep(Duration::from_millis(200)).await;

        // Holder changes (release clears holder and renewTime): reset
        states[0].release(&params[0], LeaseLockOpts::Soft).await.unwrap();
        states[1].sync(LeaseLockOpts::Force).await.unwrap();
        assert!(states[1].observed_at > renewed_observed_at, "holder change must reset");

        states[0].delete().await.unwrap();
    }

    fn lease_response(holder: Option<&str>, renew: bool, duration: Option<i32>) -> Lease {
        Lease {
            metadata: ObjectMeta::default(),
            spec: Some(LeaseSpec {
                holder_identity: holder.map(str::to_string),
                renew_time: renew.then(|| MicroTime(Timestamp::now())),
                lease_duration_seconds: duration,
                ..Default::default()
            }),
        }
    }

    #[test]
    fn confirmed_deadline_uses_requested_duration() {
        let t0 = Instant::now();
        let response = lease_response(Some("id"), true, Some(10));
        let deadline = confirmed_deadline(t0, Duration::from_secs(10), &response, "id", Write::Renewal(None));
        assert_eq!(deadline, Some(t0 + Duration::from_secs(10)));
    }

    #[test]
    fn confirmed_deadline_is_capped_by_stored_duration() {
        let t0 = Instant::now();
        let response = lease_response(Some("id"), true, Some(1));
        let deadline = confirmed_deadline(t0, Duration::from_secs(10), &response, "id", Write::Renewal(None));
        assert_eq!(deadline, Some(t0 + Duration::from_secs(1)));
    }

    #[test]
    fn confirmed_deadline_rejects_unconfirmed_responses() {
        let t0 = Instant::now();
        let requested = Duration::from_secs(10);
        for (response, case) in [
            (lease_response(Some("other"), true, Some(10)), "foreign holder"),
            (lease_response(None, true, Some(10)), "no holder"),
            (lease_response(Some("id"), false, Some(10)), "no renewTime"),
            (lease_response(Some("id"), true, None), "no duration"),
            (lease_response(Some("id"), true, Some(0)), "zero duration"),
            (lease_response(Some("id"), true, Some(-5)), "negative duration"),
        ] {
            assert_eq!(
                confirmed_deadline(t0, requested, &response, "id", Write::Renewal(None)),
                None,
                "{case}"
            );
        }
        let no_spec = Lease::default();
        assert_eq!(
            confirmed_deadline(t0, requested, &no_spec, "id", Write::Renewal(None)),
            None,
            "no spec"
        );
    }

    #[test]
    fn confirmed_deadline_requires_advanced_renew_time_on_renewal() {
        let t0 = Instant::now();
        let requested = Duration::from_secs(10);
        let response = lease_response(Some("id"), true, Some(10));
        let returned = response.spec.as_ref().unwrap().renew_time.clone().unwrap();
        let earlier = MicroTime(returned.0 - k8s_openapi::jiff::SignedDuration::from_micros(1));
        let later = MicroTime(returned.0 + k8s_openapi::jiff::SignedDuration::from_micros(1));

        assert_eq!(
            confirmed_deadline(t0, requested, &response, "id", Write::Renewal(Some(&earlier))),
            Some(t0 + requested),
            "advanced renewTime confirms the renewal"
        );
        assert_eq!(
            confirmed_deadline(t0, requested, &response, "id", Write::Renewal(Some(&returned))),
            None,
            "unchanged renewTime must not confirm the renewal"
        );
        assert_eq!(
            confirmed_deadline(t0, requested, &response, "id", Write::Renewal(Some(&later))),
            None,
            "earlier renewTime must not confirm the renewal"
        );
    }

    /// Review round 4, #3: a read that shows us as the holder with a shorter stored duration shortens
    /// our leadership (contenders time out on the stored duration); a read never extends it.
    #[tokio::test]
    #[ignore = "needs docker"]
    async fn read_with_shorter_stored_duration_caps_leadership() {
        const LEASE_NAME: &str = "read-with-shorter-stored-duration-test";
        let _dropper = LeaseDropper::new(LEASE_NAME, TEST_NAMESPACE);

        let (params, mut states) = setup_simple_leaders_vec(LEASE_NAME, 1, true).await;
        states[0].lock(&params[0], LeaseLockOpts::Soft).await.unwrap();
        let confirmed = states[0].leadership.deadline().unwrap();

        let api = Api::<Lease>::namespaced(init().await, TEST_NAMESPACE);
        let patch = serde_json::json!({ "spec": { "leaseDurationSeconds": 1 } });
        api.patch(LEASE_NAME, &PatchParams::default(), &Patch::Merge(&patch))
            .await
            .unwrap();
        states[0].sync(LeaseLockOpts::Force).await.unwrap();

        let capped = states[0]
            .leadership
            .deadline()
            .expect("leadership must be kept, but shortened");
        assert_eq!(
            confirmed - capped,
            Duration::from_secs(1),
            "deadline must be capped at t0 + 1 s"
        );

        states[0].delete().await.unwrap();
    }

    /// Review round 4, #3: a read that shows us as the holder without a renewTime revokes our leadership.
    #[tokio::test]
    #[ignore = "needs docker"]
    async fn read_without_renew_time_revokes_leadership() {
        const LEASE_NAME: &str = "read-without-renew-time-test";
        let _dropper = LeaseDropper::new(LEASE_NAME, TEST_NAMESPACE);

        let (params, mut states) = setup_simple_leaders_vec(LEASE_NAME, 1, true).await;
        states[0].lock(&params[0], LeaseLockOpts::Soft).await.unwrap();
        assert!(states[0].leadership.is_valid(&params[0].identity));

        let api = Api::<Lease>::namespaced(init().await, TEST_NAMESPACE);
        let patch = serde_json::json!({ "spec": { "renewTime": null } });
        api.patch(LEASE_NAME, &PatchParams::default(), &Patch::Merge(&patch))
            .await
            .unwrap();
        states[0].sync(LeaseLockOpts::Force).await.unwrap();

        assert!(states[0].is_holder(&params[0].identity));
        assert!(
            !states[0].leadership.is_valid(&params[0].identity),
            "leadership must be revoked"
        );

        states[0].delete().await.unwrap();
    }

    #[test]
    fn confirmed_deadline_requires_stored_transitions_on_acquisition() {
        let t0 = Instant::now();
        let requested = Duration::from_secs(10);
        let mut response = lease_response(Some("id"), true, Some(10));
        response.spec.as_mut().unwrap().lease_transitions = Some(4);
        assert_eq!(
            confirmed_deadline(t0, requested, &response, "id", Write::Acquisition(4)),
            Some(t0 + requested),
            "stored counter matches: confirmed"
        );
        assert_eq!(
            confirmed_deadline(t0, requested, &response, "id", Write::Acquisition(5)),
            None,
            "stored counter differs from the sent one: not confirmed"
        );
    }

    fn micros(us: i64) -> Timestamp {
        Timestamp::from_microsecond(us).unwrap()
    }

    #[test]
    fn next_renew_time_uses_now_when_later() {
        assert_eq!(
            next_renew_time(micros(2_000_000), Some(micros(1_000_000))),
            micros(2_000_000)
        );
        assert_eq!(next_renew_time(micros(2_000_000), None), micros(2_000_000));
    }

    #[test]
    fn next_renew_time_advances_on_repeated_clock_reading() {
        assert_eq!(
            next_renew_time(micros(1_000_000), Some(micros(1_000_000))),
            micros(1_000_001)
        );
    }

    #[test]
    fn next_renew_time_advances_on_backward_clock_step() {
        assert_eq!(
            next_renew_time(micros(500_000), Some(micros(1_000_000))),
            micros(1_000_001)
        );
    }

    #[test]
    fn next_renew_time_compares_at_microsecond_precision() {
        // Later than the previous one by 500 ns, but equal after truncation to microseconds (as stored).
        let now = micros(1_000_000)
            .checked_add(k8s_openapi::jiff::SignedDuration::from_nanos(500))
            .unwrap();
        assert_eq!(next_renew_time(now, Some(micros(1_000_000))), micros(1_000_001));
    }

    /// Review round 5, #2: a confirmation with an earlier deadline (e.g. a renewal that the API server stored
    /// with a shorter duration) is announced to the pending operations; a later one isn't.
    #[test]
    fn confirm_announces_an_earlier_deadline_only() {
        let leadership = Leadership::default();
        let t0 = Instant::now();
        leadership.confirm("id", t0, t0 + Duration::from_secs(60));

        let revocations = leadership.revocations();
        leadership.confirm("id", t0, t0 + Duration::from_secs(90));
        assert!(
            !revocations.has_changed().unwrap(),
            "a later deadline must not be announced"
        );
        leadership.confirm("id", t0, t0 + Duration::from_secs(1));
        assert!(
            revocations.has_changed().unwrap(),
            "an earlier deadline must be announced"
        );
    }

    #[test]
    fn expiry_is_one_duration_after_observation() {
        let observed_at = Instant::now() - Duration::from_secs(3);
        let expiry = contender_expiry(observed_at, Duration::from_secs(10));
        assert_eq!(expiry, observed_at + Duration::from_secs(10));
    }

    #[test]
    fn expiry_does_not_panic_on_overflow() {
        let observed_at = Instant::now();
        let expiry = contender_expiry(observed_at, Duration::MAX);
        assert!(expiry >= observed_at, "overflowing bounds must not panic");
    }

    #[test]
    fn renew_patch_is_conditional_merge() {
        let Patch::Merge(v) = renew_patch("42", Timestamp::now(), 7) else {
            panic!("renew patch must be a Merge patch");
        };
        assert_eq!(v["metadata"]["resourceVersion"], "42");
        assert!(v.get("apiVersion").is_none());
        assert!(v.get("kind").is_none());
        assert_eq!(v["spec"]["leaseDurationSeconds"], 7);
        assert!(v["spec"]["renewTime"].is_string());
        assert!(v["spec"].get("holderIdentity").is_none());
        assert!(v["spec"].get("leaseTransitions").is_none());
    }

    #[test]
    fn acquire_patch_is_conditional_merge_and_increments_transitions() {
        let Patch::Merge(v) = acquire_patch("42", Timestamp::now(), "id", 7, 3) else {
            panic!("acquire patch must be a Merge patch");
        };
        assert_eq!(v["metadata"]["resourceVersion"], "42");
        assert!(v.get("apiVersion").is_none());
        assert!(v.get("kind").is_none());
        assert_eq!(v["spec"]["holderIdentity"], "id");
        assert_eq!(v["spec"]["leaseDurationSeconds"], 7);
        assert_eq!(v["spec"]["leaseTransitions"], 4);
        assert!(v["spec"]["acquireTime"].is_string());
        assert_eq!(v["spec"]["acquireTime"], v["spec"]["renewTime"]);
    }

    #[test]
    fn acquire_patch_wraps_transitions() {
        // The counter must always change (contenders compare it for equality), so it wraps instead of saturating.
        let Patch::Merge(v) = acquire_patch("42", Timestamp::now(), "id", 7, i32::MAX) else {
            panic!("acquire patch must be a Merge patch");
        };
        assert_eq!(v["spec"]["leaseTransitions"], 0);
        assert_eq!(next_transitions(i32::MAX), 0);
        assert_eq!(next_transitions(3), 4);
    }

    #[test]
    fn release_patch_nulls_holder_fields() {
        let Patch::Merge(v) = release_patch("42") else {
            panic!("release patch must be a Merge patch");
        };
        assert_eq!(v["metadata"]["resourceVersion"], "42");
        assert!(v.get("apiVersion").is_none());
        assert!(v.get("kind").is_none());
        for field in ["acquireTime", "renewTime", "holderIdentity", "leaseDurationSeconds"] {
            assert!(v["spec"][field].is_null(), "`{field}` must be null");
            assert!(
                v["spec"].get(field).is_some(),
                "`{field}` must be present as explicit null"
            );
        }
    }

    #[tokio::test]
    #[ignore = "needs docker"]
    async fn unattended_inconsistent_lease_soft_lock_release() {
        const LEASE_NAME: &str = "inconsistent-lease-soft-lock-release-test";
        let _dropper = LeaseDropper::new(LEASE_NAME, TEST_NAMESPACE);

        // Different combinations of inconsistent Lease spec
        let combinations = [
            (Some(MicroTime(Timestamp::now())), None),
            (None, Some(MicroTime(Timestamp::now()))),
            (Some(MicroTime(Timestamp::now())), Some(MicroTime(Timestamp::now()))),
        ];

        for (renew_time, acquire_time) in combinations {
            // Creating an inconsistent Lease first
            setup_inconsistent_lease(LEASE_NAME, renew_time, acquire_time)
                .await
                .expect("Inconsistent Lease failed to get created as part of this test preparation. Please fix it.");

            // Initiate the states without creating the Lease again
            let (params, mut states) = setup_simple_leaders_vec(LEASE_NAME, 2, false).await;

            // The inconsistent Lease is seen as locked (by an unknown identity) and expired
            states[1].sync(LeaseLockOpts::Force).await.unwrap();
            assert!(states[1].is_locked());
            assert!(!states[1].is_holder(&params[1].identity));
            assert!(states[1].is_expired());

            // Lock: the 1st takes the expired lease over in a single write, the 2nd sees the fresh lock
            states[0].lock(&params[0], LeaseLockOpts::Soft).await.unwrap();
            states[1].lock(&params[1], LeaseLockOpts::Soft).await.unwrap();

            assert!(states[0].is_locked());
            assert!(states[0].is_holder(&params[0].identity));
            assert!(!states[0].is_expired());

            assert!(states[1].is_locked());
            assert!(states[1].is_holder(&params[0].identity));
            assert!(!states[1].is_expired());

            // Release
            states[0].release(&params[0], LeaseLockOpts::Soft).await.unwrap();
            assert!(!states[0].is_locked());
            assert!(!states[0].is_holder(&params[0].identity));
            assert!(states[0].is_expired());

            // Lock again
            states[0].lock(&params[0], LeaseLockOpts::Soft).await.unwrap();
            states[1].lock(&params[1], LeaseLockOpts::Soft).await.unwrap();

            // State 0 should be the holder now
            assert!(states[0].is_locked());
            assert!(states[0].is_holder(&params[0].identity));
            assert!(!states[0].is_expired());

            assert!(states[1].is_locked());
            assert!(!states[1].is_holder(&params[1].identity));
            assert!(!states[1].is_expired());

            // Clean up the lease before next iteration
            states[0].delete().await.unwrap();
        }
    }
}
