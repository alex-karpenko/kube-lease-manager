# Lease state and flows

This document describes how `kube-lease-manager` moves a Kubernetes `Lease` and its own local state between states:
which states exist, which transitions are allowed, under which conditions and with which timings.

It's written for maintainers and reviewers, so it refers to the code (`src/state.rs`, `src/manager.rs`)
and to the tests that cover each transition.
If you only use the crate, the [summary for library users](#summary-for-library-users) is enough.

- [Summary for library users](#summary-for-library-users)
- [Overview](#overview)
- [Timing glossary](#timing-glossary)
- [Part I. States and transitions](#part-i-states-and-transitions)
  - [Layer 1: the Kubernetes `Lease` object](#layer-1-the-kubernetes-lease-object)
  - [Layer 2: local view of the lease (`LeaseState`)](#layer-2-local-view-of-the-lease-leasestate)
  - [Layer 3: confirmed leadership (`Leadership`)](#layer-3-confirmed-leadership-leadership)
  - [Layer 4: public API (`LeaseManager`)](#layer-4-public-api-leasemanager)
  - [How the layers map to each other](#how-the-layers-map-to-each-other)
- [Part II. Key scenarios](#part-ii-key-scenarios)
- [Why two leaders can't overlap](#why-two-leaders-cant-overlap)
- [Assumptions and limits](#assumptions-and-limits)

---

## Summary for library users

- A manager is either a **follower** (`false`) or the **leader** (`true`).
  `changed()` returns, and `watch()` publishes, only *changes* of this value (or errors).
- A manager becomes the leader only after **its own write** to the Lease succeeds and the API server's response
  confirms it as the holder. Restarting with the same identity doesn't make it the leader until that write succeeds.
- A leader stays the leader for at most `duration` after the moment it *sent* its last successful renewal,
  measured by a monotonic clock. It renews `grace` before that. If it can't renew in time (API errors, conflicts,
  hanging requests, the Lease being deleted), it reports `false` at that deadline, even with the API unreachable.
- Another manager takes over a lease only after it has watched the lease **unchanged for a full `duration`**
  on its own monotonic clock. Lease timestamps are never compared with local wall clocks.
  A newly started manager therefore waits up to `duration` before taking over an abandoned lease.
- Every write is conditional (`resourceVersion`), so two managers can't both acquire the lease from the same view.
- `release()` gives up the leadership *before* sending the release, retries only while still the holder,
  and gives up after `duration` under persistent conflicts (the lease then expires by itself).
- The guarantees hold only if **all writers** of the Lease use this protocol
  (see [upgrading from versions before 0.14.0](README.md#upgrading-from-versions-before-0140)).

---

## Overview

The state lives in four layers. Each layer only reads the one below it and is changed by well-defined events:

```mermaid
flowchart TB
    subgraph K8s["Kubernetes API server"]
        L1["Layer 1: Lease object<br/>holderIdentity, renewTime, leaseDurationSeconds,<br/>leaseTransitions, uid, resourceVersion"]
    end
    subgraph Manager["LeaseManager (one per identity)"]
        L2["Layer 2: LeaseState<br/>local view: holder, observation, expiry, resourceVersion"]
        L3["Layer 3: Leadership<br/>confirmed term: confirmed_at, deadline<br/>+ revocation counter"]
        L4["Layer 4: public API<br/>published is_leader, changed(), watch(), release()"]
    end
    L2 -- "GET / conditional PATCH" --> L1
    L1 -- "Lease in the response" --> L2
    L2 -- "confirm / revoke / observe" --> L3
    L4 -- "is_valid(), deadline(), revocations()<br/>(without the state lock)" --> L3
    L4 -- "sync, lock, release<br/>(under the state RwLock)" --> L2
```

The manager-level view that combines the layers. `changed()` and `watch()` report `false` in any `Follower`
state and `true` in any `Leader` state:

```mermaid
stateDiagram-v2
    direction LR
    [*] --> Follower: constructor ensured the Lease
    state Follower {
        [*] --> Unsynced
        Unsynced --> Free: GET, no holder
        Unsynced --> Watching: GET, live foreign holder
        Unsynced --> Expired: GET, foreign holder expired
        Unsynced --> SelfUnconfirmed: GET, holder is our identity
        Watching --> Expired: unchanged for duration
        Watching --> Watching: term changed, timer restarts
        Free --> Unsynced: 409 or 404
        Expired --> Unsynced: 409 or 404
        Watching --> Unsynced: 404
    }
    state Leader {
        [*] --> Holding
        Holding --> Renewing: renew_at reached
        Renewing --> Holding: renewal confirmed
    }
    Free --> Leader: acquisition confirmed
    Expired --> Leader: takeover confirmed
    SelfUnconfirmed --> Leader: renewal confirmed
    Leader --> Follower: deadline passed, revoked, other holder seen, Lease deleted, release()
```

`changed()` publishes a change at the top of its loop, so a transition between `Follower` and `Leader`
is reported as soon as the loop gets there (and immediately when a bounded step is cut short by the deadline
or a revocation).

---

## Timing glossary

All of these are **monotonic** (`tokio::time::Instant`) unless noted otherwise.

| Term | Definition | Code |
|---|---|---|
| `duration` | Requested lease duration (`LeaseParams`, seconds, default 30), written to `leaseDurationSeconds`. | `LeaseParams::duration` |
| `grace` | How long before its deadline the leader renews (default 5). Affects liveness, not safety. | `LeaseParams::grace` |
| stored duration | `leaseDurationSeconds` as stored by the API server (may differ from `duration`, e.g. a mutating webhook). | `apply_lease`, `confirmed_deadline` |
| `t0` / `confirmed_at` | The moment right **before** our acquire/renew PATCH was sent. | `LeaseState::lock` |
| `deadline` | End of our leadership: `t0 + min(duration, stored duration)`. Reads can only move it earlier. | `confirmed_deadline`, `Leadership::observe` |
| term | `deadline - confirmed_at`. Equals `duration` unless the stored duration is shorter. | `renew_at` |
| `renew_at` | When the leader renews: `deadline - lead`, where `lead = grace` for a full term and `min(grace, term / 2)` for a shortened one (never before `confirmed_at`). | `renew_at` |
| observation | The lease term as seen by a contender: `(uid, holderIdentity, renewTime, leaseTransitions)`. `resourceVersion` and unrelated fields aren't part of it. | `Observation` |
| `observed_at` | The moment we first saw the current observation. Reset only when the observation changes. | `apply_lease` |
| expiry | When we consider the lease expired: `observed_at + stored duration`; `now` if `renewTime` is missing or the duration is missing or not positive. | `contender_expiry`, `apply_lease` |
| `renewTime` (wall clock) | Written as `now` with microsecond precision, but always at least 1 µs after the previous one. Only compared for *changes*, never with a local clock. | `next_renew_time` |
| conflict backoff | Random, growing ×2 per attempt between 0.1 s and 5 s. Reset after a successful step. | `MIN/MAX_CONFLICT_BACKOFF_TIME` |
| watcher backoff | Random, growing ×2 between 1 s and 30 s, after an error in `watch()`. | `MIN/MAX_WATCHER_BACKOFF_TIME` |
| release give-up | `release()` start + `duration`; enforced after the first conflict. | `LeaseManager::release` |

Timeline of one leadership term (full term, `duration = 30`, `grace = 5`):

```mermaid
%%{init: {'themeVariables': {'critBkgColor': '#ef5350', 'critBorderColor': '#c62828'}}}%%
gantt
    title One leadership term (duration = 30 s, grace = 5 s)
    dateFormat X
    axisFormat %M:%S
    todayMarker off
    section Leader A
        t0, PATCH sent                       : milestone, 0, 0
        term = min(duration, stored)         : active, 0, 25
        renewal window (grace)               : crit, 25, 30
        deadline                             : milestone, 30, 30
    section Contender B
        observed_at, sees the new renewTime  : milestone, 2, 2
        watching (stored duration)           : 2, 32
        expiry                               : milestone, 32, 32
```

The contender's expiry is never earlier than the leader's deadline, since `observed_at` can't be before `t0`
(see [why two leaders can't overlap](#why-two-leaders-cant-overlap)).

---

# Part I. States and transitions

## Layer 1: the Kubernetes `Lease` object

### States

| State | Condition (spec of the stored object) | Seen by managers as |
|---|---|---|
| **Absent** | `GET` / `PATCH` return 404. | `NonexistentLease` |
| **Free** | `holderIdentity` is null (and `renewTime`, `acquireTime` are null). A freshly created Lease has an empty spec. | no holder, can be acquired at once |
| **Held** | `holderIdentity = X`, `renewTime` set, `leaseDurationSeconds > 0`. | held by `X` until the observer's expiry |
| **Held, invalid** | `holderIdentity = X`, but `renewTime` is missing or `leaseDurationSeconds` is missing or not positive. | held by `X`, already expired |
| **Inconsistent** | `holderIdentity` is null, but `renewTime` or `acquireTime` is set (written by something else). | normalized: held by `inconsistent-identity-<random>` without `renewTime`, i.e. already expired |

`leaseTransitions` survives releases and only grows by one on every acquisition (wrapping to 0 after `i32::MAX`).

### Writes made by this crate

Every PATCH is a JSON Merge patch that carries `metadata.resourceVersion` (the last one we observed).
If the stored object has changed since then, the API server rejects it with `409 Conflict` (`LockConflict`),
regardless of the field manager. A manager without an observed `resourceVersion` never writes
(`observed_rv()` returns `InconsistentState`).

| Write | When | Patch (`spec`) | Resulting state |
|---|---|---|---|
| **create** (POST) | Constructor, depending on `LeaseCreateMode`. | empty | Free |
| **acquire** | Free, Held by another but expired, Held invalid, Inconsistent. | `holderIdentity = me`, `acquireTime = renewTime = now`, `leaseDurationSeconds = duration`, `leaseTransitions = current + 1` | Held by me |
| **renew** | Held by me. | `renewTime = next_renew_time(now, previous)`, `leaseDurationSeconds = duration` | Held by me (new `renewTime`) |
| **release** | Held by me, or held by anybody but expired. | `holderIdentity`, `acquireTime`, `renewTime`, `leaseDurationSeconds` = null | Free |

```mermaid
stateDiagram-v2
    direction LR
    [*] --> Absent
    Absent --> Free: create (AutoCreate or CreateNew)
    Free --> Held: acquire
    Held --> Held: renew by holder, or takeover by other after expiry
    Held --> Free: release by holder, or release of an expired lock
    Invalid --> Held: acquire
    Invalid --> Free: release
    Inconsistent --> Held: acquire
    Inconsistent --> Free: release
    Free --> Absent: deleted externally
    Held --> Absent: deleted externally
    note right of Invalid
        Held, invalid and Inconsistent
        are only produced by other writers
    end note
```

External writes that don't touch the spec fields above (labels, annotations, `managedFields`) only bump
`resourceVersion`. They make our next write fail with `409` once, but they don't change the observation,
so they neither keep an abandoned lease alive nor end a live leadership
(`leader_keeps_leadership_while_external_writer_bumps_rv`).

### Constructor: creation modes

`LeaseState::new()` runs `create(mode)`. Its result isn't stored, so a new manager always starts **Unsynced**.

| `LeaseCreateMode` | Lease exists | Lease absent |
|---|---|---|
| `AutoCreate` (default) | use it | POST; if somebody else created it meanwhile (`409 AlreadyExists`), GET it |
| `CreateNew` | error `LeaseAlreadyExists` | POST |
| `UseExistent` | use it | error `NonexistentLease` |

Other API errors are returned as `KubeError`. Invalid parameters panic earlier, in `LeaseParams::new()` or
`LeaseManagerBuilder::build()` (`0 < grace < duration <= i32::MAX`).

The crate never re-creates a Lease that is deleted later: a manager reports the loss and then keeps returning
`NonexistentLease` until somebody creates the Lease again.

Tests: `create_lease`, `rough_create_delete`, `auto_create_with_existing_inconsistent_lease`,
`use_existent_with_existing_inconsistent_lease`, `builder_rejects_*`, `incorrect_lease_params_*`.

---

## Layer 2: local view of the lease (`LeaseState`)

`LeaseState` is the manager's cache of Layer 1, guarded by a `tokio::sync::RwLock` that is held across API calls.

| Field | Meaning |
|---|---|
| `resource_version` | Last observed `resourceVersion` (`None` = unsynced; an empty one counts as `None`). |
| `holder` | `holderIdentity` of the last observed (normalized) Lease. |
| `observed`, `observed_at` | Last observation `(uid, holder, renewTime, transitions)` and when it was first seen. |
| `expiry` | `observed_at + stored duration`, or the time of the read if the lease is invalid or free. |
| `transitions` | Last observed `leaseTransitions` (0 if missing). |
| `leadership` | Handle to Layer 3 (shared with the manager). |

### States

| State | Condition | What `watcher_step()` does |
|---|---|---|
| **Unsynced** | `resource_version == None`: new manager, after a `409` on our write, after the Lease was found absent (`erase()`). | nothing yet: the next `sync()` reads the Lease |
| **Free** | synced, `holder == None` (its `expiry` is the time of the read, so it always looks expired and `lock()` re-reads it before acquiring) | acquire |
| **Watching** | synced, `holder == other`, `now < expiry` | sleep until `expiry` |
| **Expired** | synced, `holder == other`, `now >= expiry` | take over (single conditional write) |
| **Held by self** | synced, `holder == identity` | renew: immediately if Layer 3 has no term, otherwise at `renew_at` |

### When the state is read (`sync`)

`sync(opts)` performs a GET when **any** of these hold, and otherwise keeps the local state:

- `opts == Force` (after a conflict, and always in `release()`);
- `resource_version == None` (never act on unconfirmed local state);
- `now >= expiry` (a lease that looks expired is re-read before anybody acts on it).

So a holder renewing on time doesn't GET at all: it uses the Lease returned by its previous PATCH
(`renew_costs_single_patch_without_get`). A no-op `release()` costs one GET (`noop_release_costs_single_get`).

### Applying an observed Lease (`apply_lease`)

Every GET and every successful PATCH response goes through `normalize()` and `apply_lease()`:

1. `resource_version` := the observed one (empty → `None`).
2. If the observation `(uid, holder, renewTime, transitions)` differs from the previous one, `observed_at := now`.
3. Layer 3 is updated with `observe(holder, has renewTime, stored duration)` (can only shorten or end our leadership).
4. `expiry := observed_at + stored duration` if `renewTime` is present and the stored duration is positive,
   otherwise `expiry := now` (already expired).
5. `holder`, `transitions`, `observed` are updated.

A change of any part of the observation restarts the contender's timer:

| Change | Why it must restart the timer | Test |
|---|---|---|
| `renewTime` | a renewal of the current holder | `observation_time_resets_only_when_holder_or_renew_time_changes` |
| `holderIdentity` | a new holder | same |
| `leaseTransitions` | a new term, even if holder and `renewTime` happen to look the same (e.g. a missed re-acquisition) | `missed_reacquisition_restarts_observation`, `..._at_max_transitions` |
| `uid` | the Lease was deleted and recreated | `recreated_lease_restarts_observation` |
| only `resourceVersion` | **doesn't** restart it: an annotation bump must not keep an abandoned lease alive | `observation_time_resets_only_when_holder_or_renew_time_changes` |

### Transitions

| # | From | Event | Condition | Action | To |
|---|---|---|---|---|---|
| S1 | any | `sync` GET returns the Lease | sync needed (see above) | `apply_lease` | by the observed Lease |
| S2 | any | GET or our PATCH returns 404 | | `erase()`: holder, observation, `resource_version` cleared, Layer 3 revoked | Unsynced |
| S3 | any synced | our PATCH returns 409 | | `resource_version := None` (the rejected one is never reused) | Unsynced |
| S4 | Free / Expired | `lock()` acquire PATCH succeeds | response confirms us (see Layer 3) | `confirm`, `apply_lease` | Held by self |
| S5 | Held by self | `lock()` renew PATCH succeeds | response confirms us | `confirm`, `apply_lease` | Held by self |
| S6 | Free / Expired / Held by self | PATCH succeeds | response doesn't confirm us | `revoke`, `apply_lease`, return `InconsistentState` | by the response |
| S7 | Held by self, or Expired | `release()` PATCH succeeds | | `revoke` (before sending), `apply_lease` | Free |
| S8 | Watching | time passes | `now >= expiry` | none (next sync re-reads it) | Expired |
| S9 | Watching | re-read shows a changed observation | | `observed_at := now`, new expiry | Watching |

`lock()` decides on a freshly synced state (it calls `sync(opts)` itself):

```mermaid
flowchart TD
    A["lock(Soft)"] --> B["sync(Soft)<br/>GET if unsynced or expired"]
    B -->|404 / error| X["return error<br/>(404 erases the state)"]
    B --> C{holder?}
    C -->|our identity| R["renew_patch(rv,<br/>next_renew_time(now, previous), duration)"]
    C -->|none, or other and expired| Q["acquire_patch(rv, now, identity,<br/>duration, transitions + 1)"]
    C -->|other, live| N["return Ok, nothing to do"]
    R --> T["t0 := now<br/>conditional PATCH"]
    Q --> T
    T -->|409| Y["rv := None<br/>return LockConflict"]
    T -->|404| Z["erase()<br/>return NonexistentLease"]
    T -->|other error| E["return KubeError<br/>(state unchanged)"]
    T -->|200| V{"confirmed_deadline(...)"}
    V -->|Some deadline| OK["Leadership.confirm(t0, deadline)<br/>apply_lease, return Ok"]
    V -->|None| BAD["Leadership.revoke()<br/>apply_lease<br/>return InconsistentState"]
```

Tests: `simple_soft_lock_soft_release`, `soft_lock_1st_soft_lock_2nd`, `unattended_soft_lock_1st_soft_lock_2nd`,
`deleted_lease_state`, `update_lease_with_conflict`, `concurrent_soft_lock_occ_prevents_double_acquisition`,
`unsynced_state_never_writes_unconditionally`, `rejected_resource_version_is_not_reused`,
`empty_resource_version_is_rejected`, `expired_lease_takeover_is_single_patch`,
`unattended_inconsistent_lease_soft_lock_release`, `renew_patch_is_conditional_merge`,
`acquire_patch_is_conditional_merge_and_increments_transitions`, `acquire_patch_wraps_transitions`,
`release_patch_nulls_holder_fields`.

---

## Layer 3: confirmed leadership (`Leadership`)

`Leadership` is shared (`Arc`) between `LeaseState`, which changes it, and `LeaseManager`, which reads it
**without** taking the state lock, so a stalled API call can't delay the leadership checks.
It's a `std::sync::Mutex<Option<Confirmed>>` (never held across `.await`; lock order is always
state lock → this mutex) plus a `tokio::sync::watch` revocation counter.

`Confirmed = { identity, confirmed_at, deadline }`.

### States

| State | Condition | `is_valid(identity)` |
|---|---|---|
| **None** | no confirmed term | `false` |
| **Valid** | `Confirmed` with `now < deadline` | `true` |
| **Lapsed** | `Confirmed` with `now >= deadline` (kept until replaced or cleared) | `false` |

Lapsed isn't stored explicitly: the same `Confirmed` value turns invalid when time passes the deadline.
Its term is still used by `watcher_step()` to renew immediately (`renew_at` is in the past).

### Confirmation (`confirmed_deadline`)

A successful acquire/renew PATCH confirms our leadership only if the **stored** Lease in the response shows:

1. `holderIdentity == identity`;
2. `renewTime` is present;
3. for a renewal: the stored `renewTime` is strictly later than the previous one we observed
   (contenders detect renewals by it, so a renewal that isn't visible to them must not extend our term);
4. for an acquisition: the stored `leaseTransitions` equals the value we sent (a new term is visible to contenders);
5. the stored duration is positive.

Then `deadline = t0 + min(duration, stored duration)`.

Tests: `confirmed_deadline_uses_requested_duration`, `confirmed_deadline_is_capped_by_stored_duration`,
`confirmed_deadline_rejects_unconfirmed_responses`, `confirmed_deadline_requires_advanced_renew_time_on_renewal`,
`confirmed_deadline_requires_stored_transitions_on_acquisition`,
`renewal_without_advanced_renew_time_does_not_extend_leadership`, `leadership_deadline_follows_stored_duration`.

### Transitions

| # | From | Event | Condition | To | Announced on the revocation channel |
|---|---|---|---|---|---|
| L1 | any | `confirm(identity, t0, deadline)` after our confirmed write | | Valid (new term) | only if `deadline` is earlier than the previous one |
| L2 | Valid / Lapsed | `revoke()` | before sending a release; our write isn't confirmed; Lease absent (`erase`) | None | yes |
| L3 | Valid / Lapsed | `observe()` of any read or response | another or no holder, no `renewTime`, or invalid stored duration | None | yes |
| L4 | Valid / Lapsed | `observe()` | we're the holder and `confirmed_at + stored duration < deadline` | same, `deadline` capped | yes |
| L5 | Valid / Lapsed | `observe()` | we're the holder, stored duration not shorter | unchanged (**never extended** by a read) | no |
| L6 | Valid | time passes | `now >= deadline` | Lapsed | no (the manager waits for the deadline itself) |
| L7 | None | `observe()` | | None | no |

```mermaid
stateDiagram-v2
    direction LR
    [*] --> None
    None --> Valid: L1 confirm
    Valid --> Valid: L1 confirm (renewal), L4 cap, L5 no-op
    Valid --> Lapsed: L6 now ≥ deadline
    Lapsed --> Valid: L1 confirm (late renewal)
    Valid --> None: L2 revoke, L3 observe
    Lapsed --> None: L2 revoke, L3 observe
```

Tests: `read_with_shorter_stored_duration_caps_leadership`, `read_without_renew_time_revokes_leadership`,
`confirm_announces_an_earlier_deadline_only`, `bounded_wakes_up_when_deadline_moves_earlier`.

---

## Layer 4: public API (`LeaseManager`)

### States visible to the user

| State | Meaning |
|---|---|
| **Follower** (`false`) | `is_leader_now()` is `false`: Layer 3 isn't Valid for our identity. |
| **Leader** (`true`) | `is_leader_now()` is `true`: `Leadership::is_valid(identity)`. |
| **Error** | `changed()`, `release()` or the `watch()` task returned a `LeaseManagerError`. Not a state of the manager: the next call starts from the current layers. |

The manager keeps the last **published** value in `is_leader` (an `AtomicBool`, initially `false`).
`publish_leadership_change()` compares it with `is_leader_now()` and, if they differ, stores and returns the new one.

### Errors

| Error | When |
|---|---|
| `KubeError` | an API call failed (other than the cases below) |
| `NonexistentLease` | the Lease doesn't exist (constructor with `UseExistent`, or a later read/write) |
| `LeaseAlreadyExists` | constructor with `CreateNew` |
| `InconsistentState` | our write succeeded but the response doesn't confirm us; no observed `resourceVersion` for a write; a `LockConflict` that escaped the retry loops (shouldn't happen) |
| `ControlChannelError` | `watch()` couldn't send to the channel |

### `changed()`

Returns `Ok(bool)` as soon as the published leadership changes, `Err` on errors that aren't handled internally.
Every step that may take long is wrapped in `bounded()` (see below).

```mermaid
flowchart TD
    S([changed]) --> P1{"published ≠ is_leader_now()?"}
    P1 -->|yes| RET(["return Ok(is_leader_now)"])
    P1 -->|no| SY["bounded: sync(Soft)"]
    SY -->|cut short| P1
    SY -->|error| LE{"NonexistentLease and<br/>leadership changed?"}
    LE -->|yes| RET
    LE -->|no| ERR(["return Err"])
    SY -->|ok| P2{"published ≠ is_leader_now()?"}
    P2 -->|yes| RET
    P2 -->|no| WS["bounded: watcher_step()"]
    WS -->|cut short| P1
    WS -->|ok| RB["reset conflict backoff"] --> P1
    WS -->|other error| LE
    WS -->|LockConflict| FS["bounded: sync(Force)"]
    FS -->|cut short| P1
    FS -->|error| LE
    FS -->|ok| CH{"leadership changed?"}
    CH -->|yes| P1
    CH -->|no| BO["bounded: conflict backoff sleep"] --> P1
```

### `watcher_step()`

One step, decided on a single snapshot of Layer 2 + Layer 3 (`LeaseState::snapshot()`):

| Snapshot | Action |
|---|---|
| holder is us, term known | sleep until `renew_at(confirmed_at, deadline, grace, duration)`, take the write lock, **skip** if the Layer 3 term changed meanwhile (e.g. a concurrent `release()`), else `lock(Soft)` (renew) |
| holder is us, no term (restart with the same identity, or after a revocation) | `lock(Soft)` right away (renew) |
| no holder | `lock(Soft)` (acquire) |
| other holder, expired | `lock(Soft)`: re-reads the expired state, then takes over in a single conditional write |
| other holder, live | sleep until `expiry` |

### `bounded(fut)`

While we're the **published** leader, every step is raced against our deadline and the revocation channel:

```mermaid
flowchart LR
    A([bounded]) --> B["subscribe to revocations"]
    B --> C{"published leader?"}
    C -->|no| F["await fut"] --> R1(["Some(output)"])
    C -->|yes| D{"is_leader_now()?"}
    D -->|no| N(["None"])
    D -->|yes| E{"biased select"}
    E -->|deadline reached| N
    E -->|revocation or earlier deadline| N
    E -->|fut completed| R2(["Some(output)"])
```

`None` means the step was abandoned (its future is dropped, releasing the state lock). The caller goes back
to the top of the `changed()` loop, which publishes the loss. The subscription is taken before the deadline is read,
so a revocation can't slip between the check and the wait.

### `watch()`

```mermaid
stateDiagram-v2
    direction TB
    [*] --> Running: channel seeded with is_leader_now()
    Running --> Running: changed() Ok(v), send(v), reset watcher backoff
    Running --> Backoff: changed() Err, channel open
    Backoff --> Running: bounded watcher backoff (1 to 30 s)
    Running --> Releasing: channel closed (checked first, biased)
    Running --> Releasing: changed() Err and channel closed
    Running --> SendFailed: send(v) failed
    SendFailed --> [*]: release(), Err(ControlChannelError)
    Releasing --> [*]: release() result, Ok(manager) or Err
```

- The channel starts with the **current** leadership, not the last published value
  (`watch_after_manual_release_starts_with_false`, `watch_restarted_after_shutdown_starts_with_false`).
- Errors are logged and retried. The backoff is bounded by the leadership, so a leader's loss is still published
  on time.
- Closing all receivers cancels the pending `changed()` and releases the lease.

### `release()`

```mermaid
flowchart TD
    A([release]) --> G["give_up_at := now + duration"]
    G --> T["state.release(Soft)<br/>(bounded by give_up_at after a conflict)"]
    T --> F["sync(Force)"]
    T -->|timeout after a conflict| GU
    F -->|404| OK(["Ok"])
    F -->|other error| ERR
    F --> H{"holder is us, or the lease<br/>looks expired (incl. free)?"}
    H -->|no| OK
    H -->|yes| RV["Leadership.revoke()<br/>pending changed() reports false"]
    RV --> P["conditional release PATCH"]
    P -->|200 or 404| OK
    P -->|other error| ERR(["Err"])
    P -->|409| C["conflicted := true<br/>sync(Force) within give_up_at"]
    C -->|timeout| GU(["Ok, give up:<br/>lease expires by itself"])
    C -->|not holder anymore, or 404| OK
    C -->|other error| ERR
    C -->|still holder| B{"time left?"}
    B -->|no| GU
    B -->|yes| S["sleep min(conflict backoff, time left)"] --> T
```

- The leadership is revoked **before** the PATCH is sent: once sent, it may be applied even if the response
  is lost, and another manager may take the lease right away (`release_with_lost_response_does_not_keep_leadership`).
- An expired lock of another identity is cleared too (it's free for anybody anyway). A free lease looks expired,
  so releasing it sends a harmless conditional PATCH.
- A `changed()` sleeping until `renew_at` won't undo a release: it skips the renewal when the term changed
  (`release_during_renewal_sleep_is_reported_before_reacquire`).

Tests: `release_is_noop_when_not_holder_after_force_sync`, `release_soft_skips_patch_when_fresh_lock_exists`,
`release_does_not_panic_when_lock_stolen_concurrently`, `release_conflict_then_other_holder_returns_ok`,
`release_conflict_then_still_holder_retries_and_releases`, `release_propagates_refresh_error_after_conflict`,
`release_gives_up_after_lease_duration_under_persistent_conflicts`, `release_gives_up_when_retry_io_stalls_after_conflict`,
`release_of_deleted_lease_is_ok`, `release_is_ok_when_patch_finds_lease_deleted`,
`changed_reports_expiry_while_release_is_stalled`.

---

## How the layers map to each other

| Manager state (overview) | Layer 1 (stored) | Layer 2 (local) | Layer 3 | Reported |
|---|---|---|---|---|
| Unsynced | anything | `resource_version == None` | None (after 404 or a fresh start) or unchanged (after a 409) | `false`, or `true` until the next check if Layer 3 is still Valid after a 409 |
| Free | Free | Free | None | `false` |
| Watching | Held by other | Watching | None | `false` |
| Expired | Held by other (abandoned), Invalid, Inconsistent | Expired | None | `false` |
| SelfUnconfirmed | Held by us | Held by self | None | `false` |
| Leader / Holding | Held by us | Held by self | Valid, `now < renew_at` | `true` |
| Leader / Renewing | Held by us | Held by self | Valid, `renew_at <= now < deadline` | `true` |
| Lapsed | Held by us (maybe taken over already) | Held by self or Unsynced | Lapsed | `false` |

A 409 only invalidates the `resourceVersion`: if our leadership is still valid, it stays valid until the forced
re-read shows otherwise or the deadline passes. This is how a leader survives unrelated writes
(`leader_keeps_leadership_while_external_writer_bumps_rv`).

---

# Part II. Key scenarios

Participants: **A** and **B** are managers with different identities; **API** is the Kubernetes API server.
Times are in seconds, `duration = 30`, `grace = 5` unless stated otherwise.

## 1. Start and first acquisition of a free lease

```mermaid
sequenceDiagram
    participant A
    participant API
    A->>API: GET lease (constructor, create mode)
    API-->>A: 404
    A->>API: POST lease (AutoCreate)
    API-->>A: 201 (empty spec)
    Note over A: Unsynced (constructor result isn't stored)
    A->>API: changed() → sync: GET
    API-->>A: 200 Free, rv=1
    Note over A: Free (looks expired: no renewTime)
    A->>API: watcher_step → lock: GET (re-read)
    API-->>A: 200 Free, rv=1
    Note over A: t0 := now
    A->>API: PATCH acquire (rv=1, holder=A, transitions=1)
    API-->>A: 200 holder=A, rv=2
    Note over A: confirm(t0, t0+30), Leader
    Note over A: changed() returns true
```

Tests: `single_manager_changed_loop`, `single_manager_watcher_step`, `create_lease`.

## 2. Steady renewal

```mermaid
%%{init: {'themeVariables': {'critBkgColor': '#ef5350', 'critBorderColor': '#c62828'}}}%%
gantt
    title Steady renewal (duration = 30 s, grace = 5 s, latency not shown)
    dateFormat X
    axisFormat %M:%S
    todayMarker off
    section Term 1
        t0 1                 : milestone, 0, 0
        leader               : active, 0, 25
        renew_at 1 to deadline 1 : crit, 25, 30
    section Term 2
        t0 2 (renewal sent at renew_at 1) : milestone, 25, 25
        leader               : active, 25, 50
        renew_at 2 to deadline 2 : crit, 50, 55
    section Term 3
        t0 3 (renewal sent at renew_at 2) : milestone, 50, 50
        leader               : active, 50, 75
        renew_at 3 to deadline 3 : crit, 75, 80
```

- A sleeps until `renew_at = deadline - grace` and sends one conditional renew PATCH, with no GET
  (`renew_costs_single_patch_without_get`).
- The new `renewTime` is at least 1 µs later than the previous one, even after a backward clock step
  (`next_renew_time_*`).
- Contenders see the new `renewTime`, so their `observed_at` resets and their expiry moves to `observed_at + 30`.
- If the term is shortened by the API server (stored duration `< duration`), the lead is `min(grace, term / 2)`:
  a renewal still has time to complete, and renewals happen at most twice per term
  (`renew_at_*`, `renewals_stay_spaced_with_*`, `leadership_is_continuous_with_short_grace_and_shortened_stored_duration`).

## 3. Takeover of an abandoned lease

A crashed without releasing. B starts (or keeps watching) later.

```mermaid
sequenceDiagram
    participant B
    participant API
    B->>API: GET
    API-->>B: holder=A, renewTime=R, rv=7
    Note over B: observed_at := now, expiry := observed_at + 30<br/>(A's renewTime isn't compared with B's clock)
    Note over B: Watching: sleep until expiry
    B->>API: GET (expired → re-read, changed() sync)
    API-->>B: holder=A, renewTime=R, rv=7 (same observation)
    Note over B: Expired: watcher_step takes over
    B->>API: GET (lock re-reads expired state)
    API-->>B: same, rv=7
    Note over B: t0 := now
    B->>API: PATCH acquire (rv=7, holder=B, transitions+1)
    API-->>B: 200 holder=B, rv=8
    Note over B: Leader
```

```mermaid
%%{init: {'themeVariables': {'critBkgColor': '#ef5350', 'critBorderColor': '#c62828'}}}%%
gantt
    title Takeover of an abandoned lease (duration = 30 s)
    dateFormat X
    axisFormat %M:%S
    todayMarker off
    section Leader A
        last renewal (t0)                        : milestone, 0, 0
        term (A reports false at the end, if still running) : active, 0, 30
        deadline                                 : milestone, 30, 30
    section Contender B
        B starts, first sees renewTime R (observed_at) : milestone, 45, 45
        watching R unchanged for a full duration : 45, 75
        expiry, takeover                         : crit, milestone, 75, 75
```

- A new manager always waits a full `duration` from its **first** observation, even if `renewTime`
  looks old by its local clock (`contender_does_not_take_over_after_wall_clock_jump`).
- The takeover is a single conditional write: no release + acquire, no random sleep
  (`expired_lease_takeover_is_single_patch`, `two_managers_1st_expires_then_2nd_locks`,
  `many_managers_1st_expires_then_someone_locks`).

## 4. Two contenders take over at the same time

```mermaid
sequenceDiagram
    participant B
    participant API
    participant C
    Note over B,C: both see the same expired lease, rv=7
    B->>API: PATCH acquire (rv=7)
    C->>API: PATCH acquire (rv=7)
    API-->>B: 200 holder=B, rv=8
    API-->>C: 409 Conflict
    Note over B: Leader
    Note over C: rv := None, LockConflict
    C->>API: GET (sync Force)
    API-->>C: holder=B, renewTime=R2, rv=8
    Note over C: new observation, observed_at := now<br/>leadership unchanged → conflict backoff
    Note over C: Watching until observed_at + 30
```

Tests: `concurrent_soft_lock_occ_prevents_double_acquisition`, `watcher_step_does_not_steal_fresh_lock_with_stale_local_state`.

## 5. Conflict caused by an unrelated write

```mermaid
sequenceDiagram
    participant A
    participant API
    participant X as External writer
    Note over A: Leader, rv=8
    X->>API: PATCH annotations
    API-->>X: 200, rv=9
    Note over A: renew_at reached
    A->>API: PATCH renew (rv=8)
    API-->>A: 409
    Note over A: rv := None, still Leader (deadline unchanged)
    A->>API: GET (sync Force, bounded by deadline)
    API-->>A: holder=A, same renewTime, rv=9
    Note over A: leadership unchanged → bounded conflict backoff (0.1 to 5 s)
    A->>API: PATCH renew (rv=9)
    API-->>A: 200, rv=10
    Note over A: confirm(new t0), still Leader
```

If the forced re-read shows another holder, Layer 3 is revoked and `changed()` returns `false` before any backoff
(`changed_reports_loss_before_conflict_backoff`). If the re-read fails, the error is returned
(`changed_propagates_refresh_error_after_conflict`).

## 6. The leader can't renew (API errors, persistent conflicts, hanging request)

```mermaid
sequenceDiagram
    participant A
    participant API
    participant B
    Note over A: Leader, confirmed at t0, deadline = t0 + 30
    A->>API: PATCH renew at renew_at (t0 + 25)
    Note over API: error / 409 / no response
    Note over A: retries, every step bounded by the deadline
    Note over A: deadline reached: step abandoned<br/>changed() returns false (watch publishes false)
    Note over B: expiry = observed_at + 30 ≥ A's deadline
    B->>API: GET, PATCH acquire
    API-->>B: 200 holder=B
```

```mermaid
%%{init: {'themeVariables': {'critBkgColor': '#ef5350', 'critBorderColor': '#c62828'}}}%%
gantt
    title The leader can't renew (duration = 30 s, grace = 5 s)
    dateFormat X
    axisFormat %M:%S
    todayMarker off
    section Leader A
        t0                                : milestone, 0, 0
        leader                            : active, 0, 25
        renewal attempts fail             : crit, 25, 30
        deadline, reports false           : milestone, 30, 30
    section Contender B
        observed_at (not before t0)       : milestone, 2, 2
        watching                          : 2, 32
        expiry, takeover                  : crit, milestone, 32, 32
```

Tests: `leader_steps_down_when_renewals_fail_with_api_errors`, `leader_steps_down_under_persistent_renew_conflicts`,
`leader_steps_down_when_renew_request_hangs`.

## 7. Release

```mermaid
sequenceDiagram
    participant User
    participant A
    participant API
    participant B
    User->>A: release()
    A->>API: GET (sync Force)
    API-->>A: holder=A, rv=12
    Note over A: Leadership.revoke() → pending changed() returns false
    A->>API: PATCH release (rv=12)
    API-->>A: 200 Free, rv=13
    A-->>User: Ok
    B->>API: GET (sync, then the re-read in lock)
    API-->>B: Free
    B->>API: PATCH acquire (rv=13)
    API-->>B: 200 holder=B
```

Variants:

- **409 on the release PATCH**: re-read within the give-up time. Another holder or an absent Lease → `Ok`.
  Still us → backoff and retry. Out of time → `Ok` with a warning, the lease expires by itself.
- **Lost response** (the release was applied): A has already revoked its leadership, so it doesn't report `true`
  until a new write confirms it.
- **`release()` during the renewal sleep**: the renewal is skipped because the Layer 3 term changed, and the pending
  `changed()` reports `false` before it can re-acquire.
- **Stalled release**: a concurrent `changed()` still reports `false` at the deadline
  (`changed_reports_expiry_while_release_is_stalled`).

Tests: `two_managers_1st_releases_then_2nd_locks`, `soft_lock_1st_soft_release_2nd`, `soft_lock_1st_force_release_2nd`
and the `release_*` tests listed in Layer 4.

## 8. The Lease is deleted

```mermaid
sequenceDiagram
    participant A
    participant API
    participant X as External
    Note over A: Leader
    X->>API: DELETE lease
    A->>API: PATCH renew (or GET)
    API-->>A: 404
    Note over A: erase(): Unsynced, Leadership revoked
    Note over A: changed() returns false
    A->>API: next changed(): GET
    API-->>A: 404
    Note over A: changed() returns Err(NonexistentLease)<br/>watch(): logs, backs off, retries
```

The crate doesn't re-create the Lease. When it's created again, it has a new `uid`, so every contender restarts
its observation (`recreated_lease_restarts_observation`).

Tests: `leader_steps_down_when_lease_deleted`, `changed_reports_loss_when_conflict_refresh_finds_lease_deleted`,
`deleted_lease_state`.

## 9. Restart with the same identity

A restarted process (same identity) finds the Lease still held by "itself".

```mermaid
sequenceDiagram
    participant A2 as A (restarted)
    participant API
    A2->>API: GET
    API-->>A2: holder=A, rv=20
    Note over A2: Held by self, Layer 3 None → not leader
    Note over A2: no term known → renew right away
    A2->>API: PATCH renew (rv=20)
    API-->>A2: 200 holder=A, newer renewTime
    Note over A2: confirm(t0, t0+30), changed() returns true
```

The restarted manager doesn't trust a term it hasn't confirmed itself. If somebody took the lease in between,
the renewal fails with 409 and the manager continues as a contender
(`restarted_holder_with_same_identity_regains_leadership_promptly`).

## 10. Clock steps and clock skew

- Contenders never compare `renewTime` with their wall clock: a forward step on B doesn't make A's lease look
  expired (`contender_does_not_take_over_after_wall_clock_jump`).
- The leader's deadline and `renew_at` are monotonic: a wall-clock step on A doesn't change them.
- A backward step on A doesn't produce a repeated `renewTime`: `next_renew_time()` is at least 1 µs after the
  previous one, so contenders still see every renewal (`next_renew_time_advances_on_backward_clock_step`).

## 11. Inconsistent Lease written by another tool

A Lease without `holderIdentity` but with `renewTime`/`acquireTime` is normalized to a random
`inconsistent-identity-*` holder without `renewTime`, so it looks held and already expired. Any manager can
acquire it or release it with a conditional write
(`unattended_inconsistent_lease_soft_lock_release`, `manager_read_inconsistent_lease_then_release_and_lock`).

---

## Why two leaders can't overlap

Take a leader A and a contender B. Suppose A's write that started its current term was sent at `t0`, so A
considers itself the leader until `deadline_A <= t0 + d`, where `d` is the stored duration.

1. B can see that term only after the API server has stored it, i.e. after `t0`.
   So B's `observed_at >= t0` and B's expiry is `observed_at + d >= t0 + d >= deadline_A`.
2. B acts only on a fresh read at or after its expiry that still shows the **same** observation.
   If A renewed in between, `renewTime` changed, B's timer restarted, and B doesn't act.
3. B's takeover is conditional on the `resourceVersion` of that read. If A (or anybody) wrote the lease after it,
   the API server rejects B's write with `409`.
4. A's reads can only shorten A's deadline, never extend it, and a renewal extends it only if the stored
   `renewTime` advanced (what B uses to detect it).

So by the time B's takeover succeeds, A's deadline has passed, and A reports `false` by its deadline even if it
can't reach the API server.

The same argument covers several contenders: only one conditional write per `resourceVersion` succeeds.

## Assumptions and limits

- **All writers use this protocol.** Writers that change `holderIdentity`, `renewTime`, `leaseDurationSeconds` or
  `leaseTransitions` unconditionally (including this crate before 0.14.0, which uses Server-Side Apply) break the
  argument above. Metadata-only writes (labels, annotations) are safe.
- **Monotonic clocks run at the same rate.** The argument compares intervals measured on different nodes; only the
  request latency is the safety margin, as in client-go. Usual clock rate differences (ppm) are negligible.
- **Local process scheduling.** "Reports `false` by the deadline" means the `changed()` future (or the `watch()` task)
  is woken at the deadline. If your code doesn't poll it or blocks the runtime, it learns about the loss later.
  Stop the protected work as soon as `false` arrives.
- **`grace` is about liveness, not safety.** A larger `grace` gives a renewal more time to succeed before the deadline;
  safety comes from the deadline itself.
- **Takeover latency.** A newly started manager waits up to `duration` before taking over an abandoned lease.
  Use `release()` on shutdown so others can acquire the lease immediately.
