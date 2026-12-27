use bytes::Bytes;
use eia::economics::CostInput;
use eia::engine::{AdaptivePolicy, GdsfPolicy, LruPolicy};
use eia::lease::LeaseCoordinator;
use eia::metrics;
use eia::protocol::{Frame, dispatch};
use eia::server::{DynPolicy, DynState};
use eia::state::{AcquireResult, ServerState, StateConfig};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

/// Long enough that the real clock in `INFO` and `/metrics` never ends one.
const LEASE_MS: u64 = 600_000;
const GET_TTL: Duration = Duration::from_secs(1200);

fn state(policy: DynPolicy) -> DynState {
    let config = StateConfig {
        default_lease_timeout_ms: LEASE_MS,
        pending_miss_ttl: GET_TTL,
        ..Default::default()
    };
    Arc::new(Mutex::new(ServerState::new(
        config,
        policy,
        LeaseCoordinator::with_seed(0),
    )))
}

/// The count as `INFO` and `/metrics` report it, which must agree.
fn reported(state: &DynState) -> usize {
    let request = Frame::Array(vec![Frame::bulk("INFO")]);
    let Frame::Bulk(Some(info)) = dispatch(&mut *state.lock().unwrap(), request, "TEST") else {
        panic!("INFO sent no text");
    };
    let info = String::from_utf8(info.to_vec()).unwrap();
    let metrics = metrics::render(state);
    assert!(metrics.contains("# TYPE eia_pending_read_observations_current gauge\n"));
    let number = |text: &str, prefix: &str| -> usize {
        let line = text.lines().find_map(|line| line.strip_prefix(prefix));
        line.expect(prefix).parse().unwrap()
    };
    let count = number(&info, "pending_read_observations:");
    assert_eq!(
        count,
        number(&metrics, "eia_pending_read_observations_current ")
    );
    if let Some(adaptive) = state.lock().unwrap().adaptive() {
        assert_eq!(count, adaptive.pending_count());
    }
    count
}

fn miss(state: &DynState, key: &str, now: Instant) {
    let value = state.lock().unwrap().get(key.as_bytes(), now).unwrap();
    assert_eq!(value, None);
}

fn lease(state: &DynState, key: &'static str, now: Instant) -> u64 {
    match state.lock().unwrap().acquire(key.into(), None, now) {
        Ok(AcquireResult::Lease { token, .. }) => token,
        other => panic!("no lease: {other:?}"),
    }
}

fn set(state: &DynState, key: &'static str, now: Instant) {
    let value = Bytes::from_static(b"v");
    let mut guard = state.lock().unwrap();
    guard
        .set(key.into(), value, CostInput::default(), None, now)
        .unwrap();
}

#[test]
fn the_count_grows_with_misses_and_grants_and_falls_with_fills() {
    let policies: [DynPolicy; 3] = [
        Box::new(GdsfPolicy::new()),
        Box::new(LruPolicy::new()),
        Box::new(AdaptivePolicy::new()),
    ];
    for policy in policies {
        let state = state(policy);
        let now = Instant::now();
        assert_eq!(reported(&state), 0);
        miss(&state, "get", now);
        assert_eq!(reported(&state), 1);
        miss(&state, "get", now);
        assert_eq!(reported(&state), 1, "one per key");
        let token = lease(&state, "lease", now);
        assert_eq!(reported(&state), 2);

        set(&state, "get", now);
        assert_eq!(reported(&state), 1);
        state
            .lock()
            .unwrap()
            .commit(
                "lease".into(),
                token,
                "v".into(),
                CostInput::default(),
                None,
                now,
            )
            .unwrap();
        assert_eq!(reported(&state), 0);
    }
}

#[test]
fn the_count_falls_with_a_sweep() {
    let state = state(Box::new(GdsfPolicy::new()));
    let now = Instant::now();
    miss(&state, "get", now);
    lease(&state, "lease", now);
    assert_eq!(reported(&state), 2);
    let lease_end = now + Duration::from_millis(LEASE_MS);
    state.lock().unwrap().sweep_expired(lease_end);
    assert_eq!(reported(&state), 1);
    let get_end = now + GET_TTL;
    state.lock().unwrap().sweep_expired(get_end);
    assert_eq!(reported(&state), 0);
}

#[test]
fn a_stats_reset_keeps_the_count() {
    let state = state(Box::new(GdsfPolicy::new()));
    miss(&state, "get", Instant::now());
    state.lock().unwrap().reset_stats();
    assert_eq!(reported(&state), 1);
}
