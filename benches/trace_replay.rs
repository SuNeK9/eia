use bytes::Bytes;
use eia::economics::CostInput;
use eia::engine::{
    AdaptivePolicy, AdmissionError, CacheConfig, EvictionPolicy, GdsfPolicy, LfuPolicy, LruPolicy,
};
use eia::lease::LeaseCoordinator;
use eia::state::{ServerState, StateConfig, StateError};
use std::{
    env, fs,
    time::{Duration, Instant},
};

#[derive(Clone)]
struct Row {
    timestamp_ms: u64,
    key: Bytes,
    value_bytes: usize,
    cost: Option<u64>,
    ttl: Option<u64>,
}
fn read_csv(path: &str) -> Result<Vec<Row>, Box<dyn std::error::Error>> {
    let input = fs::read_to_string(path)?;
    let mut lines = input.lines();
    if lines.next() != Some("timestamp_ms,key,value_bytes,cost_micro_usd_optional,ttl_s_optional") {
        return Err("unexpected CSV header".into());
    }
    let mut rows = Vec::new();
    let mut last = 0;
    for (line_number, line) in lines.enumerate() {
        let fields: Vec<_> = line.split(',').collect();
        if fields.len() != 5 {
            return Err(format!("line {}: expected five fields", line_number + 2).into());
        }
        let timestamp_ms: u64 = fields[0].parse()?;
        if timestamp_ms < last {
            return Err("timestamps must be nondecreasing".into());
        }
        last = timestamp_ms;
        if fields[1].is_empty() {
            return Err("empty key".into());
        }
        let value_bytes = fields[2].parse()?;
        let cost = if fields[3].is_empty() {
            None
        } else {
            Some(fields[3].parse()?)
        };
        let ttl = if fields[4].is_empty() {
            None
        } else {
            Some(fields[4].parse()?)
        };
        rows.push(Row {
            timestamp_ms,
            key: Bytes::copy_from_slice(fields[1].as_bytes()),
            value_bytes,
            cost,
            ttl,
        });
    }
    if rows.is_empty() {
        return Err("trace has no rows".into());
    }
    Ok(rows)
}
fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<_> = env::args().skip(1).filter(|a| a != "--bench").collect();
    if args.len() < 3 || args.len() > 4 {
        return Err(
            "usage: trace_replay TRACE.csv BYTE_CAP hit|cost [ASSUMED_COST_MICROUSD]".into(),
        );
    }
    let rows = read_csv(&args[0])?;
    let cap: usize = args[1].parse()?;
    let mode = args[2].as_str();
    if !matches!(mode, "hit" | "cost") {
        return Err("mode must be hit or cost".into());
    }
    let assumption: Option<u64> = args.get(3).map(|v| v.parse()).transpose()?;
    if mode == "cost" && rows.iter().any(|r| r.cost.is_none()) && assumption.is_none() {
        return Err("cost mode needs every cost or an explicitly assumed cost".into());
    }
    println!(
        "policy,ops,hits,misses,hit_rate_pct,byte_hit_rate_pct,evictions,expirations,memory_bytes,estimated_cost_micro_usd,shadow_metadata_bytes,adaptive_metadata_bytes"
    );
    for name in ["LRU", "LFU", "GDSF-f1", "Adaptive"] {
        let policy: Box<dyn EvictionPolicy + Send> = match name {
            "LRU" => Box::new(LruPolicy::new()),
            "LFU" => Box::new(LfuPolicy::new()),
            "GDSF-f1" => Box::new(GdsfPolicy::new()),
            _ => Box::new(AdaptivePolicy::new()),
        };
        let config = StateConfig {
            cache: CacheConfig {
                max_entries: rows.len(),
                max_bytes: cap,
            },
            ..Default::default()
        };
        let mut state = ServerState::new(config, policy, LeaseCoordinator::with_seed(0));
        let start = Instant::now();
        let mut hits = 0u64;
        let mut hit_bytes = 0u128;
        let mut requested_bytes = 0u128;
        let mut cost_total = 0u128;
        for row in &rows {
            let now = start
                .checked_add(Duration::from_millis(row.timestamp_ms))
                .ok_or("timestamp overflow")?;
            requested_bytes = requested_bytes.saturating_add(row.value_bytes as u128);
            if state.get(&row.key, now)?.is_some() {
                hits += 1;
                hit_bytes = hit_bytes.saturating_add(row.value_bytes as u128);
            } else {
                let cost = row.cost.or(assumption).unwrap_or(0);
                if mode == "cost" {
                    cost_total = cost_total.saturating_add(cost as u128);
                }
                match state.set(
                    row.key.clone(),
                    Bytes::from(vec![0; row.value_bytes]),
                    CostInput {
                        explicit_micro_usd: Some(cost),
                        ..Default::default()
                    },
                    row.ttl.map(Duration::from_secs),
                    now,
                ) {
                    Ok(_) | Err(StateError::Admission(AdmissionError::Oversized)) => {}
                    Err(error) => return Err(error.into()),
                }
            }
        }
        state.sweep_expired(
            start
                .checked_add(Duration::from_millis(rows.last().unwrap().timestamp_ms))
                .unwrap(),
        );
        let stats = state.stats();
        let pct = |n: u128, d: u128| {
            if d == 0 {
                0.0
            } else {
                100.0 * n as f64 / d as f64
            }
        };
        let cost = if mode == "cost" {
            cost_total.to_string()
        } else {
            "NA".into()
        };
        let adaptive_bytes = state.adaptive().map_or(0, |a| a.metadata_bytes());
        println!(
            "{name},{},{hits},{},{:.3},{:.3},{},{},{},{cost},{},{}",
            rows.len(),
            rows.len() as u64 - hits,
            pct(hits as u128, rows.len() as u128),
            pct(hit_bytes, requested_bytes),
            state.cache().evictions(),
            state.cache().expirations(),
            state.cache().bytes_used(),
            stats.shadow_metadata_bytes,
            adaptive_bytes
        );
    }
    Ok(())
}
