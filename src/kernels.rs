//! Certified `.ibx.ts` native C11 kernels linked directly into Rust via `build.rs`.
//!
//! Zero JS VM, zero GC, zero `unsafe` for callers — compiled from `kernels/rollout.ibx.ts`
//! with `-std=c11 -pedantic-errors -O3 -ffp-contract=off -fno-fast-math`.

#[allow(dead_code, clippy::all)]
pub mod rollout_ffi {
    include!(concat!(env!("OUT_DIR"), "/rollout_ibx.rs"));
}

/// Matching `.ibc` bytecode compiled from the exact same `kernels/rollout.ibx.ts` source
/// for bit-exact C11 <-> VM parity testing.
pub const ROLLOUT_PARITY_IBC: &[u8] = include_bytes!(concat!(env!("OUT_DIR"), "/rollout_ibx.ibc"));

pub use rollout_ffi::{RolloutPct, TrapCode, TrapError};

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum RolloutDecision {
    Serve,
    Holdback,
    Incompatible,
}

impl RolloutDecision {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Serve => "serve",
            Self::Holdback => "holdback",
            Self::Incompatible => "incompatible",
        }
    }

    fn from_raw(raw: i32) -> Result<Self, String> {
        match raw {
            0 => Ok(Self::Serve),
            1 => Ok(Self::Holdback),
            2 => Ok(Self::Incompatible),
            other => Err(format!("unexpected rollout decision code {other}")),
        }
    }
}

/// Compute the deterministic rollout bucket `[0, 99]` in compiled C11.
pub fn rollout_bucket(device_id: &str) -> Result<i32, TrapError> {
    rollout_ffi::rollout_bucket(device_id.as_bytes())
}

/// Evaluate rollout decision in compiled C11 using the nominal `RolloutPct` (`0..=100`) newtype.
pub fn evaluate_rollout(
    device_id: &str,
    runtime_version: &str,
    target_runtime: &str,
    rollout_pct: i32,
) -> Result<(RolloutDecision, i32), String> {
    let pct = RolloutPct::try_new(rollout_pct)
        .map_err(|e| format!("invalid rolloutPct ({rollout_pct}): {e}"))?;
    let raw = rollout_ffi::evaluate_rollout(
        device_id.as_bytes(),
        runtime_version.as_bytes(),
        target_runtime.as_bytes(),
        pct,
    )
    .map_err(|e| e.to_string())?;
    let bucket = rollout_ffi::rollout_bucket(device_id.as_bytes()).map_err(|e| e.to_string())?;
    Ok((RolloutDecision::from_raw(raw)?, bucket))
}

/// Evaluate rollout decision and serialize the JSON response straight into a stack buffer
/// inside the certified C11 `.ibx.ts` kernel — zero GC, zero `serde_json`.
pub fn evaluate_rollout_json(
    device_id: &str,
    runtime_version: &str,
    target_runtime: &str,
    rollout_pct: i32,
) -> Result<Vec<u8>, String> {
    let pct = RolloutPct::try_new(rollout_pct)
        .map_err(|e| format!("invalid rolloutPct ({rollout_pct}): {e}"))?;
    let mut buf = [0u8; 128];
    let n = rollout_ffi::evaluate_rollout_json(
        device_id.as_bytes(),
        runtime_version.as_bytes(),
        target_runtime.as_bytes(),
        pct,
        &mut buf,
    )
    .map_err(|e| e.to_string())?;
    Ok(buf[..n as usize].to_vec())
}

/// Classify a release channel via compile-time `matchBytes` and serialize the policy + rollout
/// decision with injection-proof `jsonFmt` (`ibex-ts` v0.14.0, zero GC, zero `serde_json`).
pub fn evaluate_channel_policy_json(
    channel: &str,
    device_id: &str,
    runtime_version: &str,
    target_runtime: &str,
    rollout_pct: i32,
) -> Result<Vec<u8>, String> {
    let pct = RolloutPct::try_new(rollout_pct)
        .map_err(|e| format!("invalid rolloutPct ({rollout_pct}): {e}"))?;
    let cap = 160 + 6 * channel.len();
    let mut buf = vec![0u8; cap];
    let n = rollout_ffi::evaluate_channel_policy_json(
        channel.as_bytes(),
        device_id.as_bytes(),
        runtime_version.as_bytes(),
        target_runtime.as_bytes(),
        pct,
        &mut buf,
    )
    .map_err(|e| e.to_string())?;
    buf.truncate(n as usize);
    Ok(buf)
}
