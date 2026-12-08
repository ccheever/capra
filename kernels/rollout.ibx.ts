import {
    i32,
    u32,
    umod,
    unbrand,
    bytes,
    certify,
    requires,
    ensures,
    strEq,
    strHash32,
    writeBytes,
    writeI32Dec,
    type Brand,
    type Ranged,
    type StrSlice,
    type Out,
} from "@ibex/prelude";

const Decision = { Serve: 0, Holdback: 1, Incompatible: 2 } as const;
type Decision = (typeof Decision)[keyof typeof Decision];

type RolloutPct = Brand<Ranged<0, 100>, "RolloutPct">;

const MAX_JSON_BYTES: i32 = 96;

/**
 * Deterministic rollout bucket in `[0, 99]` computed directly over UTF-8 `deviceId` bytes.
 */
export function rolloutBucket(deviceId: StrSlice): i32 {
    certify("no-alloc", "bounds-eliminated", "no-trap");
    ensures((r: i32) => r >= 0 && r < 100);
    const h: u32 = strHash32(deviceId);
    const rem: u32 = umod(h, u32(100));
    return i32(rem);
}

/**
 * Evaluate whether a device on `runtimeVersion` should receive an update targeting
 * `targetRuntime` with staged `rolloutPct` (`0..=100`).
 */
export function evaluateRollout(
    deviceId: StrSlice,
    runtimeVersion: StrSlice,
    targetRuntime: StrSlice,
    rolloutPct: RolloutPct,
): Decision {
    certify("no-alloc", "bounds-eliminated", "no-trap");
    if (!strEq(runtimeVersion, targetRuntime)) {
        return Decision.Incompatible;
    }
    const pct: i32 = unbrand(rolloutPct);
    if (pct <= 0) {
        return Decision.Holdback;
    }
    if (pct >= 100) {
        return Decision.Serve;
    }
    const bucket: i32 = rolloutBucket(deviceId);
    if (bucket < pct) {
        return Decision.Serve;
    }
    return Decision.Holdback;
}

/**
 * Evaluate rollout decision AND serialize the complete JSON API payload straight into
 * a caller-owned output buffer — zero GC, zero heap allocation, zero `serde_json`.
 */
export function evaluateRolloutJson(
    deviceId: StrSlice,
    runtimeVersion: StrSlice,
    targetRuntime: StrSlice,
    rolloutPct: RolloutPct,
    out: Out<Uint8Array>,
): i32 {
    certify("no-alloc", "bounds-eliminated", "no-trap");
    requires(out.length >= MAX_JSON_BYTES);
    ensures((r: i32) => r >= 0 && r <= out.length);

    const decision: Decision = evaluateRollout(
        deviceId,
        runtimeVersion,
        targetRuntime,
        rolloutPct,
    );
    const bucket: i32 = rolloutBucket(deviceId);
    const pct: i32 = unbrand(rolloutPct);

    let pos: i32 = 0;
    pos = writeBytes(out, pos, bytes("{\"decision\":\""));
    switch (decision) {
        case Decision.Serve:
            pos = writeBytes(out, pos, bytes("serve"));
            break;
        case Decision.Holdback:
            pos = writeBytes(out, pos, bytes("holdback"));
            break;
        case Decision.Incompatible:
            pos = writeBytes(out, pos, bytes("incompatible"));
            break;
    }
    pos = writeBytes(out, pos, bytes("\",\"bucket\":"));
    pos = writeI32Dec(out, pos, bucket);
    pos = writeBytes(out, pos, bytes(",\"rolloutPct\":"));
    pos = writeI32Dec(out, pos, pct);
    pos = writeBytes(out, pos, bytes("}"));
    return pos;
}
