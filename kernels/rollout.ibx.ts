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
    jsonFmt,
    matchBytes,
    type Brand,
    type Ranged,
    type StrSlice,
    type Out,
} from "@ibex/prelude";

const CHANNELS = ["production", "staging", "preview", "canary"] as const;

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

    switch (decision) {
        case Decision.Serve:
            return jsonFmt(out, 0)`{"decision":${bytes("serve")},"bucket":${bucket},"rolloutPct":${pct}}`;
        case Decision.Holdback:
            return jsonFmt(out, 0)`{"decision":${bytes("holdback")},"bucket":${bucket},"rolloutPct":${pct}}`;
        case Decision.Incompatible:
            return jsonFmt(out, 0)`{"decision":${bytes("incompatible")},"bucket":${bucket},"rolloutPct":${pct}}`;
    }
}

/**
 * Classify release channel via compile-time `matchBytes` decision trie and serialize
 * the policy + rollout decision with injection-proof `jsonFmt` (`LLP 0020.018` v0.14.0).
 */
export function evaluateChannelPolicyJson(
    channel: StrSlice,
    deviceId: StrSlice,
    runtimeVersion: StrSlice,
    targetRuntime: StrSlice,
    rolloutPct: RolloutPct,
    out: Out<Uint8Array>,
): i32 {
    certify("no-alloc", "bounds-eliminated", "no-trap", "terminates", "bit-exact");
    requires(out.length >= 160 + 6 * channel.length);
    ensures((r: i32) => r >= 0 && r <= out.length);

    const chId: i32 = matchBytes(channel, CHANNELS);
    const tier: i32 = chId >= 0 ? chId + 1 : 0;
    const known: boolean = chId >= 0;
    const decision: Decision = evaluateRollout(
        deviceId,
        runtimeVersion,
        targetRuntime,
        rolloutPct,
    );
    const bucket: i32 = rolloutBucket(deviceId);
    const pct: i32 = unbrand(rolloutPct);

    switch (decision) {
        case Decision.Serve:
            return jsonFmt(out, 0)`{"channel":${channel},"tier":${tier},"known":${known},"decision":${bytes("serve")},"bucket":${bucket},"rolloutPct":${pct}}`;
        case Decision.Holdback:
            return jsonFmt(out, 0)`{"channel":${channel},"tier":${tier},"known":${known},"decision":${bytes("holdback")},"bucket":${bucket},"rolloutPct":${pct}}`;
        case Decision.Incompatible:
            return jsonFmt(out, 0)`{"channel":${channel},"tier":${tier},"known":${known},"decision":${bytes("incompatible")},"bucket":${bucket},"rolloutPct":${pct}}`;
    }
}
