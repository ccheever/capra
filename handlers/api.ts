// Async TypeScript API handler compiled ahead-of-time to `.ibc` and executed inside
// Capra's pooled `ibex-vm` workers.
//
// Zero ambient authority: every database and native-kernel capability is injected
// explicitly via the per-request `ctx` object (backed by `CapTable`, revoked on return).

export interface ProjectSummaryRequest {
    slug: string;
    deviceId: string;
    runtimeVersion: string;
    baseUrl: string;
}

export interface ProjectRecord {
    id: string;
    slug: string;
    name: string;
    plan: string;
}

export interface UpdateRecord {
    id: string;
    channel: string;
    runtimeVersion: string;
    rolloutPct: number;
    message: string;
}

export interface RolloutEvaluation {
    decision: string;
    bucket: number;
}

export interface RequestCapabilities {
    dbGetProject(slug: string): Promise<ProjectRecord | null>;
    dbListUpdates(slug: string): Promise<UpdateRecord[]>;
    evaluateRollout(
        deviceId: string,
        runtimeVersion: string,
        targetRuntime: string,
        rolloutPct: number,
    ): RolloutEvaluation;
}

export interface EvaluatedUpdate {
    id: string;
    channel: string;
    runtimeVersion: string;
    rolloutPct: number;
    decision: string;
    bucket: number;
    manifestUrl: string;
    message: string;
}

export interface ProjectSummaryResponse {
    found: boolean;
    slug: string;
    project: ProjectRecord | null;
    eligibleUpdateId: string | null;
    updates: EvaluatedUpdate[];
}

export async function handleProjectSummary(
    req: ProjectSummaryRequest,
    ctx: RequestCapabilities,
): Promise<ProjectSummaryResponse> {
    // Concurrent async fan-out across Tokio-backed host capabilities via HostPromise.
    const [project, updates] = await Promise.all([
        ctx.dbGetProject(req.slug),
        ctx.dbListUpdates(req.slug),
    ]);

    if (project === null) {
        return {
            found: false,
            slug: req.slug,
            project: null,
            eligibleUpdateId: null,
            updates: [],
        };
    }

    const evaluated: EvaluatedUpdate[] = [];
    let eligibleUpdateId: string | null = null;

    for (let i = 0; i < updates.length; i++) {
        const u = updates[i];
        // Delegate pure deterministic rollout math to the certified `.ibx.ts` C11 kernel.
        const evalRes = ctx.evaluateRollout(
            req.deviceId,
            req.runtimeVersion,
            u.runtimeVersion,
            u.rolloutPct,
        );
        // Use Web-standard URL from `ibex-web-core` to build canonical manifest links.
        const manifestUrl = new URL(
            `/v1/manifests/${project.slug}/${u.id}?channel=${encodeURIComponent(u.channel)}`,
            req.baseUrl,
        ).toString();

        if (eligibleUpdateId === null && evalRes.decision === "serve") {
            eligibleUpdateId = u.id;
        }

        evaluated.push({
            id: u.id,
            channel: u.channel,
            runtimeVersion: u.runtimeVersion,
            rolloutPct: u.rolloutPct,
            decision: evalRes.decision,
            bucket: evalRes.bucket,
            manifestUrl,
            message: u.message,
        });
    }

    return {
        found: true,
        slug: project.slug,
        project,
        eligibleUpdateId,
        updates: evaluated,
    };
}
