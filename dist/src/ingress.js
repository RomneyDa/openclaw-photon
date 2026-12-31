import { createChannelIngressMonitor, createChannelIngressError, } from "openclaw/plugin-sdk/channel-outbound";
const InvalidPhotonIngress = createChannelIngressError("InvalidPhotonIngress");
export function photonIngressFacts(raw) {
    const object = raw.event.data?.object;
    if (!object ||
        typeof object.id !== "string" ||
        typeof object.space?.id !== "string")
        return null;
    const revision = raw.event.type === "message.received"
        ? object.id
        : (raw.event.id ??
            (typeof object.updatedAt === "string"
                ? `${raw.event.type}:${object.id}:${object.updatedAt}`
                : undefined));
    if (!revision)
        return null;
    return {
        eventId: `${raw.projectId}:${revision}`,
        laneKey: `${raw.projectId}:${object.space.id}`,
    };
}
export function createPhotonIngress(options) {
    return createChannelIngressMonitor({
        queue: options.queue,
        inspect: (raw) => raw.projectId === options.projectId ? photonIngressFacts(raw) : null,
        payload: {
            version: 1,
            storage: "raw-event",
            serialize: (raw) => JSON.stringify(raw),
            deserialize: (raw) => {
                try {
                    const parsed = JSON.parse(raw);
                    if (!parsed ||
                        typeof parsed.projectId !== "string" ||
                        !parsed.event ||
                        !photonIngressFacts(parsed))
                        throw new Error("invalid envelope");
                    return parsed;
                }
                catch {
                    throw new InvalidPhotonIngress("Invalid persisted Photon event");
                }
            },
            createClaimError: (kind) => new InvalidPhotonIngress(`Invalid Photon ingress: ${kind}`),
        },
        deliver: options.deliver,
        pollIntervalMs: 300_000,
        retention: { completedMaxEntries: 2_000, failedMaxEntries: 1_000 },
        deferredClaims: "settle-on-abort",
        drain: {
            orderBy: "received",
            resolveNonRetryableFailure: (error) => error instanceof InvalidPhotonIngress
                ? { reason: "invalid-event", message: error.message }
                : null,
        },
        onError: options.onError,
    });
}
