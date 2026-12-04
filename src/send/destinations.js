import { getAwareness } from '@cocreate/utils/awareness';

const items = value => Array.isArray(value) ? value : [value];
const isExpression = value => typeof value === 'string' && value.includes('$');
const isId = value => (typeof value === 'string' && value !== '' && !isExpression(value)) ||
    (typeof value === 'number' && Number.isFinite(value));

export const hasDestinationExpression = value => items(value).some(isExpression);
export const discoversDestinations = value => value === '' || (Array.isArray(value) && !value.length);
export const matchesDestination = (target, id) => target === undefined ||
    (id != null && items(target).some(value => isId(value) && String(value) === String(id)));

export function hasRoutingAwareness({ organizationId, awareness }) {
    return Boolean(organizationId && Array.isArray(awareness) &&
        awareness.some(value => typeof value === 'string' && value));
}

export function matchingWorkers(server, payload) {
    return getAwareness(server.workers.awareness ?? new Map(), payload.organizationId, payload.awareness);
}

export function selectDestinations(original, candidates) {
    const unique = new Map();
    for (const id of candidates) {
        if (isId(id) && !unique.has(String(id))) unique.set(String(id), id);
    }
    // Null is a terminal no-match, distinct from omission and discovery.
    if (!unique.size) return null;
    return Array.isArray(original) ? [...unique.values()] : unique.values().next().value;
}

export function normalizeDestinations(payload) {
    const normalized = {};
    for (const field of ['server', 'worker']) {
        const value = payload[field];
        if (Array.isArray(value) && value.length) normalized[field] = selectDestinations(value, value);
    }
    return Object.keys(normalized).length ? { ...payload, ...normalized } : payload;
}

export async function evaluateDestinations(server, payload) {
    const resolved = {};
    for (const field of ['server', 'worker']) {
        const original = payload[field];
        if (!hasDestinationExpression(original)) continue;
        const event = payload.execute;
        const node = new Proxy(Object(event), {
            get(target, key) {
                const value = target[key];
                return typeof value === 'function' ? value.bind(event) : value;
            }
        });
        const candidates = [];
        for (const item of items(original)) {
            const result = isExpression(item)
                ? await server.evaluate({ executeAST: item, node, payload })
                : item;
            candidates.push(...items(result));
        }
        resolved[field] = selectDestinations(original, candidates);
    }
    return { ...payload, ...resolved };
}
