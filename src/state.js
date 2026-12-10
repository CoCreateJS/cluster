/********************************************************************************
 * Copyright (C) 2026 CoCreate and Contributors.
 *
 * This program is free software: you can redistribute it and/or modify
 * it under the terms of the GNU Affero General Public License as published
 * by the Free Software Foundation, either version 3 of the License, or
 * (at your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
 * GNU Affero General Public License for more details.
 *
 * You should have received a copy of the GNU Affero General Public License
 * along with this program. If not, see <https://www.gnu.org/licenses/>.
 *
 ********************************************************************************/

import Http from 'node:http';
import Https from 'node:https';
import { exec } from 'node:child_process';
import { dotNotationToObject, serverQuery } from '@cocreate/utils';
import { matchesDestination } from './send/destinations.js';

let server = null;
let fallbackServers = new Map();

function closeFallbackServers() {
    for (const listener of fallbackServers.values()) {
        if (listener.listening) listener.close();
    }
    fallbackServers.clear();
}

let stateConfig = {
    shutdownTimeoutMs: 15000,
    shutdownHandlersTimeoutMs: 10000,
    meshCloseDelayMs: 1500,
    enabled: true
};

/** Give process-owned services a bounded cleanup window before this process exits. */
export function runShutdownHandlers(reason) {
    if (server.state?.shutdownHandlersPromise) return server.state.shutdownHandlersPromise;
    const handlers = [...(server.shutdownHandlers || [])];
    if (!handlers.length) return Promise.resolve();
    const controller = new AbortController();
    if (server.state) server.state.shutdownSignal = controller.signal;
    const timeoutMs = Math.max(1, Number(stateConfig.shutdownHandlersTimeoutMs) || 10000);
    const totalTimeoutMs = Math.max(timeoutMs, Number(stateConfig.shutdownTimeoutMs) || 15000);
    let timer;
    let cleanupTimer;
    const deadline = new Promise(resolve => {
        timer = setTimeout(() => {
            const error = new Error('Service shutdown deadline exceeded.');
            controller.abort(error);
            resolve(false);
        }, timeoutMs);
    });
    const hooks = Promise.allSettled(handlers.map(handler => {
        try { return Promise.resolve(handler(reason, controller.signal)); }
        catch (error) { return Promise.reject(error); }
    })).then(results => {
        for (const result of results) {
            if (result.status === 'rejected')
                console.error('[@cocreate/cluster] Service shutdown handler failed:', result.reason?.message || 'Unknown error');
        }
    });
    const pending = (async () => {
        const completed = await Promise.race([hooks.then(() => true), deadline]);
        if (!completed) {
            const cleanupTimeoutMs = totalTimeoutMs - timeoutMs;
            if (cleanupTimeoutMs > 0) {
                const cleaned = await Promise.race([
                    hooks.then(() => true),
                    new Promise(resolve => {
                        cleanupTimer = setTimeout(() => resolve(false), cleanupTimeoutMs);
                    })
                ]);
                if (!cleaned)
                    console.error('[@cocreate/cluster] Service shutdown cleanup exceeded the total shutdown deadline.');
            } else {
                console.error('[@cocreate/cluster] Service shutdown cleanup exceeded the total shutdown deadline.');
            }
        }
    })().finally(() => {
        clearTimeout(timer);
        clearTimeout(cleanupTimer);
        if (server.state?.shutdownSignal === controller.signal) delete server.state.shutdownSignal;
    });
    if (server.state) server.state.shutdownHandlersPromise = pending;
    return pending;
}

/** Worker signals, application restarts, and primary shutdown messages share cleanup. */
export function shutdownWorker(reason) {
    if (server.state?.workerShutdownPromise) return server.state.workerShutdownPromise;
    if (server.state) {
        server.state.isShuttingDown = true;
        server.state.shutdownDeadline = Date.now() + (Number(stateConfig.shutdownTimeoutMs) || 15000);
    }
    const pending = (async () => {
        // Start services before drain tears down sockets and organization context.
        const services = runShutdownHandlers(reason);
        await drain(true, true);
        await services;
        await save('stopped');
        const deadline = Number(server.state?.shutdownDeadline);
        const remaining = Number.isFinite(deadline) ? Math.max(0, deadline - Date.now())
            : Number(stateConfig.shutdownTimeoutMs) || 15000;
        const flushed = await server.flushIpc?.(remaining);
        if (flushed === false)
            console.error('[@cocreate/cluster] Worker shutdown left unsettled IPC requests.');
        process.exitCode = 0;
        if (process.connected && typeof process.disconnect === 'function') process.disconnect();
        else process.exit(0);
    })();
    if (server.state) server.state.workerShutdownPromise = pending;
    return pending;
}

/**
 * Loads state configuration using the server Config API and queries database overrides
 * for 'state' or 'stateManager' configurations.
 * 
 * @returns {Promise<Object>} Resolved state configuration object
 */
export async function loadStateConfig() {
    const sysConfig = await server.config.get('stateManager') || await server.config.get('state');

    let dbConfig = null;
    if (server && server.organizationId) {
        dbConfig = await server.config.query('state');
    }

    const resolved = {
        shutdownTimeoutMs: 15000,
        shutdownHandlersTimeoutMs: 10000,
        meshCloseDelayMs: 1500,
        enabled: true
    };
    if (sysConfig) dotNotationToObject(sysConfig, resolved);
    if (dbConfig) dotNotationToObject(dbConfig, resolved);
    for (const key of Object.keys(stateConfig)) delete stateConfig[key];
    Object.assign(stateConfig, resolved);

    return stateConfig;
}

function telemetryMetric(data, metric) {
    if (metric === 'memory') return { min: data?.memory?.min, max: data?.memory?.max };
    if (metric === 'cpu') return { min: data?.cpu?.min, max: data?.cpu?.max };
    return { min: undefined, max: undefined };
}

function configuredPolicies(policies) {
    return Object.entries(policies || {}).map(([metric, rule]) => ({
        metric,
        on: Number(rule?.on),
        off: Number(rule?.off)
    })).filter(rule => Number.isFinite(rule.on) && Number.isFinite(rule.off) &&
        rule.on >= 0 && rule.on <= 100 && rule.off >= 0 && rule.off < rule.on);
}

async function applyTelemetryState(data = {}) {
    if (stateConfig.enabled === false || stateConfig.enabled === 'false' ||
        !server?.state || server.state.isShuttingDown) return;

    const cordonPolicies = configuredPolicies(stateConfig.cordon);
    if (cordonPolicies.length) {
        const cordonOn = cordonPolicies.some(rule => {
            const value = telemetryMetric(data, rule.metric).max;
            return Number.isFinite(value) && value >= rule.on;
        });
        const cordonOff = cordonPolicies.every(rule => {
            const value = telemetryMetric(data, rule.metric).min;
            return Number.isFinite(value) && value <= rule.off;
        });
        if (!server.state.isCordon && cordonOn)
            await executeState({ execute: 'state.cordon', value: true }, { internalCall: true });
        else if (server.state.isCordon && cordonOff)
            await executeState({ execute: 'state.cordon', value: false }, { internalCall: true });
    }

    const proxyPolicies = configuredPolicies(stateConfig.proxy);
    if (server.isDNS !== false) {
        const dnsPolicies = configuredPolicies(stateConfig.dns);
        const dnsOn = dnsPolicies.some(rule => {
            const value = telemetryMetric(data, rule.metric).max;
            return Number.isFinite(value) && value >= rule.on;
        });
        const dnsOff = dnsPolicies.length > 0 && dnsPolicies.every(rule => {
            const value = telemetryMetric(data, rule.metric).min;
            return Number.isFinite(value) && value <= rule.off;
        });
        if (!server.state.isDNS && dnsOn) await executeState({ execute: 'state.dns', value: true });
        else if (server.state.isDNS && dnsOff) await executeState({ execute: 'state.dns', value: false });
    }

    if (server.isProxy !== false) {
        const proxyOn = proxyPolicies.some(rule => {
            const value = telemetryMetric(data, rule.metric).max;
            return Number.isFinite(value) && value >= rule.on;
        });
        const proxyOff = proxyPolicies.length > 0 && proxyPolicies.every(rule => {
            const value = telemetryMetric(data, rule.metric).min;
            return Number.isFinite(value) && value <= rule.off;
        });
        if (!server.state.isProxy && proxyOn) await executeState({ execute: 'state.proxy', value: true });
        else if (server.state.isProxy && proxyOff) await executeState({ execute: 'state.proxy', value: false });
    }
}

/**
 * Registers process signal handlers (SIGINT, SIGTERM, SIGBREAK) and primary/worker IPC event bindings.
 */
function setupSignalHandlers() {
    if (server?.isPrimary) {
        ['SIGINT', 'SIGTERM', 'SIGBREAK'].forEach((signal) => {
            process.on(signal, () => {
                console.log(`\n[@cocreate/cluster] [PRIMARY] Received ${signal}. Orchestrating graceful shutdown...`);
                triggerGlobalShutdown(signal);
            });
        });
    } else {
        ['SIGINT', 'SIGTERM', 'SIGBREAK'].forEach((signal) => {
            process.on(signal, async () => {
                console.log(`\n[@cocreate/cluster] [WORKER ${server?.workerId}] Received ${signal}. Draining local connections...`);
                await shutdownWorker(signal);
            });
        });

        server?.on('shutdown', async () => {
            console.log(`[@cocreate/cluster] [WORKER ${server?.workerId}] Instructed by primary to shutdown. Draining...`);
            await shutdownWorker('PRIMARY_SHUTDOWN');
        });
    }
}

const stateOperations = new Set(['cordon', 'shed', 'drain', 'dns', 'proxy', 'restart', 'reboot', 'shutdown']);

async function executeState(payload = {}, options = {}) {
    const [moduleName, operation] = String(payload.execute || '').split('.');
    if (moduleName !== 'state' || !stateOperations.has(operation))
        throw new Error(`Unknown State operation: ${payload.execute}`);

    const targetsCurrentContext = matchesDestination(payload.server, server.id) &&
        matchesDestination(payload.worker, server.workerId);
    if (!targetsCurrentContext) {
        if (typeof server.send === 'function') return server.send(payload);

        // The primary has no application Socket Server. Preserve its native
        // IPC path for controls addressed to one of its own worker processes.
        const targetsLocalWorker = matchesDestination(payload.server, server.id) &&
            payload.worker !== undefined && !matchesDestination(payload.worker, server.workerId);
        if (server.isPrimary && targetsLocalWorker && typeof server.ipcSend === 'function') {
            return server.ipcSend({ ...payload, execute: operation });
        }
        throw new Error(`State destination is remote and server.send is unavailable: ${payload.execute}`);
    }

    const internalCall = options.internalCall === true;
    switch (operation) {
        case 'cordon': return cordon(payload, internalCall);
        case 'shed': return shed(payload, internalCall);
        case 'drain': return drain(payload, internalCall);
        case 'dns': return dns(payload, internalCall);
        case 'proxy': return proxy(payload, internalCall);
        case 'restart': return restart(payload, true);
        case 'reboot': return reboot(payload, true);
        case 'shutdown':
            return server.isPrimary ? shutdown(payload, true) : shutdownWorker('STATE_SHUTDOWN');
    }
}

function bindLegacyStateEvent(event, options = {}) {
    server.on(event, payload => executeState({ ...payload, execute: `state.${event}` }, options));
}

/**
 * Formats a CRUD update payload targeting the server document in the database.
 * 
 * @param {Object} [data={}] - Specific properties to update on the server document
 * @returns {Object} Database payload object
 */
export function getServerObject(data = {}) {
    return {
        execute: 'db.object.update',
        array: 'servers',
        object: {
            ...data,
            uuid: server.id
        },
        upsert: true,
        broadcast: true,
        organizationId: server.organizationId,
        host: server.host
    };
}

const wait = (milliseconds) => new Promise((resolve) =>
    setTimeout(resolve, milliseconds)
);

async function persistLifecycle(payload, attempts = 5) {
    let lastError;

    for (let attempt = 1; attempt <= attempts; attempt++) {
        try {
            const response = await server.db.execute(payload);
            const errors = Array.isArray(response?.error)
                ? response.error
                : response?.error
                    ? [response.error]
                    : [];

            if (!errors.length) {
                if (response?.success && payload.broadcast && typeof server.send === 'function') {
                    void Promise.resolve().then(() => server.send({ ...response, execute: 'db.object.update' }))
                        .catch(error => console.error('[@cocreate/cluster] Unable to broadcast server state:', error.message));
                }
                if (server.manager?.organizationId) {
                    try {
                        const { uuid, ...object } = payload.object;
                        await server.manager.send({
                            ...payload, execute: 'db.object.update', object,
                            filter: { query: serverQuery(server.id), limit: 1 }
                        }, { timeoutMs: 3000 });
                    }
                    catch { console.error('[@cocreate/cluster] Unable to mirror server state to its manager.'); }
                }
                return response;
            }
            lastError = new Error(errors
                .map((error) => error?.message || String(error))
                .join('; '));
        } catch (error) {
            lastError = error;
        }

        if (attempt < attempts) await wait(250 * (2 ** (attempt - 1)));
    }

    console.error(
        `[@cocreate/cluster] Failed to persist lifecycle state after ${attempts} attempts:`,
        lastError?.message || lastError
    );
    return null;
}

/**
 * Synchronizes process status and active cluster state flags to the database server object.
 * 
 * @param {string} [overrideStatus] - Optional status override (e.g. 'stopped', 'restarting')
 */
export async function save(overrideStatus) {
    if (server?.db) {
        const current = await server.db.execute({
            execute: 'db.object.read',
            array: 'servers',
            filter: { query: serverQuery(server.id), limit: 1 },
            organizationId: server.organizationId,
            host: server.host
        });
        if (current.success === false || !Array.isArray(current.object) ||
            (Array.isArray(current.error) ? current.error.length : current.error)) {
            throw new Error('Unable to read server status before saving state.');
        }
        const primary = current.object?.[0]?.primary;
        const recoveringMeshFailure = primary?.status === 'failed' && primary.failure?.source === 'mesh' &&
            server.isPrimary && !server.state?.isShuttingDown && (!overrideStatus || overrideStatus === 'running');
        if (primary?.status === 'terminating' || (primary?.status === 'failed' && !recoveringMeshFailure)) return;
    }
    if (server?.isPrimary) {
        const primaryStatus = overrideStatus || (server.state?.isShuttingDown ? 'stopped' : 'running');
        const isPrimaryStopped = primaryStatus === 'stopped';

        const payloadData = {
            ip: server.ip,
            host: server.host,
            // Keep configured capability flags separate from dynamic State.
            ...(server.isDNS !== undefined && { isDNS: server.isDNS }),
            ...(server.isProxy !== undefined && { isProxy: server.isProxy }),
            state: {
                isDNS: Boolean(server.state?.isDNS),
                isProxy: Boolean(server.state?.isProxy)
            },
            status: (server.state?.status || 'RUNNING').toLowerCase(), // OS level status: 'running', 'rebooting', 'stopped'
            totalWorkers: server.workers.size,
            deployment: server.deployment,
            primary: isPrimaryStopped ? {
                pid: null,
                status: 'stopped'
            } : {
                pid: process.pid,
                status: primaryStatus
            }
        };

        // If running in single-process mode, also record worker1 state in DB
        if (server.isWorker) {
            payloadData.worker1 = isPrimaryStopped ? {
                pid: null,
                status: 'stopped',
                isCordoned: false,
                isShedding: false,
                isDraining: false
            } : {
                pid: process.pid,
                status: primaryStatus,
                isCordoned: server.state?.isCordon || server.state?.isCordoned || false,
                isShedding: server.state?.isShedding || false,
                isDraining: server.state?.isDraining || false
            };
        }

        const payload = getServerObject(payloadData);

        if (server.db) return await persistLifecycle(payload);
    } else if (server) {
        const dbStatus = overrideStatus || (server.state?.isShuttingDown ? 'stopped' : 'running');
        const isStopped = dbStatus === 'stopped';

        const payload = getServerObject({
            [`worker${server.workerId}`]: isStopped ? {
                pid: null,
                status: 'stopped',
                isCordoned: false,
                isShedding: false,
                isDraining: false
            } : {
                pid: process.pid,
                status: dbStatus,
                isCordoned: server.state?.isCordon || server.state?.isCordoned || false,
                isShedding: server.state?.isShedding || false,
                isDraining: server.state?.isDraining || false
            }
        });

        if (server.db) return await persistLifecycle(payload);
    }
}

/**
 * Sets process cordon flag and opens/closes listener sockets on worker instances.
 * 
 * @param {boolean|Object} [value=true] - Cordon state toggle value
 * @param {boolean} [internalCall=false] - Flag indicating internal cascade call
 */
export async function cordon(value = true, internalCall = false) {
    const isCordon = typeof value === 'boolean' ? value : (value && value.value !== undefined ? Boolean(value.value) : true);
    
    // Prevent un-cordoning if a higher operational state is active
    if (!isCordon && (server?.state?.isShedding || server?.state?.isDraining || server?.state?.isShuttingDown)) {
        console.warn(`[@cocreate/cluster] Blocked un-cordon request. Active states: isShedding=${server?.state?.isShedding}, isDraining=${server?.state?.isDraining}, isShuttingDown=${server?.state?.isShuttingDown}`);
        return;
    }

    if (server?.state?.isCordon === isCordon) return;
    if (server?.state) {
        server.state.isCordon = isCordon;
    }

    if (server.isWorker) {
        if (isCordon) {
            await server.closeEdgeListeners();
        } else {
            await server.restoreEdgeListeners();
        }
        if (!server.isPrimary && (server.ipcSend || server.send)) {
            (server.ipcSend || server.send)({ execute: 'worker_state_change', isCordoned: isCordon });
        }
    }
    if (server.isPrimary) evaluatePrimaryFallback();

    if (server.isPrimary && !internalCall) {
        await save();
    }
    
    const processLabel = server.isPrimary ? `[PRIMARY] (${process.pid})` : `[WORKER] ${process.pid} (ID: ${server.workerId})`;
    console.log(`[@cocreate/cluster] ${processLabel} isCordon updated to: ${server?.state?.isCordon}`);
}

/**
 * Manages traffic shedding for specific tenant organization IDs.
 * 
 * @param {boolean|Array|Object} arg - Shedding configuration or organization list
 * @param {boolean} [internalCall=false] - Flag indicating internal cascade call
 */
export async function shed(arg, internalCall = false) {
    let organizations = [];
    let isShedding = false;

    if (arg === false || (arg && arg.organizations === false)) {
        isShedding = false;
    } else if (arg && arg.organizations !== undefined) {
        organizations = Array.isArray(arg.organizations) ? arg.organizations : [arg.organizations];
        isShedding = organizations.length > 0;
    } else if (arg) {
        organizations = Array.isArray(arg) ? arg : (typeof arg === 'string' ? [arg] : []);
        isShedding = organizations.length > 0;
    }

    // Prevent un-shedding if drain or shutdown is active
    if (!isShedding && (server?.state?.isDraining || server?.state?.isShuttingDown)) {
        console.warn(`[@cocreate/cluster] Blocked un-shed request while drain or shutdown is active.`);
        return;
    }

    if (server?.state?.isShedding === isShedding && organizations.length === 0) return;

    if (server?.state) {
        server.state.isShedding = isShedding;
        server.state.sheddingOrgs = new Set(organizations);
    }

    if (isShedding) {
        await cordon(true, true);
        if (server.isWorker && organizations.length > 0 && server.socket) {
            console.log(`[@cocreate/cluster] Selective eviction of org IDs:`, organizations);
            server.socket.destroyOrganizations(organizations);
        }
    } else {
        await cordon(false, true);
    }

    if (server.isWorker && !server.isPrimary && (server.ipcSend || server.send)) {
        (server.ipcSend || server.send)({ execute: 'worker_state_change', isShedding: server?.state?.isShedding });
    }

    if (server.isPrimary && !internalCall) {
        await save();
    }

    const processLabel = server.isPrimary ? `Primary (${process.pid})` : `Worker ${process.pid} (ID: ${server.workerId})`;
    console.log(`[@cocreate/cluster] ${processLabel} isShedding updated to: ${server?.state?.isShedding}`);
}

/**
 * Drains active WebSocket connections and cordons process from accepting new requests.
 * 
 * @param {boolean|Object} [value=true] - Drain state toggle value
 * @param {boolean} [internalCall=false] - Flag indicating internal cascade call
 */
export async function drain(value = true, internalCall = false) {
    const isDraining = typeof value === 'boolean' ? value : (value && value.value !== undefined ? Boolean(value.value) : true);

    // Prevent un-draining if shutdown is active
    if (!isDraining && server?.state?.isShuttingDown) {
        console.warn(`[@cocreate/cluster] Blocked un-drain request while shutdown is active.`);
        return;
    }

    if (server?.state?.isDraining === isDraining) return;

    if (server?.state) {
        server.state.isDraining = isDraining;
    }

    if (isDraining) {
        await cordon(true, true);
        if (server.isWorker && server.socket) {
            console.log(`[@cocreate/cluster] Worker drain triggered. Purging websocket connections.`);
            server.socket.destroyAll();
        }
    } else {
        await cordon(false, true);
    }

    if (server.isWorker && !server.isPrimary && (server.ipcSend || server.send)) {
        (server.ipcSend || server.send)({ execute: 'worker_state_change', isDraining: server?.state?.isDraining });
    }

    if (server.isPrimary && !internalCall) {
        await save();
    }

    const processLabel = server.isPrimary ? `Primary (${process.pid})` : `Worker ${process.pid} (ID: ${server.workerId})`;
    console.log(`[@cocreate/cluster] ${processLabel} isDraining updated to: ${server?.state?.isDraining}`);
}

/** Proxies newly accepted TCP connections to peers while preserving active streams. */
export async function proxy(value = true, internalCall = false) {
    const isProxy = typeof value === 'boolean'
        ? value
        : Boolean(value && value.value !== undefined ? value.value : true);
    if (isProxy && server?.isProxy === false) return;
    if (!server?.state || server.state.isProxy === isProxy) return;
    server.state.isProxy = isProxy;
    if (!internalCall && (server.ipcSend || server.send)) {
        await (server.ipcSend || server.send)({ execute: 'proxy', value: isProxy, broadcast: true });
    }
    // The primary publishes dynamic state separately from configuration after
    // worker telemetry has propagated through the normal IPC event.
    if (server.isPrimary) await save();
}

/** Marks this node as DNS-only for routing, while preserving configured intent. */
export async function dns(value = true, internalCall = false) {
    const isDNS = typeof value === 'boolean'
        ? value
        : Boolean(value && value.value !== undefined ? value.value : true);
    if (isDNS && server?.isDNS === false) return;
    if (!server?.state || server.state.isDNS === isDNS) return;
    server.state.isDNS = isDNS;
    if (!internalCall && (server.ipcSend || server.send)) {
        await (server.ipcSend || server.send)({ execute: 'dns', value: isDNS, broadcast: true });
    }
    if (server.isPrimary) await save();
}

/**
 * Triggers a process restart across primary or worker processes.
 * 
 * @param {Object} [payload={}] - Payload options
 * @param {boolean} [fromEvent=false] - Event trigger flag
 */
export async function restart(payload = {}, fromEvent = false) {
    if (!fromEvent) {
        const sendPayload = (payload && typeof payload === 'object') ? payload : {};
        sendPayload.execute = 'restart';
        if (server.ipcSend || server.send) (server.ipcSend || server.send)(sendPayload);
        return;
    }

    if (server.isPrimary) {
        if (payload && (payload.isPrimary || payload.primary)) {
            console.log(`[@cocreate/cluster] [PRIMARY] App restart commanded. Triggering global graceful shutdown...`);
            triggerGlobalShutdown('API_RESTART');
        }
    } else {
        if (payload && (payload.isPrimary || payload.primary)) return;

        console.log(`[@cocreate/cluster] [WORKER ${server.workerId}] Restart triggered. Commencing drain...`);
        await save('restarting');
        await shutdownWorker('API_RESTART');
    }
}

/**
 * Triggers an OS kernel reboot sequence on the primary node.
 * 
 * @param {Object} [payload={}] - Payload options
 * @param {boolean} [fromEvent=false] - Event trigger flag
 */
export function reboot(payload = {}, fromEvent = false) {
    if (!fromEvent) {
        const sendPayload = (payload && typeof payload === 'object') ? payload : {};
        sendPayload.execute = 'reboot';
        if (!server.isPrimary) sendPayload.primary = true;
        if (server.ipcSend || server.send) (server.ipcSend || server.send)(sendPayload);
        return;
    }

    if (!server.isPrimary) return;

    console.log(`[@cocreate/cluster] [PRIMARY] OS Reboot requested. Commencing graceful shutdown before kernel reboot...`);
    if (server.state) server.state.status = 'REBOOTING';
    
    if (server.cluster) {
        server.cluster.send({ execute: 'mesh.node_status_update', serverId: server.id, broadcast: true, status: 'REBOOTING' });
    }
    save();

    triggerGlobalShutdown('OS_REBOOT', () => {
        console.log(`[@cocreate/cluster] [PRIMARY] Executing OS Reboot: sudo reboot`);
        exec('sudo reboot', (err) => {
            if (err) {
                console.error("[@cocreate/cluster] Failed to execute sudo reboot:", err.message);
                process.exit(1);
            }
        });
    });
}

/**
 * Triggers an OS poweroff sequence on the primary node.
 * 
 * @param {Object} [payload={}] - Payload options
 * @param {boolean} [fromEvent=false] - Event trigger flag
 */
export function shutdown(payload = {}, fromEvent = false) {
    if (!fromEvent) {
        const sendPayload = (payload && typeof payload === 'object') ? payload : {};
        sendPayload.execute = 'shutdown';
        if (!server.isPrimary) sendPayload.primary = true;
        if (server.ipcSend || server.send) (server.ipcSend || server.send)(sendPayload);
        return;
    }

    if (!server.isPrimary) return;

    console.log(`[@cocreate/cluster] [PRIMARY] OS Shutdown requested. Commencing graceful shutdown before VM poweroff...`);
    if (server.state) server.state.status = 'STOPPED';

    triggerGlobalShutdown('OS_SHUTDOWN', () => {
        console.log(`[@cocreate/cluster] [PRIMARY] Executing OS Poweroff: sudo poweroff`);
        exec('sudo poweroff', (err) => {
            if (err) {
                console.error("[@cocreate/cluster] Failed to execute sudo poweroff:", err.message);
                process.exit(1);
            }
        });
    });
}

/**
 * Orchestrates global cluster shutdown sequence across workers and mesh nodes.
 * 
 * @param {string} reason - Cause for shutdown sequence initiation
 * @param {Function} [completionCallback] - Completion callback function
 */
export async function triggerGlobalShutdown(reason, completionCallback) {
    if (!server.isPrimary || server.state?.isShuttingDown) return;
    const shutdownDeadline = Date.now() + stateConfig.shutdownTimeoutMs;

    console.log(`\n[@cocreate/cluster] [PRIMARY] Commencing Global Shutdown Sequence (Reason: ${reason})...`);
    
    if (server.state) {
        server.state.isShuttingDown = true;
        server.state.shutdownCompletionCallback = completionCallback;

        // Update top-level status only if this is an explicit OS-level reboot or poweroff
        if (reason === 'OS_SHUTDOWN') {
            server.state.status = 'STOPPED';
        } else if (reason === 'OS_REBOOT') {
            server.state.status = 'REBOOTING';
        }
    }

    // Publish stopped state unless the server already has a failed/terminating outcome.
    await save('stopped');

    // Step 1: Execute primary drain
    await drain(true, true);

    // Step 2: Notify mesh cluster
    if (server.cluster) {
        server.cluster.send({
            execute: 'mesh.node_status_update',
            serverId: server.id,
            broadcast: true,
            status: (server.state?.status || 'STOPPED').toLowerCase(),
            reason: reason
        });
        
        setTimeout(() => {
            if (server.cluster && typeof server.cluster.close === 'function') {
                server.cluster.close(reason);
            }
            if (server.state) server.state.isMeshClosed = true;
            console.log("[@cocreate/cluster] [PRIMARY] Mesh closed successfully.");
        }, stateConfig.meshCloseDelayMs);
    }

    let finalizing;
    const finalizeShutdown = () => {
        if (finalizing) return finalizing;
        finalizing = (async () => {
            if (server.state?.primaryShutdownTimeout) {
                clearTimeout(server.state.primaryShutdownTimeout);
                server.state.primaryShutdownTimeout = null;
            }
            // In single-process mode consumers such as AI live on the primary.
            if (server.isWorker) await runShutdownHandlers(reason);
            const remaining = shutdownDeadline - Date.now();
            if (remaining > 0) {
                try { await server.repository?.stop(reason, { timeoutMs: remaining }); }
                catch { console.error('[@cocreate/cluster] Repository shutdown checkpoint failed or timed out.'); }
            }
            await save('stopped');
        })();
        return finalizing;
    };

    if (server.state) server.state.finalizeShutdown = finalizeShutdown;

    // Step 3: Safety timeout
    if (server.state) {
        server.state.primaryShutdownTimeout = setTimeout(async () => {
            console.error(`[@cocreate/cluster] [PRIMARY] Shutdown Timeout exceeded (${stateConfig.shutdownTimeoutMs / 1000}s). Forcing process exit.`);
            await finalizeShutdown();
            if (typeof completionCallback === 'function') completionCallback();
            else process.exit(1);
        }, stateConfig.shutdownTimeoutMs);
    }

    // Step 4: Command worker processes to shut down
    if (server.ipcSend || server.send) {
        try {
        await (server.ipcSend || server.send)({ execute: 'shutdown', broadcast: true });
        } catch (error) {
            console.error('[@cocreate/cluster] Failed to dispatch worker shutdown:', error.message);
        }
    }
    
    if (server.workers && server.workers.size === 0) {
        console.log("[@cocreate/cluster] [PRIMARY] No active workers detected. Concluding shutdown.");
        await finalizeShutdown();
        if (typeof completionCallback === 'function') setTimeout(completionCallback, 1000);
        else setTimeout(() => process.exit(0), 1000);
    }
}

/**
 * Evaluates active worker states and activates/deactivates emergency primary fallback HTTP server.
 */
export function evaluatePrimaryFallback() {
    if (!server?.isPrimary) return;
    if (server.isWorker) {
        closeFallbackServers();
        return;
    }
    if (server.state?.isShuttingDown) {
        closeFallbackServers();
        return;
    }

    const workersList = server.workers ? Array.from(server.workers.values()) : [];
    const allWorkersDown = workersList.length === 0 || workersList.every(w => w.isListening === false);
    const isCordoned = Boolean(server.state?.isCordon || server.state?.isCordoned);

    if (allWorkersDown || isCordoned) {
        if (!fallbackServers.size) {
            const ports = server.config.get('ports') || {};
            const BIND_IP = process.env.BIND_IP || server.bindIp || '0.0.0.0';

            const handleFallback = (req, res) => {
                res.writeHead(503, {
                    "Content-Type": "text/plain",
                    "Retry-After": "5"
                });
                res.end("Service Unavailable: All workers cordoned or inactive");
            };
            
            const configured = new Map([
                [Number(ports.http ?? 80), false],
                [Number(ports.https ?? 443), true]
            ]);
            for (const [port, secure] of configured) {
                if (secure && (!server.tls || typeof server.tls.createHttpsOptions !== 'function')) continue;
                const listener = secure
                    ? Https.createServer(server.tls.createHttpsOptions(server), handleFallback)
                    : Http.createServer(handleFallback);
                fallbackServers.set(port, listener);
                listener.listen(port, BIND_IP);
            }
            
            console.log(`[@cocreate/cluster] [PRIMARY] All workers cordoned/down. Primary fallback active (500 mode).`);
        }
    } else {
        if (fallbackServers.size) {
            closeFallbackServers();
            console.log(`[@cocreate/cluster] [PRIMARY] Workers active. Deactivating Primary fallback.`);
        }
    }
}

/** Applies worker listener readiness reported through the normal IPC route. */
async function handleWorkerListening(payload) {
    if (!server?.isPrimary) return;
    const worker = server.workers?.setListening(payload.workerId, payload.state);
    if (!worker) return;

    evaluatePrimaryFallback();
    const workersReady = server.workers.size > 0 &&
        [...server.workers.values()].every(item => item.isListening);
    if (!workersReady) return;

    try {
        await save('running');
        await server.repository?.publish();
    } catch (error) {
        console.error(
            '[@cocreate/cluster] Failed to publish primary readiness or initial repository data:',
            error.message
        );
    }
}

/**
 * Initializes the StateManager service.
 * 
 * @param {Object} serverInstance - Core server instance
 * @returns {Promise<Object>} State object containing initial state flags, configuration, and control methods
 */
export async function init(serverInstance) {
    server = serverInstance;

    await loadStateConfig();
    setupSignalHandlers();

    for (const operation of ['cordon', 'shed', 'drain']) bindLegacyStateEvent(operation);
    for (const operation of ['proxy', 'dns', 'restart']) bindLegacyStateEvent(operation, { internalCall: true });
    if (server.isPrimary) {
        bindLegacyStateEvent('reboot', { internalCall: true });
        bindLegacyStateEvent('shutdown', { internalCall: true });
    }
    if (server.isWorker) {
        server.on('telemetry', payload => {
            applyTelemetryState(payload?.data || payload).catch(error => {
                console.error('[@cocreate/cluster] Failed to apply telemetry state policy:', error.message);
            });
        });
    }
    server.on('worker.listening', handleWorkerListening);

    return {
        config: stateConfig,
        status: 'RUNNING',
        isCordon: false,
        get isCordoned() { return this.isCordon; },
        set isCordoned(val) { this.isCordon = val; },
        isShedding: false,
        isDraining: false,
        isShuttingDown: false,
        isDNS: false,
        isProxy: false,
        sheddingOrgs: new Set(),
        execute: executeState,
        getServerObject,
        save,
        cordon,
        shed,
        drain,
        dns,
        proxy,
        restart,
        reboot,
        shutdown,
        triggerGlobalShutdown,
        evaluatePrimaryFallback
    };
}

export default {
    init
};
