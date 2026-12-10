/********************************************************************************
 * Copyright (C) 2023 CoCreate and Contributors.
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

import cluster from 'node:cluster';
import { addAwareness } from '@cocreate/utils/awareness';
import { uuid } from '@cocreate/utils';
import { encode, decode } from '@cocreate/coson';
import {
    discoversDestinations, evaluateDestinations, hasDestinationExpression, hasRoutingAwareness,
    matchesDestination as includesTarget, matchingWorkers, normalizeDestinations, selectDestinations
} from './destinations.js';

const presenceEvents = ['orgConnected', 'orgDisconnected'];
const primaryControls = ['restart', 'reboot', 'shutdown'];
const workerControls = ['cordon', 'shed', 'drain'];
const missingId = value => value == null || value === '';
const matchesOriginWorker = (payload, workerId) => (payload.workerId ?? null) === (workerId ?? null);
const dynamicDestinations = payload =>
    hasDestinationExpression(payload.server) || hasDestinationExpression(payload.worker);
const deferredDelivery = payload =>
    dynamicDestinations(payload) || discoversDestinations(payload.server) || discoversDestinations(payload.worker);

function prepareEnvelope(payload) {
    payload.uuid ||= uuid();
    if (payload.broadcast === 'false') payload.broadcast = false;
}

const organizationDelivery = payload => Boolean(payload.organizationId &&
    !presenceEvents.includes(payload.execute) && !primaryControls.includes(payload.execute) &&
    !workerControls.includes(payload.execute));

/** IPC owns request/reply correlation; callers always receive the envelope. */
export function init(server, pendingPromises) {
    if (server.isPrimary && !cluster.isWorker && Object.keys(cluster.workers).length === 0) {
        cluster.setupPrimary({ ...cluster.settings, serialization: 'advanced' });
    }
    const organizationWorkers = server.organizationWorkers ||= new Map();

    server.flushIpc = async (timeoutMs = 0) => {
        const deadline = Date.now() + Math.max(0, Number(timeoutMs) || 0);
        while (pendingPromises.size) {
            const pending = [...pendingPromises.values()].map(entry => entry.promise).filter(Boolean);
            const remaining = deadline - Date.now();
            if (remaining <= 0 || pending.length === 0) break;
            let timer;
            const completed = await Promise.race([
                Promise.allSettled(pending).then(() => true),
                new Promise(resolve => { timer = setTimeout(() => resolve(false), remaining); })
            ]);
            clearTimeout(timer);
            if (!completed) break;
        }
        if (!pendingPromises.size) return true;
        const error = new Error('IPC requests did not settle before worker shutdown.');
        for (const [key, pending] of pendingPromises) {
            pendingPromises.delete(key);
            pending.reject(error);
        }
        return false;
    };

    function transportEnvelope(payload) { return encode(payload, { operators: false }); }

    function decodeEnvelope(payload) {
        if (payload instanceof Uint8Array) return decode(payload, { operators: false });
        if (payload instanceof ArrayBuffer) return decode(new Uint8Array(payload), { operators: false });
        if (ArrayBuffer.isView(payload)) {
            return decode(new Uint8Array(payload.buffer, payload.byteOffset, payload.byteLength), { operators: false });
        }
        throw new TypeError('IPC message must be a binary CoSON frame.');
    }

    function request(send, payload, key, workerId) {
        let resolve;
        let reject;
        const promise = new Promise((res, rej) => { resolve = res; reject = rej; });
        pendingPromises.set(key, { resolve, reject, workerId, promise });
        try { send(transportEnvelope(payload)); }
        catch (error) { pendingPromises.delete(key); reject(error); }
        return promise;
    }

    function resolveResponse(payload, key) {
        const pending = pendingPromises.get(key);
        pendingPromises.delete(key);
        // Late and duplicate replies are terminal, never executable events.
        pending?.resolve(payload);
    }

    function updateOrganizationWorker(payload) {
        const { organizationId, workerId, execute } = payload;
        const workers = organizationWorkers.get(organizationId) || new Set();
        const wasActive = workers.size > 0;
        if (execute === 'orgDisconnected') workers.delete(workerId);
        else workers.add(workerId);
        if (workers.size) organizationWorkers.set(organizationId, workers);
        else organizationWorkers.delete(organizationId);
        if (wasActive !== Boolean(workers.size)) {
            server.emit(workers.size ? 'orgConnected' : 'orgDisconnected', { organizationId });
        }
    }

    function deliverLocal(payload, executeLocally) {
        if (!includesTarget(payload.server, server.id) ||
            !includesTarget(payload.cluster, server.clusterId) ||
            !includesTarget(payload.worker, server.workerId)) return payload;
        const canExecute = executeLocally && payload.execute && (!server.isPrimary || payload.primary !== false);
        if (organizationDelivery(payload)) {
            const local = [];
            if (server.socket) {
                local.push(Promise.resolve().then(() => server.socket.send({ ...payload })));
            }
            const fromAnotherProcess = payload.serverId !== server.id || !matchesOriginWorker(payload, server.workerId);
            if (canExecute && fromAnotherProcess) {
                local.push(Promise.resolve().then(() => server.emitAsync(payload.execute, { ...payload })));
            }
            return Promise.all(local).then(() => payload);
        } else if (canExecute) {
            return server.emitAsync(payload.execute, payload);
        }
        return payload;
    }

    async function route(payload, fromWorker = false) {
        if (presenceEvents.includes(payload.execute)) {
            updateOrganizationWorker(payload);
            return payload;
        }
        const fromThisServer = payload.serverId === server.id;
        const deferred = fromWorker && fromThisServer && deferredDelivery(payload);
        const isCrudMethod = /\.(create|read|update|delete)$/.test(payload.execute);
        const isCrudMutation = /\.(create|update|delete)$/.test(payload.execute);
        if (isCrudMethod && Array.isArray(payload.awareness) && payload.success !== false && !payload.error &&
            fromThisServer && payload.workerId != null) {
            addAwareness(server.workers.awareness ||= new Map(), payload.organizationId, payload.awareness, payload.workerId);
        }
        if (dynamicDestinations(payload)) {
            if (!fromThisServer) return payload;
            payload = await evaluateDestinations(server, payload);
        }
        payload = normalizeDestinations(payload);
        if (discoversDestinations(payload.server)) {
            if (!fromThisServer) return payload;
            const organizationEligible = !organizationDelivery(payload) ||
                organizationWorkers.get(payload.organizationId)?.size || payload.organizationId === server.organizationId;
            const localEligible = organizationEligible && includesTarget(payload.cluster, server.clusterId) &&
                (!hasRoutingAwareness(payload) || matchingWorkers(server, payload).size);
            const localIds = localEligible ? [server.id] : [];
            const peers = payload.server === '' && localIds.length
                ? [] : await server.cluster?.getDestinationIds?.(payload) ?? [];
            payload = { ...payload, server: selectDestinations(payload.server, [...localIds, ...peers]) };
        }
        const targetsThisNode = includesTarget(payload.server, server.id) &&
            includesTarget(payload.cluster, server.clusterId);
        const targetsOtherNodes = payload.server === undefined || (payload.server !== null &&
            (Array.isArray(payload.server) ? payload.server : [payload.server])
                .some(id => String(id) !== String(server.id)));
        // Only the destination coordinator knows the eligible worker IDs.
        const meshPayload = payload;

        const discoverWorkers = discoversDestinations(payload.worker);
        const awarenessTargets = (discoverWorkers && hasRoutingAwareness(payload)) ||
            (payload.worker === undefined && isCrudMutation && Array.isArray(payload.awareness))
            ? matchingWorkers(server, payload) : undefined;
        const localReadResponse = fromWorker && fromThisServer && payload.workerId != null &&
            payload.worker === undefined && isCrudMethod && payload.execute.endsWith('.read');
        const organizationScoped = organizationDelivery(payload);
        const workerEligible = id => {
            const isOrigin = fromThisServer && matchesOriginWorker(payload, id);
            if (localReadResponse) return deferred && isOrigin;
            if (awarenessTargets && !awarenessTargets.has(id)) return false;
            if (organizationScoped) {
                return organizationWorkers.get(payload.organizationId)?.has(id) &&
                    (!isOrigin || (deferred && !discoverWorkers));
            }
            return payload.worker !== undefined || payload.broadcast;
        };
        const targetsWorkers = targetsThisNode && !(payload.primary === true && primaryControls.includes(payload.execute));
        const candidates = targetsWorkers
            ? [...server.workers.values()].filter(worker => workerEligible(worker.id)) : [];
        if (discoverWorkers) {
            const ids = candidates.filter(worker => (worker.process || worker).isConnected?.() !== false)
                .map(worker => worker.id);
            if (targetsWorkers && server.workerId != null && payload.primary !== false &&
                workerEligible(server.workerId)) ids.unshift(server.workerId);
            payload = { ...payload, worker: selectDestinations(payload.worker, ids) };
        }
        const workers = candidates.filter(worker => includesTarget(payload.worker, worker.id));
        // Queue local work so synchronous eviction cannot remove routes before dispatch.
        const local = Promise.resolve().then(() =>
            fromWorker && fromThisServer && payload.workerId === server.workerId
                ? payload : deliverLocal(payload, true));
        if (fromThisServer && targetsOtherNodes && meshPayload.worker !== null &&
            (meshPayload.organizationId || meshPayload.server !== undefined || meshPayload.cluster !== undefined)) {
            const delivery = server.cluster?.send?.(meshPayload);
            delivery?.catch?.(error => console.error('[@cocreate/cluster] Peer delivery failed:', error.message));
        }

        if ((payload.worker === undefined || workers.length) &&
            ['cordon', 'drain'].includes(payload.execute) && payload.value !== false) {
            const targeted = new Set(workers.map(worker => worker.id));
            const active = [...server.workers.values()].some(worker => !targeted.has(worker.id) &&
                worker.isListening && !worker.isCordoned && !worker.isDraining);
            if (!active) server.state.evaluatePrimaryFallback();
        }

        const replies = await Promise.all([local, ...workers.map(worker => {
            const process = worker.process || worker;
            const nativeId = process.id ?? worker.id;
            return request(message => process.send(message), payload, `${payload.uuid}:${nativeId}`, nativeId);
        })]);
        return replies.find(reply => reply.error || reply.success === false) || replies[1] || replies[0];
    }

    async function receive(payload, reply, worker) {
        payload = decodeEnvelope(payload);
        if (payload.response === true) {
            resolveResponse(payload, server.isPrimary ? `${payload.uuid}:${worker.id}` : payload.uuid);
            return;
        }
        prepareEnvelope(payload);

        // A worker exits as part of handling this command, so acknowledge
        // acceptance before invoking the shutdown listener that terminates it.
        if (!server.isPrimary && payload.execute === 'shutdown') {
            await reply(transportEnvelope({ ...payload, response: true, accepted: true }));
            try {
                await deliverLocal(payload, true);
            } catch (error) {
                console.error('[@cocreate/cluster] Worker shutdown handler failed:', error.message);
            }
            return;
        }

        let result;
        try {
            result = server.isPrimary ? await route(payload, true) : await deliverLocal(payload, true);
        } catch (error) {
            result = { ...payload, success: false, error: error.message };
        }
        reply(transportEnvelope({ ...result, response: true }));
    }

    for (const method of presenceEvents) {
        process.on(method, (organizationId, details = {}) => {
            const payload = { execute: method, organizationId, workerId: details.workerId ?? server.workerId };
            if (server.isPrimary) updateOrganizationWorker(payload);
            else (server.ipcSend || server.send)(payload).catch(error => {
                console.error(`[@cocreate/cluster] Failed to report ${method}:`, error.message);
            });
        });
    }
    if (server.isPrimary) {
        cluster.on('message', (worker, payload) =>
            receive(payload, reply => (worker.process || worker).send(reply), worker));
        cluster.on('exit', worker => {
            const id = [...server.workers.values()].find(record => record.process === worker)?.id ?? worker.id;
            for (const organizationId of organizationWorkers.keys()) {
                updateOrganizationWorker({ execute: 'orgDisconnected', organizationId, workerId: id });
            }
            for (const [key, pending] of pendingPromises) {
                if (pending.workerId === worker.id) {
                    pendingPromises.delete(key);
                    pending.reject(new Error(`Worker ${worker.id} exited before replying`));
                }
            }
        });
    } else {
        process.on('message', payload => receive(payload, reply => {
            if (payload.execute !== 'shutdown') return process.send(reply);
            return new Promise((resolve, reject) => {
                process.send(reply, error => error ? reject(error) : resolve());
            });
        }));
    }

    return function send(payload = {}) {
        prepareEnvelope(payload);
        const origin = Object.entries({ serverId: server.id, workerId: server.workerId, clusterId: server.clusterId });
        const originatedHere = missingId(payload.serverId) || (payload.serverId === server.id &&
            matchesOriginWorker(payload, server.workerId));
        if (originatedHere && origin.every(([field, id]) => missingId(payload[field]) || payload[field] === id)) {
            for (const [field, id] of origin) {
                if (missingId(payload[field]) && !missingId(id)) payload[field] = id;
            }
        }
        payload.status ||= 'sent';

        const responseListener = server.responseListeners?.get(payload.uuid);
        if (responseListener) {
            server.responseListeners.delete(payload.uuid);
            try { responseListener(payload); }
            catch (error) {
                console.error('[@cocreate/cluster] HTTP response listener failed:', error);
            }
        }

        if (payload.response === true) {
            if (server.isPrimary) {
                if (payload.workerId == null) resolveResponse(payload, payload.uuid);
                else {
                    const worker = server.workers.get(payload.workerId);
                    (worker.process || worker).send(transportEnvelope(payload));
                }
            } else process.send(transportEnvelope(payload));
            return Promise.resolve(payload);
        }
        if (server.isPrimary) return route(payload);
        const local = Promise.resolve().then(() => deferredDelivery(payload) ? payload : deliverLocal(payload, false));
        const response = request(message => process.send(message), payload, payload.uuid);
        return Promise.all([local, response]).then(([, envelope]) => envelope);
    };
}

export default { init };
