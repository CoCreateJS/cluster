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

import { on as sharedOn, once as sharedOnce, off as sharedOff, emit as sharedEmit } from '@cocreate/events/core';
import dgram from 'node:dgram';
import os from 'node:os';
import { SocketMesh, IPC } from './send/index.js';
import { uuid, getClientInfo, serverQuery } from '@cocreate/utils';
import getDeployment from './getDeployment.js';
import Manager from './manager.js';
import Fetch from '@cocreate/fetch';
import State, { loadStateConfig } from './state.js';
import ApiKey from './apikey.js';
import OAuth from './oauth.js';

function nativeServers(registry) {
    return Object.entries(registry || {})
        .filter(([key, value]) => /^\d+$/.test(key) && value && typeof value.listen === 'function')
        .map(([key, listener]) => [Number(key), listener]);
}

function closeListener(listener, onClosing, signal) {
    return new Promise((resolve, reject) => {
        let settled = false;
        const finish = error => {
            if (settled) return;
            settled = true;
            error ? reject(error) : resolve();
        };
        let result;
        try {
            result = listener.close(finish, { signal });
        } catch (error) {
            finish(error);
            return;
        }
        onClosing?.();
        if (result && typeof result.then === 'function') result.then(() => finish(), finish);
        else if (listener.close.length === 0) finish();
    });
}
import Repository from './repository/index.js';
import Workers from './workers.js';

const optionalBoolean = value => value === undefined
    ? undefined
    : value === true || value === 'true';

function getRouteAddress(type, host) {
    return new Promise(resolve => {
        const socket = dgram.createSocket(type);
        const finish = address => {
            socket.off('error', onError);
            try { socket.close(); } catch {}
            resolve(address);
        };
        const onError = () => finish(null);
        socket.once('error', onError);
        try {
            socket.connect(53, host, () => {
                const { address } = socket.address();
                finish(address === '::' || address === '0.0.0.0' ? null : address);
            });
        }
        catch { finish(null); }
    });
}

function getUnambiguousLocalIP() {
    const addresses = Object.values(os.networkInterfaces()).flat()
        .filter(info => !info.internal &&
            (info.family === 'IPv4' || info.family === 4 ||
                (info.family === 'IPv6' || info.family === 6) &&
                !info.address.toLowerCase().startsWith('fe80:')))
        .map(info => info.address);
    return new Set(addresses).size === 1 ? addresses[0] : null;
}

export { Workers as ClusterManager } from './workers.js';

/**
 * CoCreateServer orchestrates socket handling, API endpoint dispatching,
 * SSL certificates with SNI support, and mesh cluster synchronization.
 * @public
 * @environment server
 */
export class CoCreateServer {
    constructor() {
        this.id = process.env.serverId || null;
        this.bindIp = process.env.SERVER_BIND_IP || null;
        this.isInitialized = false;
        if (process.env.SERVER_IS_DNS !== undefined)
            this.isDNS = optionalBoolean(process.env.SERVER_IS_DNS);
        if (process.env.SERVER_IS_PROXY !== undefined)
            this.isProxy = optionalBoolean(process.env.SERVER_IS_PROXY);
        this.fetch = Fetch;
        this.responseListeners = new Map();

        // The local worker collection also owns its process lifecycle.
        this.workers = new Workers(this);
        this.cluster = new SocketMesh(this);

        // Directly bind cluster instance properties to parent server instance
        this.isPrimary = this.workers.isPrimary;
        this.isWorker = this.workers.isWorker;

        this.send = IPC.init(this, this.workers.pendingPromises);
    }

    async resolveBindIP() {
        if (this.bindIp) return this.bindIp;
        this.bindIp = await getRouteAddress('udp4', '1.1.1.1') ||
            await getRouteAddress('udp6', '2606:4700:4700::1111') ||
            getUnambiguousLocalIP();
        return this.bindIp;
    }

    /** Public event API delegates to the runtime shared event system. * @private
 * @environment server
 */
    on(event, listener) { sharedOn(event, listener); return this; }
    once(event, listener) { sharedOnce(event, listener); return this; }
    off(event, listener) { sharedOff(event, listener); return this; }
    emit(event, payload) { return sharedEmit(event, payload); }
    async emitAsync(event, payload) {
        const dispatchPayload = { ...payload, await: true };
        const result = await sharedEmit(event, dispatchPayload);
        return result === dispatchPayload ? payload : result;
    }


    async #closeEdgeListeners() {
        if (!this.isWorker) return Promise.resolve();
        this.udp?.cordon?.(true);
        await this.dns?.stop?.();
        const tcpListeners = nativeServers(this.tcp);
        const usingTcp = tcpListeners.length > 0;
        const listeners = [...(usingTcp ? tcpListeners : nativeServers(this.http)), ...nativeServers(this.quic)]
            .map(([, listener]) => listener)
            .filter(listener => listener.listening);
        if (!listeners.length) return Promise.resolve();
        const signal = this.state?.shutdownSignal;
        const closed = Promise.all(listeners.map(listener => closeListener(listener, () =>
            this.emit('edgeListenerClosing', { listener }), signal)));
        if (!usingTcp && this.isWorker && !this.isPrimary && process.connected && this.send) {
            return closed.then(() => this.send({ execute: 'worker.listening', state: false }));
        }
        return closed;
    }

    closeEdgeListeners() {
        return this.#closeEdgeListeners();
    }

    #restoreEdgeListeners() {
        const isCordoned = this.state?.isCordon || this.state?.isCordoned;
        if (!this.isWorker || this.state?.isDraining || isCordoned || this.state?.isShuttingDown) return;
        this.udp?.restore?.();
        return this.startEdgeListeners().catch(error => {
            console.error(`[@cocreate/${this.tcp ? 'tcp' : 'cluster'}] Failed to restore edge listeners:`, error.message);
        });
    }

    restoreEdgeListeners() {
        return this.#restoreEdgeListeners();
    }

    async startEdgeListeners() {
        const tcpListeners = nativeServers(this.tcp);
        const usingTcp = tcpListeners.length > 0;
        const registry = usingTcp ? this.tcp : this.http;
        const BIND_IP = process.env.BIND_IP || this.bindIp || '0.0.0.0';
        const listeners = [...(usingTcp ? tcpListeners : nativeServers(registry)), ...nativeServers(this.quic)]
            .filter(([, listener]) => !listener.managedByDns);
        if (!listeners.length && !this.dns) throw new Error('No HTTP or TCP server instances have been created.');
        await this.dns?.start?.();
        await Promise.all(listeners.map(async ([port, listener]) => {
            if (listener.listening) return;
            try {
                await new Promise((resolve, reject) => {
                    const onError = error => {
                        listener.off('listening', onListening);
                        reject(error);
                    };
                    const onListening = () => {
                        listener.off('error', onError);
                        resolve();
                    };
                    listener.once('error', onError);
                    listener.once('listening', onListening);
                    listener.listen(port, listener.options?.address || BIND_IP);
                });
            } catch (error) {
                if (!listener.optional) throw error;
                console.error(`[@cocreate/cluster] Optional QUIC listener on ${port} is unavailable:`, error.message);
            }
        }));
        if (!usingTcp && this.isWorker && !this.isPrimary && process.connected && this.send) {
            await this.send({ execute: 'worker.listening', state: true });
        }
        return registry;
    }

    async init() {
        if (this.isInitialized) {
            return this;
        }

        this.isInitialized = true;

        const config = await this.config.prompt({
            'organizationId': '',
            'host': '',
            'serverId': '',
            'clusterId': '',
            'isDNS': this.isDNS,
            'isProxy': this.isProxy
        });

        const configuredDNS = config.isDNS ?? this.config.get('isDNS');
        const configuredProxy = config.isProxy ?? this.config.get('isProxy');
        if (configuredDNS !== undefined && configuredDNS !== null) this.isDNS = optionalBoolean(configuredDNS);
        if (configuredProxy !== undefined && configuredProxy !== null) this.isProxy = optionalBoolean(configuredProxy);

        this.organizationId = this.organizationId || config.organizationId || null;
        this.host = config.host || null;
        this.cluster_id = this.cluster_id || config.clusterId || null;

        // Resolve both process responsibilities before initializing modules or forking.
        this.workers.configureWorkers(this.config.get('workers'));
        this.isPrimary = this.workers.isPrimary;
        this.isWorker = this.workers.isWorker;
        this.state = await State.init(this);

        if (this.isPrimary) {
            if (config.serverId) {
                this.id = config.serverId;
            } else {
                this.id = process.env.serverId || this.id || uuid();
                await this.config.prompt({ serverId: { value: this.id } });
                console.log(`[@cocreate/cluster] [PRIMARY] Generated & persisted new Server ID: ${this.id}`);
            }
            process.env.serverId = this.id || "";
        } else {
            this.id = process.env.serverId;
        }

        let persistedServer;
        if (this.isPrimary) {
            const response = await this.db.execute({
                execute: 'db.object.read', array: 'servers',
                filter: { query: serverQuery(this.id), limit: 1 },
                organizationId: this.organizationId, host: this.host
            });
            if (!response || response.success === false ||
                (Array.isArray(response.error) ? response.error.length : response.error) ||
                !Array.isArray(response.object)) {
                throw new Error('Unable to read the saved server deployment.');
            }
            persistedServer = response.object[0];
        }
        try {
            await ApiKey.init(this);
        } catch {
            console.error('[@cocreate/cluster] Unable to initialize the node organization API key.');
        }
        await Manager.init(this);
        if (!this.isPrimary) await this.cluster.init(this);

        if (this.isPrimary) {
            console.log(`[@cocreate/cluster] [PRIMARY] Orchestrator running with PID: ${process.pid} (Server ID: ${this.id})`);
            const location = await getClientInfo();
            this.ip = location.ip;
            await this.resolveBindIP();
            this.deployment = await getDeployment(this.id, {
                ...persistedServer?.deployment,
                ...this.deployment,
                location: { ...persistedServer?.deployment?.location, ...location }
            });
            await this.cluster.init(this);

            // Reset logs array for a fresh logging session on primary startup
            await this.db.execute(this.state.getServerObject({ logs: [] }));

            // Replace the persisted worker profile before the new workers start.
            const initialWorkerStates = this.workers.initialState(persistedServer);
            const workerResponse = await this.db.execute(this.state.getServerObject(initialWorkerStates));
            if (workerResponse?.error?.length || (workerResponse?.error && !Array.isArray(workerResponse.error)))
                console.warn('[@cocreate/cluster] Could not update the worker profile:', workerResponse.error);
            await this.state.save('running');

            this.repository = await Repository.init(this);

            if (await this.workers.setupPrimaryCluster()) {
                return this;
            }
        }

        this.isWorker = this.workers.isWorker;

        if (this.isWorker) {
            this.workerId = this.workers.workerId;
            await loadStateConfig();

            if (!this.isPrimary) {
                console.log(`[@cocreate/cluster] [WORKER ${this.workerId}] running with PID: ${process.pid} (Server ID: ${this.id})`);
            }

            if (!this.ip) {
                this.ip = process.env.SERVER_IP || (await getClientInfo()).ip;
            }

            if (!this.deployment) {
                try {
                    this.deployment = process.env.SERVER_DEPLOYMENT
                        ? JSON.parse(process.env.SERVER_DEPLOYMENT)
                        : await getDeployment(this.id);
                } catch (error) {
                    this.deployment = await getDeployment(this.id);
                }
            }
            if (!this.deployment.location) {
                this.deployment.location = await getClientInfo(this.id);
            }

            this.oauth = await OAuth.init(this);
            this.socket?.attach();
            if (!this.state?.isCordon && !this.state?.isCordoned && !this.state?.isDraining && !this.state?.isShuttingDown) {
                await this.startEdgeListeners();
            }

            // Publish worker active running state object to DB upon creation/startup
            await this.state.save('running');
        }

        if (this.isPrimary) {
            try { await this.repository?.publish(); }
            catch { console.error('[@cocreate/cluster] Initial repository publication failed; inspect its reservation and retry on a later startup.'); }
        }

        return this;
    }

}

export default new CoCreateServer();

/**
 *
 * @name default
 * @kind member
 * @public
 * @environment server
 */

/**
 * A secure, stateless, clustered headless server built for high-performance multi-tenancy, real-time collaboration, and sandboxed AST execution.
 *
 * @module server
 * @environment server
 */
