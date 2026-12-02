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

import { EventEmitter } from 'node:events';
import { SocketMesh as ServerMesh, IPC } from './send/index.js';
import Config from '@cocreate/config';
import { uuid, getClientInfo, serverQuery } from '@cocreate/utils';
import getDeployment from './getDeployment.js';
import Manager from './manager.js';
import Fetch from './fetch.js';
import http from './http.js';
import TCP from './tcp.js';
import State, { loadStateConfig } from './state.js';
import ApiKey from './apikey.js';
import OAuth from './oauth.js';
import Repository from './repository/index.js';
import Workers from './workers.js';

export { Workers as ClusterManager } from './workers.js';

/**
 * CoCreateServer orchestrates socket handling, API endpoint dispatching,
 * SSL certificates with SNI support, and mesh cluster synchronization.
 * @public
 * @environment server
 */
export class CoCreateServer {
    #emitter = new EventEmitter();
    #expressions = new EventEmitter();

    constructor() {
        this.id = process.env.SERVER_ID || null;
        this.isInitialized = false;
        this.fetch = Fetch;
        this.responseListeners = new Map();

        // Dynamic route registry (Map key: route path, value: request handler callback)
        this.routes = new Map();

        // The local worker collection also owns its process lifecycle.
        this.workers = new Workers(this);
        this.cluster = ServerMesh;

        // Directly bind cluster instance properties to parent server instance
        this.isPrimary = this.workers.isPrimary;
        this.isWorker = !this.isPrimary;

        this.send = IPC.init(this, this.workers.pendingPromises);
    }

    /** Public Event API delegates (keeps prototype clean from standard EventEmitter bloat)  * @private
 * @environment server
 */
    #eventEmitter(event) {
        return typeof event === 'string' && event.includes('$') ? this.#expressions : this.#emitter;
    }

    on(event, listener) { this.#eventEmitter(event).on(event, listener); return this; }
    once(event, listener) { this.#eventEmitter(event).once(event, listener); return this; }
    off(event, listener) { this.#eventEmitter(event).off(event, listener); return this; }
    emit(event, ...args) { return this.#eventEmitter(event).emit(event, ...args); }

    async emitMatching(event, payload) {
        const expressions = this.#expressions.eventNames();
        if (typeof event !== 'string' || !expressions.length) return [];
        return (await Promise.all(expressions.map(async expression => {
            // Evaluate invokes operators with its own context. Bind native string methods to the name.
            const node = new Proxy(Object(event), {
                get(target, key) {
                    const value = target[key];
                    return typeof value === 'function' ? value.bind(event) : value;
                }
            });
            const match = typeof this.evaluate === 'function'
                ? await this.evaluate({ executeAST: expression, node })
                : expression;
            if (match !== true && match !== event) return [];
            return Promise.all(this.#expressions.rawListeners(expression)
                .map(listener => listener.call(this.#expressions, payload)));
        }))).flat();
    }

    async emitAsync(event, payload) {
        const [exact, matched] = await Promise.all([
            Promise.all(this.#emitter.rawListeners(event)
                .map(listener => listener.call(this.#emitter, payload))),
            this.emitMatching(event, payload)
        ]);
        const replies = [...exact, ...matched];
        return replies.find(reply => reply?.uuid === payload.uuid) || payload;
    }


    #closeEdgeListeners() {
        if (this.isPrimary) return;
        this.tcp?.close();
    }

    closeEdgeListeners() {
        return this.#closeEdgeListeners();
    }

    #restoreEdgeListeners() {
        const isCordoned = this.state?.isCordon || this.state?.isCordoned;
        if (this.isPrimary || this.state?.isDraining || isCordoned || this.state?.isShuttingDown) return;
        this.tcp?.listen().catch(error => {
            console.error('[@cocreate/cluster] Failed to restore TCP listeners:', error.message);
        });
    }

    restoreEdgeListeners() {
        return this.#restoreEdgeListeners();
    }

    async init() {
        if (this.isInitialized) {
            return this;
        }

        this.isInitialized = true;

        this.state = await State.init(this);

        const config = await Config.prompt({
            'organization_id': '',
            'host': '',
            'server_id': ''
        });

        this.organization_id = this.uuid || config.organization_id || null;
        this.host = config.host || null;

        if (this.isPrimary) {
            if (config.server_id) {
                this.id = config.server_id;
            } else {
                this.id = process.env.SERVER_ID || uuid();
                await Config.prompt({ server_id: { value: this.id } });
                console.log(`[@cocreate/cluster] [PRIMARY] Generated & persisted new Server ID: ${this.id}`);
            }
            process.env.SERVER_ID = this.id || "";
        } else {
            this.id = process.env.SERVER_ID;
        }

        let persistedServer;
        if (this.isPrimary) {
            const response = await this.db.execute({
                method: 'db.object.read', array: 'servers',
                filter: { query: serverQuery(this.id), limit: 1 },
                organization_id: this.organization_id, host: this.host
            });
            if (!response || response.success === false ||
                (Array.isArray(response.error) ? response.error.length : response.error) ||
                !Array.isArray(response.object)) {
                throw new Error('Unable to read the saved server deployment.');
            }
            persistedServer = response.object[0];
        }
        this.documentUuid = this.isPrimary
            ? persistedServer?.uuid ?? this.id
            : process.env.SERVER_DOCUMENT_UUID || this.id;

        // Configure the local worker collection
        this.workers.configureWorkers(Config.get('workers'));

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
            await http.init(this);
            if (!this.isPrimary) await TCP.init(this);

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
