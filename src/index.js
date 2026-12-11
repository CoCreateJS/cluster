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

import { uuid, serverQuery } from '@cocreate/utils';
import Manager from './manager.js';
import Fetch from '@cocreate/fetch';
import ApiKey from './apikey.js';
import OAuth from './oauth.js';

import Repository from './repository/index.js';
import Workers from './workers.js';

const optionalBoolean = value => value === undefined
    ? undefined
    : value === true || value === 'true';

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
        this.clusterId = process.env.clusterId || null;
        this.isInitialized = false;
        if (process.env.SERVER_IS_DNS !== undefined)
            this.isDNS = optionalBoolean(process.env.SERVER_IS_DNS);
        if (process.env.SERVER_IS_PROXY !== undefined)
            this.isProxy = optionalBoolean(process.env.SERVER_IS_PROXY);
        this.fetch = Fetch;

        // The local worker collection also owns its process lifecycle.
        this.workers = new Workers(this);

        // Directly bind cluster instance properties to parent server instance
        this.isPrimary = this.workers.isPrimary;
        this.isWorker = this.workers.isWorker;

    }

    async emitAsync(event, payload) {
        const dispatchPayload = { ...payload, await: true };
        const result = await this.emit(event, dispatchPayload);
        return result === dispatchPayload ? payload : result;
    }


    // Temporary compatibility until State publishes lifecycle events directly.
    closeEdgeListeners() {
        return this.emit?.('state.cordon', { value: true, await: true });
    }

    restoreEdgeListeners() {
        return this.emit?.('state.cordon', { value: false, await: true });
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
        this.clusterId = this.clusterId || config.clusterId || null;
        if (this.clusterId) process.env.clusterId = this.clusterId;
        else delete process.env.clusterId;

        // Resolve both process responsibilities before initializing modules or forking.
        this.workers.configureWorkers(this.config.get('workers'));
        this.isPrimary = this.workers.isPrimary;
        this.isWorker = this.workers.isWorker;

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
        if (this.isPrimary) {
            console.log(`[@cocreate/cluster] [PRIMARY] Orchestrator running with PID: ${process.pid} (Server ID: ${this.id})`);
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
            await this.state.loadStateConfig();

            if (!this.isPrimary) {
                console.log(`[@cocreate/cluster] [WORKER ${this.workerId}] running with PID: ${process.pid} (Server ID: ${this.id})`);
            }

            this.oauth = await OAuth.init(this);
            this.socket?.attach();
            if (!this.state?.isCordon && !this.state?.isCordoned && !this.state?.isDraining && !this.state?.isShuttingDown) {
                await this.emit('server.ready', { await: true });
            } else {
                await this.emit('state.cordon', { value: true, await: true });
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
