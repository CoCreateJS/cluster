import https from 'node:https';
import { timingSafeEqual } from 'node:crypto';
import { EventEmitter } from 'node:events';
import { SocketServer } from '@cocreate/socket/server';
import { serverIdentity } from '@cocreate/utils';
import { hasRoutingAwareness, matchesDestination } from '../destinations.js';

const socketProcessEvents = ['socket.destroyAll', 'socket.destroyOrgs', 'organization.balance'];

/** Dedicated port-8090 HTTPS endpoint for the SocketServer upgrade handler. */
export class SocketMeshInbound {
    constructor(experiment, options = {}) {
        this.experiment = experiment;
        this.server = experiment.server;
        this.host = options.bindAddress || '0.0.0.0';
        this.credentials = options.tls || experiment.server.meshTLS;
        this.httpsServer = null;
        this.socketServer = null;

    }

    async start() {
        if (!this.credentials?.key || !this.credentials?.cert) {
            throw new Error('Socket mesh requires a TLS certificate and key.');
        }
        this.httpsServer = https.createServer(this.credentials);
        const context = Object.assign(new EventEmitter(), {
            id: this.server.id,
            organizationId: this.server.organizationId,
            https: this.httpsServer,
            config: this.server.config,
            usage: this.server.usage ?? { send() {} }
        });
        const before = new Map(socketProcessEvents.map(event => [event, process.listeners(event)]));
        const socketServer = this.socketServer = new SocketServer(context);
        this.processListeners = new Map(socketProcessEvents.map(event => [
            event, process.listeners(event).filter(listener => !before.get(event).includes(listener))
        ]));
        // Mesh presence belongs to the coordinator, not to worker application sockets.
        socketServer.add = function (socket) {
            if (!this.organizations.has(socket.organizationId)) {
                this.organizations.set(socket.organizationId, { status: true, isRegistered: true, clients: new Map() });
            }
            const { meshSecret, ...clientInfo } = socket.clientInfo;
            socket.clientInfo = clientInfo;
            return SocketServer.prototype.add.call(this, socket);
        };
        socketServer.emitOrganizationDisconnected = () => {};
        socketServer.Message = socket => socket.close(1008, 'Peer connections receive publications');
        socketServer.upgrade = (request, socket, head, protocol) => {
            if (!this.acceptsPeer(request)) {
                socket.end('HTTP/1.1 403 Forbidden\r\nConnection: close\r\nContent-Length: 0\r\n\r\n');
                return;
            }
            return SocketServer.prototype.upgrade.call(socketServer, request, socket, head, protocol);
        };
        try {
            await new Promise((resolve, reject) => {
                this.httpsServer.once('error', reject);
                this.httpsServer.listen(this.experiment.port, this.host, () => {
                    this.httpsServer.off('error', reject);
                    resolve();
                });
            });
        } catch (error) {
            await this.close();
            throw error;
        }
    }

    acceptsPeer(request) {
        try {
            const organizationId = new URL(request.url, 'https://mesh.local').pathname.slice(1);
            const options = JSON.parse(decodeURIComponent(request.headers['sec-websocket-protocol']));
            const info = options.clientInfo;
            if (!this.experiment.organizations.has(organizationId) ||
                typeof options.socketId !== 'string' || !options.socketId ||
                typeof options.clientId !== 'string' || !options.clientId ||
                this.socketServer.sockets.has(options.socketId) ||
                typeof info?.meshServerId !== 'string' || !info.meshServerId || info.meshServerId === this.server.id ||
                typeof info.meshSecret !== 'string') return false;
            const supplied = Buffer.from(info.meshSecret);
            const expected = Buffer.from(this.experiment.secret);
            return supplied.length === expected.length && timingSafeEqual(supplied, expected);
        } catch {
            return false;
        }
    }

    async send(payload) {
        const organizationId = payload.organizationId ?? this.server.organizationId;
        const destinations = payload.server === undefined ? payload.servers : payload.server;
        const aware = destinations === undefined && Array.isArray(payload.awareness) &&
            /\.(create|update|delete)$/.test(payload.execute);
        if (!aware && destinations === undefined && payload.organizationId) {
            return this.socketServer.send(payload);
        }

        const clients = aware ? await this.getAwarenessClients(payload) : new Map();
        const platformBroadcast = !payload.organizationId && payload.broadcast && payload.broadcast !== 'false';
        if (!aware && (destinations !== undefined || platformBroadcast)) {
            const organization = this.socketServer.organizations.get(organizationId);
            for (const [clientId, group] of organization?.clients ?? []) {
                const sockets = [...group.values()].filter(socket =>
                    matchesDestination(destinations, socket.clientInfo?.meshServerId));
                if (sockets.length) clients.set(clientId, sockets);
            }
        }
        // SocketServer resolves recipients synchronously. Scope the resolved
        // lookup to this send so concurrent sends keep their own recipients.
        const sender = Object.create(this.socketServer);
        sender.getClients = () => clients;
        return sender.send(payload);
    }

    async getDestinationIds(payload) {
        if (!this.socketServer) return [];
        const organizationId = payload.organizationId ?? this.server.organizationId;
        const clients = hasRoutingAwareness(payload)
            ? await this.getAwarenessClients(payload, false)
            : this.socketServer.organizations.get(organizationId)?.clients;
        return [...(clients?.values() ?? [])].flatMap(group =>
            [...group.values()]
                .filter(socket => socket.readyState === socket.OPEN &&
                    matchesDestination(payload.cluster, socket.clientInfo?.meshClusterId))
                .map(socket => socket.clientInfo?.meshServerId));
    }

    async getAwarenessClients(payload, includeOrigin = true) {
        const { organizationId, awareness } = payload;
        const values = [...new Set(awareness.filter(value => typeof value === 'string' && value))];
        let peers = [];
        if (organizationId && values.length) {
            const result = await this.server.db.execute({
                execute: 'db.object.read',
                array: 'servers',
                organizationId: this.server.organizationId,
                host: this.server.host,
                filter: {
                    query: {
                        uuid: { $ne: this.server.id },
                        awareness: { $elemMatch: { organizationId, value: { $in: values } } }
                    },
                    limit: 0
                }
            });
            peers = [result, result?.object, result?.data].find(Array.isArray);
            const errors = Array.isArray(result?.error) ? result.error.length : result?.error;
            if (!peers || result?.success === false || errors) {
                throw new Error('Peer awareness lookup failed.');
            }
        }

        // The default lookup with no awareness values still selects the origin.
        const clients = includeOrigin
            ? this.socketServer.getAwarenessClients({ ...payload, awareness: [] })
            : new Map();
        const organization = this.socketServer.organizations.get(organizationId);
        for (const peer of peers) {
            const clientId = peer?.socketClientId;
            if (!clientId || clients.has(clientId)) continue;
            const group = organization?.clients.get(clientId);
            if (!group) continue;
            const sockets = [...group.values()].filter(socket => socket.clientInfo?.meshServerId === serverIdentity(peer));
            if (sockets.length) clients.set(clientId, sockets);
        }
        return clients;
    }

    async close() {
        if (this.socketServer) {
            for (const organizationId of this.socketServer.organizations.keys()) this.closeOrganization(organizationId);
        }
        this.socketServer?.close();
        for (const [event, listeners] of this.processListeners ?? []) {
            for (const listener of listeners) process.off(event, listener);
        }
        if (!this.httpsServer?.listening) return;
        await new Promise((resolve, reject) => this.httpsServer.close(error => error ? reject(error) : resolve()));
    }

    closeOrganization(organizationId) {
        const organization = this.socketServer?.organizations.get(organizationId);
        if (!organization) return;
        clearTimeout(organization.debounce);
        this.socketServer.organizations.delete(organizationId);
        this.socketServer.awareness.delete(organizationId);
        for (const group of organization.clients.values()) {
            for (const socket of group.values()) {
                this.socketServer.delete(socket);
                socket.close(1000);
            }
        }
    }
}
