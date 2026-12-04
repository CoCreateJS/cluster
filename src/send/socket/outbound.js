import { serverIdentity } from '@cocreate/utils';
import { SocketClient } from '@cocreate/socket/client';
import { isIP } from 'node:net';
import { discoversDestinations, hasDestinationExpression } from '../destinations.js';

const connectionEvents = new Set(['connect', 'disconnect', 'defer', 'heartbeat', 'ping', 'pong', 'Access Denied']);

/** Peer inventory and outbound links through the shared Socket Client API. */
export class SocketMeshOutbound {
    constructor(experiment, options = {}) {
        this.experiment = experiment;
        this.server = experiment.server;
        this.client = options.client || SocketClient;
        this.port = experiment.port;
        this.connections = new Map();
    }

    async discoverAndConnect(organizationId = this.server.organizationId) {
        if (!this.server.db || !organizationId) return [];
        const result = await this.server.db.execute({
            execute: 'db.object.read',
            array: 'servers',
            filter: {
                query: {
                    'primary.status': 'running',
                    uuid: { $ne: this.server.id },
                    ...(organizationId !== this.server.organizationId && {
                        tenant_organizationId: organizationId
                    })
                },
                limit: 0
            },
            organizationId: this.server.organizationId,
            host: this.server.host
        });
        if (!result || result.success === false ||
            (Array.isArray(result.error) ? result.error.length : result.error) ||
            !(Array.isArray(result) || Array.isArray(result.object) || Array.isArray(result.data))) {
            throw new Error('Peer server inventory is unavailable.');
        }
        const rows = [result, result.object, result.data].find(Array.isArray);
        const peers = rows
            .filter(peer => serverIdentity(peer) && peer.ip)
            .sort((a, b) => serverIdentity(a).localeCompare(serverIdentity(b)));

        if (organizationId === this.server.organizationId) this.peers = peers;
        this.server.emit?.('organizationPeers', { organizationId, peers });

        for (const peer of peers) await this.connectPeer(peer, organizationId);
        return peers;
    }

    async connectPeer(peer, organizationId = this.server.organizationId) {
        const id = serverIdentity(peer);
        if (!this.experiment.organizations.has(organizationId) || !peer?.ip || !id || id === this.server.id) return;
        const connectionKey = `${organizationId}:${id}`;
        if (this.connections.has(connectionKey)) return this.connections.get(connectionKey);

        const address = isIP(peer.ip) === 6 ? `[${peer.ip}]` : peer.ip;
        const host = `wss://${address}:${this.port}`;
        const url = `${host}/${organizationId}`;
        const client = Object.create(this.client);
        const connection = { id, url, organizationId, client, closed: false };
        this.connections.set(connectionKey, connection);
        client.clientInfo = {
            ...this.client.clientInfo,
            meshServerId: this.server.id,
            meshClusterId: this.server.cluster_id,
            meshSecret: this.experiment.secret
        };
        client.create = options => {
            if (!connection.closed) return this.client.create.call(client, options);
        };
        client.delete = key => {
            if (!connection.closed) return this.client.delete.call(client, key);
        };
        client.reconnect = (options, socket) => {
            if (!connection.closed) return this.client.reconnect.call(client, options, socket);
        };
        client.Message = (_socket, payload) => {
            if (connection.closed || !payload?.execute || connectionEvents.has(payload.execute) ||
                payload.serverId !== id ||
                (payload.organizationId ?? this.server.organizationId) !== organizationId) return;
            // A peer publication carries resolved server IDs and literal worker IDs or worker discovery.
            if (discoversDestinations(payload.server) || hasDestinationExpression(payload.server) ||
                hasDestinationExpression(payload.worker)) return;
            return this.server.send(payload);
        };
        try {
            await client.create({ host, organizationId });
        } catch (error) {
            this.connections.delete(connectionKey);
            throw error;
        }
        if (connection.closed) {
            this.disconnect(connection);
            return;
        }
        await this.experiment.publishAwareness();
        return connection;
    }

    disconnect(connection) {
        connection.closed = true;
        const socket = this.client.get(connection.url);
        if (socket?.readyState === 0) socket.close();
        this.client.delete(connection.url);
    }

    closeOrganization(organizationId) {
        for (const [key, connection] of this.connections) {
            if (organizationId && connection.organizationId !== organizationId) continue;
            this.connections.delete(key);
            this.disconnect(connection);
        }
    }

    close() {
        this.closeOrganization();
    }
}
