/** Primary-owned mesh transport using CoCreate Socket. */
import { readFile } from 'node:fs/promises';
import { SocketMeshInbound } from './inbound.js';
import { SocketMeshOutbound } from './outbound.js';
import {
    discoversDestinations, evaluateDestinations, hasDestinationExpression, normalizeDestinations, selectDestinations
} from '../destinations.js';

export class SocketMesh {
    constructor(server, options = {}) {
        this.server = server;
        this.port = options.port;
        this.secret = options.secret;
        this.discoveryInterval = options.discoveryInterval ?? 15000;
        this.organizations = new Set();
        this.onOrganizationConnected = ({ organizationId }) => this.openOrganization(organizationId);
        this.onOrganizationDisconnected = ({ organizationId }) => this.closeOrganization(organizationId);
        this.inbound = new SocketMeshInbound(this, options);
        this.outbound = new SocketMeshOutbound(this, options);
    }

    init() {
        return this.server.isPrimary === false ? this : this.start();
    }

    async start() {
        if (this.started) return this;
        this.secret ??= this.server.config.get('CLUSTER_SECRET');
        if (!this.secret) {
            console.warn('[@cocreate/server-mesh] Set CLUSTER_SECRET to enable peer connections.');
            return this;
        }
        if (typeof this.secret !== 'string') throw new TypeError('CLUSTER_SECRET must be a string.');
        const { organizationId } = this.server;
        if (!organizationId) throw new Error('Mesh requires a platform organization ID.');
        this.port = Number(this.port ?? (this.server.config.get('MESH_PORT') || 8090));
        this.inbound.credentials ??= await this.loadTLS();
        this.organizations.add(organizationId);
        await this.inbound.start();
        this.outbound.port = this.inbound.httpsServer.address().port;
        this.started = true;
        this.server.on('orgConnected', this.onOrganizationConnected);
        this.server.on('orgDisconnected', this.onOrganizationDisconnected);
        await this.discover(organizationId);
        await this.publishAwareness();
        if (this.started && this.discoveryInterval > 0) {
            this.discoveryTimer = setInterval(() => {
                for (const id of this.organizations) void this.discover(id);
            }, this.discoveryInterval);
            this.discoveryTimer.unref?.();
        }
        return this;
    }

    async loadTLS() {
        const certificate = this.server.config.get('MESH_TLS_CERT');
        const privateKey = this.server.config.get('MESH_TLS_KEY');
        if (Boolean(certificate) !== Boolean(privateKey)) {
            throw new Error('Set both MESH_TLS_CERT and MESH_TLS_KEY.');
        }
        if (!certificate) {
            const { ensureLocalSelfSignedCert } = await import('@cocreate/tls');
            return ensureLocalSelfSignedCert(this.server.ip);
        }
        const [cert, key] = await Promise.all([readFile(certificate), readFile(privateKey)]);
        return { cert, key };
    }

    discover(organizationId) {
        return this.outbound.discoverAndConnect(organizationId).catch(error => {
            console.error('[@cocreate/server-mesh] Peer discovery failed:', error.message);
        });
    }

    openOrganization(organizationId) {
        if (!this.started || !organizationId || this.organizations.has(organizationId)) return;
        this.organizations.add(organizationId);
        return this.discover(organizationId);
    }

    closeOrganization(organizationId) {
        if (organizationId === this.server.organizationId) return;
        this.organizations.delete(organizationId);
        this.outbound.closeOrganization(organizationId);
        this.inbound.closeOrganization(organizationId);
    }

    getDestinationIds(payload) {
        return this.started ? this.inbound.getDestinationIds(payload) : [];
    }

    async send(payload) {
        if (this.server.isPrimary === false) return this.server.send(payload);
        if (!this.started || !payload?.execute) return;
        if (!payload.serverId) payload = { ...payload, serverId: this.server.id };
        if (hasDestinationExpression(payload.server) || hasDestinationExpression(payload.worker)) {
            payload = await evaluateDestinations(this.server, payload);
        }
        payload = normalizeDestinations(payload);
        if (discoversDestinations(payload.server)) {
            const candidates = await this.getDestinationIds(payload);
            payload = { ...payload, server: selectDestinations(payload.server, candidates) };
        }
        if (payload.server === null || payload.worker === null) return;
        if (payload.serverId === this.server.id && payload.organizationId &&
            payload.success !== false && !payload.error && Array.isArray(payload.awareness) &&
            /\.(create|read|update|delete)$/.test(payload.execute)) {
            // Persist local engagement independently of peer delivery.
            void this.publishAwareness(payload.organizationId, payload.awareness);
        }
        return this.inbound.send(payload);
    }

    async publishAwareness(organizationId, awareness = []) {
        const socketClientId = this.outbound.client.clientId;
        const entries = organizationId
            ? [...new Set(awareness.filter(value => typeof value === 'string' && value))]
                .map(value => ({ organizationId, value }))
            : [];
        if (!entries.length && (!socketClientId || socketClientId === this.publishedClientId)) return;

        try {
            const update = this.server.state.getServerObject({
                ...(socketClientId && { socketClientId }),
                ...(entries.length && { '$addToSet.awareness': { $each: entries } })
            });
            const result = await this.server.db.execute(update);
            const errors = Array.isArray(result?.error) ? result.error.length : result?.error;
            if (!result || result.success === false || errors) {
                throw new Error('Server record update failed.');
            }
            if (socketClientId) this.publishedClientId = socketClientId;
        } catch (error) {
            console.error('[@cocreate/server-mesh] Could not publish local awareness:', error.message);
        }
    }

    async close() {
        this.started = false;
        clearInterval(this.discoveryTimer);
        this.server.off?.('orgConnected', this.onOrganizationConnected);
        this.server.off?.('orgDisconnected', this.onOrganizationDisconnected);
        this.organizations.clear();
        this.outbound.close();
        await this.inbound.close();
    }
}

export default SocketMesh;
