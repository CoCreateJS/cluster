/********************************************************************************
 * Copyright (C) 2023 CoCreate and Contributors.
 *
 * This program is free software: you can redistribute it and/or modify
 * it under the terms of the GNU Affero General Public License as published
 * by the Free Software Foundation, either version 3 of the License, or
 * (at your option) any later version.
 *
 * This program is distributed in commercials or open source under GNU AGPLv3.
 *
 * You should have received a copy of the GNU Affero General Public License
 * along with this program. If not, see <https://www.gnu.org/licenses/>.
 *
 ********************************************************************************/

import { EventEmitter } from 'node:events';
import crypto from 'node:crypto';
import { addAwareness, clearAwareness, getAwareness, removeAwareness } from '@cocreate/utils/awareness';
import { encodeSegments, decode, decodeSegments } from '@cocreate/coson';
import { sendMeshSegments, receiveMeshSegment, releaseMeshSegments } from './transport.js';
import { ServerMeshInbound } from './inbound.js';
import { ServerMeshOutbound } from './outbound.js';

/**
 * ServerMesh orchestrates multi-tenant routing, unified IPC event forwarding,
 * shared active connection pools, and coordinates ServerMeshInbound and ServerMeshOutbound.
 * @public
 * @environment server
 */
export class ServerMesh extends EventEmitter {
    constructor() {
        super();
        this.server = null;

        // Sub-module transport managers
        this.inboundManager = new ServerMeshInbound(this);
        this.outboundManager = new ServerMeshOutbound(this);

        // Shared Connection & Multi-tenant Routing Tables
        this.activeConnections = new Map(); // organizationId/serverId -> Network Socket
        this.controlSockets = [];
        this.pendingPeerFailures = new Map(); // retained until the workflow confirms persistence
        this.messageQueues = new Map(); // transport scope/server ID -> encoded FIFO
        this.organizations = new Map();     // organizationId -> Network Socket[]
        this.awareness = new Map(); // organizationId -> reference UUID -> peer server IDs

        this.isClosed = false;
        this.handleServerEvent = this.handleServerEvent.bind(this);
    }

    addOrganizationSocket(organizationId, ws) {
        if (!organizationId || !ws) return;
        ws.organizationId = organizationId;
        if (!this.organizations.has(organizationId)) {
            this.organizations.set(organizationId, []);
        }
        const sockets = this.organizations.get(organizationId);
        if (!sockets.includes(ws)) {
            sockets.push(ws);
        }
    }

    addControlSocket(ws) {
        if (!ws || this.controlSockets.includes(ws)) return;
        ws.isControlSocket = true;
        this.controlSockets.push(ws);
    }

    openOrganization(organizationId) {
        if (!organizationId || !this.server?.isPrimary) return;
        if (!this.organizations.has(organizationId)) {
            this.organizations.set(organizationId, []);
        }
        this.outboundManager.getServers(organizationId);
        this.announceOrganization(organizationId);
    }

    announceOrganization(organizationId, socket) {
        const controlSockets = socket ? [socket] : this.controlSockets;
        this.socketSend(controlSockets, {
            execute: 'orgRegistered',
            organizationId,
            serverId: this.server.id
        });
    }

    peerDisconnected(socket) {
        if (!socket.isControlSocket || !socket.serverId || socket.peerDisconnectEmitted) return;
        if (this.controlSockets.some(peer => peer !== socket && peer.serverId === socket.serverId && peer.readyState === 1)) return;
        socket.peerDisconnectEmitted = true;
        for (const organizationId of [...this.awareness.keys()]) {
            removeAwareness(this.awareness, organizationId, socket.serverId);
        }
        this.emit('peerDisconnected', { nodeId: socket.serverId });
    }

    syncOrganizations(socket) {
        if (socket.serverId) this.emit('peerConnected', { nodeId: socket.serverId });
        for (const organizationId of this.organizations.keys()) {
            this.announceOrganization(organizationId, socket);
        }
    }

    closeOrganization(organizationId) {
        if (!organizationId || !this.server?.isPrimary) return;
        this.outboundManager.closeOrganization(organizationId);
        this.inboundManager.closeOrganization(organizationId);
        clearAwareness(this.awareness, organizationId);
        const sockets = this.organizations.get(organizationId);
        if (!sockets) return;
        this.organizations.delete(organizationId);
        for (const ws of sockets) {
            if (ws.isControlSocket) continue;
            this.discardMessageQueue(ws, 'organization closed');
            ws.intentionalClose = true;
            for (const [key, socket] of this.activeConnections) {
                if (socket === ws) this.activeConnections.delete(key);
            }
            try { ws.close(1000); } catch {}
        }
    }

    /**
     * Initializes the ServerMesh orchestrator with the CoCreateServer instance context.
     *
     * @param {Object} server - CoCreateServer instance
     * @returns {Promise<ServerMesh>}
 * @private
 * @environment server
 */
    async init(server) {
        if (!server) {
            throw new Error('[@cocreate/server-mesh] Failed to initialize: server instance is required.');
        }

        this.server = server;
        this.server.cluster = this; // Attach mesh instance directly to server context
        this.isClosed = false;

        // Register IPC listeners on server context
        this.setupServerListeners();

        const isPrimary = this.server.isPrimary ?? true;

        if (!isPrimary) {
            console.log(`[@cocreate/server-mesh] [WORKER ${this.server.workerId}] Initialized mesh layer in worker process context`);
            return this;
        }

        // Initialize inbound and outbound sub-modules for Primary node
        await this.inboundManager.init(this.server);
        await this.outboundManager.init(this.server);

        console.log(`[@cocreate/server-mesh] [PRIMARY] Initialized server mesh layer for node ${this.server.id || 'unassigned'}`);
        return this;
    }

    /**
     * Binds IPC message and broadcasting event handlers to this.server.
 * @private
 * @environment server
 */
    setupServerListeners() {
        if (!this.server || typeof this.server.on !== 'function') return;

        // Main unified IPC entry point
        this.server.on('mesh', (payload) => {
            this.handleIPCPayload(payload);
        });

        // Direct mesh dispatch listener
        this.server.on('mesh.send', (payload) => {
            this.send(payload);
        });

        this.server.on('orgConnected', ({ organizationId }) => {
            this.openOrganization(organizationId);
        });

        this.server.on('orgDisconnected', ({ organizationId }) => {
            this.closeOrganization(organizationId);
        });

        // Register protocol routing logic
        this.setupProtocolListeners();
    }

    /**
     * Handles inbound IPC payloads from server.on('mesh').
     *
     * @param {Object} payload - IPC message containing 'method' property
 * @private
 * @environment server
 */
    handleIPCPayload(payload) {
        if (!payload || typeof payload !== 'object' || !payload.execute) return;

        const { execute } = payload;

        if (execute === 'mesh.send' || execute === 'mesh.outbound_mesh_relay') {
            const dataToTransmit = payload.payload ? payload.payload : payload;
            this.send(dataToTransmit);
        } 
        else if (execute === 'mesh.orgData') {
            const { organizationId, data } = payload;
            // Relay to network peer sockets subscribed to tenant
            const targetSockets = this.organizations.get(organizationId);
            if (targetSockets && targetSockets.size > 0) {
                this.socketSend(Array.from(targetSockets), {
                    execute: 'mesh.orgData',
                    organizationId,
                    data
                });
            }
        } 
        else {
            const targetMethod = execute.replace(/^mesh\./, '');
            const systemEvents = ['restart', 'reboot', 'shutdown', 'cordon', 'shed', 'drain'];

            if (systemEvents.includes(targetMethod)) {
                const actionPayload = { ...payload, execute: targetMethod };
                if (typeof this.server.send === 'function') {
                    this.server.send(actionPayload);
                }
                this.emit(targetMethod, actionPayload);
            } else {
                this.emit(execute, payload);
            }
        }
    }

    /**
     * Registers protocol handlers for multi-tenant subscriptions and consensus events.
 * @private
 * @environment server
 */
    setupProtocolListeners() {
        this.on('mesh.orgAdded', (message, ws) => {
            if (!ws) return;
            const organizationId = message.organizationId;
            const ip = ws.remoteAddress || ws._socket?.remoteAddress;
            const peerId = message.serverId || message.senderId || ip;

            this.addOrganizationSocket(organizationId, ws);
            console.log(`[@cocreate/server-mesh] Peer ${peerId} registered subscription for org "${organizationId}"`);
        });

        this.on('mesh.orgData', (message) => {
            const { organizationId, data } = message;
            if (!this.server || !organizationId || !data) return;

            const payload = data;
            this.server.send({
                ...payload,
                organizationId,
                primary: false,
                status: 'received'
            });
        });

        this.on('mesh.peer_pruned', (message) => {
            if (message.deadIp && this.outboundManager) {
                const activeTimerId = this.outboundManager.pruneTimers.get(message.deadIp);
                if (activeTimerId) {
                    clearTimeout(activeTimerId);
                    this.outboundManager.pruneTimers.delete(message.deadIp);
                    console.log(`[@cocreate/server-mesh] Cancelled prune schedule for ${message.deadIp} on peer consensus.`);
                }
            }
        });

        this.on('mesh.raw_message', (message) => {
            if (this.server) {
                try {
                    this.server.send({
                        execute: 'mesh.inbound',
                        broadcast: true,
                        primary: false,
                        data: message
                    });
                } catch (err) {
                    console.error("[@cocreate/server-mesh] Failed to relay raw fallback message:", err.message);
                }
            }
        });
    }

    /**
     * Parses incoming network socket payloads and dispatches events.
     *
     * @param {string|Buffer} rawData
     * @param {Object} ws - Active network socket reference
 * @private
 * @environment server
 */
    handleIncomingMessage(rawData, ws, isBinary = typeof rawData !== 'string') {
        let message;
        let complete;
        try {
            complete = receiveMeshSegment(ws, rawData, isBinary);
            if (!complete) return;
            message = complete.legacy
                ? decode(complete.legacy, { operators: false })
                : decodeSegments(complete, { operators: false });
        } catch (err) {
            console.error('[@cocreate/server-mesh] Invalid peer message:', err.message);
            return;
        } finally {
            if (complete) releaseMeshSegments(ws, complete);
        }

        if (!message || typeof message !== 'object') return;

        if (message.cluster !== undefined) {
            const clusters = Array.isArray(message.cluster)
                ? message.cluster
                : [message.cluster];
            if (!clusters.includes(this.server?.cluster_id)) return;
        }

        if (message.serverId && message.serverId === this.server?.id) {
            return;
        }

        const execute = message.execute;
        if (!execute) return;

        if (message.organizationId && Array.isArray(message.awareness) &&
            /\.(create|read|update|delete)$/.test(execute) && ws.serverId) {
            addAwareness(this.awareness, message.organizationId, message.awareness, ws.serverId);
        }

        if (execute === 'orgRegistered') {
            this.handleOrganizationRegistration(message, ws);
            return;
        }

        const targetMethod = execute.replace(/^mesh\./, '');
        const systemEvents = ['restart', 'reboot', 'shutdown', 'cordon', 'shed', 'drain'];

        if (execute === 'mesh.orgAdded') {
            this.emit(execute, message, ws);
        } else if (systemEvents.includes(targetMethod)) {
            const ipcPayload = { ...message, execute: targetMethod };

            if (this.server && typeof this.server.send === 'function') {
                this.server.send(ipcPayload);
            }

            this.emit(targetMethod, ipcPayload, ws);
        } else if (message.organizationId) {
            this.server.send({
                ...message,
                primary: false,
                status: 'received'
            });
        } else {
            this.emit(execute, message, ws);
        }
    }

    handleOrganizationRegistration(message, ws) {
        const organizationId = message.organizationId;
        if (!organizationId || !this.organizations.has(organizationId)) return;

        const remoteServerId = message.serverId || ws.serverId;
        if (!remoteServerId || remoteServerId === this.server.id) return;

        if (message.response !== true) {
            this.socketSend(ws, {
                execute: 'orgRegistered',
                organizationId,
                serverId: this.server.id,
                response: true
            });
        }

        if (String(this.server.id) <= String(remoteServerId)) return;
        this.outboundManager.connectPeer({
            server_id: remoteServerId,
            ip: ws.remoteAddress
        }, this.outboundManager.peers.length, organizationId);
    }

    /**
     * Transmits payload across active network socket tunnels or targeted servers.
     *
     * @param {Object} payload
 * @private
 * @environment server
 */
    send(payload) {
        if (!payload || typeof payload !== 'object' || !payload.execute) {
            console.error("[@cocreate/server-mesh] Cannot transmit mesh payload without a defined 'execute' key.");
            return;
        }

        if (!payload.uuid) {
            payload.uuid = crypto.randomUUID();
        }

        const isPrimary = this.server?.isPrimary ?? true;

        if (!isPrimary) {
            if (typeof this.server?.send === 'function') {
                this.server.send({
                    execute: 'mesh.outbound_mesh_relay',
                    payload: payload
                });
            }
        } else {
            const serverTargets = payload.server ?? payload.servers;
            const availableSockets = payload.organizationId
                ? this.organizations.get(payload.organizationId) || []
                : this.controlSockets;
            const awarenessTargets = payload.organizationId && Array.isArray(payload.awareness) &&
                /\.(create|update|delete)$/.test(payload.execute)
                ? getAwareness(this.awareness, payload.organizationId, payload.awareness) : undefined;
            const targets = serverTargets === undefined
                ? awarenessTargets
                    ? availableSockets.filter(socket => awarenessTargets.has(socket.serverId))
                    : availableSockets
                : availableSockets.filter(socket => {
                    const servers = Array.isArray(serverTargets)
                        ? serverTargets
                        : [serverTargets];
                    return servers.some(serverId => String(serverId) === String(socket.serverId)) &&
                        (!awarenessTargets || awarenessTargets.has(socket.serverId));
                });

            const uniqueSockets = Array.from(new Set(targets));
            this.socketSend(uniqueSockets, payload);
        }
    }

    /**
     * Encodes and sends payload data across network sockets.
     *
     * @param {Object|Object[]} sockets - Target socket reference(s)
     * @param {Object} data
 * @private
 * @environment server
 */
    socketSend(sockets, data) {
        const targetSockets = Array.isArray(sockets) ? sockets : [sockets];

        if (this.isClosed) return;
        const frame = encodeSegments(data, { operators: false });
        const peers = new Set();
        for (const socket of targetSockets) {
            if (!socket) continue;
            const key = this.messageQueueKey(socket);
            if (key !== undefined && peers.has(key)) continue;
            peers.add(key);
            // Anonymous sockets cannot survive replacement, but can still send directly.
            if (key === undefined) {
                try {
                    if (socket.readyState === 1) {
                        void sendMeshSegments(socket, frame, this.server?.config).catch(err => {
                            console.error('[@cocreate/server-mesh] Anonymous socket send failed:', err.message);
                        });
                    }
                } catch (err) {
                    console.error('[@cocreate/server-mesh] Anonymous socket send failed:', err.message);
                }
                continue;
            }
            let queue = this.messageQueues.get(key);
            if (!queue) this.messageQueues.set(key, queue = []);
            queue.push({ payload: data, frame });
            void this.flushMessageQueue(socket);
        }
    }

    messageQueueKey(socket) {
        if (!socket?.serverId) return undefined;
        return JSON.stringify([socket.isControlSocket ? 'control' : socket.organizationId || 'control', socket.serverId]);
    }

    async flushMessageQueue(socket) {
        const key = this.messageQueueKey(socket);
        const queue = this.messageQueues.get(key);
        if (!queue || socket.readyState !== 1) return;
        if (socket.meshSending) return;
        socket.meshSending = true;
        try {
            while (queue.length && socket.readyState === 1) {
                await sendMeshSegments(socket, queue[0].frame, this.server?.config);
                queue.shift();
            }
        } catch (err) {
            console.error('[@cocreate/server-mesh] Message retained after send failure:', socket.serverId, err.message);
        } finally {
            socket.meshSending = false;
        }
        if (!queue.length) this.messageQueues.delete(key);
    }

    async peerUnavailable(socket, details) {
        const key = this.messageQueueKey(socket);
        const queuedMessages = (this.messageQueues.get(key) || []).map(message => message.payload);
        this.messageQueues.delete(key);
        const report = {
            id: crypto.randomUUID(),
            serverId: socket.serverId,
            observerId: this.server.id,
            peerOrganizationId: socket.isControlSocket ? null : socket.organizationId,
            remoteAddress: socket.remoteAddress || null,
            retries: null,
            recoveryWaitMs: null,
            closeCode: null,
            observedAt: new Date().toISOString(),
            ...details,
            queuedMessages,
            peerReachable: [...this.activeConnections.values()].some(peer => peer !== socket && peer.serverId === socket.serverId && peer.readyState === 1)
        };
        this.pendingPeerFailures.set(report.id, report);
        // Observers are optional; persistence is independent of event listeners.
        try { this.server.emit?.('peerUnavailable', structuredClone(report)); }
        catch (error) {
            console.error('[@cocreate/server-mesh] peerUnavailable listener failed:', error.message);
        }
        return this.persistPeerFailure(report);
    }

    async persistPeerFailure(report) {
        try {
            if (!this.server.workflow?.execute) throw new Error('Workflow service is unavailable.');
            const result = await this.server.workflow.execute({
                execute: 'workflow.peerUnavailable',
                organizationId: this.server.organizationId,
                host: this.server.host,
                workflow: [{ ...structuredClone(report),
                    peerReachable: [...this.activeConnections.values()].some(peer => peer.serverId === report.serverId && peer.readyState === 1)
                }]
            });
            if (!result || result.success === false ||
                (Array.isArray(result.error) ? result.error.length : result.error)) {
                throw new Error('peerUnavailable workflow did not confirm persistence.');
            }
            this.pendingPeerFailures.delete(report.id);
            return true;
        } catch (error) {
            console.error('[@cocreate/server-mesh] Peer failure report retained in memory:', {
                serverId: report.serverId, id: report.id, length: report.queuedMessages.length,
                error: error.message
            });
            return false;
        }
    }

    discardMessageQueue(socket, reason) {
        const key = this.messageQueueKey(socket);
        const queue = this.messageQueues.get(key);
        this.messageQueues.delete(key);
        if (queue?.length) {
            console.warn('[@cocreate/server-mesh] Discarded pending messages:', {
                serverId: socket.serverId, organizationId: socket.isControlSocket ? undefined : socket.organizationId,
                length: queue.length, reason
            });
        }
    }

    /**
     * Safely removes a closed socket connection from tenant routing maps.
     *
     * @param {Object} ws
 * @private
 * @environment server
 */
    removeSocketFromAllOrgServers(ws) {
        for (const [key, socket] of this.activeConnections) {
            if (socket === ws) this.activeConnections.delete(key);
        }
        const controlIndex = this.controlSockets.indexOf(ws);
        if (controlIndex !== -1) {
            this.controlSockets.splice(controlIndex, 1);
            this.peerDisconnected(ws);
        }
        for (const [orgId, sockets] of this.organizations.entries()) {
            const index = sockets.indexOf(ws);
            if (index !== -1) sockets.splice(index, 1);
            if (index !== -1 && !sockets.some(peer => peer.serverId === ws.serverId && peer.readyState === 1)) {
                removeAwareness(this.awareness, orgId, ws.serverId);
            }
            if ((index !== -1 || orgId === ws.organizationId) && sockets.length === 0 &&
                !this.server?.organizationWorkers?.has(orgId) &&
                ![...this.outboundManager.retryTimers.keys()].some(key => key.startsWith(`${orgId}:`)) &&
                ![...this.inboundManager.reconnectTimers.keys()].some(key => key.startsWith(`${orgId}:`))) {
                this.organizations.delete(orgId);
            }
        }
    }

    /**
     * Internal server event handler callback.
 * @private
 * @environment server
 */
    handleServerEvent(payload) {
        this.send(payload);
    }

    /**
     * Initiates coordinated mesh shutdown, closing server ports and outbound timers.
     *
     * @returns {Promise<void>}
 * @private
 * @environment server
 */
    async close(reason = 'OS_SHUTDOWN') {
        if (this.isClosed) return;
        this.isClosed = true;

        console.log(`[@cocreate/server-mesh] Coordinated secure mesh shutdown triggered.`);

        if (this.outboundManager) {
            this.outboundManager.close();
        }

        const uniqueSockets = new Set(this.activeConnections.values());
        for (const ws of uniqueSockets) {
            if (ws && ws.readyState === 1) {
                try {
                    ws.intentionalClose = true;
                    ws.close(reason === 'OS_SHUTDOWN' ? 1000 : 1012);
                } catch {}
            }
        }
        this.activeConnections.clear();
        this.messageQueues.clear();

        if (this.inboundManager) {
            await this.inboundManager.close();
        }
    }
}

// Export singleton instance as default export and named export
/**
 *
 * @public
 * @environment server
 */
export const serverMesh = new ServerMesh();
export default serverMesh;

/**
 *
 * @name default
 * @kind member
 * @public
 * @environment server
 */

/**
 * Decentralized, event-driven P2P server mesh and transport fabric for CoCreate Server. Optimizes multi-tenant cluster concurrency with dynamic, tenant-isolated WebSocket data tunnels.
 *
 * @module server-mesh
 * @environment server
 */
