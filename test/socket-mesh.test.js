import assert from 'node:assert/strict';
import { EventEmitter } from 'node:events';
import cluster from 'node:cluster';
import tls from 'node:tls';
import { setTimeout as delay } from 'node:timers/promises';
import test from 'node:test';
import { WebSocket } from 'ws';
import { encode, decode } from '@cocreate/coson';
import { SocketClient } from '@cocreate/socket/client';
import { createSelfSignedCert } from '@cocreate/tls';
import { createUpdate, queryData, uuid } from '@cocreate/utils';
import { SocketMesh } from '../src/send/index.js';
import IPC from '../src/send/ipc.js';

async function until(predicate) {
    for (let i = 0; i < 150; i++) {
        if (predicate()) return;
        await delay(20);
    }
    assert.fail('Mesh state did not converge');
}

test('Socket mesh publishes and receives original envelopes, with awareness and tenant scopes', async t => {
    if (typeof tls.setDefaultCACertificates !== 'function') {
        t.skip('Requires Node support for adding test-local TLS trust');
        return;
    }
    const platform = uuid();
    const tenant = uuid();
    const records = new Map();
    const ca = tls.getCACertificates('default');
    const [firstTLS, secondTLS] = await Promise.all([
        createSelfSignedCert('127.0.0.1'), createSelfSignedCert('127.0.0.2')
    ]);
    tls.setDefaultCACertificates([...ca, firstTLS.cert, secondTLS.cert]);
    t.after(() => tls.setDefaultCACertificates(ca));

    function node(ip, cert, clientId, port) {
        const id = uuid();
        const received = [];
        const client = Object.assign(Object.create(SocketClient), { clientId });
        const server = Object.assign(new EventEmitter(), {
            id, ip, host: ip, isPrimary: true, organizationId: platform, cluster_id: 'test-cluster',
            config: { get() {}, prompt() {} },
            state: { getServerObject: data => ({
                execute: 'db.object.update', array: 'servers', object: { uuid: id, ...data }
            }) },
            db: { async execute({ execute, filter, object }) {
                if (execute === 'db.object.read') {
                    return { object: [...records.values()].filter(record => queryData(record, filter.query)) };
                }
                const record = records.get(object.uuid);
                return { success: createUpdate(record, object) !== false };
            } },
            send(payload) { received.push(payload); }
        });
        records.set(id, { uuid: id, ip, tenant_organizationId: tenant, primary: { status: 'running' } });
        const mesh = new SocketMesh(server, { secret: 'test-mesh-secret', bindAddress: ip,
            port, client, tls: cert, discoveryInterval: 0 });
        t.after(() => mesh.close());
        return { server, mesh, received };
    }

    const first = node('127.0.0.1', firstTLS, 'a'.repeat(24), 0);
    await first.mesh.init();
    await assert.rejects(new Promise((resolve, reject) => {
        const socket = new WebSocket(`wss://127.0.0.1:${first.mesh.outbound.port}/${platform}`);
        socket.once('open', resolve);
        socket.once('error', reject);
    }), /403/);
    const second = node('127.0.0.2', secondTLS, 'b'.repeat(24), first.mesh.outbound.port);
    await second.mesh.init();
    await first.mesh.discover(platform);

    await until(() => first.mesh.inbound.socketServer.clients.has('b'.repeat(24)) &&
        second.mesh.inbound.socketServer.clients.has('a'.repeat(24)));
    await first.mesh.send({ execute: 'example.event', organizationId: platform, broadcast: true, value: 1 });
    await until(() => second.received.length === 1);
    assert.equal(second.received[0].execute, 'example.event');
    assert.equal(second.received[0].serverId, first.server.id);
    await second.mesh.send({ execute: 'example.target', organizationId: platform, server: first.server.id, value: 2 });
    await until(() => first.received.length === 1);
    assert.equal(first.received[0].value, 2);

    await Promise.all([first.mesh.openOrganization(tenant), second.mesh.openOrganization(tenant)]);
    await until(() => first.mesh.inbound.socketServer.organizations.get(tenant)?.clients.has('b'.repeat(24)));
    await second.mesh.send({
        execute: 'db.object.read', serverId: second.server.id, organizationId: tenant,
        success: true, awareness: ['record-key']
    });
    await until(() => records.get(second.server.id).awareness?.some(entry => entry.value === 'record-key'));
    await first.mesh.send({
        execute: 'db.object.update', serverId: first.server.id, organizationId: tenant,
        awareness: ['record-key'], value: 3
    });
    await until(() => second.received.length === 2);
    assert.equal(second.received[1].value, 3);
    assert.equal(second.received[1].organizationId, tenant);
    assert.deepEqual(second.received[1].awareness, ['record-key']);
    assert.equal(second.received[1].broadcast, undefined);
    assert.equal(records.get(second.server.id).socketClientId, 'b'.repeat(24));

    await first.mesh.send({ execute: 'example.control', value: 4 });
    await first.mesh.send({ execute: 'example.control', broadcast: true, value: 5 });
    await until(() => second.received.length === 3);
    assert.equal(second.received[2].value, 5);

    const binary = new Uint8Array(96 * 1024).fill(13);
    const created = new Date(1700000000123);
    const prepared = decode(encode({
        execute: 'example.binary', organizationId: tenant, broadcast: true,
        object: { label: '東京 🗼', created, binary }
    }), { operators: false });
    await first.mesh.send(prepared);
    await until(() => second.received.length === 4);
    assert.deepEqual(second.received[3].object, { label: '東京 🗼', created, binary });

    const evaluations = [];
    first.server.evaluate = async ({ executeAST }) => {
        await delay(5);
        evaluations.push(executeAST);
        return executeAST === '$peer' ? [second.server.id, second.server.id] : '2';
    };
    for (const [server, awareness, expected] of [
        ['', undefined, second.server.id],
        [[], ['record-key'], [second.server.id]],
        [second.server.id, ['missing'], second.server.id],
        [['$peer', second.server.id], ['missing'], [second.server.id]],
        ['$peer', undefined, second.server.id]
    ]) {
        const count = second.received.length;
        await first.mesh.send({ execute: 'db.object.update', organizationId: tenant, cluster: 'test-cluster',
            server, worker: '$worker', awareness });
        await until(() => second.received.length === count + 1);
        assert.deepEqual(second.received[count].server, expected);
        assert.equal(second.received[count].worker, '2');
        assert.equal(second.received[count].serverId, first.server.id);
    }
    assert.equal(evaluations.filter(value => value === '$peer').length, 2);
    const count = second.received.length;
    await first.mesh.send({ execute: 'db.object.read', organizationId: tenant, server: [], awareness: ['missing'] });
    await first.mesh.send({ execute: 'db.object.read', organizationId: tenant, server: '', cluster: 'other-cluster' });
    // Use a following publication as a barrier so an unexpected recipient cannot race the assertion.
    await first.mesh.send({ execute: 'example.barrier', organizationId: tenant, server: second.server.id, worker: [] });
    await until(() => second.received.length > count);
    assert.equal(second.received[count].execute, 'example.barrier');
    assert.deepEqual(second.received[count].worker, []);

    const deliveries = [];
    const worker = { id: 2, process: { send(bytes) {
        const message = decode(bytes, { operators: false });
        deliveries.push(message);
        cluster.emit('message', worker, encode({ ...message, response: true }, { operators: false }));
    } } };
    const listenerSets = [[cluster, 'message'], [cluster, 'exit'], [process, 'orgConnected'], [process, 'orgDisconnected']]
        .map(([emitter, event]) => [emitter, event, new Set(emitter.listeners(event))]);
    t.after(() => {
        for (const [emitter, event, previous] of listenerSets) {
            for (const listener of emitter.listeners(event)) {
                if (!previous.has(listener)) emitter.off(event, listener);
            }
        }
    });
    Object.assign(first.server, { workers: new Map(), cluster: first.mesh });
    Object.assign(second.server, {
        workers: new Map([[worker.id, worker]]),
        organizationWorkers: new Map([[tenant, new Set([worker.id])]])
    });
    first.server.send = IPC.init(first.server, new Map());
    second.server.send = IPC.init(second.server, new Map());
    await first.server.send({ execute: 'db.object.read', organizationId: tenant, cluster: 'test-cluster',
        server: '', worker: [], awareness: ['record-key'] });
    // Server awareness and worker awareness are separate indexes on the destination.
    second.server.workers.awareness = new Map([[tenant, new Map([['worker-ref', new Set([2])]])]]);
    await first.server.send({ execute: 'db.object.read', organizationId: tenant, cluster: 'test-cluster',
        server: '$peer', worker: '', awareness: ['worker-ref'] });
    await until(() => deliveries.length > 0);
    assert.equal(deliveries.length, 1);
    assert.equal(deliveries[0].server, second.server.id);
    assert.equal(deliveries[0].worker, worker.id);
    assert.equal(deliveries[0].serverId, first.server.id);

    first.mesh.closeOrganization(tenant);
    second.mesh.closeOrganization(tenant);
    assert.equal(first.mesh.inbound.socketServer.organizations.has(tenant), false);
    assert.equal(first.mesh.inbound.socketServer.organizations.has(platform), true);
    assert.equal(first.mesh.outbound.connections.size, 1);
});
