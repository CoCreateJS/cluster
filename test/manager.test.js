import assert from 'node:assert/strict';
import test from 'node:test';
import Http from 'node:http';
import { init } from '../src/manager.js';
import Fetch from '@cocreate/fetch';

let moduleId = 0;
async function setupState(t, { primary = true } = {}) {
    const listeners = new Map(['SIGINT', 'SIGTERM', 'SIGBREAK'].map(signal => [signal, process.listeners(signal)]));
    t.after(() => {
        for (const [signal, previous] of listeners) for (const listener of process.listeners(signal)) {
            if (!previous.includes(listener)) process.removeListener(signal, listener);
        }
    });
    t.mock.method(Http, 'createServer', () => ({ listen() {}, close() {} }));
    const { default: State } = await import(`../src/state.js?manager-test=${++moduleId}`);
    const writes = [], order = [];
    const server = {
        config: { get() {}, async query() {} },
        id: 'server-1', organizationId: 'tenant', host: 'tenant.test', isPrimary: primary,
        workerId: primary ? null : 2, isWorker: !primary, on() {}, workers: new Map(),
        manager: { organizationId: 'parent', send: async () => assert.fail('State uses DB CRUD and server.send for distribution') },
        db: { execute: async request => {
            if (request.execute === 'db.object.read') return { object: [{ uuid: 'server-1', primary: { status: 'running' } }] };
            order.push('local'); writes.push(structuredClone(request)); return { object: [request.object] };
        } }
    };
    server.state = await State.init(server);
    return { server, writes, order };
}

for (const primary of [true, false]) {
    test(`${primary ? 'primary' : 'worker'} state saves use one standard local DB CRUD mutation`, async t => {
        const { server, writes, order } = await setupState(t, { primary });
        await server.state.save('running');
        assert.deepEqual(order, ['local']);
        assert.equal(writes[0].object.uuid, 'server-1');
        assert.equal(writes.length, 1);
        if (primary) assert.equal(writes[0].object.primary.status, 'running');
        else assert.deepEqual(Object.keys(writes[0].object), ['worker2', 'uuid']);
    });
}

test('state persistence does not create a second manager transport operation', async t => {
    const { server, writes } = await setupState(t);
    assert.ok((await server.state.save()).object);
    assert.equal(writes.length, 1);
});

test('manager failures log phase and node context without credentials or raw response errors', async t => {
    const logs = [];
    t.mock.method(console, 'error', (...args) => logs.push(args));
    const config = { get: () => ({ organizationId: 'parent', host: 'parent.test', apiKey: 'private-manager-key' }) };
    const manager = await init({ config, id: 'local-server', clusterId: 'cluster-1', fetch: Fetch });
    const request = { execute: 'workflow.createOrganizationServer', createOrganizationServer: { serverId: 'new-server', clusterId: 'cluster-1' } };
    for (const [phase, respond] of [
        ['transport', () => { throw Object.assign(new TypeError('private-manager-key'), { cause: { code: 'ECONNRESET' } }); }],
        ['http-response', () => new Response('private-provider-error', { status: 503 })],
        ['http-response', () => new Response('private-provider-error', { status: 200 })],
        ['task-response', () => Response.json('private-provider-error')]
    ]) {
        const fetch = t.mock.method(globalThis, 'fetch', respond);
        const before = logs.length;
        await assert.rejects(manager.send(request));
        assert.equal(fetch.mock.callCount(), 1);
        fetch.mock.restore();
        assert.equal(logs.length, before + 1);
        const entry = logs.at(-1)[1];
        assert.equal(entry.phase, phase);
        assert.equal(entry.serverId, 'new-server');
        assert.equal(entry.clusterId, 'cluster-1');
        assert.equal(entry.execute, 'workflow.createOrganizationServer');
    }
    const output = JSON.stringify(logs);
    assert.equal(output.includes('private-manager-key'), false);
    assert.equal(output.includes('private-provider-error'), false);
});
