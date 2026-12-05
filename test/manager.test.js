import assert from 'node:assert/strict';
import test from 'node:test';
import Http from 'node:http';
import { init } from '../src/manager.js';
import Fetch from '../src/fetch.js';

let moduleId = 0;
async function setupState(t, { primary = true, failedMirror = false } = {}) {
    const listeners = new Map(['SIGINT', 'SIGTERM', 'SIGBREAK'].map(signal => [signal, process.listeners(signal)]));
    t.after(() => {
        for (const [signal, previous] of listeners) for (const listener of process.listeners(signal)) {
            if (!previous.includes(listener)) process.removeListener(signal, listener);
        }
    });
    t.mock.method(Http, 'createServer', () => ({ listen() {}, close() {} }));
    const { default: State } = await import(`../src/state.js?manager-test=${++moduleId}`);
    const writes = [], mirrors = [], order = [];
    const server = {
        config: { get() {}, async query() {} },
        id: 'server-1', organizationId: 'tenant', host: 'tenant.test', isPrimary: primary,
        workerId: primary ? null : 2, isWorker: !primary, on() {}, workers: new Map(),
        manager: { organizationId: 'parent', send: async request => {
            order.push('mirror'); mirrors.push(structuredClone(request));
            if (failedMirror) throw new Error('offline');
        } },
        db: { execute: async request => {
            if (request.execute === 'db.object.read') return { object: [{ uuid: 'server-1', primary: { status: 'running' } }] };
            order.push('local'); writes.push(structuredClone(request)); return { object: [request.object] };
        } }
    };
    server.state = await State.init(server);
    return { server, writes, mirrors, order };
}

for (const primary of [true, false]) {
    test(`${primary ? 'primary' : 'worker'} state save mirrors exactly its existing patch`, async t => {
        const { server, writes, mirrors, order } = await setupState(t, { primary });
        await server.state.save('running');
        assert.deepEqual(order, ['local', 'mirror']);
        const { uuid, ...patch } = writes[0].object;
        assert.equal(uuid, 'server-1');
        assert.deepEqual(mirrors, [{
            ...writes[0], object: patch, filter: { query: { uuid }, limit: 1 }
        }]);
        assert.equal(writes.length, 1);
        if (primary) assert.equal(writes[0].object.primary.status, 'running');
        else assert.deepEqual(Object.keys(writes[0].object), ['worker2', 'uuid']);
    });
}

test('failed manager delivery preserves successful local persistence without repeating the write', async t => {
    t.mock.method(console, 'error', () => {});
    const { server, writes, mirrors } = await setupState(t, { failedMirror: true });
    assert.ok((await server.state.save()).object);
    assert.equal(writes.length, 1);
    assert.equal(mirrors.length, 1);
});

test('manager failures log phase and node context without credentials or raw response errors', async t => {
    const logs = [];
    t.mock.method(console, 'error', (...args) => logs.push(args));
    const config = { get: () => ({ organizationId: 'parent', host: 'parent.test', apiKey: 'private-manager-key' }) };
    const manager = await init({ config, id: 'local-server', cluster_id: 'cluster-1', fetch: Fetch });
    const request = { execute: 'workflow.createOrganizationServer', createOrganizationServer: { serverId: 'new-server', cluster_id: 'cluster-1' } };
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
        assert.equal(entry.cluster_id, 'cluster-1');
        assert.equal(entry.execute, 'workflow.createOrganizationServer');
    }
    const output = JSON.stringify(logs);
    assert.equal(output.includes('private-manager-key'), false);
    assert.equal(output.includes('private-provider-error'), false);
});
