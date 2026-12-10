import assert from 'node:assert/strict';
import test from 'node:test';
import { EventEmitter } from 'node:events';

let moduleId = 0;

async function setup(t, overrides = {}) {
    const processListeners = new Map(['SIGINT', 'SIGTERM', 'SIGBREAK'].map(signal =>
        [signal, process.listeners(signal)]));
    t.after(() => {
        for (const [signal, previous] of processListeners) {
            for (const listener of process.listeners(signal)) {
                if (!previous.includes(listener)) process.removeListener(signal, listener);
            }
        }
    });
    t.mock.method(console, 'log', () => {});
    const { default: State } = await import(`../src/state.js?execute-test=${++moduleId}`);
    const server = new EventEmitter();
    Object.assign(server, {
        id: 'server-a',
        workerId: 1,
        isPrimary: false,
        isWorker: true,
        organizationId: 'org-a',
        host: 'server-a.example',
        config: { get() {}, async query() { return undefined; } },
        ipcSend() {},
        closeEdgeListeners: async () => {},
        restoreEdgeListeners: async () => {},
        workers: new Map(),
        ...overrides
    });
    server.state = await State.init(server);
    return server;
}

test('state.execute runs locally when no destination is supplied', async t => {
    const server = await setup(t);
    await server.state.execute({ execute: 'state.cordon', value: true });
    assert.equal(server.state.isCordon, true);
});

test('state.execute runs locally when server and worker destinations match', async t => {
    const server = await setup(t);
    await server.state.execute({ execute: 'state.drain', server: 'server-a', worker: 1, value: true });
    assert.equal(server.state.isDraining, true);
    assert.equal(server.state.isCordon, true);
});

test('state.execute forwards a different server and returns its response without local execution', async t => {
    const calls = [];
    const response = { success: true, accepted: true };
    const server = await setup(t, { send: async payload => { calls.push(payload); return response; } });
    const payload = { execute: 'state.cordon', server: 'server-b', value: true };
    assert.equal(await server.state.execute(payload), response);
    assert.deepEqual(calls, [payload]);
    assert.equal(server.state.isCordon, false);
});

test('state.execute forwards a different worker and returns its response without local execution', async t => {
    const calls = [];
    const response = { success: true, workerId: 2 };
    const server = await setup(t, { send: async payload => { calls.push(payload); return response; } });
    const payload = { execute: 'state.shed', worker: 2, organizations: ['org-b'] };
    assert.equal(await server.state.execute(payload, { send: false }), response);
    assert.deepEqual(calls, [payload]);
    assert.equal(server.state.isShedding, false);
});

test('primary State forwards a local worker control through native IPC when server.send is unavailable', async t => {
    const calls = [];
    const server = await setup(t, {
        isPrimary: true,
        isWorker: false,
        workerId: undefined,
        ipcSend: async payload => { calls.push(payload); return { accepted: true }; }
    });
    const payload = { execute: 'state.cordon', server: 'server-a', worker: 1, value: true };
    assert.deepEqual(await server.state.execute(payload), { accepted: true });
    assert.deepEqual(calls, [{ ...payload, execute: 'cordon' }]);
    assert.equal(server.state.isCordon, false);
});

test('legacy State events enter the standardized execution lifecycle', async t => {
    const server = await setup(t);
    server.emit('cordon', { value: true });
    await new Promise(resolve => setImmediate(resolve));
    assert.equal(server.state.isCordon, true);
});

test('state.execute rejects unknown module operations', async t => {
    const server = await setup(t);
    await assert.rejects(server.state.execute({ execute: 'state.unknown' }), /Unknown State operation/);
});
