import assert from 'node:assert/strict';
import test from 'node:test';
import Http from 'node:http';

let moduleId = 0;

async function setup(t) {
    const order = [];
    t.mock.timers.enable({ apis: ['setTimeout'] });
    const listeners = new Map(['SIGINT', 'SIGTERM', 'SIGBREAK'].map(signal => [signal, process.listeners(signal)]));
    t.after(() => {
        for (const [signal, previous] of listeners) {
            for (const listener of process.listeners(signal)) {
                if (!previous.includes(listener)) process.removeListener(signal, listener);
            }
        }
    });
    t.mock.method(Http, 'createServer', () => ({ listen() {}, close() {} }));
    const { default: State, triggerGlobalShutdown } = await import(`../src/state.js?test=${++moduleId}`);
    const server = {
        config: { get() {}, async query() {} },
        id: 'server-1', isPrimary: true, isWorker: true, organizationId: 'platform', host: 'platform.test',
        on() {}, workers: new Map(),
        closeEdgeListeners: () => order.push('cordon'), restoreEdgeListeners() {},
        db: { execute: async request => { if (request.execute === 'db.object.read') return { object: [] }; order.push('persist'); return { object: [request.object] }; } },
        send: () => order.push('shutdown-workers')
    };
    server.state = await State.init(server);
    return { order, server, triggerGlobalShutdown };
}

test('coordinated shutdown persists lifecycle state before worker shutdown and finalizes once', async t => {
    const { order, triggerGlobalShutdown } = await setup(t);
    await triggerGlobalShutdown('SIGTERM', () => order.push('exit'));
    t.mock.timers.tick(1000);
    assert.equal(order[0], 'persist');
    assert.ok(order.indexOf('shutdown-workers') > order.indexOf('persist'));
    assert.equal(order.at(-1), 'exit');
    const completed = [...order];
    await triggerGlobalShutdown('SIGINT');
    assert.deepEqual(order, completed);
});

for (const status of ['failed', 'terminating']) {
    test(`ordinary state saves leave ${status} untouched`, async t => {
        const { server } = await setup(t);
        const methods = [];
        server.db.execute = async request => {
            methods.push(request.execute);
            return { object: [{ primary: { status } }] };
        };
        await server.state.save();
        await server.state.save('stopped');
        assert.deepEqual(methods, ['db.object.read', 'db.object.read']);
    });
    test(`shutdown completes without saving over ${status}`, async t => {
        const { server, order, triggerGlobalShutdown } = await setup(t);
        const requests = [];
        server.db.execute = async request => {
            requests.push(request);
            return { object: [{ _id: server.id, primary: { status } }] };
        };
        await triggerGlobalShutdown('OS_SHUTDOWN', () => order.push('poweroff'));
        t.mock.timers.tick(1000);
        assert.equal(order.at(-1), 'poweroff');
        assert.ok(order.includes('shutdown-workers'));
        assert.equal(requests.length, 2);
        assert.ok(requests.every(request => request.execute === 'db.object.read'));
        assert.equal(requests[0].filter.query.uuid, server.id);
    });
}

test('a failed status read prevents an unchecked lifecycle write', async t => {
    const { server } = await setup(t);
    const methods = [];
    server.db.execute = async request => {
        methods.push(request.execute);
        return { error: ['Database unavailable.'] };
    };
    await assert.rejects(server.state.save('stopped'), /Unable to read server status/);
    assert.deepEqual(methods, ['db.object.read']);
});

test('primary shutdown does not run worker service handlers', async t => {
    const { server, triggerGlobalShutdown } = await setup(t);
    server.isWorker = false;
    let called = false;
    server.shutdownHandlers = new Set([() => { called = true; }]);
    await triggerGlobalShutdown('SIGTERM', () => {});
    assert.equal(called, false);
});

test('primary checkpoints once after all workers exit and finalization is shared', async t => {
    const { server, triggerGlobalShutdown, order } = await setup(t);
    server.isWorker = false;
    server.workers.set(1, {});
    let finish;
    server.repository = { stop: async (reason, options) => {
        assert.equal(reason, 'SIGTERM');
        assert.ok(options.timeoutMs > 0);
        order.push('checkpoint');
        await new Promise(resolve => { finish = resolve; });
        order.push('pushed');
    } };
    await triggerGlobalShutdown('SIGTERM', () => {});
    assert.ok(order.includes('shutdown-workers'));
    assert.ok(!order.includes('checkpoint'));
    server.workers.clear();
    const first = server.state.finalizeShutdown();
    assert.equal(first, server.state.finalizeShutdown());
    finish();
    await first;
    assert.equal(order.filter(value => value === 'checkpoint').length, 1);
    assert.ok(order.indexOf('checkpoint') > order.indexOf('shutdown-workers'));
});

test('single-process shutdown stops local consumers before the checkpoint', async t => {
    const { server, triggerGlobalShutdown, order } = await setup(t);
    server.shutdownHandlers = new Set([() => order.push('stop-ai')]);
    server.repository = { stop: async () => { order.push('checkpoint'); } };
    await triggerGlobalShutdown('SIGTERM', () => {});
    assert.ok(order.indexOf('checkpoint') > order.indexOf('stop-ai'));
});

test('failed primary checkpoint still completes shutdown', async t => {
    const { server, triggerGlobalShutdown, order } = await setup(t);
    t.mock.method(console, 'error', () => {});
    server.repository = { stop: async () => { throw new Error('remote unavailable'); } };
    await triggerGlobalShutdown('SIGTERM', () => order.push('exit'));
    t.mock.timers.tick(1000);
    assert.equal(order.at(-1), 'exit');
});

test('edge listener drain waits for native close callbacks', async () => {
    const { CoCreateServer } = await import('../src/index.js');
    const server = new CoCreateServer();
    server.isWorker = true;
    const order = [];
    const shutdownSignal = new AbortController().signal;
    const listener = {
        listening: true,
        listen() {},
        close(callback, options) {
            assert.equal(options.signal, shutdownSignal);
            order.push('close-start');
            setTimeout(() => {
                this.listening = false;
                order.push('close-finish');
                callback();
            }, 10);
            return this;
        }
    };
    server.tcp = { 443: listener };
    server.quic = {};
    server.state = { shutdownSignal };

    await server.closeEdgeListeners();

    assert.deepEqual(order, ['close-start', 'close-finish']);
});


test('the primary can recover its own Mesh failure without deleting missed-message evidence', async t => {
    const { server } = await setup(t);
    const writes = [];
    server.db.execute = async request => {
        if (request.execute === 'db.object.read') return { object: [{
            primary: { status: 'failed', failure: { source: 'mesh' } }, queuedMessages: [{ uuid: 'missed' }]
        }] };
        writes.push(request);
        return { object: [request.object] };
    };
    await server.state.save('running');
    assert.equal(writes.length, 1);
    assert.equal(writes[0].object.primary.status, 'running');
    assert.equal('queuedMessages' in writes[0].object, false);
    await server.state.save('stopped');
    assert.equal(writes.length, 1, 'shutdown cannot erase a failure');
});
