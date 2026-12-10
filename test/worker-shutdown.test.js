import assert from 'node:assert/strict';
import test from 'node:test';

let moduleId = 0;
async function setup(t, stateConfig = {}) {
    const order = [];
    const events = new Map();
    const signals = ['SIGINT', 'SIGTERM', 'SIGBREAK'];
    const previous = new Map(signals.map(signal => [signal, process.listeners(signal)]));
    t.after(() => {
        for (const signal of signals)
            for (const listener of process.listeners(signal))
                if (!previous.get(signal).includes(listener)) process.removeListener(signal, listener);
    });
    t.mock.method(process, 'exit', code => order.push(`exit:${code}`));
    const stateModule = await import(`../src/state.js?worker-test=${++moduleId}`);
    const server = {
        config: { get: async key => key === 'state' ? stateConfig : undefined, async query() {} },
        id: 'worker-node', isPrimary: false, isWorker: true, workerId: 1, organizationId: 'platform',
        on: (name, listener) => events.set(name, listener),
        closeEdgeListeners: () => order.push('cordon'),
        socket: { destroyAll: () => order.push('drain') },
        send: () => {},
        db: { execute: async request => { if (request.execute === 'db.object.read') return { object: [] }; order.push('save'); return { object: [request.object] }; } },
        repository: { stop: () => { throw new Error('workers must not checkpoint repositories'); } },
        shutdownHandlers: new Set()
    };
    server.state = await stateModule.init(server);
    return { order, events, server, ...stateModule };
}

test('worker shutdown starts services before drain and waits only for bounded cleanup', async t => {
    const { order, server, shutdownWorker } = await setup(t);
    let finish;
    server.shutdownHandlers.add(() => {
        order.push('checkpoint');
        return new Promise(resolve => { finish = resolve; });
    });
    const pending = shutdownWorker('SIGTERM');
    await new Promise(resolve => setImmediate(resolve));
    assert.ok(order.indexOf('checkpoint') < order.indexOf('cordon'));
    assert.ok(order.includes('drain'));
    assert.ok(!order.includes('exit:0'));
    assert.equal(shutdownWorker('SIGINT'), pending);
    finish();
    await pending;
    assert.equal(order.at(-1), 'exit:0');
});

for (const status of ['failed', 'terminating']) {
    test(`worker exits without saving over primary ${status}`, async t => {
        const { server, order, shutdownWorker } = await setup(t);
        const methods = [];
        server.db.execute = async request => {
            methods.push(request.execute);
            return { object: [{ primary: { status } }] };
        };
        await shutdownWorker('PRIMARY_SHUTDOWN');
        assert.deepEqual(methods, ['db.object.read']);
        assert.ok(order.includes('drain'));
        assert.equal(order.at(-1), 'exit:0');
    });
}

test('State execution and native process signals each invoke local shutdown services', async t => {
    for (const trigger of ['primary', 'SIGTERM', 'SIGINT', 'restart']) {
        await t.test(trigger, async t => {
            const { server, events, order } = await setup(t);
            const reasons = [];
            server.shutdownHandlers.add(reason => reasons.push(reason));
            if (trigger === 'primary') await server.state.execute({ execute: 'state.shutdown' });
            else if (trigger === 'restart') await server.state.execute({ execute: 'state.restart' });
            else {
                const listener = process.listeners(trigger).at(-1);
                await listener();
            }
            assert.equal(reasons.length, 1);
            assert.equal(order.at(-1), 'exit:0');
        });
    }
});

test('worker hook failure or timeout does not prevent shutdown', async t => {
    const { server, shutdownWorker, order } = await setup(t, {
        shutdownHandlersTimeoutMs: 20,
        shutdownTimeoutMs: 40
    });
    t.mock.method(console, 'error', () => {});
    let signal;
    server.shutdownHandlers.add(() => { throw new Error('failed push'); });
    server.shutdownHandlers.add((reason, controllerSignal) => {
        signal = controllerSignal;
        return new Promise(() => {});
    });
    const pending = shutdownWorker('SIGTERM');
    await pending;
    assert.ok(signal.aborted);
    assert.ok(order.includes('drain'));
    assert.equal(order.at(-1), 'exit:0');
});
