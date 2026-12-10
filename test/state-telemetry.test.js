import assert from 'node:assert/strict';
import test from 'node:test';
import { EventEmitter } from 'node:events';

let moduleId = 0;

test('worker State applies configured proxy and cordon thresholds from local telemetry events', async t => {
    const processListeners = new Map(['SIGINT', 'SIGTERM', 'SIGBREAK'].map(signal => [signal, process.listeners(signal)]));
    t.after(() => {
        for (const [signal, previous] of processListeners) {
            for (const listener of process.listeners(signal)) {
                if (!previous.includes(listener)) process.removeListener(signal, listener);
            }
        }
    });

    let queryOptions;
    const db = { execute: async request => {
        if (request.execute === 'db.object.read') return { success: true, object: [{ primary: { status: 'running' } }] };
        return { success: true };
    } };
    const config = { get() {}, async query(type) {
        queryOptions = type;
        return {
            enabled: true,
            proxy: { memory: { on: 75, off: 60 } },
            cordon: { memory: { on: 90, off: 85 } }
        };
    } };

    const { default: State } = await import(`../src/state.js?telemetry-test=${++moduleId}`);
    const server = new EventEmitter();
    Object.assign(server, {
        isPrimary: false,
        isWorker: true,
        workerId: 1,
        id: 'server-1',
        organizationId: 'org-1',
        host: 'server.example',
        clusterId: 'cluster-1',
        db, config,
        send: () => {},
        closeEdgeListeners: () => {},
        restoreEdgeListeners: () => {},
        workers: new Map()
    });
    server.state = await State.init(server);

    assert.equal(queryOptions, 'state');
    assert.equal(server.state.config.proxy.memory.on, 75);

    server.emit('telemetry', { data: {
        memory: { min: 74, max: 76 }
    } });
    await new Promise(resolve => setImmediate(resolve));
    assert.equal(server.state.isProxy, true);
    assert.equal(server.state.isCordon, false);

    server.emit('telemetry', { data: {
        memory: { min: 88, max: 91 }
    } });
    await new Promise(resolve => setImmediate(resolve));
    assert.equal(server.state.isProxy, true);
    assert.equal(server.state.isCordon, true);

    server.emit('telemetry', { data: {
        memory: { min: 59, max: 84 }
    } });
    await new Promise(resolve => setImmediate(resolve));
    assert.equal(server.state.isProxy, false);
    assert.equal(server.state.isCordon, false);

    server.isProxy = false;
    server.emit('telemetry', { data: { memory: { min: 80, max: 90 } } });
    await new Promise(resolve => setImmediate(resolve));
    assert.equal(server.state.isProxy, false, 'explicit false disables the proxy telemetry policy');
});

test('standalone primary-worker applies independent DNS and proxy telemetry policies', async t => {
    const processListeners = new Map(['SIGINT', 'SIGTERM', 'SIGBREAK'].map(signal => [signal, process.listeners(signal)]));
    t.after(() => {
        for (const [signal, previous] of processListeners) {
            for (const listener of process.listeners(signal)) {
                if (!previous.includes(listener)) process.removeListener(signal, listener);
            }
        }
    });

    const writes = [];
    const db = { execute: async request => {
        if (request.execute === 'db.object.read') return { success: true, object: [{ primary: { status: 'running' } }] };
        writes.push(request);
        return { success: true };
    } };
    const config = { get() {}, async query() {
        return {
            enabled: true,
            dns: { cpu: { on: 70, off: 55 } },
            proxy: { memory: { on: 85, off: 65 } }
        };
    } };

    const { default: State } = await import(`../src/state.js?standalone-telemetry=${++moduleId}`);
    const server = new EventEmitter();
    Object.assign(server, {
        isPrimary: true,
        isWorker: true,
        workerId: 1,
        id: 'standalone-server',
        organizationId: 'org-1',
        host: 'server.example',
        db,
        config,
        send: () => assert.fail('Local telemetry policies must not send communication envelopes'),
        workers: new Map(),
        closeEdgeListeners() {},
        restoreEdgeListeners() {}
    });
    server.state = await State.init(server);
    assert.equal(server.listenerCount('telemetry'), 1, 'primary worker responsibilities register telemetry handling');

    const emitTelemetry = async data => {
        server.emit('telemetry', { data });
        await new Promise(resolve => setImmediate(resolve));
    };

    await emitTelemetry({ cpu: { min: 60, max: 75 }, memory: { min: 70, max: 75 } });
    assert.equal(server.state.isDNS, true);
    assert.equal(server.state.isProxy, false);

    await emitTelemetry({ cpu: { min: 60, max: 65 }, memory: { min: 75, max: 90 } });
    assert.equal(server.state.isDNS, true);
    assert.equal(server.state.isProxy, true);

    await emitTelemetry({ cpu: { min: 50, max: 55 }, memory: { min: 70, max: 75 } });
    assert.equal(server.state.isDNS, false);
    assert.equal(server.state.isProxy, true);

    server.isDNS = false;
    await emitTelemetry({ cpu: { min: 30, max: 95 }, memory: { min: 60, max: 64 } });
    assert.equal(server.state.isDNS, false, 'explicit DNS disable skips its telemetry policy');
    assert.equal(server.state.isProxy, false, 'proxy recovery remains independent of DNS policy');
    assert.ok(writes.some(request => request.execute === 'db.object.update' &&
        request.object.state?.isDNS === true && request.object.state?.isProxy === true),
    'the primary publishes dynamic state through the existing server record');
});
