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
    const db = { execute: async () => ({}) };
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
        cluster_id: 'cluster-1',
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
