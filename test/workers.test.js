import assert from 'node:assert/strict';
import test from 'node:test';
import { EventEmitter } from 'node:events';
import cluster from 'node:cluster';
import os from 'node:os';
import Workers from '../src/workers.js';

function setup(t, count = 2) {
    const original = new Set(cluster.listeners('exit'));
    t.after(() => {
        for (const listener of cluster.listeners('exit')) if (!original.has(listener)) cluster.removeListener('exit', listener);
    });
    t.mock.method(console, 'log', () => {});
    t.mock.timers.enable({ apis: ['setTimeout'] });
    const forks = [], calls = [];
    t.mock.method(cluster, 'fork', env => {
        const worker = new EventEmitter();
        worker.process = { pid: 1000 + forks.length };
        worker.send = (message, callback) => { calls.push(['send', message]); callback?.(); };
        worker.kill = signal => calls.push(['kill', signal]);
        forks.push({ env, worker });
        return worker;
    });
    const server = {
        id: 'node-1', ip: '192.0.2.1', deployment: { region: 'example', location: { country: 'US' }, cloud: 'cloud-api', dns: [] },
        manager: { organizationId: 'parent', host: 'parent.test', apiKey: 'test-only' },
        state: {
            evaluatePrimaryFallback: () => calls.push('fallback'),
            save: async status => calls.push(status), getServerObject: object => object
        },
        db: { execute: async request => calls.push(request) },
        repository: { publish: async () => calls.push('repository') }
    };
    const workers = new Workers(server);
    server.workers = workers;
    server.send = payload => { calls.push(['server.send', payload]); return Promise.resolve(payload); };
    workers.configureWorkers(count);
    const exit = async (worker, code = 0) => cluster.listeners('exit').at(-1)(worker, code, null);
    return { workers, server, forks, calls, exit };
}
test('add returns the ID-keyed tracked record and Map reads retain their interface', t => {
    const { workers, forks } = setup(t);
    const record = workers.add();
    assert(workers instanceof Map);
    assert.equal(workers.workers, workers);
    assert.equal(record.id, 1);
    assert.equal(record.process, forks[0].worker);
    assert.equal(workers.get(record.id), record);
    assert.deepEqual([...workers], [[record.id, record]]);
    assert.deepEqual([...workers.values()], [record]);
    assert.equal(workers.size, 1);
    assert.equal(Object.hasOwn(workers, 'add'), false);
    assert.equal(workers.fork, undefined);
});

test('startup configuration stays private and does not pretend planned workers already exist', async t => {
    const { workers, server, forks } = setup(t);
    t.mock.method(os, 'cpus', () => Array.from({ length: 4 }, () => ({})));
    workers.configureWorkers(-1);
    assert.equal(workers.size, 0);
    assert.equal('totalWorkers' in workers, false);
    assert.equal('totalWorkers' in server, false);
    assert.equal(Object.keys(workers.initialState()).filter(key => /^worker\d+$/.test(key)).length, 3);
    await workers.setupPrimaryCluster();
    assert.equal(workers.size, 3);
    assert.equal(forks.length, 3);
});

test('single-process identity stays separate from live child count', t => {
    const { workers, server } = setup(t, 0);
    assert.equal(server.isPrimary, true);
    assert.equal(workers.workerId, 1);
    assert.equal(server.workerId, 1);
    assert.equal(server.isWorker, true);
    assert.equal(workers.size, 0);
    const child = workers.add();
    assert.equal(child.id, 2, 'the primary worker ID is not assigned to a new child');
});

test('process roles are independent for zero, one, and multiple configured workers', () => {
    for (const count of [0, 1, 3]) {
        const server = {};
        const workers = new Workers(server);
        workers.configureWorkers(count);
        assert.equal(server.isPrimary, true);
        assert.equal(server.isWorker, count === 0);
        assert.equal(workers.isPrimary, true);
    }

    const server = {};
    const workers = new Workers(server);
    workers.isPrimary = false;
    workers.configureWorkers(1);
    assert.equal(server.isPrimary, false);
    assert.equal(server.isWorker, true);
});

test('add passes custom environment options while preserving runtime bootstrap identity', t => {
    const { workers, server, forks } = setup(t);
    const record = workers.add({ FEATURE: 'enabled', WORKER_ID: 'override', serverId: 'override' });
    assert.equal(record.id, 1);
    assert.deepEqual(forks[0].env, {
        FEATURE: 'enabled', WORKER_ID: '1', serverId: server.id, SERVER_IP: server.ip,
        SERVER_BIND_IP: '', SERVER_DEPLOYMENT: JSON.stringify(server.deployment)
    });
});

test('set updates metadata in place without modifying process identity or readiness', t => {
    const { workers } = setup(t);
    const record = workers.add();
    const process = record.process, pid = record.pid;
    assert.equal(workers.set(record.id, { label: 'updated', region: 'example', id: 99, pid: -1, process: {}, isListening: true }), undefined);
    assert.equal(workers.get(record.id), record);
    assert.equal(record.label, 'updated');
    assert.equal(record.region, 'example');
    assert.equal(record.id, 1);
    assert.equal(record.pid, pid);
    assert.equal(record.process, process);
    assert.equal(record.isListening, false);
    assert.throws(() => workers.set(99, { label: 'missing' }), /not tracked/);
    assert.equal(workers.size, 1);
});

test('delete signals the native worker once, keeps tracking until exit, and suppresses respawn', async t => {
    const { workers, forks, calls, exit } = setup(t);
    const record = workers.add();
    assert.equal(workers.delete(record.id), undefined);
    workers.delete(record.id);
    assert.equal(workers.get(record.id), record);
    assert.equal(workers.size, 1);
    assert.equal(calls.filter(item => Array.isArray(item) && item[0] === 'kill' && item[1] === 'SIGTERM').length, 1);
    await exit(record.process);
    assert.equal(workers.size, 0);
    t.mock.timers.tick(2000);
    assert.equal(forks.length, 1);
});

test('delete uses the native process signal for graceful State cleanup', async t => {
    const { workers, calls, exit } = setup(t);
    const record = workers.add();
    workers.delete(record.id);
    assert(calls.some(item => Array.isArray(item) && item[0] === 'kill' && item[1] === 'SIGTERM'));
    assert.equal(workers.size, 1);
    await exit(record.process);
    assert.equal(workers.size, 0);
});

test('clear uses lifecycle deletion rather than dropping live process references', async t => {
    const { workers, forks, exit } = setup(t);
    workers.add(); workers.add();
    assert.equal(workers.clear(), undefined);
    assert.equal(workers.size, 2);
    for (const { worker } of forks) await exit(worker);
    assert.equal(workers.size, 0);
    t.mock.timers.tick(2000);
    assert.equal(forks.length, 2);
});

test('unexpected exits respawn with the same ID and environment', async t => {
    const { workers, forks, calls, exit } = setup(t);
    const first = workers.add({ FEATURE: 'enabled' });
    workers.add();
    workers.setListening(1, true);
    workers.setListening(2, true);
    await exit(first.process, 1);
    assert.equal(workers.size, 1);
    t.mock.timers.tick(1999);
    assert.equal(forks.length, 2);
    t.mock.timers.tick(1);
    assert.equal(forks.length, 3);
    assert.equal(forks[2].env.WORKER_ID, String(first.id));
    assert.equal(forks[2].env.FEATURE, 'enabled');
    assert.equal(workers.get(first.id).isListening, false);
    assert.equal(calls.includes('repository'), false);
});

test('delete cancels a pending replacement after an unexpected exit', async t => {
    const { workers, forks, exit } = setup(t);
    const record = workers.add();
    await exit(record.process, 1);
    workers.delete(record.id);
    t.mock.timers.tick(2000);
    assert.equal(forks.length, 1);
    assert.equal(workers.size, 0);
    assert.equal(workers.add().id, record.id);
});

test('draining removes workers without respawning and completes after the last exit', async t => {
    const { workers, server, forks, exit } = setup(t);
    await workers.setupPrimaryCluster();
    server.state.isDraining = true;
    let completed = 0;
    server.state.shutdownCompletionCallback = () => completed++;
    await exit(forks[0].worker);
    assert.equal(completed, 0);
    await exit(forks[1].worker);
    assert.equal(completed, 1);
    t.mock.timers.tick(2000);
    assert.equal(workers.size, 0);
    assert.equal(forks.length, 2);
});

test('worker processes cannot create children and unrelated exits do not spawn replacements', async t => {
    const { workers, forks, exit } = setup(t);
    workers.add();
    await exit({ process: { pid: 99999 } }, 1);
    t.mock.timers.tick(2000);
    assert.equal(forks.length, 1);
    workers.isPrimary = false;
    assert.equal(await workers.setupPrimaryCluster(), false);
    assert.throws(() => workers.add(), /Only the primary/);
});

test('CoCreateServer exposes the managed Map without a runtime totalWorkers property', async () => {
    const { CoCreateServer, ClusterManager } = await import('../src/index.js');
    const server = new CoCreateServer();
    assert(server.workers instanceof Workers);
    assert.equal(server.send, undefined, 'Cluster does not install a parallel send lifecycle');
    assert.equal(ClusterManager, Workers);
    assert.equal('totalWorkers' in server, false);
});

test('worker listening readiness comes from Node cluster lifecycle events', t => {
    const { workers, forks } = setup(t, 2);
    let ready = 0;
    workers.server.state.workersReady = () => { ready++; };
    const first = workers.add();
    const second = workers.add();
    forks[0].worker.emit('listening', {});
    assert.equal(first.isListening, true);
    assert.equal(ready, 0);
    forks[1].worker.emit('listening', {});
    assert.equal(second.isListening, true);
    assert.equal(ready, 1);
});

test('CoCreateServer initializes clusterId from the standardized process environment key', async t => {
    const { CoCreateServer } = await import('../src/index.js');
    const previous = process.env.clusterId;
    t.after(() => {
        if (previous === undefined) delete process.env.clusterId;
        else process.env.clusterId = previous;
    });
    process.env.clusterId = 'cluster-from-env';
    assert.equal(new CoCreateServer().clusterId, 'cluster-from-env');
    delete process.env.clusterId;
    assert.equal(new CoCreateServer().clusterId, null);
});

test('delete during exit persistence also suppresses the pending crash replacement', async t => {
    const { workers, server, forks, exit } = setup(t);
    const record = workers.add();
    let release;
    server.db.execute = () => new Promise(resolve => { release = resolve; });
    const leaving = exit(record.process, 1);
    assert.equal(workers.size, 0);
    workers.delete(record.id);
    release({});
    await leaving;
    t.mock.timers.tick(2000);
    assert.equal(forks.length, 1);
    assert.equal(server.isWorker, false, 'live count does not change the process role');
});


test('readiness updates after delete cannot mark the stopping worker as listening', t => {
    const { workers } = setup(t);
    const record = workers.add();
    workers.delete(record.id);
    workers.setListening(record.id, true);
    assert.equal(record.isListening, false);
});


test('startup profile clears obsolete persisted worker fields using configuration before any child exists', t => {
    const { workers, forks } = setup(t, 3);
    const profile = workers.initialState({
        worker1: { pid: 1 }, worker3: { pid: 3 }, worker4: { pid: 4 }, worker12: { pid: 12 },
        workerId: 99, totalWorkers: 99, manager: { host: 'parent.test' }
    });
    assert.equal(workers.size, 0);
    assert.equal(forks.length, 0);
    assert.equal(profile.totalWorkers, 0);
    assert.equal(profile.worker1.status, 'stopped');
    assert.equal(profile.worker2.status, 'stopped');
    assert.equal(profile.worker3.status, 'stopped');
    assert.equal(profile['$unset.worker4'], true);
    assert.equal(profile['$unset.worker12'], true);
    assert.equal(profile['$unset.worker1'], undefined);
    assert.equal(profile['$unset.worker3'], undefined);
    assert.equal(profile['$unset.workerId'], undefined);
    assert.equal(profile['$unset.manager'], undefined);
});

test('single-process startup retains worker1 profile and clears old child slots', t => {
    const { workers } = setup(t, 1);
    const profile = workers.initialState({ worker1: {}, worker2: {} });
    assert.equal(profile.worker1.status, 'stopped');
    assert.equal(profile['$unset.worker1'], undefined);
    assert.equal(profile['$unset.worker2'], true);
    assert.doesNotThrow(() => workers.initialState(null));
});

test('awaited event dispatch returns the envelope and respects once listeners', async () => {
    const { CoCreateServer } = await import('../src/index.js');
    const server = new CoCreateServer();
    let calls = 0;
    server.once('example.request', async payload => {
        await new Promise(resolve => setImmediate(resolve));
        calls++;
        return { ...payload, result: 'done' };
    });
    const payload = { execute: 'example.request', uuid: 'event-uuid' };
    assert.equal((await server.emitAsync(payload.execute, payload)).result, 'done');
    assert.equal(await server.emitAsync(payload.execute, payload), payload);
    assert.equal(calls, 1);
});

for (const [configured, expected] of [[-1, 7], [-2, 6], ['-2', 6], [-20, 1]]) {
    test(`worker configuration ${configured} on eight CPUs resolves to ${expected}`, async t => {
        t.mock.method(os, 'cpus', () => Array.from({ length: 8 }, () => ({})));
        const { workers, server, forks } = setup(t, configured);
        assert.equal(server.isWorker, expected === 1);
        assert.equal(await workers.setupPrimaryCluster(), expected > 1);
        assert.equal(forks.length, expected === 1 ? 0 : expected);
        assert.equal(workers.size, forks.length);
    });
}
