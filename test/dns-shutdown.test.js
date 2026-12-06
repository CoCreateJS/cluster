import assert from 'node:assert/strict';
import http from 'node:http';
import { once } from 'node:events';
import test from 'node:test';
import { fixture, query, tcp, zone } from '../../dns/test/dns/fixture.js';

test('single-process shutdown closes DNS through its own shutdown handler', async t => {
    const env = await fixture(['127.0.0.1']);
    t.after(env.close);
    const signals = ['SIGINT', 'SIGTERM', 'SIGBREAK'];
    const previous = signals.map(signal => process.listeners(signal));
    t.after(() => signals.forEach((signal, index) => {
        for (const listener of process.listeners(signal)) {
            if (!previous[index].includes(listener)) process.removeListener(signal, listener);
        }
    }));

    t.mock.method(http, 'createServer', () => ({ listen() {}, close() {} }));
    const { init, triggerGlobalShutdown } = await import('../src/state.js');
    const server = Object.assign(env.server, {
        dns: env.dns, id: 'dns-test', isPrimary: true, isWorker: true,
        organizationId: 'dns-fixture', workers: new Map(),
        closeEdgeListeners() {}, restoreEdgeListeners() {},
        config: { get: () => ({}), query: async () => ({}) },
        db: { execute: async () => ({ success: true, object: [] }) }
    });
    server.state = await init(server);
    const stopped = Promise.withResolvers();
    await triggerGlobalShutdown('fixture-shutdown', stopped.resolve);
    await assert.rejects(tcp(env.port, [query(zone)]), { code: 'ECONNREFUSED' });
    await stopped.promise;
});
