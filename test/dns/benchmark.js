import assert from 'node:assert/strict';
import { decode, encode } from '../../src/dns.js';
import { fixture, query, recordScope, scope, tcp, udp } from './fixture.js';

const sizes = process.argv.slice(2).map(Number);
if (!sizes.length) sizes.push(10, 100, 1000);
const samples = Number(process.env.DNS_BENCH_SAMPLES ?? 320);
const concurrency = 16;
const env = await fixture(['127.0.0.1']);

async function measure(label, fn, { count = samples, parallel = 1 } = {}) {
    await Promise.all(Array.from({ length: parallel }, (_, i) => fn(i)));
    const latencies = [];
    const start = performance.now();
    let next = 0;
    await Promise.all(Array.from({ length: parallel }, async () => {
        while (next < count) {
            const index = next++;
            const before = performance.now();
            await fn(index);
            latencies.push(performance.now() - before);
        }
    }));
    const elapsed = performance.now() - start;
    latencies.sort((a, b) => a - b);
    return { label, count, parallel, opsPerSecond: Math.round(count * 1000 / elapsed),
        p95ms: Number(latencies[Math.ceil(count * 0.95) - 1].toFixed(3)) };
}

const output = [];
try {
    await env.dns.start();
    let total = 0;
    for (const size of sizes) {
        for (; total < size; total++) {
            await env.put(`z${total}.test`, { name: `www.z${total}.test`, type: 'A', ttl: 60, data: '192.0.2.1' });
            env.calls.length = 0;
        }
        await env.ready();
        const batch = [];
        const packet = i => query(`www.z${i % size}.test`);
        const initial = decode(packet(0));
        const initialResponse = await env.dns.resolve(initial);
        assert.equal(initialResponse.answers[0].data, '192.0.2.1');

        if (!output.length) {
            const sync = (label, fn) => {
                for (let i = 0; i < 5000; i++) fn();
                const count = 50000;
                const start = performance.now();
                for (let i = 0; i < count; i++) fn();
                return { label, count, opsPerSecond: Math.round(count * 1000 / (performance.now() - start)) };
            };
            const wire = packet(0);
            output.push(sync('decode', () => decode(wire)), sync('encode', () => encode(initial, initialResponse)));
        }
        batch.push(await measure('zone-metadata', async i => {
            const database = `z${i % size}.test`;
            const result = await env.runtime.send({ ...scope, execute: 'db.database.read',
                filter: { query: { name: { $in: [`www.${database}`, database, 'test', '.'] } }, limit: 0 } });
            assert.equal(result.database.length, 1);
        }));
        batch.push(await measure('record-rrset', async i => {
            const database = `z${i % size}.test`;
            const result = await env.runtime.send({ ...recordScope, database, execute: 'db.object.read',
                filter: { query: { name: `www.${database}`, type: { $in: [1, 'A', 'TYPE1'] } }, limit: 0 } });
            assert.equal(result.object.length, 1);
        }));
        env.calls.length = 0;
        batch.push(await measure('resolve', async i => {
            assert.equal((await env.dns.resolve(decode(packet(i)))).answers.length, 1);
        }));
        const dbReadsPerResolve = env.calls.length / (samples + 1);
        const udpRoundTrip = async i => assert.equal((await udp(env.port, packet(i))).readUInt16BE(6), 1);
        const tcpRoundTrip = async i => assert.equal((await tcp(env.port, [packet(i)]))[0].readUInt16BE(6), 1);
        batch.push(await measure('udp', udpRoundTrip));
        batch.push(await measure('tcp', tcpRoundTrip));
        batch.push(await measure('udp-concurrent', udpRoundTrip, { parallel: concurrency }));
        batch.push(await measure('tcp-concurrent', tcpRoundTrip, { parallel: concurrency }));
        output.push({ zones: size, dbReadsPerResolve, measures: batch });
    }
    console.log(JSON.stringify({ node: process.version, results: output }, null, 2));
} finally { await env.close(); }
