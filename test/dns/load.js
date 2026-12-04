import assert from 'node:assert/strict';
import { once } from 'node:events';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import Disk from '../../../db/src/server/persistence/server.js';
import { fixture, query, recordScope, soa, tcp, udp } from './fixture.js';

function positiveInteger(value, label) {
    const number = Number(value);
    if (!Number.isSafeInteger(number) || number < 1) throw Error(label + ' must be a positive integer');
    return number;
}

const recordLayout = process.env.DNS_LOAD_LAYOUT ?? 'zone';
const profile = process.env.DNS_LOAD_PROFILE ?? 'mixed';
if (!['mixed', 'routing', 'positive', 'nxdomain'].includes(profile)) throw Error('Invalid DNS load profile');
const zones = positiveInteger(process.env.DNS_LOAD_ZONES ?? 250, 'DNS_LOAD_ZONES');
const owners = positiveInteger(process.env.DNS_LOAD_OWNERS ?? 24, 'DNS_LOAD_OWNERS');
const rrsetSize = positiveInteger(process.env.DNS_LOAD_RRSET_SIZE ?? 1, 'DNS_LOAD_RRSET_SIZE');
if (rrsetSize > 64) throw Error('The load fixture supports up to 64 A records per RRset');
const geographicMetadata = process.env.DNS_LOAD_GEO === '1';
const storageMode = process.env.DNS_LOAD_PERSISTENCE ?? 'memory';
if (!['memory', 'local'].includes(storageMode)) throw Error('Invalid DNS load persistence mode');
const samples = positiveInteger(process.env.DNS_LOAD_SAMPLES ?? 600, 'DNS_LOAD_SAMPLES');
const levels = (process.env.DNS_LOAD_CONCURRENCY ?? '1,4,16,64').split(',')
    .map(value => positiveInteger(value, 'DNS_LOAD_CONCURRENCY'));
if (levels.some(level => level > samples)) throw Error('Concurrency must be at most the sample count');

const scenarios = [
    { name: 'positive', weight: profile === 'routing' ? 12 : 14, type: 1, rcode: 0, answers: rrsetSize, aa: true },
    { name: 'nodata', weight: 3, type: 28, rcode: 0, answers: 0, aa: true },
    { name: 'nxdomain', weight: 2, type: 1, rcode: 3, answers: 0, aa: true },
    { name: 'refused', weight: 1, type: 1, rcode: 5, answers: 0, aa: false }
];
if (profile === 'routing') scenarios.push(
    { name: 'alias', weight: 1, type: 1, rcode: 0, answers: rrsetSize + 1, aa: true },
    { name: 'referral', weight: 1, type: 1, rcode: 0, answers: 0, aa: false, authority: 1 }
);
if (profile === 'positive' || profile === 'nxdomain')
    scenarios.splice(0, scenarios.length, scenarios.find(scenario => scenario.name === profile));
const mix = scenarios.flatMap(scenario => Array(scenario.weight).fill(scenario));
const zoneName = i => `z${i}.test`;
const ownerName = (i, zone) => `www${i}.${zone}`;

function workload(i) {
    // Cycle the full mix in a different order from the declaration above.
    const scenario = mix[i * 7 % mix.length];
    const zone = zoneName((i + Math.floor(i / mix.length)) % zones);
    let name;
    if (scenario.name === 'refused') name = `absent${i}.outside.test`;
    else if (scenario.name === 'nxdomain') name = `absent${i}.${zone}`;
    else if (scenario.name === 'alias') name = 'alias.' + zone;
    else if (scenario.name === 'referral') name = 'www.delegated.' + zone;
    else name = ownerName(Math.floor(i / zones) % owners, zone);
    const packet = query(name, scenario.type, { edns: rrsetSize > 24 });
    packet.writeUInt16BE(i & 0xffff);
    return { scenario, packet };
}

const directory = storageMode === 'local' ? await mkdtemp(join(tmpdir(), 'cocreate-dns-load-')) : undefined;
const writes = { count: 0, bytes: 0 };
const persistence = directory ? await Disk.init({ directory, onIO(event) {
    if (event.phase === 'complete' && event.operation === 'write' && event.success) {
        writes.count++;
        writes.bytes += event.bytes;
    }
} }) : false;
const env = await fixture(['127.0.0.1'], recordLayout, persistence);

function residentMetrics() {
    global.gc?.();
    const memory = process.memoryUsage();
    let trees = 0;
    let indexRoots = 0;
    let indexEntries = 0;
    for (const org of env.runtime.trees.organizations.values()) {
        for (const tree of org.trees.values()) {
            trees++;
            for (const index of tree.config.indexes ?? []) {
                indexRoots++;
                indexEntries += index.count ?? 0;
            }
        }
    }
    return { rssBytes: memory.rss, heapUsedBytes: memory.heapUsed, trees, indexRoots, indexEntries };
}

async function synchronizedStart() {
    if (!process.send) return;
    const ready = once(process, 'message');
    process.send({ phase: 'ready' });
    await ready;
}

async function updateProbe() {
    const database = zoneName(0);
    const scopes = {
        zone: { database, array: 'records' },
        hostname: { database: ownerName(0, database), array: 'A' },
        rrset: { database, array: 'www0' },
        'hostname-type': { database, hostname: 'www0', array: 'A' }
    };
    const target = { ...recordScope, ...scopes[recordLayout] };
    const query = recordLayout === 'zone' ? { name: ownerName(0, database), type: 'A' }
        : recordLayout === 'rrset' ? { type: 'A' } : {};
    const read = await env.runtime.send({ ...target, execute: 'db.object.read', filter: { query, limit: 1 } });
    assert.equal(read.success, true, read.error?.join('; '));
    assert.ok(read.object.length);
    const field = recordLayout === 'rrset' ? 'records.0.data' : 'data';
    const before = { ...writes };
    const update = await env.runtime.send({ ...target, execute: 'db.object.update',
        object: { uuid: read.object[0].uuid, $update: { $set: { [field]: '198.51.100.1' } } } });
    assert.equal(update.success, true, update.error?.join('; '));
    assert.equal(recordLayout === 'rrset' ? update.object[0].records[0].data : update.object[0].data, '198.51.100.1');
    await env.ready();
    if (persistence) await persistence.idle();
    return { responseBytes: Buffer.byteLength(JSON.stringify(update)),
        mutationBytes: Buffer.byteLength(JSON.stringify(update.$update ?? [])),
        fileWrites: writes.count - before.count, bytesWritten: writes.bytes - before.bytes };
}
const roundTrip = {
    udp: packet => udp(env.port, packet),
    tcp: async packet => (await tcp(env.port, [packet]))[0]
};

function percentile(values, fraction) {
    if (!values.length) return null;
    const ordered = values.slice().sort((a, b) => a - b);
    return Number(ordered[Math.ceil(ordered.length * fraction) - 1].toFixed(3));
}

async function measure(transport, concurrency) {
    const cases = workloadCases;
    const perCase = Object.fromEntries(scenarios.map(({ name }) => [name, []]));
    const failures = [];
    let next = 0;

    async function request({ scenario, packet }) {
        const before = performance.now();
        const response = await roundTrip[transport](packet);
        const elapsed = performance.now() - before;
        assert.equal(response.readUInt16BE(0), packet.readUInt16BE(0));
        const flags = response.readUInt16BE(2);
        assert.equal(flags & 0x020f, scenario.rcode, 'response code and TC flag');
        assert.equal(Boolean(flags & 0x0400), scenario.aa, 'AA flag');
        assert.equal(response.readUInt16BE(6), scenario.answers, 'answer count');
        assert.equal(response.readUInt16BE(8), scenario.authority ?? Number(scenario.aa && !scenario.answers), 'authority count');
        return elapsed;
    }

    await Promise.all(cases.slice(0, concurrency).map(request));
    await synchronizedStart();
    const dbCalls = env.calls.length;
    const startedAt = Date.now();
    const start = performance.now();
    await Promise.all(Array.from({ length: concurrency }, async () => {
        while (next < cases.length) {
            const index = next++;
            const entry = cases[index];
            try {
                perCase[entry.scenario.name].push(await request(entry));
            } catch (error) {
                failures.push({ index, scenario: entry.scenario.name, error: error.message });
            }
        }
    }));
    const elapsed = performance.now() - start;
    const endedAt = Date.now();
    const latencies = Object.values(perCase).flat();
    return {
        transport, concurrency, startedAt, endedAt, dbCalls: env.calls.length - dbCalls, attempted: cases.length, completed: latencies.length,
        failures: failures.length, failureExamples: failures.slice(0, 3),
        queriesPerSecond: Math.round(latencies.length * 1000 / elapsed),
        p50ms: percentile(latencies, 0.5), p95ms: percentile(latencies, 0.95), p99ms: percentile(latencies, 0.99),
        cases: Object.fromEntries(Object.entries(perCase).map(([name, values]) => [name,
            { completed: values.length, p95ms: percentile(values, 0.95) }]))
    };
}

const workloadCases = Array.from({ length: samples }, (_, i) => workload(i));
try {
    for (let i = 0; i < zones; i++) {
        const zone = zoneName(i);
        await env.put(zone, [
            { name: zone, type: 'SOA', ttl: 60, data: { ...soa, mname: 'ns.' + zone, rname: 'hostmaster.' + zone } },
            ...(profile === 'routing' ? [
                { name: 'alias.' + zone, type: 'CNAME', ttl: 60, data: ownerName(0, zone) },
                { name: 'delegated.' + zone, type: 'NS', ttl: 60, data: 'ns.delegated.' + zone },
                { name: 'ns.delegated.' + zone, type: 'A', ttl: 60, data: '192.0.2.53' }
            ] : []),
            ...Array.from({ length: owners }, (_, j) => Array.from({ length: rrsetSize }, (_, k) => ({
                name: ownerName(j, zone), type: 'A', ttl: 60, data: `192.0.2.${k + 1}`,
                ...(geographicMetadata && {
                    location: { type: 'Point', coordinates: [-84 + k / 4, 10 + k / 4] }, serverId: `server-${k}`
                })
            }))).flat()
        ]);
    }
    await env.ready();
    if (persistence) await persistence.idle();
    const resident = residentMetrics();
    const seedWrites = { ...writes };
    await env.dns.start();
    const results = [];
    for (const transport of Object.keys(roundTrip)) {
        for (const concurrency of levels) results.push(await measure(transport, concurrency));
    }
    const update = await updateProbe();
    console.log(JSON.stringify({
        node: process.version, recordLayout, profile, zones, addressOwnersPerZone: owners,
        rrsetSize, geographicMetadata, storageMode, resident, seedWrites, update,
        samplesPerPhase: samples, workload: Object.fromEntries(scenarios.map(item => [item.name, item.weight / mix.length])),
        results
    }, null, 2));
    if (results.some(result => result.failures)) process.exitCode = 1;
} finally {
    if (process.connected) process.disconnect();
    try { await env.close(); }
    finally { if (directory) await rm(directory, { recursive: true, force: true }); }
}
