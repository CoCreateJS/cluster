import assert from 'node:assert/strict';
import { EventEmitter, once } from 'node:events';
import net from 'node:net';
import dgram from 'node:dgram';
import { createRuntime } from '../../../db/test-support/runtime.mjs';
import { defaultConfiguration } from '../../../db/src/server/configuration.js';
import { waitForIdle } from '../../../db/test/benchmarks/shared/wait-for-index.mjs';
import DNS from '../../src/dns.js';

export const zone = 'example.test';
export const soa = { mname: 'ns.example.test', rname: 'hostmaster.example.test',
    serial: 1, refresh: 3600, retry: 600, expire: 86400, minimum: 25 };
export const scope = { organizationId: 'dns-fixture', storage: 'dns' };
export const recordScope = { ...scope, array: 'records' };

export function query(name, type = 1, options = {}) {
    const labels = name === '.' ? [] : name.replace(/\.$/, '').split('.');
    const question = Buffer.concat([...labels.map(label => Buffer.concat([Buffer.from([label.length]), Buffer.from(label)])),
        Buffer.from([0, type >> 8, type & 255, 0, 1])]);
    const header = Buffer.from('123401000001000000000000', 'hex');
    if (!options.edns) return Buffer.concat([header, question]);
    header[11] = 1;
    const opt = Buffer.from('00002904d0000000000000', 'hex');
    opt.writeUInt16BE(options.size ?? 1232, 3);
    opt[6] = options.version ?? 0;
    const data = options.data ?? Buffer.alloc(0);
    opt.writeUInt16BE(data.length, 9);
    return Buffer.concat([header, question, opt, data]);
}

export async function fixture(addresses = ['127.0.0.1', '::1'], recordLayout = 'zone', persistence = false) {
    const probe = net.createServer().listen(0, '127.0.0.1');
    await once(probe, 'listening');
    const { port } = probe.address();
    await new Promise(resolve => probe.close(resolve));
    const server = Object.assign(new EventEmitter(), {
        organizationId: scope.organizationId,
        config: { get: () => ({ enabled: true, port, addresses, defaultTTL: 73, recordLayout }) }
    });
    const roots = recordLayout === 'hostname-type' ? {
        ...defaultConfiguration().roots, hostname: { parent: 'database' }, array: { parent: 'hostname' }
    } : undefined;
    const runtime = await createRuntime(server, { persistence, roots });
    const calls = [];
    const errors = [];
    server.on('dnsError', error => errors.push(error));
    server.db = { execute: request => { calls.push(request.execute); return runtime.send(request); } };
    const dns = await DNS(server);
    const create = async (database, array, object, hostname) => {
        const result = await runtime.send({ ...recordScope, database, array, ...(hostname !== undefined && { hostname }), execute: 'db.object.create', object });
        assert.equal(result.success, true, result.error?.join('; '));
    };
    const put = async (database, objects) => {
        if (recordLayout === 'zone') return create(database, 'records', objects);
        const owners = new Map();
        for (const { name, type, ...record } of Array.isArray(objects) ? objects : [objects]) {
            if (!owners.has(name)) owners.set(name, new Map());
            const types = owners.get(name);
            if (!types.has(type)) types.set(type, []);
            types.get(type).push(record);
        }
        for (const [owner, types] of owners) {
            if (recordLayout === 'hostname') {
                for (const [type, records] of types) await create(owner, type, records);
                continue;
            }
            const relative = owner === database ? '@' : database === '.' ? owner : owner.slice(0, -database.length - 1);
            const array = relative === '@' && owner !== database ? '\\064' : relative;
            if (recordLayout === 'hostname-type') {
                for (const [type, records] of types) await create(database, type, records, array);
                continue;
            }
            const sets = [...types].map(([type, records]) => {
                const { ttl } = records[0];
                assert.ok(records.every(record => record.ttl === ttl), 'TTL must be shared within an RRset');
                return { type, ttl, records: records.map(({ ttl, ...value }) => value) };
            });
            await create(database, array, sets);
        }
    };
    return { dns, port, put, runtime, server, calls, errors, ready: () => waitForIdle(runtime),
        close: async () => { await dns.stop(); await runtime.close(); } };
}

export async function udp(port, packet, host = '127.0.0.1') {
    const socket = dgram.createSocket(net.isIP(host) === 6 ? 'udp6' : 'udp4');
    try {
        const reply = once(socket, 'message', { signal: AbortSignal.timeout(3000) });
        socket.send(packet, port, host);
        return (await reply)[0];
    } finally { socket.close(); }
}

export async function tcp(port, packets, host = '127.0.0.1') {
    const connection = net.connect(port, host);
    connection.setTimeout(3000, () => connection.destroy(Error('TCP fixture timeout')));
    try {
        await once(connection, 'connect');
        const frames = packets.map(packet => {
            const frame = Buffer.alloc(packet.length + 2);
            frame.writeUInt16BE(packet.length);
            packet.copy(frame, 2);
            return frame;
        });
        connection.write(frames[0].subarray(0, 1));
        connection.write(Buffer.concat([frames[0].subarray(1), ...frames.slice(1)]));
        let pending = Buffer.alloc(0);
        const responses = [];
        for await (const chunk of connection) {
            pending = Buffer.concat([pending, chunk]);
            while (pending.length >= 2 && pending.length >= 2 + pending.readUInt16BE(0)) {
                const length = pending.readUInt16BE(0);
                responses.push(pending.subarray(2, length + 2));
                pending = pending.subarray(length + 2);
                if (responses.length === packets.length) return responses;
            }
        }
        throw Error('Incomplete TCP response');
    } finally { connection.destroy(); }
}
