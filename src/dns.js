
import dgram from 'node:dgram';
import net from 'node:net';

const types = {
    A: 1,
    NS: 2,
    CNAME: 5,
    SOA: 6,
    PTR: 12,
    MX: 15,
    TXT: 16,
    AAAA: 28,
    SRV: 33,
    NAPTR: 35,
    DNAME: 39,
    DS: 43,
    SSHFP: 44,
    DNSKEY: 48,
    TLSA: 52,
    OPT: 41,
    URI: 256,
    CAA: 257,
    SVCB: 64,
    HTTPS: 65
};

const names = Object.fromEntries(
    Object.entries(types).map(([k, v]) => [v, k])
);

const typeCode = type => typeof type === 'number' ? type
    : /^TYPE[0-9]+$/i.test(type) ? Number(type.slice(4)) : types[type?.toUpperCase()];
const isDataType = type => Number.isInteger(type) && type > 0 && type < 65535 &&
    type !== 41 && !(type >= 249 && type <= 255);

function hex(value) {
    if (typeof value !== 'string' || !/^(?:[a-f0-9]{2})*$/i.test(value))
        throw Error('Invalid hexadecimal DNS data');
    return Buffer.from(value, 'hex');
}

function characterString(w, value) {
    const bytes = Buffer.isBuffer(value) ? value : Buffer.from(value);
    w.u8(bytes.length);
    w.bytes(bytes);
}

function addressBytes(ip, family) {
    if (net.isIP(ip) !== family || ip.includes('%')) throw Error('Invalid DNS address');
    if (family === 4) return Buffer.from(ip.split('.').map(Number));
    if (ip.includes('.')) {
        const split = ip.lastIndexOf(':') + 1;
        const bytes = addressBytes(ip.slice(split), 4);
        ip = ip.slice(0, split) + bytes.readUInt16BE(0).toString(16) + ':' + bytes.readUInt16BE(2).toString(16);
    }
    const [head, tail] = ip.split('::');
    const left = head ? head.split(':') : [];
    const right = tail ? tail.split(':') : [];
    const groups = [...left, ...Array(tail === undefined ? 0 : 8 - left.length - right.length).fill('0'), ...right];
    const bytes = Buffer.alloc(16);
    groups.forEach((group, i) => bytes.writeUInt16BE(parseInt(group, 16), i * 2));
    return bytes;
}

const serviceKeys = Object.freeze({
    mandatory: 0, alpn: 1, 'no-default-alpn': 2, port: 3, ipv4hint: 4, ech: 5, ipv6hint: 6, dohpath: 7
});
const serviceKey = key => /^[0-9]+$/.test(key) ? Number(key) : serviceKeys[String(key).replaceAll('_', '-')];

function serviceParams(w, { priority, params = {} }) {
    const entries = Object.entries(params).map(([key, value]) => [serviceKey(key), value]).sort(([a], [b]) => a - b);
    const keys = new Set(entries.map(([key]) => key));
    if (keys.size !== entries.length || entries.some(([key]) => !Number.isInteger(key) || key < 0 || key >= 65535))
        throw Error('Invalid or duplicate SVCB parameter key');
    if (priority === 0 && entries.length) throw Error('AliasMode SVCB cannot have parameters');
    if (keys.has(2) && !keys.has(1)) throw Error('no-default-alpn requires alpn');
    for (const [key, value] of entries) {
        const data = new Writer();
        switch (key) {
            case 0: {
                const required = value.map(serviceKey).sort((a, b) => a - b);
                if (!required.length || new Set(required).size !== required.length ||
                    required.some(code => code === 0 || !keys.has(code))) throw Error('Invalid mandatory SVCB keys');
                for (const code of required) data.u16(code);
                break;
            }
            case 1:
                if (!Array.isArray(value) || !value.length || value.some(id => !id.length)) throw Error('Invalid ALPN');
                for (const id of value) characterString(data, id);
                break;
            case 2:
                if (value !== true && value !== '') throw Error('Invalid no-default-alpn');
                break;
            case 3: data.u16(value); break;
            case 4:
            case 6:
                if (!Array.isArray(value) || !value.length) throw Error('Invalid SVCB hints');
                for (const ip of value) data.bytes(addressBytes(ip, key));
                break;
            case 5: data.bytes(Buffer.from(value, 'base64')); break;
            case 7: data.bytes(Buffer.from(value)); break;
            default: data.bytes(hex(value));
        }
        w.u16(key);
        w.u16(data.offset);
        w.bytes(data.finish());
    }
}

// Binary reader

class Reader {
    constructor(buffer) {
        this.buffer = buffer;
        this.offset = 0;
        this.nameOffsets = new Set();
    }

    bytes(n) {
        if (
            !Number.isInteger(n) ||
            n < 0 ||
            this.offset + n > this.buffer.length
        ) {
            throw Error('Truncated DNS message');
        }

        const b = this.buffer.subarray(
            this.offset,
            this.offset + n
        );

        this.offset += n;

        return b;
    }

    u8() {
        return this.bytes(1)[0];
    }

    u16() {
        return this.bytes(2).readUInt16BE();
    }

    u32() {
        return this.bytes(4).readUInt32BE();
    }

    name(compress = true) {
        const labels = [];

        let resume = null;
        let length = 1;
        let hops = 0;

        while (true) {
            const start = this.offset;
            const n = this.u8();
            this.nameOffsets.add(start);

            if (!n) break;

            if ((n & 192) === 192) {
                const p = ((n & 63) << 8) | this.u8();

                if (
                    !compress || p < 12 ||
                    p >= start ||
                    !this.nameOffsets.has(p) ||
                    ++hops > 128
                ) {
                    throw Error('Invalid compression pointer');
                }

                resume ??= this.offset;
                this.offset = p;

                continue;
            }

            if (n > 63 || (length += n + 1) > 255) {
                throw Error('Invalid DNS name');
            }

            const label = this.bytes(n);

            if (label.every(byte => byte >= 33 && byte <= 126 && byte !== 46 && byte !== 92)) {
                labels.push(label.toString('ascii'));
            } else {
                let text = '';
                for (const byte of label) {
                    text += byte < 33 || byte > 126 || byte === 46 || byte === 92
                        ? '\\' + String(byte).padStart(3, '0') : String.fromCharCode(byte);
                }
                labels.push(text);
            }
        }

        if (resume !== null) {
            this.offset = resume;
        }

        return labels.join('.');
    }
}

// Binary writer

const messageFull = new Error('DNS message too large');

class Writer {
    constructor(limit = 65535) {
        this.limit = limit;
        this.buffer = Buffer.alloc(Math.min(512, limit));
        this.offset = 0;
        this.suffixes = new Map();
    }

    ensure(n) {
        if (this.offset + n > this.limit) {
            throw messageFull;
        }

        if (this.offset + n > this.buffer.length) {
            const b = Buffer.alloc(
                Math.min(
                    this.limit,
                    Math.max(
                        this.buffer.length * 2,
                        this.offset + n
                    )
                )
            );

            this.buffer.copy(b, 0, 0, this.offset);
            this.buffer = b;
        }
    }

    u8(v) {
        this.ensure(1);
        this.buffer.writeUInt8(v, this.offset++);
    }

    u16(v) {
        this.ensure(2);
        this.buffer.writeUInt16BE(v, this.offset);
        this.offset += 2;
    }

    u32(v) {
        this.ensure(4);
        this.buffer.writeUInt32BE(v, this.offset);
        this.offset += 4;
    }

    bytes(b) {
        this.ensure(b.length);
        b.copy(this.buffer, this.offset);
        this.offset += b.length;
    }

    name(name, compress = true) {
        const labels =
            name === '.' || name === ''
                ? []
                : name.replace(/\.$/, '').split('.');

        const wire = labels.map(label => {
            if (/^[!-\[\]-~]{1,63}$/.test(label)) return Buffer.from(label, 'ascii');
            const bytes = [];
            for (let i = 0; i < label.length; i++) {
                let byte = label.charCodeAt(i);
                if (byte === 92) {
                    const decimal = label.slice(i + 1, i + 4);
                    if (!/^[0-9]{3}$/.test(decimal) || Number(decimal) > 255) throw Error('Invalid DNS escape');
                    byte = Number(decimal);
                    i += 3;
                } else if (byte < 33 || byte > 126) throw Error('Invalid DNS label');
                bytes.push(byte);
            }
            if (!bytes.length || bytes.length > 63) throw Error('Invalid DNS label length');
            return Buffer.from(bytes);
        });
        if (wire.reduce((length, label) => length + label.length + 1, 1) > 255) throw Error('Invalid DNS name');

        let suffix = labels.join('.');
        for (let i = 0; i < labels.length; i++) {

            if (compress && this.suffixes.has(suffix)) {
                this.u16(
                    0xc000 | this.suffixes.get(suffix)
                );

                return;
            }

            if (compress && this.offset < 16384) {
                this.suffixes.set(suffix, this.offset);
            }

            this.u8(wire[i].length);
            this.bytes(wire[i]);
            suffix = suffix.slice(labels[i].length + 1);
        }

        this.u8(0);
    }

    finish() {
        return this.buffer.subarray(0, this.offset);
    }
}

// Decode incoming DNS query

export function decode(buffer) {
    if (!Buffer.isBuffer(buffer) || buffer.length > 65535) throw Error('Invalid DNS message');
    const r = new Reader(buffer);

    const id = r.u16();
    const flags = r.u16();
    const qd = r.u16();
    const an = r.u16();
    const ns = r.u16();
    const ar = r.u16();

    if (flags & 0x8000 || qd !== 1 || an || ns) {
        throw Error('Unsupported query shape');
    }

    const name = r.name();
    const typeCode = r.u16();
    const cls = r.u16();

    let udpSize = 512;
    let edns = false;
    let version = 0;
    let dnssec = false;
    let clientSubnet;

    for (let i = 0; i < ar; i++) {
        const owner = r.name();
        const type = r.u16();
        const c = r.u16();
        const ttl = r.u32();
        const len = r.u16();

        const payload = r.bytes(len);

        if (type === 41) {
            if (edns || owner !== '') {
                throw Error('Invalid OPT');
            }

            edns = true;
            udpSize = Math.max(512, c);
            for (let offset = 0; offset < payload.length;) {
                if (offset + 4 > payload.length) throw Error('Truncated EDNS option');
                const option = payload.readUInt16BE(offset);
                const start = offset + 4;
                offset = start + payload.readUInt16BE(offset + 2);
                if (offset > payload.length) throw Error('Truncated EDNS option data');
                if (option !== 8) continue;
                if (clientSubnet || offset - start < 4) throw Error('Invalid ECS option');
                const family = payload.readUInt16BE(start);
                const prefix = payload[start + 2];
                const size = family === 1 ? 32 : family === 2 ? 128 : 0;
                const address = payload.subarray(start + 4, offset);
                if (!size || prefix > size || payload[start + 3] || address.length !== Math.ceil(prefix / 8) ||
                    (prefix % 8 && (address.at(-1) & ((1 << (8 - prefix % 8)) - 1))))
                    throw Error('Invalid ECS prefix');
                clientSubnet = { family, prefix, address };
            }
            version = (ttl >>> 16) & 255;
            dnssec = Boolean(ttl & 0x8000);
        }
    }

    if (r.offset !== buffer.length) {
        throw Error('Trailing DNS bytes');
    }

    return {
        id,
        opcode: (flags >>> 11) & 15,
        rd: !!(flags & 256),
        name,
        type: names[typeCode] ?? typeCode,
        typeCode,
        class: cls,
        edns,
        udpSize,
        version,
        dnssec,
        clientSubnet
    };
}

// Encode individual DNS resource records

function record(w, rr) {
    w.name(rr.name);

    const t = typeCode(rr.type);
    if (!isDataType(t)) throw Error('Invalid record type');

    w.u16(t);
    w.u16(rr.class ?? 1);
    w.u32(rr.ttl ?? 60);
    const p = w.offset;
    w.u16(0);
    const start = w.offset;
    const d = rr.data;

    if (rr.rdataHex !== undefined) w.bytes(hex(rr.rdataHex));
    else switch (t) {
        case 1: w.bytes(addressBytes(d, 4)); break;
        case 28: w.bytes(addressBytes(d, 6)); break;

        // NS, CNAME, PTR
        case 2:
        case 5:
        case 12:
            w.name(d);
            break;

        // SOA
        case 6:
            w.name(d.mname);
            w.name(d.rname);

            for (const k of [
                'serial',
                'refresh',
                'retry',
                'expire',
                'minimum'
            ]) {
                w.u32(d[k]);
            }

            break;

        // MX
        case 15:
            w.u16(d.preference);
            w.name(d.exchange);
            break;

        // TXT
        case 16:
            for (const value of Array.isArray(d) ? d : [d]) characterString(w, value);
            break;

        // SRV
        case 33:
            w.u16(d.priority);
            w.u16(d.weight);
            w.u16(d.port);
            w.name(d.target, false);
            break;

        // CAA
        case 257: {
            const flags = Number(d.flags ?? 0);
            const tag = Buffer.from(String(d.tag ?? 'issue'), 'ascii');
            const value = Buffer.from(String(d.value ?? ''), 'utf8');
            if (!/^[a-z0-9]{1,255}$/.test(d.tag ?? 'issue')) throw Error('Invalid CAA tag');
            w.u8(flags); w.u8(tag.length); w.bytes(tag); w.bytes(value);
            break;
        }

        // SVCB and HTTPS use the structured `{ priority, target, params }` form.
        case 64:
        case 65: {
            w.u16(Number(d.priority ?? 0));
            w.name(d.target ?? '.', false);
            serviceParams(w, { ...d, priority: Number(d.priority ?? 0) });
            break;
        }
        case 35:
            w.u16(d.order);
            w.u16(d.preference);
            for (const value of [d.flags, d.services, d.regexp]) characterString(w, value);
            w.name(d.replacement, false);
            break;
        case 39: w.name(d, false); break;
        case 43:
            w.u16(d.keyTag);
            w.u8(d.algorithm);
            w.u8(d.digestType);
            w.bytes(hex(d.digest));
            break;
        case 44:
            w.u8(d.algorithm);
            w.u8(d.fingerprintType);
            w.bytes(hex(d.fingerprint));
            break;
        case 48:
            w.u16(d.flags);
            w.u8(d.protocol ?? 3);
            w.u8(d.algorithm);
            w.bytes(Buffer.from(d.publicKey, 'base64'));
            break;
        case 52:
            w.u8(d.usage);
            w.u8(d.selector);
            w.u8(d.matchingType);
            w.bytes(hex(d.associationData));
            break;
        case 256:
            w.u16(d.priority);
            w.u16(d.weight);
            w.bytes(Buffer.from(d.target));
            break;

        // Unknown record types
        default:
            if (!Buffer.isBuffer(d)) {
                throw Error('Raw RDATA required');
            }

            w.bytes(d);
    }

    w.buffer.writeUInt16BE(w.offset - start, p);
}

function recordSets(section) {
    if (section.length <= 1) return section.length ? [section] : [];
    const sets = new Map();
    for (const rr of section) {
        const key = JSON.stringify([normalizeName(rr.name), typeCode(rr.type), rr.class ?? 1]);
        if (!sets.has(key)) sets.set(key, []);
        sets.get(key).push(rr);
    }
    return sets.values();
}

// Encode outgoing DNS response

export function encode(q, result = {}) {
    const tcp = result.transport === 'tcp';
    const advertised = result.serverUdpSize ?? 1232;
    const limit = tcp ? 65535 : Math.min(q.udpSize ?? 512, advertised);
    const ecs = result.clientSubnet;
    const ecsSize = ecs ? 8 + ecs.address.length : 0;
    const optSize = q.edns ? 11 + ecsSize : 0;
    const w = new Writer(limit - optSize);
    const sections = [result.answers ?? [], result.authorities ?? [], result.additionals ?? []];
    const counts = [0, 0, 0];
    const code = result.rcode ?? 0;
    let truncated = false;

    w.u16(q.id);
    w.u16(0);
    w.u16(q.name === undefined ? 0 : 1);
    for (const count of counts) w.u16(count);
    if (q.name !== undefined) {
        w.name(q.name);
        w.u16(q.typeCode);
        w.u16(q.class);
    }

    for (const [index, section] of sections.entries()) {
        for (const set of recordSets(section)) {
            const checkpoint = w.offset;
            try {
                for (const rr of set) record(w, rr);
                counts[index] += set.length;
            } catch (error) {
                if (error !== messageFull || tcp) throw error;
                w.offset = checkpoint;
                for (const [suffix, offset] of w.suffixes) if (offset >= checkpoint) w.suffixes.delete(suffix);
                if (index < 2 || result.referral) {
                    truncated = true;
                    break;
                }
            }
        }
        if (truncated) break;
    }

    if (q.edns) {
        w.limit = limit;
        w.u8(0);
        w.u16(41);
        w.u16(advertised);
        w.u32(((code >>> 4) << 24) | (q.dnssec ? 0x8000 : 0));
        w.u16(ecsSize);
        if (ecs) {
            w.u16(8);
            w.u16(ecsSize - 4);
            w.u16(ecs.family);
            w.u8(ecs.prefix);
            w.u8(ecs.scope);
            w.bytes(ecs.address);
        }
        counts[2]++;
    }
    w.buffer.writeUInt16BE(
        0x8000 | ((q.opcode ?? 0) << 11) | (result.aa ? 1024 : 0) |
        (truncated ? 512 : 0) | (q.rd ? 256 : 0) | (code & 15), 2
    );
    counts.forEach((count, index) => w.buffer.writeUInt16BE(count, 6 + index * 2));
    return w.finish();
}

const normalizeName = value => String(value).toLowerCase().replace(/\.$/, '') || '.';
function domainData(record) {
    if (record.rdataHex === undefined) return normalizeName(record.data);
    const data = new Reader(hex(record.rdataHex));
    const target = normalizeName(data.name(false));
    if (data.offset !== data.buffer.length) throw Error('Unexpected domain RDATA');
    return target;
}
const within = (name, zone) => zone === '.' || name === zone || name.endsWith('.' + zone);

function suffixes(name) {
    const candidates = [];
    for (let current = name; current !== '.';) {
        candidates.push(current);
        const dot = current.indexOf('.');
        current = dot === -1 ? '.' : current.slice(dot + 1);
    }
    return [...candidates, '.'];
}

function aliasesFor(code) {
    return [...new Set([code, names[code], `TYPE${code}`].filter(value => value !== undefined))];
}

function matchType(...codes) {
    return { $in: codes.flatMap(aliasesFor) };
}

async function matchingDatabases(read, name) {
    const candidates = suffixes(name);
    const databases = await read('database', {
        filter: { query: { name: { $in: candidates } }, limit: 0 } });
    const hosted = new Set(databases.map(database => database.name));
    return candidates.filter(candidate => hosted.has(candidate));
}

function zoneRecords(read) {
    function records(database, query, limit = 0) {
        return read('object', { database, array: 'records', filter: { query, limit } });
    }

    return {
        discover: name => matchingDatabases(read, name),
        rrset: (zone, name, code) => records(zone, { name, type: matchType(code) }),
        async ownerExists(zone, name) {
            if (zone === name || (await records(zone, { name }, 1)).length) return true;
            const escaped = name.replace(/[^a-z0-9_-]/g, char => '\\' + char);
            return (await records(zone, { name: { $regex: `\\.${escaped}$` } }, 1)).length > 0;
        },
        lookup(zone, name, owners, code) {
            const boundary = { name: { $in: owners }, type: matchType(2, 39) };
            const ownerRecords = { name, type: matchType(code, 5) };
            if (code === 255) return owners.length > 1 ? records(zone, boundary) : [];
            return records(zone, owners.length > 1 ? { $or: [ownerRecords, boundary] } : ownerRecords);
        },
        async any(zone, name) {
            const [row] = await records(zone, { name }, 1);
            return row && typeCode(row.type);
        },
        wildcard: (zone, name) => records(zone, { name }),
        glue: (zone, names) => records(zone, { name: { $in: names }, type: matchType(1, 28) })
    };
}

const typeArray = code => names[code] ?? `TYPE${code}`;

// Keep lookup metadata local to a single DNS request. The DB owns residency.
function hostnameRecords(read, scoped = false) {
    const catalogs = new Map();
    const recordSets = new Map();

    const ownerKey = (zone, name) => scoped ? JSON.stringify([zone, name]) : name;
    const ownerScope = (zone, name) => scoped
        ? { database: zone, hostname: relativeOwner(zone, name) } : { database: name };

    function catalog(zone, name) {
        const key = ownerKey(zone, name);
        if (!catalogs.has(key)) catalogs.set(key, read('array', { ...ownerScope(zone, name), filter: { limit: 0 } })
            .then(rows => rows.map(row => typeCode(row.name))
                .filter((code, i) => isDataType(code) && typeArray(code) === rows[i].name)));
        return catalogs.get(key);
    }

    async function discover(name) {
        if (scoped) return matchingDatabases(read, name);
        const candidates = suffixes(name);
        const databases = await read('database', {
            filter: { query: { name: { $in: candidates } }, limit: 0 } });
        const found = new Set(databases.map(database => database.name));
        const hosted = await Promise.all(candidates.map(async owner => {
            if (!found.has(owner)) {
                if (!catalogs.has(owner)) catalogs.set(owner, Promise.resolve([]));
                return false;
            }
            return (await catalog(undefined, owner)).includes(6);
        }));
        return candidates.filter((_, i) => hosted[i]);
    }

    async function rrset(zone, name, code) {
        if (!(await catalog(zone, name)).includes(code)) return [];
        const key = JSON.stringify([ownerKey(zone, name), code]);
        if (!recordSets.has(key)) recordSets.set(key, read('object', {
            ...ownerScope(zone, name), array: typeArray(code), filter: { limit: 0 }
        }));
        // A zone tag disambiguates data shared by parent and child zones.
        return (await recordSets.get(key)).filter(row => scoped || row.zone === undefined || row.zone === zone)
            .map(row => ({ ...row, name, type: typeArray(code) }));
    }

    async function any(zone, name) {
        for (const code of await catalog(zone, name)) {
            if ((await rrset(zone, name, code)).length) return code;
        }
    }

    return {
        discover,
        rrset,
        any,
        async ownerExists(zone, name) {
            if (zone === name || await any(zone, name)) return true;
            const owner = scoped ? relativeOwner(zone, name) : name;
            const escaped = owner.replace(/[^a-z0-9_-]/g, char => '\\' + char);
            const descendants = await read(scoped ? 'hostname' : 'database', {
                ...(scoped && { database: zone }),
                filter: { query: { name: { $regex: owner === '.' ? '.' : `\\.${escaped}$` } }, limit: 0 }
            });
            for (const { name: child } of descendants) {
                if (await any(zone, scoped ? absoluteOwner(zone, child) : child)) return true;
            }
            return false;
        },
        async lookup(zone, name, owners, code) {
            const checks = [];
            if (code !== 255) {
                checks.push(rrset(zone, name, code).then(rows => rows.length || code === 5 ? rows : rrset(zone, name, 5)));
            }
            if (owners.length > 1) {
                for (const owner of owners) {
                    if (owner !== zone && !(owner === name && code === 2)) checks.push(rrset(zone, owner, 2));
                    if (owner !== name) checks.push(rrset(zone, owner, 39));
                }
            }
            return (await Promise.all(checks)).flat();
        },
        async wildcard(zone, name, code) {
            const selected = code === 255 ? await any(zone, name) : code;
            const rows = selected === undefined ? [] : await rrset(zone, name, selected);
            if (rows.length) return rows;
            const aliases = await rrset(zone, name, 5);
            if (aliases.length) return aliases;
            const other = await any(zone, name);
            return other === undefined ? [] : rrset(zone, name, other);
        },
        async glue(zone, names) {
            return (await Promise.all(names.flatMap(name => [rrset(zone, name, 1), rrset(zone, name, 28)]))).flat();
        }
    };
}

function relativeOwner(zone, name) {
    if (name === zone) return '@';
    const owner = zone === '.' ? name : name.slice(0, -zone.length - 1);
    return owner === '@' ? '\\064' : owner;
}

function absoluteOwner(zone, owner) {
    if (owner === '@') return zone;
    if (owner === '\\064') owner = '@';
    return zone === '.' ? owner : `${owner}.${zone}`;
}

function rrsetRecords(read) {
    function documents(zone, name, codes, limit = 0) {
        const query = codes?.length === 1 ? { type: typeArray(codes[0]) }
            : codes ? { type: { $in: [...new Set(codes.map(typeArray))] } } : undefined;
        return read('object', {
            database: zone, array: relativeOwner(zone, name), filter: { ...query && { query }, limit }
        });
    }

    function unpack(rows, name) {
        const seen = new Set();
        const records = [];
        for (const { type, ttl, records: values } of rows) {
            const code = typeCode(type);
            if (!isDataType(code) || typeArray(code) !== type || seen.has(code) || !Array.isArray(values) || !values.length)
                throw Error(`Invalid or duplicate RRset at ${name}`);
            if (ttl !== undefined && (!Number.isInteger(ttl) || ttl < 0 || ttl > 0xffffffff))
                throw Error(`Invalid RRset TTL at ${name}`);
            seen.add(code);
            for (const value of values) {
                if (!value || typeof value !== 'object' ||
                    !Object.hasOwn(value, 'data') && !Object.hasOwn(value, 'rdataHex'))
                    throw Error(`Missing record data at ${name}`);
                records.push({ ...value, name, type, ttl });
            }
        }
        return records;
    }

    async function rrset(zone, name, code) {
        // A typed read uses the owner array and the type index only.
        const result = await read('object', {
            database: zone, array: relativeOwner(zone, name),
            filter: { query: { type: typeArray(code) }, limit: 1 }
        }, true);
        if (result.filter?.count > 1) throw Error(`Duplicate RRset at ${name}`);
        return unpack(result.object, name);
    }

    async function any(zone, name) {
        const [row] = await documents(zone, name, undefined, 1);
        if (row) return typeCode(row.type);
    }

    return {
        discover: name => matchingDatabases(read, name),
        rrset,
        any,
        async lookup(zone, name, owners, code) {
            const reads = [];
            if (owners.length > 1) {
                for (const owner of owners) {
                    if (owner === name) continue;
                    reads.push(documents(zone, owner, owner === zone ? [39] : [2, 39]).then(rows => unpack(rows, owner)));
                }
            }
            const types = code === 255 ? [] : [code, 5];
            if (name !== zone) types.push(2);
            if (types.length) {
                const unique = [...new Set(types)];
                reads.push(unique.length === 1 ? rrset(zone, name, unique[0])
                    : documents(zone, name, unique).then(rows => unpack(rows, name)));
            }
            return (await Promise.all(reads)).flat();
        },
        async ownerExists(zone, name) {
            if (zone === name || (await any(zone, name)) !== undefined) return true;
            const relative = relativeOwner(zone, name);
            const escaped = relative.replace(/[^a-z0-9_-]/g, char => '\\' + char);
            const children = await read('array', {
                database: zone, filter: { query: { name: { $regex: `\\.${escaped}$` } }, limit: 0 }
            });
            for (const { name: child } of children) {
                if ((await any(zone, absoluteOwner(zone, child))) !== undefined) return true;
            }
            return false;
        },
        async wildcard(zone, name) { return unpack(await documents(zone, name), name); },
        async glue(zone, names) {
            return (await Promise.all(names.map(name => documents(zone, name, [1, 28]).then(rows => unpack(rows, name))))).flat();
        }
    };
}

function createResolver(server, config) {
    const scope = {
        organizationId: config.platformOrganizationId ?? config.organizationId ?? server.organizationId,
        storage: 'dns'
    };

    async function read(target, fields, envelope = false) {
        const result = await server.db.execute({ ...scope, ...fields, execute: `db.${target}.read` });
        if (!result?.success || !Array.isArray(result[target]))
            throw Error(result?.error?.[0] ?? `Invalid DNS ${target} response`);
        return envelope ? result : result[target];
    }

    const storage = config.recordLayout === 'rrset' ? rrsetRecords(read)
        : config.recordLayout === 'zone' || config.recordLayout === undefined ? zoneRecords(read) : undefined;

    async function negative(records, zone, answers, rcode) {
        const [soa] = await records.rrset(zone, zone, 6);
        if (!soa) return { rcode: 2 };
        const raw = soa.rdataHex === undefined ? undefined : hex(soa.rdataHex);
        const minimum = raw ? raw.readUInt32BE(raw.length - 4) : soa.data.minimum;
        const ttl = Math.min(soa.ttl ?? config.defaultTTL, minimum);
        return { aa: true, rcode, answers, authorities: [{ ...soa, ttl }] };
    }

    async function referral(records, zone, authorities, answers) {
        const cut = authorities[0].name;
        const names = [...new Set(authorities.map(domainData).filter(target => within(target, cut)))];
        const additionals = names.length
            ? await records.glue(zone, names)
            : [];
        return { aa: Boolean(answers.length), referral: true, answers, authorities, additionals };
    }

    async function resolve(q) {
        const code = q.typeCode ?? (q.type === 'ANY' ? 255 : typeCode(q.type));
        if (q.version) return { rcode: 16 };
        if (q.opcode) return { rcode: 4 };
        if (q.class !== undefined && q.class !== 1) return { rcode: 5 };
        if (code === 251 || code === 252) return { rcode: 5 };
        if (code !== 255 && !isDataType(code)) return { rcode: 4 };

        if (typeof q.name !== 'string') return { rcode: 1 };
        let name = normalizeName(q.name);
        const records = storage ?? hostnameRecords(read, config.recordLayout === 'hostname-type');
        const answers = [];
        const visited = new Set();
        for (let depth = 0; depth < 16; depth++) {
            if (visited.has(name)) return { rcode: 2 };
            visited.add(name);
            const hosted = await records.discover(name);
            // A DS at a hosted child's apex belongs to its parent.
            const zone = code === 43 && hosted[0] === name && hosted.length > 1 ? hosted[1] : hosted[0];
            if (!zone) return answers.length ? { aa: true, answers } : { rcode: 5 };

            const path = suffixes(name);
            const belowApex = path.slice(0, path.indexOf(zone));
            const owners = [zone, ...belowApex.slice().reverse()];
            const rows = await records.lookup(zone, name, owners, code);
            if (belowApex.length) {
                let rewritten = false;
                for (const owner of owners) {
                    const ns = rows.filter(rr => rr.name === owner && typeCode(rr.type) === 2);
                    if (ns.length && owner !== zone && !(code === 43 && owner === name))
                        return referral(records, zone, ns, answers);
                    const dname = rows.find(rr => rr.name === owner && typeCode(rr.type) === 39);
                    if (dname && owner !== name) {
                        answers.push(dname);
                        const original = name;
                        const target = domainData(dname);
                        const prefix = name.slice(0, owner === '.' ? name.length : -owner.length - 1);
                        name = target === '.' ? prefix : prefix + '.' + target;
                        const wireLength = name.replace(/\\[0-9]{3}/g, 'x').length + 2;
                        if (wireLength > 255) return { aa: true, rcode: 6, answers };
                        answers.push({ name: original, type: 'CNAME', ttl: dname.ttl, data: name });
                        if (code === 5) return { aa: true, answers };
                        rewritten = true;
                        break;
                    }
                }
                if (rewritten) continue;
            }

            const selected = rows.filter(rr => rr.name === name && typeCode(rr.type) === code);
            if (selected.length) return { aa: true, answers: [...answers, ...selected] };

            if (code === 255) {
                const found = await records.any(zone, name);
                if (found !== undefined) return { aa: true, answers: [...answers,
                    ...(await records.rrset(zone, name, found))] };
            }
            let cname = rows.find(rr => rr.name === name && typeCode(rr.type) === 5);
            if (!cname) {
                if (await records.ownerExists(zone, name)) return negative(records, zone, answers, 0);
                for (const ancestor of path.slice(1, path.indexOf(zone) + 1)) {
                    if (!(await records.ownerExists(zone, ancestor))) continue;
                    const wildcardName = ancestor === '.' ? '*' : '*.' + ancestor;
                    const wildcard = await records.wildcard(zone, wildcardName, code);
                    if (!wildcard.length) break;
                    const type = code === 255 ? typeCode(wildcard[0].type) : code;
                    const matches = wildcard.filter(rr => typeCode(rr.type) === type);
                    if (matches.length)
                        return { aa: true, answers: [...answers, ...matches.map(rr => ({ ...rr, name }))] };
                    cname = wildcard.find(rr => typeCode(rr.type) === 5);
                    if (!cname) return negative(records, zone, answers, 0);
                    cname = { ...cname, name };
                    break;
                }
            }
            if (!cname) return negative(records, zone, answers, 3);
            answers.push(cname);
            name = domainData(cname);
        }
        return { rcode: 2 };
    }

    return resolve;
}

function createResponder(resolve, config, onError) {
    return async (buffer, transport, remote) => {
        if (buffer.length < 2 || (buffer.length >= 4 && (buffer[2] & 128))) return;
        const settings = { transport, serverUdpSize: config.maxUdpSize };
        let question;
        try {
            question = decode(buffer);
        } catch {
            const opcode = ((buffer[2] ?? 0) >> 3) & 15;
            return encode({ id: buffer.readUInt16BE(0), opcode, rd: Boolean((buffer[2] ?? 0) & 1) },
                { ...settings, rcode: buffer.length >= 12 && opcode ? 4 : 1 });

        }
        try {
            const result = await resolve(question, remote);
            for (const section of ['answers', 'authorities', 'additionals']) {
                if (result[section]) result[section] = result[section].map(rr => rr.ttl === undefined
                    ? { ...rr, ttl: config.defaultTTL } : rr);
            }
            return encode(question, { ...result, ...settings });
        } catch (error) {
            onError(error);
            return encode(question, { ...settings, rcode: 2 });
        }
    };
}

function bind(listener, start) {
    return new Promise((resolve, reject) => {
        const fail = error => { listener.off('listening', ready); reject(error); };
        const ready = () => { listener.off('error', fail); resolve(); };
        listener.once('error', fail);
        listener.once('listening', ready);
        try { start(); } catch (error) { listener.off('error', fail); fail(error); }
    });
}

async function serveTCP(connection, respond) {
    connection.setTimeout(10000, () => connection.destroy());
    const header = Buffer.allocUnsafe(2);
    let packet;
    let used = 0;
    for await (const chunk of connection) {
        let offset = 0;
        while (offset < chunk.length) {
            const target = packet ?? header;
            const length = Math.min(target.length - used, chunk.length - offset);
            chunk.copy(target, used, offset, offset + length);
            used += length;
            offset += length;
            if (used < target.length) continue;
            used = 0;
            if (!packet) {
                const expected = header.readUInt16BE(0);
                if (expected === 0) return connection.destroy();
                packet = Buffer.allocUnsafe(expected);
                continue;
            }
            const body = await respond(packet, 'tcp', { address: connection.remoteAddress });
            packet = undefined;
            if (!body) continue;
            const reply = Buffer.allocUnsafe(body.length + 2);
            reply.writeUInt16BE(body.length);
            body.copy(reply, 2);
            await new Promise((resolve, reject) => connection.write(reply, error => error ? reject(error) : resolve()));
        }
    }
    connection.end();
}

export async function DNS(server) {
    if (!server?.db?.execute) throw new TypeError('DNS requires server.db.execute');
    const local = await server.config?.get?.('dns');
    const remote = server.organizationId ? await server.config?.query?.('dns') : undefined;
    const config = { enabled: false, address: ['0.0.0.0', '::'], port: 53,
        defaultTTL: 60, maxUdpSize: 1232, ...local, ...remote };
    if (config.recordLayout !== undefined && !['zone', 'hostname', 'rrset', 'hostname-type'].includes(config.recordLayout))
        throw Error('Invalid DNS record layout');
    const addresses = [config.addresses ?? config.address].flat();
    config.maxUdpSize = Number(config.maxUdpSize);
    if (!Number.isInteger(config.maxUdpSize) || config.maxUdpSize < 512 || config.maxUdpSize > 65507)
        throw Error('Invalid DNS UDP size');

    const onError = error => server.emit?.('dnsError', error);
    const lookup = createResolver(server, config);
    const resolve = async (request, client) => {
        try {
            const result = await lookup(request);
            const policy = server.selectDnsRecords;
            const subnet = request.clientSubnet;
            if (policy && subnet && !request.version) result.clientSubnet = { ...subnet, scope: 0 };
            const code = request.typeCode ?? typeCode(request.type);
            if (!policy || (code !== 1 && code !== 28) || request.dnssec || !result.answers?.length)
                return result;
            const candidates = result.answers.filter(rr => typeCode(rr.type) === code);
            if (!candidates.length) return result;
            const selected = await policy.call(server, { request, client, records: candidates.slice() });
            if (selected === undefined) return result;
            if (!Array.isArray(selected) || !selected.length || selected.some(rr => !candidates.includes(rr)))
                throw Error('DNS policy must return a nonempty subset of the address RRset');
            const keep = new Set(selected);
            result.answers = result.answers.filter(rr => typeCode(rr.type) !== code || keep.has(rr));
            if (subnet) result.clientSubnet.scope = subnet.prefix;
            return result;
        } catch (error) { onError(error); return { rcode: 2 }; }
    };
    const respond = createResponder(resolve, config, onError);
    const listeners = [];
    const connections = new Set();
    let starting;
    let stopping;

    async function close() {
        for (const socket of connections) socket.destroy();
        await Promise.all(listeners.splice(0).map(listener => new Promise(done => listener.close(() => done()))));
    }

    function start() {
        if (stopping) return stopping.then(start);
        if (!config.enabled || listeners.length && !starting) return Promise.resolve(api);
        starting ??= (async () => {
            if (!addresses.length) throw Error('DNS requires a listening address');
            if (!(config.platformOrganizationId ?? config.organizationId ?? server.organizationId))
                throw Error('DNS requires a platform organization');
            let port = Number(config.port);
            for (const host of addresses) {
                const family = net.isIP(host);
                if (!family) throw Error('DNS listening addresses must be IPv4 or IPv6 addresses');
                const tcp = net.createServer({ allowHalfOpen: true }, connection => {
                    connections.add(connection);
                    connection.once('close', () => connections.delete(connection));
                    serveTCP(connection, respond).catch(error => {
                        if (!connection.destroyed) onError(error);
                        connection.destroy();
                    });
                });
                tcp.maxConnections = 256;
                await bind(tcp, () => tcp.listen({ host, port, ipv6Only: family === 6 }));
                listeners.push(tcp);
                tcp.on('error', onError);
                port = tcp.address().port;

                const udp = dgram.createSocket({ type: family === 6 ? 'udp6' : 'udp4', ipv6Only: family === 6 });
                let pending = 0;
                let listening = true;
                udp.once('close', () => { listening = false; });
                udp.on('message', (packet, client) => {
                    if (pending >= 256) return;
                    pending++;
                    respond(packet, 'udp', client).then(body => {
                        if (body && listening && !stopping)
                            udp.send(body, client.port, client.address, error => { if (error) onError(error); });
                    }).catch(onError).finally(() => { pending--; });
                });
                try { await bind(udp, () => udp.bind(port, host)); }
                catch (error) { udp.close(); throw error; }
                listeners.push(udp);
                udp.on('error', onError);
            }
            return api;
        })().catch(async error => { await close(); throw error; }).finally(() => { starting = undefined; });
        return starting;
    }

    function stop() {
        stopping ??= Promise.resolve(starting).catch(() => {}).then(close).finally(() => { stopping = undefined; });
        return stopping;
    }

    const api = {
        start, stop, resolve, decode,
        encode(response, result) { return encode(response.question ?? response, result ?? response); }
    };
    return api;
}

export default DNS;
