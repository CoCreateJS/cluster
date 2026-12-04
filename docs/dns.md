# Cluster DNS

Cluster initializes `server.dns = await DNS(server)`. The primary process owns the UDP and TCP listeners and stops them through the Cluster shutdown hook. This also works when the primary serves application traffic in single-process mode.

| Method | Result |
| --- | --- |
| `start()` | Starts configured listeners and returns the API. If a bind fails, it closes listeners opened during that attempt. |
| `stop()` | Closes the listeners and active TCP connections. Safe to call repeatedly. |
| `decode(buffer)` | Parses one DNS query and exposes its header, question, and EDNS information. Throws for malformed packets. |
| `resolve(request, client)` | Returns `rcode`, `aa`, and the applicable `answers`, `authorities`, and `additionals`. `client` can supply the resolver address. |
| `encode({ question, ...result })` | Encodes the response as a DNS message. Set `transport: 'tcp'` to use the TCP message limit. The transport adds the length prefix. |

Example configuration in CoCreate Config:

```js
dns: {
    enabled: true,
    addresses: ['0.0.0.0', '::'],
    port: 53,
    platformOrganizationId: 'platform-organization-id',
    defaultTTL: 60,
    maxUdpSize: 1232
}
```

The listeners are disabled by default. The organization defaults to the server organization. `address` also accepts a single address or list. `defaultTTL` applies on the wire when a stored row omits its TTL. A row with an explicit TTL, including zero, keeps it. Config records returned by `server.config.query('dns')` override local values.

## ServerDB storage

Use the platform organization, the `dns` storage, one database per zone, and the `records` array. Store lowercase owner names and database names without the trailing dot. The root name is stored as `.`. Store internationalized hostnames in ASCII IDNA form. Each zone should contain an apex SOA and apex NS RRset.

```json
{ "name": "app.example.com", "type": "A", "ttl": 60, "data": "192.0.2.10" }
```

`db.database.read` finds the matching database names within `dns` using a filter over the query name and its suffixes. The resolver chooses the most specific match. A positive answer normally uses one more `db.object.read` to retrieve its RRset and check for delegation or DNAME on the path. Negative paths use owner existence checks, including a suffix query on the owner-name index for empty non-terminals. ServerDB owns persistence and indexing.

### Relative hostname arrays with grouped RRsets

Set `dns.recordLayout: 'rrset'` to use `dns → zone database → relative
owner array → RRset object`. The zone apex uses `@`, wildcards use
`*` or a relative name such as `*.api`, and deeper names use arrays such as
`dev.api`. The zone database determines authority. Type names are canonical,
with `TYPE<number>` for types without a mnemonic in the codec. Store one
object per owner and type:

```json
{
  "type": "A",
  "ttl": 60,
  "records": [
    {
      "data": "192.0.2.10",
      "location": { "type": "Point", "coordinates": [-74.006, 40.7128] },
      "serverId": "east"
    },
    {
      "data": "192.0.2.20",
      "location": { "type": "Point", "coordinates": [-84.0907, 9.9281] },
      "serverId": "south"
    }
  ]
}
```

Values can carry `data` or `rdataHex` and per-record metadata. DNS copies
the RRset TTL to each wire record. Duplicate RRset objects and invalid
RRsets return `SERVFAIL` when encountered. The resolver checks NS and DNAME
on the owner path and can combine the requested type with CNAME and NS
in a single query of the requested owner array. Negative answers use the
zone's SOA, and descendant lookups stay within the zone's array catalog.

The routing hook receives each address value and its metadata. The current
CoCreateDB planner has scalar, range and set operators. We found no native
proximity operator in this checkout. A routing policy can rank an already
eligible set using a client location and the stored coordinates. For large
inventories or frequently changing eligibility, use independently stored
candidate rows or the server inventory to narrow by indexed region or
eligibility fields before computing proximity.

### Hostname databases and type arrays

Set `dns.recordLayout: 'hostname'` to try the alternative layout. A database
name is a normalized DNS owner such as `www.example.com`. Each array is a
canonical record type such as `A`, `CNAME`, or `TYPE65280`. A row contains
`ttl` and either `data` or `rdataHex`. DNS derives the owner and type from
the database and array names. The exact RRset read is:

```js
await server.db.execute({
    execute: 'db.object.read',
    organizationId,
    storage: 'dns',
    database: 'www.example.com',
    array: 'A',
    filter: { limit: 0 }
});
```

An SOA array declares a zone apex. The most specific ancestor with an SOA
array supplies the zone. For records that share a hostname and type across
the parent and child zones, such as their respective NS sets, tag each row
with its `zone` so the resolver can select the intended set. A missing or
empty type array still requires DNS to distinguish a missing owner from an
existing owner or empty non-terminal. Keep the TTL consistent within each
RRset. The default `zone` layout uses the `records` array and can be selected
explicitly with `dns.recordLayout: 'zone'`.

### Relative hostnames with type arrays

Set `dns.recordLayout: 'hostname-type'` for
`dns → zone database → relative hostname → type array → individual record`.
Configure a `hostname` root under `database` and set the `array` root's
parent to `hostname` in the DNS organization. The other root links remain
the standard CoCreateDB links. The benchmark sets this hierarchy in a
fresh organization. The setting applies to the organization's roots, so
an existing standard hierarchy needs its own migration plan.

Use `@` for the zone apex and relative names such as `api`, `dev.api`,
or `*.api` elsewhere. A type array uses a canonical name such as `A`,
`AAAA`, or `TYPE65280`. Each object carries its own `ttl`, data, and
optional routing metadata. The record read derives the full owner and type
from the path:

```js
await server.db.execute({
    execute: 'db.object.read',
    organizationId,
    storage: 'dns',
    database: 'cocreate.io',
    hostname: 'api',
    array: 'A',
    filter: { limit: 0 }
});
```

The resolver checks the array catalogs for NS and DNAME on the owner path.
It uses `db.hostname.read` inside the zone for descendant checks on
negative queries. The object read for a matching RRset has no owner or
type predicate. Each record remains independently writable.

| Structured type | `data` |
| --- | --- |
| A, AAAA, CNAME, DNAME, NS, PTR | Address or domain name string |
| TXT | String or list of strings. Each string is limited to 255 UTF-8 bytes. |
| SOA | `mname`, `rname`, `serial`, `refresh`, `retry`, `expire`, `minimum` |
| MX, SRV | MX uses `preference`, `exchange`. SRV uses `priority`, `weight`, `port`, `target`. |
| CAA, URI | CAA uses `flags`, `tag`, `value`. URI uses `priority`, `weight`, `target`. |
| SVCB, HTTPS | `priority`, `target`, `params`. ALPN and address hints use arrays, ECH uses base64, and unknown numeric parameters use hex. |
| DS | `keyTag`, `algorithm`, `digestType`, `digest` (hex) |
| DNSKEY | `flags`, `protocol` (defaults to 3), `algorithm`, `publicKey` (base64) |
| SSHFP, TLSA | SSHFP uses `algorithm`, `fingerprintType`, `fingerprint` (hex). TLSA uses `usage`, `selector`, `matchingType`, `associationData` (hex). |
| NAPTR | `order`, `preference`, `flags`, `services`, `regexp`, `replacement` |

For other data types, store a numeric code or `TYPE<number>` and a hex string containing complete RFC 3597 RDATA. Encode embedded domain names in that RDATA without compression pointers.

```json
{ "name": "app.example.com", "type": "TYPE65280", "ttl": 60, "rdataHex": "0102aabb" }
```

`OPT` belongs to the message. `ANY` selects one RRset. The service refuses AXFR and IXFR. It can answer explicit queries for stored DNSSEC record types. Zone signing and generation of DNSSEC proofs require separate functionality.

## Record selection

Queries use static records by default. A server can provide `selectDnsRecords({ request, client, records })` to choose a nonempty subset of a positive A or AAAA answer using its own routing data. Return `undefined` to keep the full RRset. The hook sees the resolver address and any decoded EDNS Client Subnet prefix. It is bypassed for queries with the DNSSEC OK bit set.

## Validation and benchmark

Run from the Cluster module in the CoCreateJS workspace:

```sh
node --test test/dns.test.js
node test/dns/benchmark.js
node test/dns/load.js
```

The test uses an isolated ServerDB runtime and loopback UDP/TCP sockets on IPv4 and IPv6. With `dig` installed it checks every structured type, an opaque private-use record, and automatic UDP-to-TCP fallback. The suite also covers nested zones, CNAME chains, DNAME, wildcard and empty non-terminal handling, referrals with glue, negative caching, malformed packets, EDNS, and listener restart after a bind failure.

The wire checks verify that an existing owner without the requested type returns
`NOERROR` with no answers, a missing owner inside the zone returns `NXDOMAIN`,
an unhosted zone returns `REFUSED`, and a failed zone or record read returns
`SERVFAIL`. UDP and TCP produce the same responses for those cases. An RRset
that fits the UDP budget is included in full. One byte over the budget sets
the truncation flag and leaves the complete RRset available over TCP.

One run on Node 24.18.0 measured about **318,000 decodes/s** and **113,000 encodes/s** for a single A query and response. Each row below shows **operations/s / p95 ms**. The benchmark uses 320 samples per phase, one in-memory record per zone, fresh client sockets per round trip, and 16 in-flight requests in the concurrent phases.

| Phase | 10 zones | 100 zones | 1,000 zones |
| --- | ---: | ---: | ---: |
| Zone metadata | 3,614 / 0.371 | 4,640 / 0.310 | 4,621 / 0.265 |
| Record RRset retrieval | 2,783 / 0.530 | 3,243 / 0.390 | 3,396 / 0.438 |
| Resolve | 1,405 / 1.101 | 1,632 / 0.795 | 1,297 / 0.886 |
| UDP round trip | 881 / 2.266 | 1,201 / 1.004 | 933 / 3.385 |
| TCP round trip | 580 / 2.449 | 761 / 1.729 | 640 / 2.094 |
| UDP concurrent | 979 / 20.610 | 1,127 / 15.606 | 844 / 40.265 |
| TCP concurrent | 600 / 38.109 | 638 / 33.167 | 710 / 31.242 |

Every measured positive resolve used two DB reads. The measurements describe warm loopback traffic with an in-memory ServerDB. Disk performance, remote latency, large RRsets, and cross-process visibility of live updates were outside this benchmark.

### Mixed query load

The load benchmark seeds 250 zones with 24 address owners per zone. Each phase
runs 600 queries on loopback with fresh client sockets. The mix is 70% positive
answers, 15% existing owners without the requested type, 10% missing owners,
and 5% unhosted names. A new query is sent when the prior one finishes, up to
the configured concurrency. The runner checks every response code, transaction
ID, and answer and authority counts. It reports p50, p95, and p99 plus p95
by response class.

Two runs on Node 24.18.0 completed all 9,600 requests with zero timeouts or
unexpected responses. Each cell shows the observed range across the two runs.

| In flight | UDP queries/s | UDP p95 (ms) | TCP queries/s | TCP p95 (ms) |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 625–705 | 2.7–3.0 | 457–575 | 2.6–3.5 |
| 4 | 698–748 | 9.7–10.6 | 546–588 | 9.2–13.5 |
| 16 | 851–875 | 25.7–27.5 | 556–580 | 43.6–48.2 |
| 64 | 769–993 | 89.4–140.4 | 614–644 | 117.6–130.3 |

Set `DNS_LOAD_ZONES`, `DNS_LOAD_OWNERS`, `DNS_LOAD_SAMPLES`, and
`DNS_LOAD_CONCURRENCY` (a comma-separated list) to rerun with a different
load. These are loopback measurements. The TCP results include opening a
connection for each query.

Set `DNS_LOAD_LAYOUT=hostname` to benchmark hostname databases and type
arrays against the same optimized CoCreateDB. `DNS_LOAD_PROFILE=routing`
adds a CNAME and delegation workload, with each case making up 5% of
requests and positive A requests making up 60%. Set
`DNS_LOAD_PROFILE=positive` to measure exact A hits by themselves or
`DNS_LOAD_PROFILE=nxdomain` to measure missing names in a hosted zone.

The comparison used 250 zones, 24 address owners per zone, and 16
requests in flight. Two runs per layout measured 4,000 UDP and 4,000 TCP
requests each. Every reply passed validation.

| Routing workload | Zone database and `records` | Hostname database and type array |
| --- | ---: | ---: |
| UDP queries/s | 1,197–1,209 | 327–332 |
| UDP p95 | 21.2–21.5 ms | 63.4–65.1 ms |
| TCP queries/s | 780–835 | 274–281 |
| TCP p95 | 29.9–30.3 ms | 75.3–76.8 ms |

With exact A hits alone, one run per layout measured 1,396 UDP queries/s
for the zone layout and 1,350 for the hostname layout. TCP measured
922 and 765 queries/s respectively.

With missing names alone, a 1,200-query phase at the same concurrency
measured 647 UDP queries/s at 37.6 ms p95 for the zone layout and 50
UDP queries/s at 339.1 ms p95 for the hostname layout. TCP measured
519 and 48 queries/s respectively. Both layouts returned the expected
`NXDOMAIN` responses throughout.

The hostname layout removes the owner and type filter from the RRset read.
It still reads the array catalogs to locate the apex SOA and check for
delegation. A typical exact hit takes four CoCreateDB calls in that layout
and two in the zone layout. Checking for an empty non-terminal can also
scan the shared database-name catalog, whereas the zone layout confines
that check to a single zone's records.

### Grouped RRset comparison

The primary comparison alternated two runs per layout against the optimized
CoCreateDB. Each run timed 8,000 UDP and 8,000 TCP queries on one process,
with 250 zones, 24 address owners per zone, one address per RRset, and 16
requests in flight. The query mix matched the previous speed test and TCP
opened a new connection per query. All 64,000 replies passed. The previous
1,375 UDP and 836 TCP queries/s reference is close to the repeated baseline.

| Transport and layout | Queries/s | p50 (ms) | p95 (ms) | p99 (ms) |
| --- | ---: | ---: | ---: | ---: |
| UDP, zone | 1,362–1,369 | 10.3–10.5 | 19.1–19.3 | 23.4–29.2 |
| UDP, grouped RRset | 1,257–1,353 | 10.8–10.9 | 19.9–21.9 | 24.4–44.3 |
| TCP, zone | 857–895 | 16.4–17.3 | 27.5–28.2 | 34.0–35.3 |
| TCP, grouped RRset | 813–875 | 16.9–17.9 | 29.4–30.3 | 33.2–38.6 |

The grouped layout used **3.60 DB calls per query** versus **2.65**. It
checks separate owner arrays for records and delegation boundaries. After
loading and indexing, zone versus grouped measured **33.2 versus 132.5 MiB**
of V8 heap, **502 versus 6,502** resident Trees, and **4,255 versus 39,755**
index roots. Summing catalog counts gave **46,752 versus 58,502** index
entries. RSS was about **156–157 versus 333–334 MiB**.

Each cell below lists zone / grouped results. These are single paired runs
of the same mixed workload, with 1,000–2,000 queries per transport.

| Zones × address owners × addresses | UDP queries/s | TCP queries/s | UDP p95 (ms) |
| --- | ---: | ---: | ---: |
| 25 × 8 × 1 | 1,093 / 1,035 | 763 / 647 | 26.3 / 23.5 |
| 25 × 96 × 1 | 1,125 / 1,114 | 711 / 693 | 21.5 / 21.1 |
| 25 × 24 × 8 | 955 / 1,057 | 664 / 679 | 23.4 / 23.8 |
| 12 × 16 × 64 | 338 / 702 | 288 / 540 | 65.7 / 35.2 |
| 12 × 12 × 16, local persistence | 740 / 913 | 541 / 632 | 30.9 / 24.7 |

At 64 addresses, grouping reduced index entries from **86,246 to 14,042**
and resident heap from **33.6 to 29.6 MiB**, while increasing index roots
from **209 to 13,433**. In the local persistence trial, loading the dataset
produced **2,585 writes / 1,219,172 bytes** for the zone layout and
**3,721 writes / 1,420,422 bytes** for the grouped layout. Updating one
address after indexing produced three writes in both cases, with
**9,324 versus 3,746 bytes** written. The corresponding JSON CRUD response
was **586 versus 907 bytes**, including a **109 versus 119 byte** mutation
section. At 64 addresses, the grouped response reached **1,963 bytes**.
These response sizes estimate payload cost. Peer transport, fan-out,
and remote application were outside the fixture.

Adding coordinates and server IDs with `DNS_LOAD_GEO=1` to an
eight-address workload with aliases and referrals gave **898 versus 959
UDP queries/s** and **647 versus 599 TCP queries/s**. The grouped version
used **55.6 MiB** of heap versus **21.6 MiB** for the zone layout.
Updating one address returned **1,348 versus 659 JSON bytes** in the
grouped and zone layouts respectively. This trial measured serving
metadata-bearing records. The tests exercise the selection hook separately.

The worker trial used 100 zones per independent process, 24 address
owners per zone, one address per RRset, and 16 requests in flight per
process. The two workers started their phases together and each used its
own DNS listener and in-memory ServerDB.

| Workers | UDP queries/s, zone / grouped | TCP queries/s, zone / grouped |
| ---: | ---: | ---: |
| 1 | 1,207 / 1,222 | 823 / 706 |
| 2 | 1,439 / 1,454 | 1,032 / 1,026 |

Reproduce with `DNS_LOAD_LAYOUT=zone` or `rrset`. Change the value count
with `DNS_LOAD_RRSET_SIZE`, use `DNS_LOAD_PERSISTENCE=local` for a
temporary filesystem fixture, and run `node --expose-gc test/dns/load.js`
to compare resident memory after garbage collection. Use
`DNS_LOAD_WORKERS=2 node test/dns/workers.js` for synchronized workers.

Keep the zone layout as the default for predominantly small RRsets.
Grouping is worth testing on workloads with large RRsets, where fewer
individual record reads can outweigh the extra owner Trees.

### Relative hostname and type array comparison

Run the exact hierarchy against the existing layout with the same
optimized CoCreateDB:

```sh
DNS_LOAD_LAYOUT=zone DNS_LOAD_SAMPLES=8000 DNS_LOAD_CONCURRENCY=16 node --expose-gc test/dns/load.js
DNS_LOAD_LAYOUT=hostname-type DNS_LOAD_SAMPLES=8000 DNS_LOAD_CONCURRENCY=16 node --expose-gc test/dns/load.js
```

The comparison alternated two runs per layout on one Node.js process with
250 zones, 24 address owners per zone, and one address per RRset. Each run
measured 8,000 UDP and 8,000 TCP queries using the original mixed workload.
Each layout returned all 32,000 expected replies.

| Transport and layout | Queries/s | p50 (ms) | p95 (ms) | p99 (ms) |
| --- | ---: | ---: | ---: | ---: |
| UDP, zone | 1,328–1,369 | 10.5–10.7 | 19.5–20.0 | 24.5–27.8 |
| UDP, hostname and type | 1,219–1,225 | 11.8–12.1 | 21.5–21.9 | 28.0–28.3 |
| TCP, zone | 834–876 | 16.8–17.6 | 28.2–29.0 | 33.2–34.8 |
| TCP, hostname and type | 773–784 | 18.7–18.9 | 31.5–31.8 | 39.3–40.0 |

The nested layout used **4.20 DB calls per query** versus **2.65** in
the zone layout. A representative positive request uses one metadata read
for zones, two array catalog reads for the apex and requested hostname,
and one direct read of the type array. The additional catalogs and Trees
cost more than the field predicates did in the zone layout.

After seeding and indexing, the zone and nested layouts used **33.1
versus 206 MiB** of V8 heap, **502 versus 12,752** resident Trees,
**4,255 versus 52,255** index roots, and **46,752 versus 71,002** index
entries. V8 heap was measured after an explicit garbage collection.

The exact A hit profile at the same zone density measured **1,408 versus
1,206 UDP queries/s** and **817 versus 721 TCP queries/s**, comparing zone
with nested hostname and type. Each exact hit used two or four DB calls
respectively. UDP p95 was **17.2 versus 24.0 ms**.

With eight addresses per RRset, 25 zones, 24 address owners per zone,
and a routing mix that included aliases and referrals, one paired trial
showed a different result:

| Layout | UDP queries/s | TCP queries/s | UDP p95 (ms) | DB calls/query |
| --- | ---: | ---: | ---: | ---: |
| Zone and records | 932 | 586 | 26.5 | 2.80 |
| Grouped RRset | 976 | 652 | 27.5 | 3.85 |
| Relative hostname and type | 1,017 | 714 | 23.5 | 4.50 |

The local persistence trial used 12 zones, 12 address owners per zone,
and 16 addresses per RRset. The zone and nested layouts made **2,585
versus 4,349** filesystem writes during seeding and wrote **1,219,172
versus 1,551,851 bytes**. Updating one address wrote **9,324 versus 2,023
bytes**, with three writes in both layouts. The response still contained
one record in both layouts, with the same **109-byte** JSON mutation
section.
