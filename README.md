# CoCreate Server

A secure, stateless, clustered headless server built for high-performance multi-tenancy, real-time collaboration, dynamic process orchestration, and distributed mesh execution. This module serves as the primary orchestrator of the CoCreate ecosystem.

---

## Documentation

For a complete guide, deployment examples, and API reference, visit the **CoCreate Server Documentation**.

## Table of Contents

- [Architectural Overview & Core Design](#architectural-overview--core-design)
- [Core Server Modules](#core-server-modules)
- [Component Mesh Architecture](#component-mesh-architecture)
- [Programmatic API Reference](#programmatic-api-reference)
- [Ingress & Connection Controls](#ingress--connection-controls)
- [Process & OS Lifecycle Management](#process--os-lifecycle-management)
- [IPC Transport Engine](#ipc-transport-engine)
- [Distributed Cluster Orchestration](#distributed-cluster-orchestration)
- [Targeting Matrix & Routing Directives](#targeting-matrix--routing-directives)
- [Self-Healing & Jittered Reconnection Logic](#self-healing--jittered-reconnection-logic)
- [Dynamic Tenant Eviction & Cascading Teardown Sequence](#dynamic-tenant-eviction--cascading-teardown-sequence)
- [Security-Hardened Design](#security-hardened-design)
- [Installation](#installation)
- [Quick Start](#quick-start)
- [Announcements](#announcements)
- [Roadmap](#roadmap)
- [How to Contribute](#how-to-contribute)
- [About](#about)
- [License](#license)

---

## Architectural Overview & Core Design

`@cocreate/cluster` is engineered to run stateless, highly available workloads across multi-core systems and distributed cloud infrastructure.

### Clustered IPC Architecture

The server operates a **Primary** process that manages the cluster and forks worker processes across CPU cores. With zero configured workers, the primary also performs worker responsibilities in the same process.

The Primary process is responsible for:

- Cluster orchestration
- Worker lifecycle management
- Fallback HTTP/HTTPS listeners
- Inter-process communication (IPC)

Each Worker runs an identical application stack handling:

- HTTP requests
- WebSocket connections
- API routing
- Database operations
- Static asset delivery

Shared HTTP and HTTPS ingestion remains on ports `80` and `443` (or the
configured `ports.http` and `ports.https`). Each worker also listens for HTTPS
and WSS directly on `ports.workerBase + slot`; `ports.workerBase` defaults to
`8000`. Worker IDs are one based, so worker ID 1 uses slot 0 / port 8000, ID 2
uses 8001, and so on. With `workers: 0`, the primary is the worker in slot 0
and listens on 8000. The listener is created by the existing HTTP/TLS server
factory and receives the existing Socket upgrade handler. It follows worker
startup, cordon, drain, restore, shutdown, and replacement lifecycle. Dedicated
worker ports provide direct addressing only; they do not implement DNS or TCP
affinity or intercluster communication.

$$
\text{Primary Process}
\xrightarrow{\text{Native IPC}}
\begin{cases}
\text{Worker 1}\\
\text{Worker 2}\\
\vdots\\
\text{Worker N}
\end{cases}
$$

### Zero Dependency Core

The server minimizes startup time, memory usage, and supply-chain risk by maintaining a lightweight dependency footprint while composing functionality through CoCreate modules.

### Automatic Fallback & Cordoning

When every worker enters draining or cordoned mode, the Primary process automatically serves HTTP **307 Temporary Redirect** responses so incoming requests can immediately reconnect through external load balancers without downtime.

---

## Core Server Modules

| Module | Purpose |
| --- | --- |
| `index.js` | Primary server orchestrator |
| `send/ipc.js` | Inter-process communication engine |
| `send/socket/` | Inter-server communication |
| `getDeployment.js` | Infrastructure detection |
| `getIp.js` | Public and private IP resolution |

---

## Component Mesh Architecture

`@cocreate/cluster` creates the server object and owns process management,
worker lifecycle, IPC, local routing, and the inter-server mesh. The separate
`@cocreate/server` entry point composes the runtime: it initializes service
modules and attaches them to the Cluster-created server object before calling
`server.init()`. Cluster consumes those services from the server object; it does
not load or initialize them itself.

| Service attached by `@cocreate/server` | Responsibility |
| --- | --- |
| `server.db` (`@cocreate/db`) | Database initialization and `execute()` requests |
| `server.log`, `server.evaluate`, `server.kms` | Logging, AST evaluation, and key management |
| `server.api` (`@cocreate/api`) | Dynamic API execution |
| `server.authenticate`, `server.authorize` | Authentication and request authorization |
| `server.workflow` (`@cocreate/workflow`) | Workflow execution |
| `server.socket` (`@cocreate/socket`) | Worker WebSocket server |
| `server.socket.client` (`@cocreate/socket`) | Existing Socket Client used by Socket Server for outbound worker delivery |
| `server.files` (`@cocreate/file/server`) | Static and uploaded file serving |
| `server.tls` (`@cocreate/tls`) | TLS and certificate management |
| `server.autoscaler`, `server.telemetry`, `server.usage` | Scaling, monitoring, and usage services |
| `server.cron`, `server.users`, `server.agent`, `server.mcp` | Worker-side services |

For example, `@cocreate/server` initializes `@cocreate/db` and assigns the
result to `server.db` before calling `server.init()`. Cluster code uses
`server.db.execute()` and `server.db.getOrganization()`; the database package is
not a Cluster dependency.

---

## Programmatic API Reference

### Built-in server manager

Cluster resolves the manager organization ID, host, and API key through
`server.config.get('manager')` after the database service is attached. It takes a frozen
snapshot of that config and freezes the outbound connection after attaching its
`send()` method. Later
config changes do not alter the active connection; `send()` remains callable. When
the configured manager organization matches this server's organization, this is
the manager host and has no upstream `server.manager` connection. Other servers get an outbound connection
whose fields come from config, not server inventory. `send` POSTs to the manager
over `server.fetch`; manager credentials are not read from or persisted to the
servers collection.

```js
if (server.manager?.organizationId) {
    await server.manager.send(existingEnvelope);
}
```

`send` POSTs the envelope to `https://<manager.host>/`, with the credential in the
Authorization Bearer header. It stamps `organizationId` with the platform ID
and `managedOrganization` with the sending server's tenant organization ID,
overriding caller-supplied values directly on the disposable payload. The body API
key is removed; transport routing fields remain intact. The destination URL supplies
the HTTP Host header, and the receiver derives the authoritative envelope host from it.
The central Cluster
HTTP handler resolves organization scope, authorizes the payload, and dispatches it
to API, database, workflow, or a registered server event. Manager has no inbound HTTP
handler; its `server.manager` connection only sends requests.

State's existing persistence helper mirrors successful state.save envelopes once
after the local write. Each worker sends its existing worker section; the primary
sends its existing primary/node section. Mirror delivery has a three-second timeout;
failure is logged without failing or repeating local persistence. There is no
delivery queue or replay, and direct database writes outside this path are not captured.
Telemetry is not mirrored.

AutoScaler uses manager.send at its existing send points and preserves its drain,
capacity and recovery sequence. Unmanaged scaling uses server.workflow.execute; both operations target parent workflows. Initial
server creation passes the manager credential through the private startup
bootstrap configuration. The bootstrap includes
the platform organization ID, platform host, and managed API key; neither the
credential nor manager connection fields are copied into server inventory. Cluster-key permissions allow
instance endpoints and server/cluster updates. Cluster/provider AST predicates, metadata
preparation, bootstrap handling and initial provider-result synchronization remain
separate work; this service does not imply those integrations are complete.

### HTTP transport

Cluster owns the inbound HTTP transport. POST requests with a CoCreate JSON payload
are scoped from the request host, authorized once, and dispatched by payload: API
requests call `server.api.send`, `db.*` requests call `server.db.execute`, workflow
requests call `server.workflow.execute`, and other execute operations emit their full name
through `server.emit`. The request UUID correlates `server.send` responses with the
open HTTP response. Direct API bodies are limited to 1 MiB; root GET/HEAD and
every named pathname are delegated to File Server for database-backed file
resolution. Only `POST /` is reserved for direct CoCreate API execution. OAuth,
MCP, and webhook protocol endpoints are handled by their owning modules through
the File Server delegation boundary.

Send `Content-Type: application/json` and authenticate with a session Bearer token,
the `token` cookie, or an API key in `X-API-Key` (an API key may also use Bearer).
The transport resolves the organization from the host and authenticates each HTTP
request independently through `server.authenticate.execute(payload, token)`,
overwrites `userId` with the authenticated identity, and removes `userId` when
the session is absent or invalid. Authorization then evaluates the trusted user,
API key, and configured default permissions. Caller-supplied organization and host
scope are not trusted. The authorized, sanitized envelope is used for dispatch.
Responses use `Cache-Control: no-store`.

Example API request body:

```json
{
  "execute": "api.configured-provider",
  "endpoint": "configured-operation",
  "method": "post",
  "data": { "clusterId": "cluster-document-id" }
}
```

Example workflow request body:

```json
{ "execute": "workflow.example", "example": [{ "input": "value" }] }
```

### Node API key initialization

After `server.db` is attached, the primary runs `src/apikey.js` to read one
upload-capable API key (`type: "apiKey"`, `admin: true`, including the supported
string/number boolean forms) from its configured organization's `keys` array.
Selection is ordered by record ID. It does not infer another organization from
the cluster name or fetch GitHub credentials.

The handler uses `server.config.prompt({ apiKey: { value } })` to update memory,
the process environment, and `~/CoCreate.config.js` while preserving the other
global settings. Workers inherit the environment rather than repeating the
lookup or writing the file. No key is generated when none exists. Read or
validation failures produce a generic boot diagnostic and do not prevent the
server from starting; credentials are never logged by the handler.

Cloud startup data contains node identity, host, and bootstrap storage, but no
CoCreate API key. The runtime obtains that key after storage is available.

### Authoritative DNS

Authoritative DNS is provided by the standalone [`@cocreate/dns`](https://github.com/CoCreateJS/dns) module. `@cocreate/server` initializes its API in every process and initializes DNS wherever `server.isWorker` is true. Node's shared listeners distribute DNS queries across worker processes; with zero workers, the primary also has the worker role and owns the DNS listeners. Cluster does not implement DNS packet handling. Its deployment metadata may still carry DNS provider selections as described below.

### Workflow-owned server DNS

The selected POPs are stored as the `deployment.dns` array on server inventory, alongside
`deployment.id` and `deployment.type`. Cluster boot, worker readiness, and
shutdown do not register or withdraw provider DNS. Provider registration and
removal belong in the parent server creation/deletion workflows. The current
creation workflow persists DNS selections; provider registration/removal wiring
remains a separate step.

Every server instance extends Node.js `EventEmitter`.

### Instance Properties

| Property | Description |
| --- | --- |
| `id` | Unique server identifier |
| `isPrimary` | Indicates Primary process |
| `isWorker` | Indicates this process runs worker responsibilities; true alongside `isPrimary` when worker count is zero |
| `workerId` | Worker identifier |
| `workerHttpsPort` | This worker's direct HTTPS/WSS listener port (`ports.workerBase + slot`; default base 8000) |
| `workers.size` | Live tracked child-process count |
| `workers` | ID-keyed `Workers` Map with local lifecycle methods |
| `state` | Current server state |
| `send()` | Bound to Socket Server for application message distribution |
| `ipcSend()` | Native process IPC used for worker lifecycle and state communication |

### Local worker collection

`server.workers` is a `Workers extends Map` instance from `src/workers.js`.
Native reads (`get`, `has`, `values`, iteration, and `size`) expose tracked
processes. Each record retains `{ id, pid, process, isListening }` plus metadata.

| Operation | Behavior | Return |
| --- | --- | --- |
| `add(options)` | Creates a process, assigns an unused ID, and tracks it | The tracked record, including its ID |
| `get(id)` | Looks up a tracked worker | Record or `undefined` |
| `set(id, updates)` | Updates an existing record in place; ignores identity and readiness fields | Nothing |
| `delete(id)` | Requests graceful shutdown and suppresses respawn; removes the record on exit | Nothing |
| `clear()` | Requests deletion of all workers and cancels pending replacements | Nothing |

`add` options are environment variables, matching Node's `cluster.fork(env)`.
Required runtime identity/bootstrap variables are supplied by the manager and
cannot be overridden. The returned record describes a created process;
readiness is reported later. `set` cannot create a process or modify `id`, `pid`,
`process`, or `isListening`. Deletion retains tracking until the process exits,
so collection state cannot silently abandon a running process. Unexpected exits
retain the existing two-second replacement and readiness flow, including custom
environment variables. Explicit deletion also cancels pending replacement.

Startup configuration is private to the manager. `configureWorkers(value)`
resolves that configuration and `setupPrimaryCluster()` creates the initial
processes. `0` uses the CPU count; negative values subtract from it (`-1` reserves
one core, `-2` reserves two), with a minimum of one worker. A resolved count of one
runs the primary and worker roles in the same process without forking. No runtime `server.totalWorkers` counter is maintained. Live counts
come from `server.workers.size`; process mode is tracked separately so losing
children does not turn a dedicated primary into a client-serving worker. Worker
processes have no child entries of their own; their empty collections report zero.
The existing persisted/telemetry `totalWorkers` field derives from the live Map,
rather than acting as another runtime counter.

`server.workers` is the local process collection. Mesh is attached as
`server.cluster`; its implementation remains in `src/send/socket/`. The `ClusterManager`
named export and manager `.workers` view remain compatibility references to the
worker collection. `server.cluster` no longer aliases workers.

### Server identity

A `servers` record stores its node identity in `uuid`. New nodes use UUIDv7.
Startup configuration and provisioning use `serverId`, and message envelopes
carry the same UUID in `serverId` to identify the sender.

Cluster identity is exposed at runtime as `server.clusterId`. Startup reads the
`clusterId` configuration value or `process.env.clusterId` and passes it to
workers through their process environment. Standalone servers leave it unset;
origin and Awareness metadata omit `clusterId` when it is unavailable.

### Sending

Use `server.send(envelope)` from a worker process. It is bound to
`server.socket.send()` and routes application messages using the organization's
persisted awareness and client records. Keep the operation in `execute`, for
example `db.object.read`.

| Envelope fields | Routing role |
| --- | --- |
| `serverId`, `workerId`, `clusterId` | Origin. `server.send()` fills missing local IDs and preserves existing values. |
| `server`, `worker`, `cluster` | Destination. See the [targeting matrix](#targeting-matrix--routing-directives) for server and worker selectors. `cluster` accepts an ID or a list of IDs. |
| `organizationId`, `awareness` | Scope. Socket Server resolves awareness references and active clients from the organization's DB arrays. |
| `broadcast` | Delivery option. Selects active organization clients when true. |
| `uuid`, `response` | Request correlation. Socket Server preserves awaited responses for local and outbound Socket Client delivery. |

Socket Server delivers to matching active local sockets first. For destinations
without a local socket, it uses the existing Socket Client attached at
`server.socket.client`: workers on the same server use `localhost` and their
dedicated WSS port; remote workers use `${serverId}.${host}` and their dedicated
WSS port. Socket Client owns connection creation, authentication, reuse,
reconnection and response handling. Native IPC remains available as
`server.ipcSend()` for process lifecycle and state communication; it is not the
application message distribution path. Cluster mesh application send startup
is disabled while its implementation remains available for later migration.

### CoSON transport representation

Cluster encodes every IPC and peer Socket message with
`encode(message, { operators: false })` and decodes every received frame with
`decode(frame, { operators: false })`. Messages must already use CoSON's
prepared operator representation. Cluster preserves operators and root
`$binary` descriptors; it does not construct native dates, typed arrays, or
other application values. Application code and the AST engine own preparation
and any later reconstruction.

Peer Socket transport carries the CoSON frame as binary. The existing Socket
chunk framing operates on those raw frame bytes and reassembles them before
decode. IPC sends the same CoSON byte frame directly using Node's advanced
serialization; it does not add application chunking. Primary and worker
forwarding therefore retain the same prepared representation across IPC and
Mesh routes.

### Status Events

```javascript
server.on("status_change", ({ oldStatus, newStatus }) => {
	console.log(`State changed from ${oldStatus} to ${newStatus}`);
});
```

---

## Ingress & Connection Controls

### `server.state.cordon(value)`

Enable or disable maintenance mode.

```javascript
await server.state.cordon(true);


await server.state.execute({
    execute: "state.cordon",
	value: true
});

await server.state.cordon(false);
```

Worker State policies are loaded wherever `server.isWorker` is true, including a standalone primary, from the `state` system configuration and matching `configs` records with `type: "state"`. State listens to local telemetry aggregates and uses each metric's `max` to enter a threshold and `min` to clear it at `off`:

```js
{
    enabled: true,
    dns: {
        cpu: { on: 70, off: 50 },
        memory: { on: 75, off: 55 }
    },
    proxy: { memory: { on: 75, off: 60 } },
    cordon: { memory: { on: 90, off: 85 } }
}
```

`server.isDNS` and `server.isProxy` are optional feature settings, enabled unless explicitly `false`. DNS initialization respects `server.isDNS`; the independent [`@cocreate/tcp`](https://github.com/CoCreateJS/tcp) module respects `server.isProxy` when deciding whether to forward TCP connections. These settings stay separate from dynamic `server.state.isDNS` and `server.state.isProxy`; use `await server.state.dns(true)` or `await server.state.proxy(true)` to change runtime state across the node. Dynamic state is published separately so DNS omits DNS-only and actively proxying nodes from application answers, while TCP forwarding avoids those peers.

### `server.state.execute(payload, options)`

State operations use the standard CoCreate execution envelope. With no
`server` or `worker` destination, State executes locally. A matching destination
executes on the current server or worker; a different destination is forwarded
through `server.send()` and its response is returned.

```js
await server.state.execute({ execute: "state.cordon", value: true });

const result = await server.state.execute({
    execute: "state.drain",
    server: "server-b-id",
    worker: 2,
    value: true
});
```

Supported operations are `state.cordon`, `state.shed`, `state.drain`,
`state.dns`, `state.proxy`, `state.restart`, `state.reboot`, and
`state.shutdown`. The State functions retain their existing operational and
graceful lifecycle behavior. Legacy process events remain adapters into the
same State execution lifecycle.

When HTTP/3 is enabled, QUIC listeners in `server.quic` start and stop with
the TCP edge listeners. The HTTP/3 provider owns its UDP socket; the matching
CoCreate UDP registry entry is kept unbound.

DNS, proxy, and cordon thresholds are independent State policies. Telemetry only flushes on configured metric checkpoints and emits aggregates; the `flush` settings live in the telemetry configuration.

---

### `server.state.shed(organizations)`

Drain selected organizations.

```javascript
await server.state.shed([
	"org_abc123",
	"org_xyz789"
]);

await server.state.shed(false);
```

---

### `server.state.drain(value)`

Gracefully disconnect active clients.

```javascript
await server.state.drain(true);

await server.state.drain(false);
```

---

## Process & OS Lifecycle Management

### Restart

```javascript
server.state.restart();

server.state.restart({
	isPrimary: true
});
```

Worker restart:

- Drains connections
- Exits gracefully
- Primary automatically forks replacement

Primary restart:

- Closes cluster services
- Exits cleanly
- System service restarts application

---

### Reboot

```javascript
server.state.reboot();
```

Gracefully reboots the operating system after draining connections.

---

### Shutdown

```javascript
server.state.shutdown();
```

Gracefully powers off the machine after draining connections.

---

## Native IPC and Socket message routing

Native IPC synchronizes Primary and Worker processes for lifecycle and state
messages. Application envelopes use Socket Server's `server.send()` path and
the existing Socket Client for worker destinations. The Cluster mesh and
application IPC send binding are disabled during this migration; both
implementations remain in `src/send/` for later migration.

Browser to server/worker:

```javascript
await CoCreate.socket.send({
	execute: "state.cordon",
	server: "server_b_id",
	worker: 2,
	value: true
});
```

The message follows this path:

```text
CoCreate.socket.send(data)
    -> socket server
    -> server.send(data)
    -> DB destination lookup
    -> local Socket Server or outbound Socket Client
```

Inside a server process, use `server.send()` directly.

Broadcast:

```javascript
server.send({
	execute: "custom_worker_event",
	broadcast: true,
	data: {
		status: "ok"
	}
});
```

Target worker:

```javascript
server.send({
	execute: "state.restart",
	worker: 2
});
```

Multiple workers:

```javascript
server.send({
	execute: "state.drain",
	worker: [1, 3]
});
```

Worker control messages use the same envelope:

```javascript
// Allow or prevent new traffic on one worker.
server.send({
	execute: "state.cordon",
	server: "server_b_id",
	worker: 2,
	value: true
});

// Drain a worker's active connections and cordon it.
server.send({
	execute: "state.drain",
	server: "server_b_id",
	worker: 2,
	value: true
});

// Shed selected organizations from a worker.
server.send({
	execute: "state.shed",
	server: "server_b_id",
	worker: 2,
	organizations: ["org_abc123"]
});

// Stop shedding and allow the worker to accept traffic again.
server.send({
	execute: "state.shed",
	server: "server_b_id",
	worker: 2,
	organizations: false
});
```

Primary process and host lifecycle controls target `primary: true`:

```javascript
server.send({
	execute: "state.restart",
	server: "server_b_id",
	primary: true
});

server.send({
	execute: "state.reboot",
	server: "server_b_id",
	primary: true
});

server.send({
	execute: "state.shutdown",
	server: "server_b_id",
	primary: true
});
```

`restart` restarts the server application. `reboot` and `shutdown` operate on
the host and therefore should be exposed only through an authorized control
surface with explicit confirmation.

Broadcasting is opt-in: set `broadcast: true` only when a message should reach
all eligible targets. An explicit `worker` target takes precedence over
broadcast worker selection.

Messages carrying `organizationId` use the organization's persisted awareness
and client records for Socket Server destination discovery. The field is a
routing scope, not a request to broadcast. `server.send()` is the Socket Server
send method; native IPC is available as `server.ipcSend()` for process lifecycle
and state messages.

---

## Distributed Cluster Orchestration

Cluster's application Socket mesh startup is disabled during this migration.
Its implementation remains in `src/send/socket/` for later migration. Application
messages use Socket Server destination discovery and the existing Socket Client;
native IPC remains enabled for process management and state communication.

---

## Targeting Matrix & Routing Directives

Both `server` and `worker` accept the same selector forms. Servers use UUIDs.
Workers also accept their existing numeric IDs.

| Selector value | Delivery |
| --- | --- |
| Property omitted | Use existing routing for that destination type. |
| `""` | Select the first eligible destination. |
| `[]` | Select all eligible destinations. |
| `"uuid"` | Select the specified destination. |
| `["uuid1", "uuid2"]` | Select the specified destinations. |
| `"$expression"` | Await the expression and use the first returned ID. |
| `["$expression", "uuid"]` | Combine returned IDs and explicit IDs, removing duplicates. |

Destination records come from the organization's active `clients` array;
awareness references are resolved through its `awareness` array and intersected
with those records. Empty selectors discover eligible records; explicit IDs,
lists and expressions filter the same inventory. Local sockets use the direct
Socket Server path, and other worker endpoints use Socket Client. Organization
scope and recipient authorization still apply.

Trusted server code can use destination expressions with the same evaluator and
payload context as expression based event matching. The HTTP transport rejects
caller supplied destination expressions. Socket Server evaluates trusted
expressions before delivery. For
example, `{ server: "$payload.destination", worker: [] }` selects one server
and discovers its eligible workers. The origin fields `serverId` and `workerId`
continue to identify the sender.

---

## Self-Healing & Jittered Reconnection Logic

Peer reconnections use exponential backoff with randomized jitter.

$$
T_{delay}
=
\min
\left(
30000,
1000\times1.5^{attempt}
\right)
+
random(500,4500)
$$

This prevents reconnect storms after temporary outages.

---

## Dynamic Tenant Eviction & Cascading Teardown Sequence

Tenant lifecycle is driven by active socket connections.

$$
\text{Client Disconnect}
\rightarrow
\text{60 Second Grace Period}
\rightarrow
\text{Organization Removed}
$$

Once the final client disconnects:

1. A 60-second timer begins.
2. Workers release tenant resources.
3. Peer servers receive notification.
4. Database pools, telemetry buffers, and mesh tunnels are released.

---

## Security-Hardened Design

- Mutual TLS encrypted cluster communication
- Dedicated internal mesh network
- Automatic UUID generation for distributed tracing
- TLS listeners and certificate lifecycle managed through `@cocreate/tls`

---

## Installation

### NPM

```bash
npm install @cocreate/cluster
```

### Yarn

```bash
yarn add @cocreate/cluster
```

---

## Quick Start

```javascript
import CoCreateServer from "@cocreate/cluster";

async function startServer() {
	const server =
		await CoCreateServer.init();

	server.on(
		"status_change",
		({ oldStatus, newStatus }) => {
			console.log(
				`${oldStatus} -> ${newStatus}`
			);
		}
	);
}

startServer();
```

---

## Announcements

Release notes include new features, performance improvements, security updates, and compatibility changes. Follow the repository to stay informed about the latest releases.

---

## Roadmap

Upcoming improvements include:

- Enhanced cluster orchestration
- Improved process supervision
- Adaptive worker allocation
- Expanded telemetry integration
- Additional deployment adapters

---

## How to Contribute

Community contributions are welcome.

Please review:

- Documentation
- CONTRIBUTING.md
- GitHub Issues
- GitHub Discussions

Bug reports, feature requests, documentation improvements, and pull requests are appreciated.

---

## About

`@cocreate/cluster` is designed, built, and maintained by the CoCreate Developer Experience Team.

It serves as the core runtime responsible for process orchestration, clustering, networking, module composition, and lifecycle management across the CoCreate platform.

---

## License

This software is dual-licensed under the GNU Affero General Public License version 3 (AGPLv3) and a commercial license.

### Open Source

For open-source projects and non-commercial use, this software is available under the AGPLv3. See the `LICENSE` file for complete license terms.

### Commercial

Organizations requiring proprietary use may obtain a commercial license from CoCreate.

## Cluster repositories

New signup and repository startup default to `main`, so the first upload targets the primary tenant hostname. Explicit branch choices remain supported; dev/test environment flows can be selected later.

The cluster document owns a `repositories` array. URL is each entry's identity;
no generated repository entry ID is used. The primary queries its own cluster
once during repository initialization, before workers fork. Global repository
config and configs type repository records are no longer loaded. The old
App repository config seed is removed; existing records of that type are
ignored. Organization git metadata remains descriptive and is not a startup
configuration fallback.

```js
repositories: [{
    url: 'git@github.com:owner/project.git',
    api: '<tenant repository credential record ID>',
    branch: 'main',
    remote: 'origin',
    localFsRoot: '../',
    directory: 'project',
    onStartup: 'clone',
    onShutdown: 'commit-and-push',
    startupTimeoutMs: 60000,
    shutdownTimeoutMs: 10000,
    initialUpload: { enabled: true, completed: false }
}]
```

Relative localFsRoot resolves against server.projectRoot or the running project's
working directory; absolute roots are also supported. The checkout is directly
<resolved-root>/<directory>, normally a sibling of the running server project.
If directory is omitted, it derives from the repository URL name. Duplicate URLs
or checkout destinations fail before cloning, and the running project itself
cannot be a checkout destination. There is no organization/sites nesting.

Each configured checkout is cloned if missing. Existing checkouts are reused
without pulling/resetting; startup branch switches require a clean checkout and
a matching remote. Set enabled:false, onStartup:false or onShutdown:false on an
entry to control its lifecycle. Workers share the primary's prepared checkouts.

The runtime service remains server.repository, with entries available in
server.repository.repositories. The first enabled prepared checkout is the
default AI workspace. Workers receive its path and platform organization through
SERVER_REPOSITORY_ROOT and SERVER_REPOSITORY_ORGANIZATION_ID. AI uses that actual
checkout rather than creating another organization/sites directory. Its platform
access restrictions remain in place. Other consumers can select another entry's
checkout.workspace; authenticated Git environments can be requested by URL with
server.repository.environment(url).

Shutdown attempts each enabled repository's commit-and-push once, preserving its
current branch. Each operation is bounded by its entry timeout and the remaining
node shutdown budget; a failed repository does not silently skip all later ones.
Errors are reported without preventing node shutdown. Credentials still come
from the node organization's enabled apis records, with repository URL matching
and strict SSH host verification. Keys/cache/staging live outside checkouts under
<resolved-root>/.cocreate/repositories/<URL hash>, never in Git.

After checkout and node listener readiness, the primary calls repository.publish.
Entries with initialUpload.enabled:true and completed:false run coc upload from
their checkout; disabled or completed entries are skipped. The CLI must be
available on PATH, with runtime/global CoCreate credentials and a reachable target
from CoCreate.config.js. No credentials are inserted into Git or CLI arguments.

A repository_upload_reservations record keyed by cluster+URL prevents concurrent
nodes from running the initial upload. The primary memoizes publish so repeated
worker-ready events do not launch it twice; workers never call it. Publication
rereads the URL entry and sets initialUpload.completed and completedAt only after
the CLI exits successfully. The cluster patch is mirrored through the manager
when configured; the tenant cluster remains the local publication authority.
Failed uploads leave completion pending and release their reservation for a later
startup. If the process crashes, or upload succeeds but completion persistence is
uncertain, the reservation is retained for explicit reconciliation; no lease
expiry blindly launches a duplicate. Shutdown aborts an in-flight upload and
bounds the wait before attempting Git checkpoints. Later AI/change uploads are
not gated by this initial flag.

Existing clusters require their repositories array and runtime key permissions
to be populated; no automatic migration from old repository configs or
organization git metadata is performed.

## Platform organization activation

Manager is a transport helper. Its frozen `server.manager` connection comes from
`server.config.get('manager')` and contains platform organization ID, host, API key and `send`.
`send` posts a standard envelope to the platform root, sets the platform organization
on the payload, adds the local tenant as `managedOrganization`, and returns the received JSON
response. HTTP failures reject with the parsed response attached. Manager does not evaluate
AST, prepare startup scripts, or reserve server inventory.

Platform activation lives in AutoScaler. It subscribes to `organizationPeers` before
Mesh initialization, reads the target organization's saved cluster on an empty result,
and calls `scaleOut(cluster)` without calculating placement. Telemetry still calls
`scaleOut(clientLocations)` to calculate a new deployment. Both creation paths and
scale-in use the same workflow dispatch helper; the separate provisioning service is removed.

AutoScaler selects its own deployment and invokes the same workflow through local
`server.workflow.execute` or upstream `server.manager.send`. The central HTTP transport
scopes, authorizes and dispatches that envelope. Manager has no inbound HTTP handler.


## Mesh peer connection and close contract

Outbound discovery already calls `connectPeer` for every returned server with a usable address, preserving the existing smaller-ID query and connection ordering. Cluster grouping and orchestrator-to-tenant links are unchanged.

Outgoing sockets retry from their `close` handler. Normal close code 1000 now suppresses retries; explicit node shutdown and organization closure send that code. Restarts/reboots and uncertain signal exits use 1012, while network loss uses the transport's abnormal closure path and remains retryable. The existing ten-retry limit is unchanged. Failed-peer provider/inventory reconciliation remains a separate TODO; no automatic deletion or new diagnostic protocol is introduced.

### Managed node startup confirmation

AutoScaler checks persisted server readiness after peer-triggered activation two minutes after a
successful instance-ID response. A report handled by another worker/node is visible through
that read. Missing confirmation logs the server ID. No automatic replacement, deletion or
notification is implemented. Timers are local and unreferenced; direct workflow/AutoScaler
invocations do not register this activation-only watchdog.


### Accepted termination retains lifecycle records

After the drain/capacity sequence, AutoScaler commits primary.status terminating before the provider request. Success retains it; a termination error overrides it with failed. It then dispatches State shutdown to the selected server. State.save skips failed/terminating records while shutdown cleanup proceeds. Server inventory is retained briefly rather than deleted in the termination request.

AutoScaler stores removal outcomes in primary.status. Capacity/drain cancellations before provider dispatch restore running; termination failures remain failed. The separate decommission status object is no longer used; decommissionStrategy remains the policy configuration name.

After persisting a managed server terminating update, Manager schedules cleanup once after one minute. It resolves the tenant scope from the stored cluster.managedOrganization and calls AutoScaler's shared deleteServer helper to delete the tenant and platform copies, without rechecking server status or calling the cloud provider. Duplicate reports do not postpone cleanup. A successfully persisted failed update cancels the pending timer directly. AutoScaler also sweeps its own cluster every ten minutes, starting ten minutes after initialization; managed sweeps request platform deletion through the authorized Manager db.object.delete servers operation. Already-missing records are successful deletions. Failed records are not selected. The management permission reference includes server-only deletion; existing issued keys require that grant for tenant-initiated platform cleanup. These process-local timers do not survive restarts.


### Organization removal and scale-to-zero

Mesh emits organization.active from activation and organization-socket registration,
and organization.inactive from its existing close/removal callbacks. Organization close
sends the existing mesh.orgDeleted frame before closing its sockets. AutoScaler consumes
these confirmed signals for its own organization: minClusterSize zero permits the existing
scaleIn lifecycle, while CPU/memory alone cannot remove the final node. Socket Server's
existing grace period and IPC worker aggregation remain responsible for local activity
tracking; the own organization can report idle without unloading services needed for shutdown.
# Event API

The server `on`, `once`, `off`, and `emit` methods delegate to `@cocreate/events/core`. Event names match exactly, while expression subscriptions use CoCreate Evaluate. IPC and Socket remain responsible for communication between separate runtimes.

