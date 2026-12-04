# Cluster Socket mesh

Cluster uses this mesh for inter-server delivery. The primary owns its
dedicated HTTPS listener and peer connections. Workers use the same
`server.send(envelope)` IPC entry point.

## Configure peers

Set `CLUSTER_SECRET` to the same value on participating nodes. With no
secret configured, the primary does not open a peer listener. Use
`MESH_TLS_CERT` and `MESH_TLS_KEY` on CoCreate Server to supply a certificate
and private key, or use the per-IP self-signed certificate from CoCreate TLS.
Each node dials the IP in the discovered server record and verifies TLS.
For private or self-signed certificates, configure Node's trust bundle with
`NODE_EXTRA_CA_CERTS` before startup. Use `MESH_PORT` to override port 8090.

The primary connects to eligible peers using the platform organization UUID.
It opens tenant connections on local organization activation and closes them
on deactivation. Periodic discovery lets an existing node dial a node that
joins later. Peer publications are admitted on this listener through the
mesh secret, while the application sockets keep their own authorization.

## Send and receive

The wrapper publishes the original application envelope through
`SocketServer.send()`. It preserves the caller's broadcast and awareness
fields. Explicit server targets resolve to peer clients. The platform
connection also carries control envelopes without a tenant organization ID.

The Socket Client facade uses the existing `onMessage()` decoder and
overrides `Message(socket, envelope)`. It checks the connected peer and
organization, then hands the envelope to `server.send()`. The preserved
remote origin lets IPC route it locally.

For awareness-based sends, the wrapper queries the platform's `servers`
array for matching `{ organizationId, value }` entries, then matches each
record's `socketClientId` to a live peer client. Each node publishes those
entries on its own record from locally originated CRUD envelopes. The
lookup sees the server records available through that node's platform DB.

Socket handles connection health and reconnects. Publication targets the
currently connected recipients selected for the envelope.
