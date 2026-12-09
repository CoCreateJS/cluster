import assert from 'node:assert/strict';
import test from 'node:test';
import CoCreateServer from '../src/index.js';

class Listener {
    constructor() { this.listening = false; this.handlers = new Map(); }
    once(event, handler) { this.handlers.set(event, handler); }
    off(event) { this.handlers.delete(event); }
    listen(port, address) {
        this.port = port;
        this.address = address;
        setImmediate(() => {
            this.listening = true;
            this.handlers.get('listening')?.();
        });
    }
}

test('native HTTP and HTTPS listeners use configured ports and await readiness without TCP', async () => {
    const http = new Listener();
    const https = new Listener();
    const server = {
        isWorker: true,
        isPrimary: false,
        config: { get: key => ({ 'ports.http': 18080, 'ports.https': 18443 }[key]) },
        http: { 18080: http, 18443: https }
    };
    const originalBindIp = process.env.BIND_IP;
    process.env.BIND_IP = '127.0.0.1';
    try {
        const result = await CoCreateServer.startEdgeListeners.call(server);
        assert.equal(result, server.http);
        assert.equal(http.port, 18080);
        assert.equal(https.port, 18443);
        assert.equal(http.address, '127.0.0.1');
        assert.equal(https.address, '127.0.0.1');
        assert.equal(http.listening, true);
        assert.equal(https.listening, true);
    } finally {
        if (originalBindIp === undefined) delete process.env.BIND_IP;
        else process.env.BIND_IP = originalBindIp;
    }
});

test('an optional QUIC listener failure does not interrupt HTTP listener readiness', async () => {
    const http = new Listener();
    const https = new Listener();
    const quic = new Listener();
    quic.optional = true;
    quic.listen = function (port, address) {
        this.port = port;
        this.address = address;
        setImmediate(() => this.handlers.get('error')?.(new Error('QUIC is unavailable')));
    };
    const server = {
        isWorker: true,
        isPrimary: false,
        config: { get: key => ({ 'ports.http': 18080, 'ports.https': 18443 }[key]) },
        http: { 18080: http, 18443: https },
        quic: { 18443: quic }
    };

    await CoCreateServer.startEdgeListeners.call(server);
    assert.equal(http.listening, true);
    assert.equal(https.listening, true);
    assert.equal(quic.listening, false);
});
