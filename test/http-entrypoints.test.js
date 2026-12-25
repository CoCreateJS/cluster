import assert from 'node:assert/strict';
import test from 'node:test';
import { Readable } from 'node:stream';
import Authorize from '../../authorize/src/index.js';
import { init as initEvaluate } from '../../evaluate/src/server.js';
import { init as initApi } from '../../api/src/index.js';
import { init as initWorkflow } from '../../workflow/src/index.js';
import HTTP from '../../http/src/index.js';

const operation = { execute: 'api.cloud.create-instance', data: { value: 1 } };
const workflow = { execute: 'workflow.scale', scale: { value: 1 } };
const update = { execute: 'db.object.update', array: 'servers', object: { status: 'running' } };

async function setup(authorizeAST = false, authenticate) {
    const calls = [];
    const fileCalls = [];
    const server = {
        on() {}, off() {}, isWorker: true, isPrimary: true,
        responseListeners: new Map(),
        ...(authenticate && { authenticate }),
        config: { get: key => key === 'ports' ? {} : null },
        tls: { createHttpsOptions: () => ({}) },
        db: {
            getOrganizationId: async ({ host }) => {
                assert.equal(host, 'platform.test');
                return 'platform';
            },
            async execute(envelope) {
                if (envelope.array === 'keys') {
                    return { object: [{
                        uuid: 'authorization-key', default: true, type: 'apiKey', status: 'active',
                        authorize: authorizeAST
                    }] };
                }
                calls.push(['db', structuredClone(envelope)]);
                return { ...envelope, object: [envelope.object] };
            }
        },
        api: { send: async envelope => { calls.push(['api', envelope]); return { ...envelope, success: true }; } },
        workflow: { execute: async envelope => { calls.push(['workflow', envelope]); return { ...envelope, success: true }; } },
        files: { async send(request, response, requestUrl) {
            fileCalls.push({ request, response, requestUrl });
            response.writeHead(200);
            response.end(JSON.stringify({ pathname: requestUrl.pathname, method: request.method,
                headers: request.headers, requestUrl: requestUrl.toString(), rawBody: request.rawBody }));
        } },
        emit: () => false,
        async send(envelope) {
            const listener = this.responseListeners.get(envelope.uuid);
            this.responseListeners.delete(envelope.uuid);
            listener?.(envelope);
            return envelope;
        }
    };
    server.evaluate = initEvaluate(server);
    const authorize = Authorize.init(server);
    server.authorize = { request: async envelope => {
            calls.push(['authorize', structuredClone(envelope)]);
            return authorize.request(envelope);
        } };
    server.http = await HTTP.init(server);
    return { server, calls, fileCalls };
}

test('HTTP initialization returns application servers without attaching sockets or starting listeners', async () => {
    let listenCalls = 0;
    const server = {
        on() {}, off() {}, isWorker: true, isPrimary: true,
        responseListeners: new Map(),
        config: { get: key => key === 'ports' ? {} : undefined },
        tls: { createHttpsOptions: () => ({}) },
        socket: { attach() {} },
        tcp: { async listen() { listenCalls++; } }
    };

    const listeners = await HTTP.init(server);

    assert.equal(typeof listeners.createServer, 'function');
    assert.ok(listeners[80]);
    assert.ok(listeners[443]);
    assert.equal(listeners[443].secure, true);
    const additional = listeners.createServer(8081, false);
    assert.equal(listeners[8081], additional);
    assert.equal(additional.listening, false);
    assert.equal(server.http, listeners);
    assert.equal(listenCalls, 0);
});

test('HTTP redirect uses the HTTPS port from server configuration', async () => {
    const server = {
        on() {}, off() {}, isWorker: true, isPrimary: true,
        responseListeners: new Map(),
        config: { get: key => key === 'ports' ? { http: 8080, https: 8443 } : undefined },
        tls: { createHttpsOptions: () => ({}) }
    };
    const http = await HTTP.init(server);
    let status;
    let headers;

    http[8080].emit('request', { url: '/path', headers: { host: 'tenant.example' } }, {
        writeHead(code, responseHeaders) { status = code; headers = responseHeaders; },
        end() {}
    });

    assert.equal(status, 301);
    assert.equal(headers.Location, 'https://tenant.example:8443/path');
});

test('HTTP session auth leaves API-key resolution to Authorize and preserves payload precedence', async () => {
    const authCalls = [];
    const { server, calls } = await setup(true, {
        async execute(payload, token) {
            authCalls.push({ payload, token });
            assert.equal(token, 'session-token');
            payload.userId = 'verified-user';
            return payload;
        }
    });
    const result = await invoke(server, { ...operation, userId: 'claimed-user', clientId: 'client', token: 'body-token', apiKey: 'payload-key' }, {
        headers: { authorization: 'Bearer session-token', 'x-api-key': 'header-key' }
    });
    assert.equal(result.status, 200);
    assert.equal(authCalls.length, 1);
    assert.equal(authCalls[0].payload.organizationId, 'platform');
    assert.equal(authCalls[0].payload.host, 'platform.test');
    assert.equal(authCalls[0].payload.token, undefined);
    assert.equal(authCalls[0].payload.apiKey, undefined);
    assert.equal(calls[0][1].userId, 'verified-user');
    assert.equal(calls[1][1].userId, 'verified-user');
    assert.equal(calls[0][1].apiKey, 'payload-key');
    assert.equal(calls[1][1].apiKey, undefined);
});

test('HTTP rejected session stays anonymous and X-API-Key takes precedence over its cookie', async () => {
    const { server, calls } = await setup(true, {
        async execute(payload) { delete payload.userId; return payload; }
    });
    const result = await invoke(server, { ...operation, userId: 'claimed-user' }, {
        headers: { authorization: 'Bearer invalid-session', 'x-api-key': 'header-key', cookie: 'apiKey=cookie-key' }
    });
    assert.equal(result.status, 200);
    assert.equal(calls[0][1].userId, undefined);
    assert.equal(calls[0][1].apiKey, 'header-key');
    assert.equal(calls[1][1].userId, undefined);
});

test('HTTP cookie API key remains separate from an expired cookie session', async () => {
    const { server, calls } = await setup(true, {
        async execute(payload, token) {
            assert.equal(token, 'expired-token');
            delete payload.userId;
            return payload;
        }
    });
    const result = await invoke(server, { ...operation, userId: 'claimed-user' }, {
        headers: { authorization: '', cookie: 'token=expired-token; apiKey=cookie-key' }
    });
    assert.equal(result.status, 200);
    assert.equal(calls[0][1].userId, undefined);
    assert.equal(calls[0][1].apiKey, 'cookie-key');
    assert.equal(calls[1][1].userId, undefined);
});

test('root GET and named paths pass the native request URL and request to File', async () => {
    const { server, fileCalls } = await setup();
    for (const [pathname, method] of [['/', 'GET'], ['/health', 'POST']]) {
        const result = await invoke(server, {}, { pathname, method });
        assert.equal(result.status, 200);
        assert.equal(result.body.pathname, pathname);
        assert.equal(result.body.method, method);
        assert.ok(result.body.headers);
        assert.equal(result.body.requestUrl, `http://platform.test${pathname}`);
        const fileCall = fileCalls.at(-1);
        assert.strictEqual(fileCall.request, result.request);
        assert.strictEqual(fileCall.response, result.response);
        assert.ok(fileCall.requestUrl instanceof URL);
        assert.equal(fileCall.requestUrl.pathname, pathname);
    }
    const webhookLike = await invoke(server, {}, { pathname: '/webhooks/provider', method: 'POST', raw: 'signature-body' });
    assert.equal(Buffer.from(webhookLike.body.rawBody.data).toString(), 'signature-body');
    assert.equal(webhookLike.body.requestUrl, 'http://platform.test/webhooks/provider');
    const webhookCall = fileCalls.at(-1);
    assert.strictEqual(webhookCall.request, webhookLike.request);
    assert.strictEqual(webhookCall.response, webhookLike.response);
    assert.ok(webhookCall.requestUrl instanceof URL);
    assert.equal(webhookCall.requestUrl.href, 'http://platform.test/webhooks/provider');
    assert.deepEqual(webhookCall.request.rawBody, Buffer.from('signature-body'));
});

test('authorized operations without a module handler use event dispatch', async () => {
    const { server } = await setup(true);
    server.emit = (event, payload) => {
        void server.send({ ...payload, execute: event, success: true, data: { handled: true } });
        return true;
    };
    const result = await invoke(server, { execute: 'custom.operation' });
    assert.equal(result.status, 200);
    assert.equal(result.body.data.handled, true);
});

async function invoke(server, input, { raw, method = 'POST', pathname = '/', headers } = {}) {
    const request = Readable.from([raw ?? JSON.stringify(input)]);
    Object.assign(request, { method, url: pathname, headers: { host: 'platform.test', authorization: 'Bearer transport-key', ...headers } });
    return new Promise(resolve => {
        let status;
        const response = {
            once() {},
            writeHead(code) { status = code; },
            end(body) { resolve({ status, body: JSON.parse(body), request, response }); }
        };
        server.http[443].emit('request', request, response);
    });
}

test('HTTP transport rejects caller supplied destination expressions before dispatch', async () => {
    const { server, calls } = await setup();
    for (const fields of [{ server: '$destination' }, { worker: ['2', '$destination'] }]) {
        const response = await invoke(server, { ...update, ...fields });
        assert.equal(response.status, 400);
        assert.deepEqual(response.body, { error: 'Destination expressions require server code.' });
    }
    assert.deepEqual(calls, []);
});

test('HTTP transport requires an affirmative grant before dispatching API, DB or workflow operations', async () => {
    for (const input of [operation, update, workflow]) {
        for (const grant of [false, undefined, {}, { authorized: [] }, { error: ['denied'] }]) {
            const { server, calls } = await setup(grant);
            assert.equal((await invoke(server, input)).status, 403);
            assert.deepEqual(calls.map(([name]) => name), ['authorize']);
        }
    }
});

test('the HTTP edge supplies host scope, strips the key and dispatches authorized envelopes once', async () => {
    for (const [input, service] of [[operation, 'api'], [update, 'db'], [workflow, 'workflow']]) {
        const { server, calls } = await setup({
            '$if': { '$payload.execute': { '$eq': {
                'api.cloud.create-instance': { '$payload.marker': 'from authorizer', '$return': true },
                'db.object.update': { '$payload.marker': 'from authorizer', '$return': true },
                'workflow.scale': { '$payload.marker': 'from authorizer', '$return': true },
                '$else': false
            } } }
        });
        const result = await invoke(server, { ...input, host: 'forged.test', organizationId: 'forged', userId: 'forged' }, {
            headers: { 'x-api-key': 'transport-key' }
        });
        assert.equal(result.status, 200);
        assert.deepEqual(calls.map(([name]) => name), ['authorize', service]);
        assert.equal(calls[0][1].apiKey, 'transport-key');
        assert.equal(calls[1][1].apiKey, undefined);
        assert.equal(calls[1][1].userId, undefined);
        assert.equal(calls[1][1].organizationId, 'platform');
        assert.equal(calls[1][1].host, 'platform.test');
        assert.equal(calls[1][1].execute, input.execute);
        assert.equal(calls[1][1].marker, 'from authorizer');
        assert.equal(server.responseListeners.size, 0);
    }
});

test('the central POST transport validates input before authorization', async () => {
    const { server, calls } = await setup();
    for (const [input, options, status] of [
        [operation, { raw: '{' }, 400],
        [{ method: 'db.object.read' }, {}, 400],
        [operation, { raw: 'x'.repeat(1024 * 1024 + 1) }, 413],
        [{ ...operation, apiKey: '' }, {}, 401]
    ]) assert.equal((await invoke(server, input, options)).status, status);
    assert.deepEqual(calls, []);
});

test('HTTP dispatch runs the API pipeline using sanitized input', async () => {
    const { server } = await setup(true);
    const reads = [];
    server.db.execute = async request => {
        if (request.array === 'keys') return { object: [{
            uuid: 'authorization-key', default: true, type: 'apiKey', status: 'active', authorize: true
        }] };
        reads.push(request.array);
        assert.equal(request.organizationId, 'platform');
        return { object: request.array === 'apis' ? [{
            uuid: 'cloud-id', name: 'cloud', url: 'https://provider.test'
        }] : [{ name: 'create-instance', enabled: true, '$payload.cloud': { allowed: true } }] };
    };
    server.api = await initApi(server);
    const result = await invoke(server, operation);
    assert.equal(result.status, 200);
    assert.deepEqual(result.body.cloud, { allowed: true });
    assert.equal(result.body.apiKey, undefined);
    assert.deepEqual(reads, ['apis', 'endpoints']);
});

test('HTTP dispatch executes the named workflow and sends its evaluated result', async () => {
    const { server } = await setup(true);
    server.db.execute = async request => {
        if (request.array === 'keys') return { object: [{
            uuid: 'authorization-key', default: true, type: 'apiKey', status: 'active', authorize: true
        }] };
        assert.equal(request.organizationId, 'platform');
        assert.deepEqual(request.filter.query, { name: 'scale' });
        return { object: [{ name: 'scale', enabled: true, actions: { '$payload.scale': { accepted: true } } }] };
    };
    server.workflow = await initWorkflow(server);
    const result = await invoke(server, workflow);
    assert.equal(result.status, 200);
    assert.deepEqual(result.body.scale, { accepted: true });
    assert.equal(result.body.apiKey, undefined);
});
