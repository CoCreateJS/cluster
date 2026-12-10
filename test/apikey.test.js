import assert from 'node:assert/strict';
import test from 'node:test';
import config from '@cocreate/config';
import { registerAdapter } from '../../config/src/core.js';
import ApiKey from '../src/apikey.js';

function setup(options = {}) {
    config.clear();
    const state = {
        global: { organizationId: 'node-org', storage: { name: 'primary', provider: 'custom' }, unrelated: 'preserve' },
        env: {}, writes: [], requests: []
    };
    registerAdapter({
        isBrowser: false,
        loadConfig: async () => ({}),
        getGlobalConfig: async () => structuredClone(state.global),
        setGlobalConfig: async value => {
            state.global = structuredClone(value);
            state.writes.push(structuredClone(value));
        },
        getEnv: key => state.env[key],
        setEnv: (key, value) => { state.env[key] = value; },
        prompt: async () => assert.fail('Boot must never prompt interactively')
    });
    const server = {
        isPrimary: options.isPrimary ?? true,
        organizationId: 'node-org', host: 'node.example.com',
        db: { execute: async request => {
            state.requests.push(request);
            if (options.throwRead) throw new Error('Sensitive provider diagnostics must not be forwarded');
            return options.response ?? { object: [{ apiKey: 'test-only-upload-key' }] };
        } }
    };
    server.config = config.init(server);
    return { server, state };
}

test('primary fetches its own organization key and persists it through real Config', async () => {
    const { server, state } = setup();
    const result = await ApiKey.init(server);
    assert.equal(result, undefined, 'Do not return the credential to callers');
    assert.equal(state.requests.length, 1);
    assert.deepEqual(state.requests[0], {
        execute: 'db.object.read', organizationId: 'node-org', host: 'node.example.com', array: 'keys',
        filter: {
            query: { type: 'apiKey', admin: { $in: [true, 'true', 1, '1'] } },
            key: { apiKey: 1 }, sort: [{ key: 'uuid', direction: 'asc' }], limit: 1
        }
    });
    assert.equal(config.get('apiKey'), 'test-only-upload-key');
    assert.equal(state.env.apiKey, 'test-only-upload-key');
    assert.deepEqual(state.global, {
        organizationId: 'node-org', storage: { name: 'primary', provider: 'custom' },
        unrelated: 'preserve', apiKey: 'test-only-upload-key'
    });
    config.clear();
    await config.prompt({ apiKey: {} });
    assert.equal(config.get('apiKey'), 'test-only-upload-key', 'A fresh config context can load the saved key');
    assert.equal(state.writes.length, 1);
});

test('workers leave CRUD and global configuration untouched', async () => {
    const { server, state } = setup({ isPrimary: false });
    await ApiKey.init(server);
    assert.equal(state.requests.length, 0);
    assert.equal(state.writes.length, 0);
});

test('no upload key leaves the node running without generating or persisting a credential', async () => {
    const { server, state } = setup({ response: { object: [] } });
    await ApiKey.init(server);
    assert.equal(state.writes.length, 0);
    assert.equal(state.env.apiKey, undefined);
});

for (const response of [
    { error: ['Read failed'] }, { success: false },
    { object: [{ apiKey: '' }] }, { object: [{ apiKey: {} }] }
]) {
    test(`failed or invalid key lookup is never persisted: ${JSON.stringify(response)}`, async () => {
        const { server, state } = setup({ response });
        await assert.rejects(ApiKey.init(server), /node organization API key/);
        assert.equal(state.writes.length, 0);
        assert.equal(state.env.apiKey, undefined);
    });
}

test('CRUD exceptions do not expose provider diagnostics', async () => {
    const { server, state } = setup({ throwRead: true });
    await assert.rejects(ApiKey.init(server), { message: 'Unable to read the node organization API key.' });
    assert.equal(state.writes.length, 0);
});
