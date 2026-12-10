import assert from 'node:assert/strict';
import { once } from 'node:events';
import { createServer, request } from 'node:http';
import test from 'node:test';
import { queryData } from '@cocreate/utils';
import apiKeySeed from '../../../app/src/apps/api-keys/config/data.json' with { type: 'json' };
import workflowSeed from '../../../app/src/apps/workflows/config/server.js';
import Authorize from '../../authorize/src/index.js';
import { collectTerminatingServers, deleteServer } from '../../autoscaler/src/cleanup.js';
import { init as initWorkflow } from '../../workflow/src/server.js';
import HTTP from '../../http/src/index.js';
import Fetch from '@cocreate/fetch';
import { init as initManager } from '../src/manager.js';

const managedRole = apiKeySeed.object.find(record => record.name === 'Cluster Manager API Access');

async function setup(t, { failProvisioning = false } = {}) {
    const credential = 'test-managed-key';
    const role = { ...managedRole, uuid: '01990000-0000-7000-8000-000000000001' };
    const key = { type: 'apiKey', status: 'active', apiKey: credential, roles: [role.uuid] };
    const parentWrites = [], outbound = [], inventories = new Map();
    const savedCluster = {
        _id: 'tenant-cluster', name: 'Tenant', managedOrganization: 'tenant', host: 'tenant.test',
        storage: 'storage', startupScript: 'prepared script', clouds: ['cloud']
    };
    const provisioning = workflowSeed.object.find(record => record.name === 'createOrganizationServer');
    const provider = {
        name: 'createTestInstance', enabled: true,
        actions: failProvisioning
            ? { '$throw': 'Provider rejected deployment' }
            : { '$payload.data': { id: 'instance', privateIpAddress: '192.0.2.1' } }
    };
    const parent = {
        responseListeners: new Map(),
        config: { get: key => key === 'ports' ? { http: 80, https: 443 } : undefined },
        tls: { createHttpsOptions: () => ({}) },
        db: {
            async getOrganization({ host }) {
                assert.equal(host, 'platform.test');
                return { uuid: 'platform' };
            },
            async execute(request) {
                if (request.array === 'servers' && request.object?.uuid) {
                    assert.ok(['tenant', 'platform'].includes(request.organizationId));
                    const key = request.organizationId + ':' + request.object.uuid;
                    const record = { ...inventories.get(key), ...request.object };
                    inventories.set(key, record);
                    return { object: [record] };
                }
                assert.equal(request.organizationId, 'platform');
                if (request.array === 'keys') {
                    if (request.object) return { object: request.object.some(selector => queryData(role, selector)) ? [role] : [] };
                    return { object: queryData(key, request.filter.query) ? [key] : [] };
                }
                assert.equal(request.apiKey, undefined);
                if (request.array === 'workflows') {
                    return { object: [provisioning, provider].filter(record => record.name === request.filter.query.name) };
                }
                if (request.array === 'clusters' && request.execute === 'db.object.read') {
                    return { object: request.filter.query._id === savedCluster._id ? [savedCluster] : [] };
                }
                if (request.array === 'apis') return { object: [{ _id: 'cloud', name: 'test', provider: 'test' }] };
                parentWrites.push(structuredClone(request));
                return { object: [] };
            }
        },
        send(payload) {
            const reply = this.responseListeners.get(payload.uuid);
            this.responseListeners.delete(payload.uuid);
            reply?.(payload);
            return payload;
        }
    };
    parent.authorize = Authorize.init(parent);
    parent.workflow = await initWorkflow(parent);
    parent.http = await HTTP.init(parent);
    // Use loopback HTTP for the network hop and the production HTTPS dispatch handler.
    const listener = createServer(parent.http[443].listeners('request')[0]);
    listener.listen(0, '127.0.0.1');
    await once(listener, 'listening');
    t.after(() => new Promise(resolve => listener.close(resolve)));
    t.mock.method(globalThis, 'fetch', async (url, options) => {
        assert.equal(url, 'https://platform.test');
        assert.equal(options.method, 'POST');
        const body = JSON.parse(options.body);
        assert.equal(body.apiKey, undefined);
        outbound.push(body);
        return new Promise((resolve, reject) => {
            const req = request({
                hostname: '127.0.0.1', port: listener.address().port, path: '/',
                method: options.method, headers: { ...options.headers, host: 'platform.test' }, signal: options.signal
            }, async res => {
                try {
                    const chunks = [];
                    for await (const chunk of res) chunks.push(chunk);
                    resolve(new Response(Buffer.concat(chunks), { status: res.statusCode, headers: res.headers }));
                } catch (error) { reject(error); }
            });
            req.on('error', reject);
            req.end(options.body);
        });
    });
    const makeManager = apiKey => initManager({
        organizationId: 'tenant', fetch: Fetch,
        config: { get: () => ({ organizationId: 'platform', host: 'platform.test', apiKey }) }
    });
    return { manager: await makeManager(credential), makeManager, parentWrites, outbound, inventories };
}

test('Manager sends an authorized provisioning workflow to the platform transport', async t => {
    const { manager, makeManager, parentWrites, outbound, inventories } = await setup(t);
    const payload = { execute: 'workflow.createOrganizationServer', organizationId: 'forged',
        managedOrganization: 'forged', createOrganizationServer: { _id: 'tenant-cluster', deployment: { cloud: 'cloud', region: 'test-region', type: 'small' } } };
    const result = await manager.send({ ...payload, apiKey: 'excluded' });
    assert.equal(result.data.id, 'instance');
    const serverId = result.data.server.uuid;
    assert.equal(inventories.get('platform:' + serverId)['deployment.id'], 'instance');
    assert.equal(result.organizationId, 'platform');
    assert.equal(outbound[0].managedOrganization, 'tenant');
    assert.deepEqual(parentWrites, []);
    const wrongManager = await makeManager('invalid-key');
    const log = t.mock.method(console, 'error', () => {});
    await assert.rejects(wrongManager.send({ ...payload }), error => error.response?.status === 403);
    assert.equal(log.mock.callCount(), 1);
});

test('Autoscaler cleans only terminating servers in the local cluster and mirrors the delete through Manager', async t => {
    const { manager, parentWrites } = await setup(t);
    const records = [
        { uuid: 'retired', cluster_id: 'cluster', primary: { status: 'terminating' } },
        { uuid: 'failed', cluster_id: 'cluster', primary: { status: 'failed' } },
        { uuid: 'other', cluster_id: 'other', primary: { status: 'terminating' } }
    ];
    const localCalls = [];
    const server = {
        cluster_id: 'cluster', organizationId: 'tenant', host: 'tenant.test', manager,
        db: { async execute(payload) {
            localCalls.push(structuredClone(payload));
            assert.equal(payload.organizationId, 'tenant');
            const object = records.filter(record => queryData(record, payload.filter.query));
            if (payload.execute === 'db.object.delete' && object.length) records.splice(records.indexOf(object[0]), 1);
            return { object };
        } }
    };
    await collectTerminatingServers(server);
    await collectTerminatingServers(server);
    assert.deepEqual(records.map(record => record.uuid), ['failed', 'other']);
    assert.deepEqual(localCalls.map(call => call.execute), ['db.object.read', 'db.object.delete', 'db.object.read']);
    assert.equal(parentWrites.length, 1);
    assert.equal(parentWrites[0].execute, 'db.object.delete');
    assert.equal(parentWrites[0].array, 'servers');
    assert.equal(parentWrites[0].managedOrganization, 'tenant');
    assert.deepEqual(parentWrites[0].filter.query, { uuid: 'retired' });
    t.mock.method(console, 'error', () => {});
    await assert.rejects(manager.send({ execute: 'db.object.delete', array: 'clusters',
        filter: { query: { uuid: 'cluster' } } }), error => error.response?.status === 403);
    assert.equal(parentWrites.length, 1);
});

test('failure to delete locally prevents a Manager mirror', async () => {
    const server = {
        organizationId: 'tenant', host: 'tenant.test',
        manager: { organizationId: 'platform', send: () => assert.fail('Local delete failed') },
        db: { execute: async () => ({ error: ['unavailable'] }) }
    };
    await assert.rejects(deleteServer(server, 'retired'), /Unable to delete server inventory/);
});

test('a provider failure reaches Manager and marks the platform inventory failed', async t => {
    const { manager, inventories } = await setup(t, { failProvisioning: true });
    t.mock.method(console, 'error', () => {});
    await assert.rejects(manager.send({
        execute: 'workflow.createOrganizationServer',
        createOrganizationServer: { _id: 'tenant-cluster', deployment: { cloud: 'cloud', region: 'test-region', type: 'small' } }
    }), error => {
        assert.equal(error.response?.status, 400);
        assert.match(JSON.stringify(error.response.data.error), /Provider rejected deployment/);
        return true;
    });
    const platformRecord = [...inventories.entries()].find(([key]) => key.startsWith('platform:'))?.[1];
    assert.equal(platformRecord?.['primary.status'], 'failed');
});

test('managed provisioning mirrors inventory to the tenant organization', {
    todo: 'Evaluate pins workflow CRUD calls to the platform organization and host'
}, async t => {
    const { manager, inventories } = await setup(t);
    const result = await manager.send({
        execute: 'workflow.createOrganizationServer',
        createOrganizationServer: { _id: 'tenant-cluster', deployment: { cloud: 'cloud', region: 'test-region', type: 'small' } }
    });
    assert.equal(inventories.get('tenant:' + result.data.server.uuid)?.['deployment.id'], 'instance');
});
