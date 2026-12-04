import assert from 'node:assert/strict';
import { EventEmitter } from 'node:events';
import { setImmediate } from 'node:timers/promises';
import test from 'node:test';
import { init } from '../../autoscaler/src/index.js';

async function setup(t, { result = { data: { id: 'instance', server: { uuid: 'new-node' } } } } = {}) {
    t.mock.timers.enable({ apis: ['setTimeout', 'setInterval'] });
    t.mock.method(console, 'log', () => {});
    const errors = [], deployments = [], reads = [];
    t.mock.method(console, 'error', (...args) => errors.push(args));
    const records = new Map([['new-node', { uuid: 'new-node', primary: { status: 'provisioning' } }]]);
    const cluster = {
        uuid: 'tenant-cluster', managedOrganization: 'tenant', host: 'tenant.test',
        clouds: ['cloud'], startupScript: 'prepared script',
        vertical: { enabled: true, min: { vCPU: 2, memoryGb: 4 }, max: { vCPU: 8, memoryGb: 16 }, maxNodesPerTier: 2 }
    };
    const server = Object.assign(new EventEmitter(), {
        id: 'platform-node', isPrimary: true, organizationId: 'platform', host: 'platform.test',
        config: {
            get: key => key === 'manager' ? { enabled: true, organizationId: 'platform' } : undefined,
            async query(type) {
                if (type === 'clouds') return { aws: {
                    instances: [{ name: 'small', vCPU: 2, memoryGb: 4, default: true }],
                    regions: [{ region: 'nearby', lat: 0, lng: 1 }]
                } };
            }
        },
        db: { async execute(request) {
            assert.equal(request.execute, 'db.object.read');
            assert.equal(request.organizationId, 'platform');
            switch (request.array) {
                case 'clusters':
                    assert.deepEqual(request.filter.query, { type: 'organization', managedOrganization: 'tenant' });
                    return { object: [cluster] };
                case 'organizations':
                    assert.deepEqual(request.filter.query, { uuid: 'tenant' });
                    return { object: [{ uuid: 'tenant', location: { latitude: 0, longitude: 0 } }] };
                case 'apis':
                    return { object: request.filter.query.type === 'cloud'
                        ? [{ _id: 'cloud', uuid: 'cloud', name: 'aws', provider: 'aws' }] : [] };
                case 'servers': {
                    const id = request.filter.query.uuid;
                    if (id === 'new-node') reads.push(request);
                    return { object: records.has(id) ? [records.get(id)] : [] };
                }
                default: assert.fail(`Unexpected array: ${request.array}`);
            }
        } },
        workflow: { async execute(payload) { deployments.push(payload); return result; } }
    });
    await init(server);
    return { activate: server.listeners('organizationPeers')[0], records, cluster, deployments, reads, errors };
}

async function advance(t, ms) {
    t.mock.timers.tick(ms);
    await setImmediate();
}

for (const ready of [true, false]) {
    test(`Autoscaler checks persisted readiness after two minutes (ready: ${ready})`, async t => {
        const { activate, records, cluster, deployments, reads, errors } = await setup(t);
        await activate({ organizationId: 'tenant', peers: [] });
        assert.equal(deployments.length, 1);
        assert.equal(deployments[0].execute, 'workflow.createOrganizationServer');
        assert.equal(deployments[0].managedOrganization, 'tenant');
        assert.equal(deployments[0].workflow.uuid, cluster.uuid);
        assert.equal(deployments[0].workflow.startupScript, cluster.startupScript);
        assert.equal(deployments[0].workflow.deployment.cloud, 'cloud');
        assert.equal(deployments[0].workflow.deployment.region, 'nearby');
        assert.equal(deployments[0].workflow.deployment.type, 'small');
        // A different worker can write readiness after provisioning completes.
        if (ready) records.get('new-node').worker1 = { status: 'running' };
        await advance(t, 119999);
        assert.deepEqual(reads, []);
        await advance(t, 1);
        assert.deepEqual(reads.map(request => request.filter.query), [{ uuid: 'new-node' }]);
        assert.equal(errors.length, ready ? 0 : 1);
        if (!ready) assert.match(errors[0][0], /No managed startup update received/);
        assert.equal(deployments.length, 1);
    });
}

test('Autoscaler skips an active tenant and does not watch a failed launch', async t => {
    const { activate, deployments, reads, errors } = await setup(t, { result: { error: ['provider unavailable'] } });
    await activate({ organizationId: 'tenant', peers: [{ uuid: 'existing' }] });
    assert.equal(deployments.length, 0);
    await activate({ organizationId: 'tenant', peers: [] });
    await advance(t, 120000);
    assert.equal(deployments.length, 1);
    assert.deepEqual(reads, []);
    assert.match(errors[0][0], /Organization cluster startup failed/);
});
