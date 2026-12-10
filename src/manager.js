/** Frozen platform connection; sends standard envelopes over HTTP and awaits their responses. */
export async function init(server) {
    const managerConfig = Object.freeze({ ...server.config.get('manager') });
    const managerOrganizationId = managerConfig.organizationId || null;
    const isManagerServer = Boolean(managerOrganizationId && managerOrganizationId === server.organizationId);
    const connection = isManagerServer ? null : {
        organizationId: managerOrganizationId,
        host: managerConfig.host || null,
        apiKey: managerConfig.apiKey || null
    };
    const manager = {};
    if (connection?.organizationId) {
        Object.assign(manager, connection);
        Object.defineProperty(manager, 'send', { value: async (payload, { timeoutMs = 15000 } = {}) => {
            let phase = 'configuration';
            let httpStatus;
            try {
                if (!manager.organizationId) throw new Error('This server has no manager.');
                if (!/^[a-zA-Z0-9.-]+(?::\d+)?$/.test(manager.host || '') || typeof manager.apiKey !== 'string' || !manager.apiKey.trim()) {
                    throw new Error('Server manager requires a host and API key.');
                }
                payload.organizationId = manager.organizationId;
                payload.managedOrganization = server.organizationId;
                delete payload.apiKey;
                phase = 'transport';
                const response = await server.fetch(`https://${manager.host}`, {
                    method: 'POST',
                    headers: { Authorization: `Bearer ${manager.apiKey}`, 'Content-Type': 'application/json', Accept: 'application/json' },
                    body: JSON.stringify(payload), timeout: timeoutMs, throwHttpErrors: true
                });
                // TODO: Keep transport failures distinct from received task failures so callers
                // can retry only network errors and notify the platform for failed responses.
                phase = 'http-response';
                httpStatus = response.status;
                const result = await response.json();
                phase = 'task-response';
                if (!result || typeof result !== 'object' || Array.isArray(result)) {
                    throw new Error('Server manager request failed.');
                }
                return result;
            } catch (error) {
                httpStatus = error.response?.status || httpStatus;
                if (error.response) phase = 'http-response';
                const executeKey = payload?.execute?.split('.')?.[1];
                console.error('[@cocreate/cluster] Manager request failed; platform notification pending:', {
                    phase, httpStatus, execute: payload?.execute, method: payload?.method,
                    serverId: payload?.[executeKey]?.serverId || payload?.data?.serverId || payload?.object?.serverId || payload?.object?.uuid || server.id,
                    cluster_id: payload?.data?.cluster_id || server.cluster_id,
                    error_code: error?.cause?.code || error?.code || error?.name
                });
                throw error;
            }
        } });
        server.manager = Object.freeze(manager);
    } else {
        delete server.manager;
    }
    return server.manager;
}

export default { init };
