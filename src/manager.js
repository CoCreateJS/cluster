/** Frozen platform connection; sends standard envelopes over HTTP and awaits their responses. */
export async function init(server) {
    const managerConfig = Object.freeze({ ...server.config.get('manager') });
    const managerOrganizationId = managerConfig.organizationId || null;
    const isManagerServer = Boolean(managerOrganizationId && managerOrganizationId === server.organizationId);
    let apiKey = managerConfig.apiKey || server.config.get('apiKey') || null;
    if (!isManagerServer && managerOrganizationId && !apiKey && server.isPrimary) {
        const token = server.config.get('token');
        if (token) {
            if (!/^[a-zA-Z0-9.-]+(?::\d+)?$/.test(managerConfig.host || '')) {
                throw new Error('Server manager requires a valid host.');
            }
            const response = await server.fetch(`https://${managerConfig.host}`, {
                method: 'POST',
                headers: { Authorization: `Bearer ${token}`, 'Content-Type': 'application/json', Accept: 'application/json' },
                body: JSON.stringify({
                    execute: 'manager.exchange',
                    organizationId: managerOrganizationId,
                    managedOrganization: server.organizationId
                }),
                timeout: 15000, throwHttpErrors: true
            });
            const result = await response.json();
            if (result?.success === false || (Array.isArray(result?.error) ? result.error.length : result?.error) ||
                typeof result?.apiKey !== 'string' || !result.apiKey.trim()) {
                throw new Error('Server manager token exchange failed.');
            }
            apiKey = result.apiKey;
            await server.config.prompt({ apiKey: { value: apiKey } });
        }
    }
    const connection = isManagerServer ? null : {
        organizationId: managerOrganizationId,
        host: managerConfig.host || null,
        apiKey
    };
    const manager = {};
    Object.defineProperty(manager, 'execute', { value: async payload => {
        if (payload.execute !== 'manager.exchange') throw new Error('Unsupported manager operation.');
        return { success: true };
    } });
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
                    clusterId: payload?.data?.clusterId || server.clusterId,
                    error_code: error?.cause?.code || error?.code || error?.name
                });
                throw error;
            }
        } });
        server.manager = Object.freeze(manager);
    } else {
        server.manager = Object.freeze(manager);
    }
    return server.manager;
}

export default { init };
