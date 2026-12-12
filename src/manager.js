/** Immutable connection to an external managing organization. */
export async function init(server) {
    const config = server.config.get('manager') ?? {};
    const { organizationId, host, token } = config;
    const manager = {};

    if (organizationId && organizationId !== server.organizationId) {
        let apiKey = config.apiKey;
        const scope = {
            host,
            organizationId,
            managedOrganization: server.organizationId
        };

        if (!apiKey && token && server.isPrimary) {
            const result = await server.send({
                ...scope,
                execute: 'connect',
                transport: 'http',
                token,
                response: true
            });
            if (result?.success !== true || typeof result.apiKey !== 'string' || !result.apiKey.trim())
                throw new Error('Server manager token exchange failed.');

            apiKey = result.apiKey;
            const updated = { ...config, apiKey };
            delete updated.token;
            server.config.set('manager', updated);
        }

        Object.assign(manager, { organizationId, host, apiKey });
        Object.defineProperty(manager, 'execute', {
            value: (payload, options) => server.send({
                ...payload,
                ...scope,
                apiKey,
                transport: 'http',
                response: true
            }, options)
        });
    }

    server.manager = Object.freeze(manager);
    return server.manager;
}

export default { init };
