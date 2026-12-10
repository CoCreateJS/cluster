/********************************************************************************
 * Copyright (C) 2026 CoCreate and Contributors.
 *
 * Licensed under GNU AGPLv3.
 ********************************************************************************/

/**
 * Loads this node organization's upload key after CRUD is initialized and saves
 * it through Config for subsequent CLI processes. Workers inherit the primary's
 * environment; credentials are never returned or logged by this handler.
 * @param {Object} server - Initialized server context.
 * @returns {Promise<void>}
 * @public
 * @environment server
 */
export async function init(server) {
    if (!server.isPrimary) return;

    let response;
    try {
        response = await server.db.execute({
            execute: 'db.object.read',
            organizationId: server.organizationId,
            host: server.host,
            array: 'keys',
            filter: {
                query: { type: 'apiKey', admin: { $in: [true, 'true', 1, '1'] } },
                key: { apiKey: 1 },
                sort: [{ key: 'uuid', direction: 'asc' }],
                limit: 1
            }
        });
    } catch {
        throw new Error('Unable to read the node organization API key.');
    }

    const errors = Array.isArray(response?.error) ? response.error.length : response?.error;
    if (!response || errors || response.success === false) {
        throw new Error('Unable to read the node organization API key.');
    }

    const apiKey = response.object?.[0]?.apiKey;
    if (apiKey === undefined) return;
    if (typeof apiKey !== 'string' || !apiKey.trim()) {
        throw new Error('The node organization API key is invalid.');
    }

    await server.config.prompt({ apiKey: { value: apiKey } });
}

export default { init };
