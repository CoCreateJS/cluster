/********************************************************************************
 * Copyright (C) 2026 CoCreate and Contributors.
 *
 * This program is free software: you can redistribute it and/or modify
 * it under the terms of the GNU Affero General Public License as published by
 * the Free Software Foundation, either version 3 of the License, or
 * (at your option) any later version.
 ********************************************************************************/

import { createHash } from 'node:crypto';

const WELL_KNOWN_AUTHORIZATION_SERVER = '/.well-known/oauth-authorization-server';
const WELL_KNOWN_PROTECTED_RESOURCE = '/.well-known/oauth-protected-resource';
const MAX_BODY_SIZE = 32 * 1024;
const TOKEN_ARRAY = 'oauth';
const hash = value => createHash('sha256').update(value).digest('hex');

const workflowRoutes = new Map([
    ['/oauth/register', 'register'],
    ['/oauth/authorize', 'authorize'],
    ['/oauth/request', 'request'],
    ['/oauth/decision', 'decision'],
    ['/oauth/token', 'token'],
    ['/oauth/revoke', 'revoke']
]);

function sendJson(response, status, body, headers = {}) {
    if (response.writableEnded) return;
    response.writeHead(status, {
        'Content-Type': 'application/json; charset=utf-8',
        'Cache-Control': 'no-store',
        Pragma: 'no-cache',
        ...headers
    });
    response.end(JSON.stringify(body));
}

function originFor(requestUrl) {
    return requestUrl.origin;
}

function cookieToken(request) {
    const match = String(request.headers.cookie || '').match(/(?:^|;\s*)token=([^;]+)/);
    if (!match) return '';
    try { return decodeURIComponent(match[1]); }
    catch { return ''; }
}

function resourceFor(requestUrl, origin) {
    const prefix = `${WELL_KNOWN_PROTECTED_RESOURCE}/`;
    const pathname = requestUrl.pathname;
    const resourcePath = pathname.startsWith(prefix)
        ? pathname.slice(prefix.length)
        : '';
    return new URL(resourcePath ? `/${resourcePath}` : '/', origin).toString();
}

function uniqueParameters(searchParams, label) {
    const result = {};
    for (const [key, value] of searchParams) {
        if (Object.hasOwn(result, key)) {
            throw Object.assign(new Error(`OAuth ${label} parameter '${key}' must not be repeated.`), { status: 400 });
        }
        result[key] = value;
    }
    return result;
}

function readBody(request) {
    const rawBody = request.rawBody;
    if (!Buffer.isBuffer(rawBody))
        throw Object.assign(new Error('OAuth request body is unavailable.'), { status: 400 });
    if (rawBody.length > MAX_BODY_SIZE)
        throw Object.assign(new Error('OAuth request body is too large.'), { status: 413 });

    const text = rawBody.toString('utf8');
    const contentType = String(request.headers['content-type'] || '').split(';')[0].trim().toLowerCase();
    if (!text) return {};
    if (contentType === 'application/json') {
        try {
            const value = JSON.parse(text);
            if (!value || typeof value !== 'object' || Array.isArray(value)) throw new Error();
            return value;
        } catch {
            throw Object.assign(new Error('OAuth request body must be a JSON object.'), { status: 400 });
        }
    }
    if (contentType === 'application/x-www-form-urlencoded') {
        return uniqueParameters(new URLSearchParams(text), 'body');
    }
    throw Object.assign(new Error('Unsupported OAuth request content type.'), { status: 415 });
}

function requestFor(request, requestUrl) {
    const body = ['POST', 'PUT', 'PATCH'].includes(request.method) ? readBody(request) : {};
    return {
        method: request.method,
        url: requestUrl.toString(),
        path: requestUrl.pathname,
        query: uniqueParameters(requestUrl.searchParams, 'query'),
        headers: {
            origin: request.headers.origin,
            contentType: request.headers['content-type'],
            accept: request.headers.accept
        },
        body
    };
}

function sendWorkflowResponse(response, result) {
    const workflowResponse = result?.httpResponse;
    if (!workflowResponse || !Number.isInteger(workflowResponse.status) || workflowResponse.status < 100 || workflowResponse.status > 599) {
        return sendJson(response, 500, { error: 'OAuth workflow returned no valid httpResponse.' });
    }

    const headers = workflowResponse.headers && typeof workflowResponse.headers === 'object' ? workflowResponse.headers : {};
    if (workflowResponse.body !== undefined && workflowResponse.body !== null &&
        typeof workflowResponse.body !== 'string' && !Buffer.isBuffer(workflowResponse.body) &&
        !headers['Content-Type'] && !headers['content-type']) {
        headers['Content-Type'] = 'application/json; charset=utf-8';
    }
    response.writeHead(workflowResponse.status, { 'Cache-Control': 'no-store', ...headers });
    if (workflowResponse.body === undefined || workflowResponse.body === null) return response.end();
    if (typeof workflowResponse.body === 'string' || Buffer.isBuffer(workflowResponse.body)) return response.end(workflowResponse.body);
    return response.end(JSON.stringify(workflowResponse.body));
}

/**
 * Initializes CoCreate's fixed OAuth protocol handler.
 * Protocol callbacks normalize HTTP into named workflow envelopes. Workflows
 * set `payload.httpResponse` for the adapter to write to the client.
 * @param {object} server - Initialized CoCreate server context.
 * @returns {{ close: Function }} OAuth route controls.
 * @public
 * @environment server
 */
export function init(server) {
    if (!server) throw new TypeError('CoCreate OAuth requires a server context.');
    if (!server.workflow || typeof server.workflow.execute !== 'function') {
        throw new TypeError('CoCreate OAuth requires the server workflow service.');
    }

    const metadata = async (request, response, requestUrl) => {
        if (request.method !== 'GET' && request.method !== 'HEAD') {
            return sendJson(response, 405, { error: 'method_not_allowed' }, { Allow: 'GET, HEAD' });
        }
        try {
            const issuer = originFor(requestUrl);
            const body = {
                issuer,
                authorization_endpoint: new URL('/oauth/authorize', issuer).toString(),
                token_endpoint: new URL('/oauth/token', issuer).toString(),
                registration_endpoint: new URL('/oauth/register', issuer).toString(),
                revocation_endpoint: new URL('/oauth/revoke', issuer).toString(),
                response_types_supported: ['code'],
                grant_types_supported: ['authorization_code', 'refresh_token'],
                code_challenge_methods_supported: ['S256'],
                token_endpoint_auth_methods_supported: ['none'],
                revocation_endpoint_auth_methods_supported: ['none']
            };
            if (request.method === 'HEAD') {
                response.writeHead(200, {
                    'Content-Type': 'application/json; charset=utf-8',
                    'Cache-Control': 'no-store',
                    Pragma: 'no-cache'
                });
                return response.end();
            }
            return sendJson(response, 200, body);
        } catch (error) {
            return sendJson(response, 400, { error: 'invalid_request', error_description: error.message });
        }
    };

    const protectedResourceMetadata = async (request, response, requestUrl) => {
        if (request.method !== 'GET' && request.method !== 'HEAD') {
            return sendJson(response, 405, { error: 'method_not_allowed' }, { Allow: 'GET, HEAD' });
        }
        const pathname = requestUrl.pathname;
        if (pathname !== WELL_KNOWN_PROTECTED_RESOURCE &&
            !pathname.startsWith(`${WELL_KNOWN_PROTECTED_RESOURCE}/`)) {
            return sendJson(response, 404, { error: 'not_found' });
        }
        try {
            const issuer = originFor(requestUrl);
            const body = {
                resource: resourceFor(requestUrl, issuer),
                authorization_servers: [issuer],
                bearer_methods_supported: ['header']
            };
            if (request.method === 'HEAD') {
                response.writeHead(200, {
                    'Content-Type': 'application/json; charset=utf-8',
                    'Cache-Control': 'no-store',
                    Pragma: 'no-cache'
                });
                return response.end();
            }
            return sendJson(response, 200, body);
        } catch (error) {
            return sendJson(response, 400, { error: 'invalid_request', error_description: error.message });
        }
    };

    const authenticate = async (request, { resource, scope, requestUrl } = {}) => {
        const bearer = request.headers.authorization?.match(/^Bearer\s+(\S+)$/i)?.[1];
        if (!bearer) return null;

        const host = requestUrl.hostname;
        let organizationId;
        try { organizationId = await server.db.getOrganizationId({ host }); }
        catch { return null; }
        if (!organizationId) return null;
        const result = await server.db.execute({
            execute: 'db.object.read',
            array: TOKEN_ARRAY,
            organizationId,
            host,
            filter: { query: { type: 'token', token_hash: hash(bearer) }, limit: 1 }
        });
        const errors = Array.isArray(result?.error) ? result.error.length : Boolean(result?.error);
        if (!result || result.success === false || errors) {
            throw Object.assign(new Error('OAuth token lookup failed.'), { status: 503 });
        }

        const token = result.object?.[0];
        const requestedScopes = Array.isArray(scope) ? scope : scope ? [scope] : [];
        if (!token || !token.userId || token.expires_at <= Date.now() ||
            (resource && token.resource !== resource) ||
            requestedScopes.some(value => !token.scope?.includes(value))) return null;

        return {
            organizationId,
            host,
            userId: token.userId,
            oauth: true,
            scope: token.scope || []
        };
    };

    const workflowHandler = name => async (request, response, requestUrl) => {
        try {
            const host = requestUrl.hostname;
            let organizationId;
            try { organizationId = await server.db.getOrganizationId({ host }); }
            catch {
                return sendJson(response, 404, { error: 'Organization not found for this host.' });
            }
            if (!organizationId) return sendJson(response, 404, { error: 'Organization not found for this host.' });

            const oauthRequest = requestFor(request, requestUrl);
            let userId;
            if (name === 'decision' && request.body.approved === true) {
                const sessionToken = cookieToken(request);
                if (sessionToken && server.authenticate?.execute) {
                    const authPayload = {
                        organizationId, host,
                        userId: oauthRequest.body.userId, clientId: oauthRequest.body.clientId
                    };
                    try {
                        await server.authenticate.execute(authPayload, sessionToken);
                        if (authPayload.userId) userId = authPayload.userId;
                    } catch { /* Invalid sessions remain anonymous. */ }
                }
            }
            const payload = {
                execute: `workflow.oauth.${name}`,
                oauth: { request: oauthRequest },
                organizationId,
                host,
                ...(userId && { userId })
            };
            const result = await server.workflow.execute(payload);
            if (result?.error?.length || result?.success === false) {
                return sendJson(response, 400, { error: 'invalid_request', error_description: result.error });
            }
            return sendWorkflowResponse(response, result);
        } catch (error) {
            return sendJson(response, error.status || 500, {
                error: error.status === 400 ? 'invalid_request' : 'server_error',
                error_description: error.message
            });
        }
    };

    const unknownEndpoint = async (_req, response) => sendJson(response, 404, { error: 'not_found' });

    const oauth = {
        authenticate,
        isReservedPath(path) {
            return path === WELL_KNOWN_AUTHORIZATION_SERVER ||
                path === WELL_KNOWN_PROTECTED_RESOURCE ||
                path.startsWith(`${WELL_KNOWN_PROTECTED_RESOURCE}/`) ||
                path.startsWith('/oauth/');
        },
        handleRequest(request, response, requestUrl) {
            const pathname = requestUrl.pathname;
            if (pathname === WELL_KNOWN_AUTHORIZATION_SERVER) return metadata(request, response, requestUrl);
            if (pathname === WELL_KNOWN_PROTECTED_RESOURCE ||
                pathname.startsWith(`${WELL_KNOWN_PROTECTED_RESOURCE}/`)) {
                return protectedResourceMetadata(request, response, requestUrl);
            }
            const workflow = workflowRoutes.get(pathname);
            if (workflow) return workflowHandler(workflow)(request, response, requestUrl);
            return unknownEndpoint(request, response);
        },
        close() {
            if (server.oauth === oauth) delete server.oauth;
        }
    };

    server.oauth = oauth;
    return oauth;
}

export default { init };
