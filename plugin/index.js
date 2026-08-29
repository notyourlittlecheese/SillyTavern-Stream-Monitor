'use strict';

const http = require('node:http');
const https = require('node:https');
const { AsyncLocalStorage } = require('node:async_hooks');
const { syncBuiltinESMExports } = require('node:module');

const VERSION = '0.2.2';
const MAX_RECORDS = 50;
const STALL_THRESHOLDS_MS = [30_000, 60_000, 120_000];
const BODY_META_CAPTURE_MAX = 128 * 1024;

const als = new AsyncLocalStorage();
const records = [];
let seq = 0;
let upstreamSeq = 0;
let stallTimer = null;

const PATCH_FLAG = Symbol.for('st-stream-monitor-server.patch-state');
const INBOUND_REC = Symbol('stsm-inbound-record');
const UPSTREAM_REC = Symbol('stsm-upstream-record');

/** @type {null | Record<string, any>} */
let originals = null;

function iso() {
    return new Date().toISOString();
}

function isGeneratePath(url) {
    const path = String(url || '').split('?')[0];
    return /\/api\/backends\/(chat-completions|text-completions)\/generate$/i.test(path)
        || /\/api\/openai\/generate$/i.test(path);
}

function trimRecords() {
    if (records.length > MAX_RECORDS) records.splice(0, records.length - MAX_RECORDS);
}

function safeError(error) {
    if (!error) return null;
    return {
        name: String(error.name || 'Error'),
        message: String(error.message || error).replace(/Bearer\s+\S+/gi, 'Bearer [REDACTED]').replace(/\bsk-[A-Za-z0-9_-]{8,}\b/g, 'sk-[REDACTED]').slice(0, 500),
        code: error.code ? String(error.code) : undefined,
    };
}

function safeTarget(args, defaultProtocol) {
    try {
        const first = args[0];
        let u = null;
        let method = null;
        if (first instanceof URL) {
            u = first;
            method = args[1]?.method;
        } else if (typeof first === 'string') {
            u = new URL(first);
            method = args[1]?.method;
        } else if (first && typeof first === 'object') {
            const protocol = first.protocol || defaultProtocol;
            const hostname = first.hostname || first.host || 'unknown-host';
            const port = first.port ? `:${first.port}` : '';
            const path = String(first.pathname || first.path || '/').split('?')[0];
            u = new URL(`${protocol}//${hostname}${port}${path.startsWith('/') ? path : `/${path}`}`);
            method = first.method;
        }
        if (!u) return { endpoint: '[unknown]', method: String(method || 'GET').toUpperCase() };
        return {
            endpoint: `${u.protocol}//${u.host}${u.pathname}`,
            method: String(method || 'GET').toUpperCase(),
        };
    } catch {
        return { endpoint: '[unknown]', method: 'GET' };
    }
}

function parseInboundMeta(rec) {
    if (rec._metaParsed) return;
    rec._metaParsed = true;
    const text = rec._bodyHead || '';
    delete rec._bodyHead;
    try {
        const modelMatch = text.match(/"model"\s*:\s*"((?:\\.|[^"\\])*)"/);
        if (modelMatch) {
            try { rec.model = JSON.parse(`"${modelMatch[1]}"`).slice(0, 160); } catch { rec.model = modelMatch[1].slice(0, 160); }
        }
        const streamMatch = text.match(/"stream"\s*:\s*(true|false)/i);
        if (streamMatch) rec.streamRequested = streamMatch[1].toLowerCase() === 'true';
        const sourceMatch = text.match(/"chat_completion_source"\s*:\s*"((?:\\.|[^"\\])*)"/);
        if (sourceMatch) {
            try { rec.chatCompletionSource = JSON.parse(`"${sourceMatch[1]}"`).slice(0, 100); } catch { rec.chatCompletionSource = sourceMatch[1].slice(0, 100); }
        }
    } catch {}
}

function createInboundRecord(req) {
    const rec = {
        serverRequestId: `srv-${Date.now()}-${++seq}`,
        version: VERSION,
        method: String(req.method || 'POST'),
        path: String(req.url || '').split('?')[0],
        startedAt: iso(),
        model: null,
        streamRequested: null,
        chatCompletionSource: null,
        inboundAbortedAt: null,
        inboundCloseAt: null,
        downstreamFirstWriteAt: null,
        downstreamLastWriteAt: null,
        downstreamWriteCount: 0,
        downstreamBytes: 0,
        downstreamEndCalledAt: null,
        downstreamFinishAt: null,
        downstreamCloseAt: null,
        upstreams: [],
        _bodyHead: '',
        _metaParsed: false,
    };
    records.push(rec);
    trimRecords();
    return rec;
}

function sizeOfChunk(chunk, encoding) {
    if (chunk == null) return 0;
    if (Buffer.isBuffer(chunk) || chunk instanceof Uint8Array) return chunk.byteLength;
    if (typeof chunk === 'string') return Buffer.byteLength(chunk, encoding || 'utf8');
    return 0;
}


function patchIncomingEmit() {
    const proto = http.IncomingMessage.prototype;
    const original = proto.emit;
    function wrappedEmit(event, ...args) {
        const rec = this[INBOUND_REC];
        if (rec && als.getStore() !== rec) return als.run(rec, () => original.call(this, event, ...args));
        return original.call(this, event, ...args);
    }
    proto.emit = wrappedEmit;
    return { original, wrapped: wrappedEmit };
}

function patchIncomingPush() {
    const proto = http.IncomingMessage.prototype;
    const original = proto.push;
    function wrappedPush(chunk, encoding) {
        const inbound = this[INBOUND_REC];
        if (inbound && !inbound._metaParsed) {
            if (chunk == null) {
                parseInboundMeta(inbound);
            } else if ((inbound._bodyHead?.length || 0) < BODY_META_CAPTURE_MAX) {
                try {
                    const text = Buffer.isBuffer(chunk) || chunk instanceof Uint8Array
                        ? Buffer.from(chunk).toString('utf8')
                        : String(chunk);
                    inbound._bodyHead += text.slice(0, BODY_META_CAPTURE_MAX - inbound._bodyHead.length);
                    if (/"model"\s*:/.test(inbound._bodyHead) && /"stream"\s*:/.test(inbound._bodyHead)) parseInboundMeta(inbound);
                } catch {}
            }
        }

        const upstream = this[UPSTREAM_REC];
        if (upstream && chunk != null) {
            const now = iso();
            if (!upstream.firstBodyChunkAt) upstream.firstBodyChunkAt = now;
            upstream.lastBodyChunkAt = now;
            upstream.lastBodyChunkEpochMs = Date.now();
            upstream.bodyChunkCount += 1;
            upstream.bodyBytes += sizeOfChunk(chunk, encoding);
        }
        return original.call(this, chunk, encoding);
    }
    proto.push = wrappedPush;
    return { original, wrapped: wrappedPush };
}

function patchServerResponse() {
    const proto = http.ServerResponse.prototype;
    const originalWrite = proto.write;
    const originalEnd = proto.end;

    function wrappedWrite(chunk, encoding, callback) {
        const rec = this[INBOUND_REC] || als.getStore();
        if (rec && isGeneratePath(rec.path)) {
            const now = iso();
            if (!rec.downstreamFirstWriteAt) rec.downstreamFirstWriteAt = now;
            rec.downstreamLastWriteAt = now;
            rec.downstreamWriteCount += 1;
            rec.downstreamBytes += sizeOfChunk(chunk, typeof encoding === 'string' ? encoding : undefined);
        }
        return originalWrite.call(this, chunk, encoding, callback);
    }

    function wrappedEnd(chunk, encoding, callback) {
        const rec = this[INBOUND_REC] || als.getStore();
        if (rec && isGeneratePath(rec.path)) {
            rec.downstreamEndCalledAt = iso();
            if (chunk != null) {
                const now = rec.downstreamEndCalledAt;
                if (!rec.downstreamFirstWriteAt) rec.downstreamFirstWriteAt = now;
                rec.downstreamLastWriteAt = now;
                rec.downstreamWriteCount += 1;
                rec.downstreamBytes += sizeOfChunk(chunk, typeof encoding === 'string' ? encoding : undefined);
            }
        }
        return originalEnd.call(this, chunk, encoding, callback);
    }

    proto.write = wrappedWrite;
    proto.end = wrappedEnd;
    return { originalWrite, originalEnd, wrappedWrite, wrappedEnd };
}

function wrapRequest(originalRequest, moduleObject, defaultProtocol) {
    return function wrappedRequest(...args) {
        const parent = als.getStore();
        if (!parent || !isGeneratePath(parent.path)) return originalRequest.apply(moduleObject, args);

        const target = safeTarget(args, defaultProtocol);
        const upstream = {
            upstreamId: `up-${Date.now()}-${++upstreamSeq}`,
            endpoint: target.endpoint,
            method: target.method,
            requestAt: iso(),
            responseAt: null,
            status: null,
            contentType: null,
            serverHeader: null,
            firstBodyChunkAt: null,
            lastBodyChunkAt: null,
            lastBodyChunkEpochMs: null,
            bodyChunkCount: 0,
            bodyBytes: 0,
            responseEndAt: null,
            responseCloseAt: null,
            responseAbortedAt: null,
            responseError: null,
            requestError: null,
            requestTimeoutAt: null,
            requestCloseAt: null,
            stallMarks: [],
        };
        parent.upstreams.push(upstream);

        const req = originalRequest.apply(moduleObject, args);
        req.on('response', res => {
            upstream.responseAt = iso();
            upstream.status = res.statusCode ?? null;
            upstream.contentType = res.headers?.['content-type'] ? String(res.headers['content-type']) : null;
            upstream.serverHeader = res.headers?.server ? String(res.headers.server).slice(0, 100) : null;
            res[UPSTREAM_REC] = upstream;
            res.on('end', () => { upstream.responseEndAt = iso(); });
            res.on('aborted', () => { upstream.responseAbortedAt = iso(); });
            res.on('error', err => { upstream.responseError = safeError(err); });
            res.on('close', () => { upstream.responseCloseAt = iso(); });
        });
        req.on('error', err => { upstream.requestError = safeError(err); });
        req.on('timeout', () => { upstream.requestTimeoutAt = iso(); });
        req.on('close', () => { upstream.requestCloseAt = iso(); });
        return req;
    };
}

function patchHttpRequests() {
    const originalHttpRequest = http.request;
    const originalHttpsRequest = https.request;
    const wrappedHttpRequest = wrapRequest(originalHttpRequest, http, 'http:');
    const wrappedHttpsRequest = wrapRequest(originalHttpsRequest, https, 'https:');
    http.request = wrappedHttpRequest;
    https.request = wrappedHttpsRequest;
    try { syncBuiltinESMExports(); } catch {}
    return { originalHttpRequest, originalHttpsRequest, wrappedHttpRequest, wrappedHttpsRequest };
}

function patchServerEmit() {
    const proto = http.Server.prototype;
    const original = proto.emit;
    function wrappedEmit(event, ...args) {
        if (event !== 'request') return original.call(this, event, ...args);
        const [req, res] = args;
        if (!req || !res || !isGeneratePath(req.url)) return original.call(this, event, ...args);

        const rec = createInboundRecord(req);
        req[INBOUND_REC] = rec;
        res[INBOUND_REC] = rec;
        req.on('aborted', () => { rec.inboundAbortedAt = iso(); });
        req.on('close', () => { rec.inboundCloseAt = iso(); parseInboundMeta(rec); });
        res.on('finish', () => { rec.downstreamFinishAt = iso(); });
        res.on('close', () => { rec.downstreamCloseAt = iso(); });

        return als.run(rec, () => original.call(this, event, ...args));
    }
    proto.emit = wrappedEmit;
    return { original, wrapped: wrappedEmit };
}

function installStallTimer() {
    if (stallTimer) return;
    stallTimer = setInterval(() => {
        const now = Date.now();
        for (const rec of records) {
            for (const upstream of rec.upstreams) {
                if (!upstream.lastBodyChunkEpochMs || upstream.responseEndAt || upstream.responseAbortedAt || upstream.responseError) continue;
                const idleMs = now - upstream.lastBodyChunkEpochMs;
                for (const threshold of STALL_THRESHOLDS_MS) {
                    const sec = threshold / 1000;
                    if (idleMs >= threshold && !upstream.stallMarks.includes(sec)) upstream.stallMarks.push(sec);
                }
            }
        }
    }, 5000);
    stallTimer.unref?.();
}

function sanitizeRecord(rec) {
    return JSON.parse(JSON.stringify(rec, (key, value) => key.startsWith('_') || key === 'lastBodyChunkEpochMs' ? undefined : value));
}

function installPatches() {
    if (globalThis[PATCH_FLAG]) return globalThis[PATCH_FLAG];
    const emit = patchServerEmit();
    const incomingEmit = patchIncomingEmit();
    const incoming = patchIncomingPush();
    const response = patchServerResponse();
    const requests = patchHttpRequests();
    installStallTimer();
    const state = { emit, incomingEmit, incoming, response, requests };
    globalThis[PATCH_FLAG] = state;
    return state;
}

function restorePatches() {
    const state = globalThis[PATCH_FLAG];
    if (!state) return;
    if (http.Server.prototype.emit === state.emit.wrapped) http.Server.prototype.emit = state.emit.original;
    if (http.IncomingMessage.prototype.emit === state.incomingEmit.wrapped) http.IncomingMessage.prototype.emit = state.incomingEmit.original;
    if (http.IncomingMessage.prototype.push === state.incoming.wrapped) http.IncomingMessage.prototype.push = state.incoming.original;
    if (http.ServerResponse.prototype.write === state.response.wrappedWrite) http.ServerResponse.prototype.write = state.response.originalWrite;
    if (http.ServerResponse.prototype.end === state.response.wrappedEnd) http.ServerResponse.prototype.end = state.response.originalEnd;
    if (http.request === state.requests.wrappedHttpRequest) http.request = state.requests.originalHttpRequest;
    if (https.request === state.requests.wrappedHttpsRequest) https.request = state.requests.originalHttpsRequest;
    try { syncBuiltinESMExports(); } catch {}
    delete globalThis[PATCH_FLAG];
    if (stallTimer) clearInterval(stallTimer);
    stallTimer = null;
}

async function init(router) {
    originals = installPatches();
    router.get('/status', (_req, res) => {
        res.json({ ok: true, version: VERSION, records: records.length, maxRecords: MAX_RECORDS });
    });
    router.get('/recent', (req, res) => {
        const requested = Number.parseInt(String(req.query.limit || '20'), 10);
        const limit = Math.max(1, Math.min(MAX_RECORDS, Number.isFinite(requested) ? requested : 20));
        res.json({ version: VERSION, count: Math.min(limit, records.length), records: records.slice(-limit).map(sanitizeRecord) });
    });
    router.post('/clear', (_req, res) => {
        records.splice(0, records.length);
        res.json({ ok: true });
    });
    console.log(`[Stream Monitor Server] v${VERSION} loaded; monitoring generate routes without storing prompts or API keys.`);
}

async function exit() {
    if (originals) restorePatches();
    originals = null;
}

module.exports = {
    init,
    exit,
    info: {
        id: 'stream-monitor-server',
        name: 'Stream Monitor Server',
        description: 'Correlates SillyTavern downstream writes with upstream HTTP response timing for stream-stall diagnostics.',
    },
};
