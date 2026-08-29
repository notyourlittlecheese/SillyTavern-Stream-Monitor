(() => {
    'use strict';

    const NS = 'st_stream_monitor_v2';
    const DEFAULTS = {
        enabled: true,
        mode: 'passive', // passive | deep
        maxRecords: 50,
        stallThresholdsSec: [30, 60, 120],
    };

    let settings = loadSettings();
    let records = loadRecords();
    let seq = 0;

    const monitoredStreams = new WeakMap();
    const monitoredReaders = new WeakSet();
    let deepHooksInstalled = false;
    let stallTimer = null;

    function nowIso(){ return new Date().toISOString(); }
    function perfNow(){ return Math.round(performance.now()*1000)/1000; }

    function loadSettings(){
        try { return { ...DEFAULTS, ...(JSON.parse(localStorage.getItem(NS+':settings')) || {}) }; }
        catch { return { ...DEFAULTS }; }
    }

    function saveSettings(){
        localStorage.setItem(NS+':settings', JSON.stringify(settings));
    }

    function loadRecords(){
        try {
            const x = JSON.parse(localStorage.getItem(NS+':records'));
            return Array.isArray(x) ? x : [];
        } catch { return []; }
    }

    function saveRecords(){
        const limit = Math.max(5, Math.min(200, Number(settings.maxRecords)||50));
        records = records.slice(-limit);
        try { localStorage.setItem(NS+':records', JSON.stringify(records)); }
        catch {
            records = records.slice(-10);
            try { localStorage.setItem(NS+':records', JSON.stringify(records)); } catch {}
        }
        refreshPanel();
    }

    function redactText(s){
        if (typeof s !== 'string') return s;
        return s
            .replace(/Bearer\s+[A-Za-z0-9._~+/=-]+/gi, 'Bearer [REDACTED]')
            .replace(/\bsk-[A-Za-z0-9_-]{8,}\b/g, 'sk-[REDACTED]')
            .replace(/(["']?(?:api[_-]?key|authorization)["']?\s*[:=]\s*["']?)[^"',}\s]+/gi, '$1[REDACTED]');
    }

    function safeUrl(input){
        try {
            const u = new URL(typeof input === 'string' ? input : input?.url, location.href);
            return u.origin + u.pathname;
        } catch { return '[unknown-url]'; }
    }

    function isGenerationRequest(input, init){
        const url = safeUrl(input);
        const method = (init?.method || (input instanceof Request ? input.method : 'GET') || 'GET').toUpperCase();
        if (method !== 'POST') return false;
        return (
            /\/api\/backends\/chat-completions\/generate$/i.test(url) ||
            /\/api\/backends\/text-completions\/generate$/i.test(url) ||
            /\/api\/openai\/generate$/i.test(url) ||
            /\/generate$/i.test(url)
        );
    }

    function parseRequestMeta(init){
        const meta = { streamRequested:null, model:null };
        try {
            if (typeof init?.body === 'string') {
                const obj = JSON.parse(init.body);
                if (typeof obj.stream === 'boolean') meta.streamRequested = obj.stream;
                if (typeof obj.model === 'string') meta.model = obj.model.slice(0,160);
            }
        } catch {}
        return meta;
    }

    function getConnectionInfo(){
        const c = navigator.connection || navigator.mozConnection || navigator.webkitConnection;
        if (!c) return null;
        return {
            connectionType:c.type??null,
            effectiveType:c.effectiveType??null,
            downlink:c.downlink??null,
            rtt:c.rtt??null,
            saveData:c.saveData??null
        };
    }

    function getEnvSnapshot(){
        return {
            online:navigator.onLine,
            hidden:document.hidden,
            connection:getConnectionInfo()
        };
    }

    function pushEvent(rec,type,data={}){
        rec.events.push({ t:perfNow(), at:nowIso(), type, ...data });
        if (rec.events.length > 80) rec.events = [...rec.events.slice(0,30), ...rec.events.slice(-50)];
    }

    function finalize(rec,outcome){
        if (rec.endedAt) return;
        rec.endedAt = nowIso();
        rec.endPerf = perfNow();
        rec.durationMs = Math.max(0, Math.round((rec.endPerf-rec.startPerf)*1000)/1000);
        rec.outcome = outcome;
        pushEvent(rec,'FINALIZE',{outcome});
        saveRecords();
    }

    function classifyText(rec,text){
        if (!text) return;
        if (text.includes('[DONE]')) rec.sawDone = true;
        if (/"finish_reason"\s*:\s*"(?:stop|length|content_filter|tool_calls|function_call)"/i.test(text)) rec.sawFinishReason = true;
    }

    function noteChunk(rec,value){
        const bytes = value?.byteLength ?? value?.length ?? 0;
        rec.chunkCount++;
        rec.totalBytes += bytes;
        rec.lastChunkAt = nowIso();
        rec.lastChunkPerf = perfNow();

        if (!rec.firstChunkAt) {
            rec.firstChunkAt = rec.lastChunkAt;
            rec.firstChunkPerf = rec.lastChunkPerf;
            rec.ttftMs = Math.round((rec.firstChunkPerf-rec.startPerf)*1000)/1000;
            pushEvent(rec,'FIRST_CHUNK',{bytes,ttftMs:rec.ttftMs});
        } else {
            pushEvent(rec,'CHUNK',{n:rec.chunkCount,bytes});
        }

        if (value instanceof Uint8Array) {
            try {
                if (!rec._decoder) rec._decoder = new TextDecoder();
                classifyText(rec, rec._decoder.decode(value,{stream:true}));
            } catch {}
        } else if (typeof value === 'string') {
            classifyText(rec,value);
        }
    }

    function attachReader(reader,rec){
        if (!reader || monitoredReaders.has(reader)) return reader;
        monitoredReaders.add(reader);

        const originalRead = reader.read?.bind(reader);
        if (originalRead) {
            reader.read = async function(...args){
                try {
                    const result = await originalRead(...args);
                    if (result?.done) {
                        pushEvent(rec,'STREAM_DONE',{sawDone:rec.sawDone,sawFinishReason:rec.sawFinishReason});
                        finalize(rec,(rec.sawDone||rec.sawFinishReason)?'normal-stream-end':'stream-ended-without-done');
                    } else {
                        noteChunk(rec,result?.value);
                    }
                    return result;
                } catch(err) {
                    rec.error = { name:err?.name||'Error', message:redactText(String(err?.message||err)) };
                    pushEvent(rec,'STREAM_ERROR',rec.error);
                    finalize(rec,'stream-error');
                    throw err;
                }
            };
        }

        const originalCancel = reader.cancel?.bind(reader);
        if (originalCancel) {
            reader.cancel = async function(reason){
                pushEvent(rec,'READER_CANCEL',{reason:redactText(String(reason??''))});
                finalize(rec,'reader-cancelled');
                return originalCancel(reason);
            };
        }

        return reader;
    }

    function installDeepHooks(){
        if (deepHooksInstalled) return;
        deepHooksInstalled = true;

        const RS = window.ReadableStream?.prototype;
        if (!RS) return;

        const originalGetReader = RS.getReader;
        if (typeof originalGetReader === 'function') {
            RS.getReader = function(...args){
                const reader = originalGetReader.apply(this,args);
                const rec = monitoredStreams.get(this);
                if (rec) attachReader(reader,rec);
                return reader;
            };
        }

        const originalPipeThrough = RS.pipeThrough;
        if (typeof originalPipeThrough === 'function') {
            RS.pipeThrough = function(...args){
                const out = originalPipeThrough.apply(this,args);
                const rec = monitoredStreams.get(this);
                if (rec && out) monitoredStreams.set(out,rec);
                return out;
            };
        }

        const originalTee = RS.tee;
        if (typeof originalTee === 'function') {
            RS.tee = function(...args){
                const outs = originalTee.apply(this,args);
                const rec = monitoredStreams.get(this);
                if (rec && Array.isArray(outs)) {
                    for (const s of outs) if (s) monitoredStreams.set(s,rec);
                }
                return outs;
            };
        }
    }

    function annotateActive(eventType,extra={}){
        const rec = [...records].reverse().find(r => !r.endedAt);
        if (rec) {
            pushEvent(rec,eventType,extra);
            saveRecords();
        }
    }

    function installEnvironmentWatchers(){
        if (window.__ST_STREAM_MONITOR_ENV_V2__) return;
        window.__ST_STREAM_MONITOR_ENV_V2__ = true;

        window.addEventListener('online',()=>annotateActive('NETWORK_ONLINE',{snapshot:getEnvSnapshot()}));
        window.addEventListener('offline',()=>annotateActive('NETWORK_OFFLINE',{snapshot:getEnvSnapshot()}));
        document.addEventListener('visibilitychange',()=>annotateActive('VISIBILITY_CHANGE',{hidden:document.hidden,snapshot:getEnvSnapshot()}));

        const c = navigator.connection || navigator.mozConnection || navigator.webkitConnection;
        if (c?.addEventListener) {
            c.addEventListener('change',()=>annotateActive('CONNECTION_CHANGE',{connection:getConnectionInfo()}));
        }
    }


    function installStallMonitor(){
        if (stallTimer) return;
        stallTimer = setInterval(() => {
            const now = perfNow();
            let changed = false;

            for (const rec of records) {
                if (rec.endedAt || rec.monitorMode !== 'deep' || !rec.lastChunkPerf) continue;

                rec.stallMarks = rec.stallMarks || [];
                const idleSec = (now - rec.lastChunkPerf) / 1000;

                for (const threshold of settings.stallThresholdsSec || [30,60,120]) {
                    if (idleSec >= threshold && !rec.stallMarks.includes(threshold)) {
                        rec.stallMarks.push(threshold);
                        pushEvent(rec, `STALL_${threshold}S`, {
                            idleSec:Math.round(idleSec*10)/10,
                            snapshot:getEnvSnapshot()
                        });
                        changed = true;
                    }
                }
            }

            if (changed) saveRecords();
        }, 5000);
    }

    function installFetchHook(){
        if (window.__ST_STREAM_MONITOR_FETCH_V2__) return;
        window.__ST_STREAM_MONITOR_FETCH_V2__ = true;

        const originalFetch = window.fetch.bind(window);

        window.fetch = async function(input,init){
            if (!settings.enabled || !isGenerationRequest(input,init)) return originalFetch(input,init);

            const meta = parseRequestMeta(init);
            const rec = {
                id:`${Date.now()}-${++seq}`,
                url:safeUrl(input),
                method:(init?.method || (input instanceof Request ? input.method : 'GET') || 'GET').toUpperCase(),
                model:meta.model,
                streamRequested:meta.streamRequested,
                monitorMode:settings.mode,
                startedAt:nowIso(),
                startPerf:perfNow(),
                responseAt:null,
                status:null,
                contentType:null,
                firstChunkAt:null,
                lastChunkAt:null,
                ttftMs:null,
                durationMs:null,
                chunkCount:0,
                totalBytes:0,
                sawDone:false,
                sawFinishReason:false,
                abortedAtStart:!!init?.signal?.aborted,
                pageHiddenAtStart:document.hidden,
                onlineAtStart:navigator.onLine,
                connectionAtStart:getConnectionInfo(),
                outcome:'in-progress',
                error:null,
                stallMarks:[],
                events:[]
            };

            pushEvent(rec,'FETCH_START',{
                url:rec.url,
                model:rec.model,
                streamRequested:rec.streamRequested,
                monitorMode:rec.monitorMode
            });

            records.push(rec);
            saveRecords();

            const signal = init?.signal;
            if (signal) {
                const onAbort = () => {
                    pushEvent(rec,'ABORT_SIGNAL',{reason:redactText(String(signal.reason??'')),snapshot:getEnvSnapshot()});
                    if (!rec.endedAt) finalize(rec,'abort-signal');
                };
                if (signal.aborted) onAbort();
                else signal.addEventListener('abort',onAbort,{once:true});
            }

            try {
                const response = await originalFetch(input,init);

                rec.responseAt = nowIso();
                rec.responsePerf = perfNow();
                rec.status = response.status;
                rec.statusText = response.statusText;
                rec.contentType = response.headers.get('content-type');
                rec.responseHeadersMs = Math.round((rec.responsePerf-rec.startPerf)*1000)/1000;

                pushEvent(rec,'RESPONSE',{
                    status:rec.status,
                    contentType:rec.contentType,
                    responseHeadersMs:rec.responseHeadersMs
                });

                if (!response.ok) {
                    finalize(rec,'http-error');
                    return response;
                }

                if (rec.streamRequested === false) {
                    finalize(rec,'non-stream-success');
                    return response;
                }

                if (settings.mode === 'deep') {
                    installDeepHooks();
                    if (response.body) monitoredStreams.set(response.body,rec);
                    else finalize(rec,'response-no-readable-stream');
                } else {
                    // Passive mode deliberately does not touch Response.body at all.
                    rec.outcome = 'stream-response-observed';
                    pushEvent(rec,'PASSIVE_STREAM_OBSERVED');
                    saveRecords();
                }

                return response;
            } catch(err) {
                rec.error = { name:err?.name||'Error', message:redactText(String(err?.message||err)) };
                pushEvent(rec,'FETCH_ERROR',rec.error);
                finalize(rec,err?.name==='AbortError'?'fetch-abort-error':'fetch-error');
                throw err;
            }
        };
    }

    function round1(n){ return Number.isFinite(n) ? Math.round(n*10)/10 : null; }

    function computeFingerprint(r){
        const started = Date.parse(r.startedAt || '');
        const response = Date.parse(r.responseAt || '');
        const first = Date.parse(r.firstChunkAt || '');
        const last = Date.parse(r.lastChunkAt || '');
        const streamRuntimeSec = Number.isFinite(first) && Number.isFinite(last) ? round1((last-first)/1000) : null;
        const responseAgeAtLastChunkSec = Number.isFinite(response) && Number.isFinite(last) ? round1((last-response)/1000) : null;
        const requestAgeAtLastChunkSec = Number.isFinite(started) && Number.isFinite(last) ? round1((last-started)/1000) : null;
        let stallFingerprint = null;
        let suspectedFixedTimeoutSec = null;
        if (Array.isArray(r.stallMarks) && r.stallMarks.length) {
            const known = [600, 900, 1200, 1800];
            const ages = [responseAgeAtLastChunkSec, requestAgeAtLastChunkSec].filter(Number.isFinite);
            let best = null;
            for (const threshold of known) {
                for (const age of ages) {
                    const delta = Math.abs(age-threshold);
                    if (!best || delta < best.delta) best = { threshold, delta };
                }
            }
            if (best && best.delta <= 20) {
                stallFingerprint = 'fixed-timeout-like';
                suspectedFixedTimeoutSec = best.threshold;
            } else {
                stallFingerprint = 'random-stall-like';
            }
        }
        return { streamRuntimeSec, responseAgeAtLastChunkSec, requestAgeAtLastChunkSec, stallFingerprint, suspectedFixedTimeoutSec };
    }
    function exportRecord(r){
        const copy = JSON.parse(JSON.stringify(r,(k,v)=>k.startsWith('_')?undefined:v));
        for (const k of ['startPerf','endPerf','responsePerf','firstChunkPerf','lastChunkPerf']) delete copy[k];
        Object.assign(copy, computeFingerprint(copy));
        return copy;
    }

    async function fetchServerRecords(limit=50){
        try {
            const res = await fetch(`/api/plugins/stream-monitor-server/recent?limit=${Math.max(1,Math.min(50,limit))}`, { cache:'no-store' });
            if (!res.ok) return null;
            const data = await res.json();
            return data && Array.isArray(data.records) ? data : null;
        } catch { return null; }
    }

    function nearestServerRecord(clientRecord, serverRecords){
        if (!clientRecord || !Array.isArray(serverRecords)) return null;
        const ct = Date.parse(clientRecord.startedAt || '');
        let best=null;
        for (const sr of serverRecords) {
            const st = Date.parse(sr.startedAt || '');
            if (!Number.isFinite(ct) || !Number.isFinite(st)) continue;
            const delta=Math.abs(st-ct);
            if (delta>15000) continue;
            const modelPenalty = clientRecord.model && sr.model && clientRecord.model !== sr.model ? 5000 : 0;
            const score=delta+modelPenalty;
            if (!best || score<best.score) best={score,record:sr};
        }
        return best?.record || null;
    }

    function summaryLine(r){
        let mark='…';
        if (['non-stream-success','normal-stream-end','stream-response-observed'].includes(r.outcome)) mark='✓';
        else if (!['in-progress'].includes(r.outcome)) mark='!';
        const when = new Date(r.startedAt).toLocaleTimeString();
        const stall = r.stallMarks?.length ? ` stall:${r.stallMarks.at(-1)}s` : '';
        return `${mark} ${when}  ${r.monitorMode}  HTTP ${r.status??'-'}  ${r.outcome}  ${r.chunkCount} chunks${stall}`;
    }

    async function getExportBundle(){
        const exported = records.map(exportRecord);
        const server = await fetchServerRecords(50);
        return {
            exportedAt:nowIso(),
            version:'0.2.2',
            count:exported.length,
            serverCompanion: server ? { available:true, version:server.version, count:server.count } : { available:false },
            records:exported,
            serverRecords:server?.records || []
        };
    }

    async function copyText(text, successMsg){
        try { await navigator.clipboard.writeText(text); toast(successMsg || 'Stream Monitor：诊断日志已复制'); }
        catch {
            const ta=document.createElement('textarea');
            ta.value=text;
            document.body.appendChild(ta);
            ta.select();
            document.execCommand('copy');
            ta.remove();
            toast(successMsg || 'Stream Monitor：诊断日志已复制');
        }
    }

    function toast(msg){
        if (window.toastr?.info) window.toastr.info(msg);
        else console.info(msg);
    }

    function ensurePanel(){
        if (document.getElementById('st-stream-monitor-panel')) return;

        const host =
            document.querySelector('#extensions_settings') ||
            document.querySelector('#extensions_settings2') ||
            document.querySelector('#user-settings-block') ||
            document.body;

        const wrap=document.createElement('div');
        wrap.id='st-stream-monitor-panel';
        wrap.className='inline-drawer stsm-panel';
        wrap.innerHTML=`
        <div class="inline-drawer-toggle inline-drawer-header">
          <b>Stream Monitor</b>
          <div class="inline-drawer-icon fa-solid fa-circle-chevron-down down"></div>
        </div>
        <div class="inline-drawer-content">
          <div class="stsm-row">
            <label class="checkbox_label">
              <input type="checkbox" id="stsm-enabled">
              <span>启用生成监控</span>
            </label>
          </div>
          <div class="stsm-row">
            <label for="stsm-mode">监控模式</label>
            <select id="stsm-mode" class="text_pole">
              <option value="passive">旁观模式（推荐，完全不碰流）</option>
              <option value="deep">深度流监控（仅排查时开启）</option>
            </select>
          </div>
          <div class="stsm-note">
            v0.2.2：新增流时长/固定超时指纹；导出时自动附带可用的服务端 companion 日志，用于区分“上游不再来数据”和“ST 转发停住”。
          </div>
          <div class="stsm-actions">
            <button id="stsm-copy-latest" class="menu_button">复制最近一次</button>
            <button id="stsm-copy-all" class="menu_button">复制全部日志</button>
            <button id="stsm-clear" class="menu_button">清空</button>
          </div>
          <div id="stsm-list" class="stsm-list"></div>
        </div>`;

        host.appendChild(wrap);

        const enabled=wrap.querySelector('#stsm-enabled');
        const mode=wrap.querySelector('#stsm-mode');

        enabled.checked=settings.enabled;
        mode.value=settings.mode;

        enabled.addEventListener('change',()=>{
            settings.enabled=enabled.checked;
            saveSettings();
        });

        mode.addEventListener('change',()=>{
            settings.mode=mode.value;
            saveSettings();
            if (settings.mode==='deep') installDeepHooks();
        });

        wrap.querySelector('#stsm-copy-latest').addEventListener('click',async()=>{
            const r=records.at(-1);
            if(!r) return toast('Stream Monitor：暂无日志');
            const out=exportRecord(r);
            const server=await fetchServerRecords(50);
            out.serverCompanion=server ? { available:true, matchedRecord:nearestServerRecord(out,server.records) } : { available:false };
            copyText(JSON.stringify(out,null,2),'Stream Monitor：已复制最近 1 条');
        });

        wrap.querySelector('#stsm-copy-all').addEventListener('click',async()=>{
            const bundle=await getExportBundle();
            copyText(JSON.stringify(bundle,null,2),`Stream Monitor：已复制 ${bundle.count} 条日志；服务端 ${bundle.serverCompanion.available?'已附带':'未连接'}`);
        });

        wrap.querySelector('#stsm-clear').addEventListener('click',()=>{
            records=[];
            saveRecords();
        });

        refreshPanel();
    }

    function refreshPanel(){
        const list=document.getElementById('stsm-list');
        if(!list) return;

        const recent=records.slice(-10).reverse();
        if(!recent.length){
            list.innerHTML='<div class="stsm-empty">暂无生成记录</div>';
            return;
        }

        list.innerHTML='';
        for(const r of recent){
            const row=document.createElement('button');
            row.className='stsm-record';
            row.textContent=summaryLine(r);
            row.title='点击复制这一条诊断日志';
            row.addEventListener('click',async()=>{ const out=exportRecord(r); const server=await fetchServerRecords(50); out.serverCompanion=server?{available:true,matchedRecord:nearestServerRecord(out,server.records)}:{available:false}; copyText(JSON.stringify(out,null,2),'Stream Monitor：已复制这 1 条'); });
            list.appendChild(row);
        }
    }

    installFetchHook();
    installEnvironmentWatchers();
    installStallMonitor();
    if (settings.mode==='deep') installDeepHooks();

    if(document.readyState==='loading') {
        document.addEventListener('DOMContentLoaded',ensurePanel,{once:true});
    } else {
        ensurePanel();
    }

    let tries=0;
    const timer=setInterval(()=>{
        ensurePanel();
        if(++tries>20 || document.getElementById('st-stream-monitor-panel')) clearInterval(timer);
    },1000);

    console.info('[Stream Monitor] v0.2.2 installed');
})();
