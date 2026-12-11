// VLESS over WebSocket relay entry (TCP only), pure Node + ws.
// Fetches line config (uuid/path/upstream https proxy) from CONFIG_URL
// (a JSON document) at boot and every 5 minutes, so upstream rotation
// needs no redeploy. Dial: TLS to upstream proxy + HTTP CONNECT.
//
// 2026-12-11 self-heal revision. Twice today the Render instance wedged
// (root page 200, every WS dial timing out) and only a redeploy
// recovered it. Fixes, mechanism first:
//  - dial socket now handles 'close' before the CONNECT response
//    completes; previously the callback was dropped and the client
//    connection hung forever.
//  - config fetch has a request timeout and a body cap; previously one
//    hung fetch stopped all future refreshes (the retry timer is only
//    re-armed inside callbacks), pinning stale lines forever.
//  - backpressure both directions; previously a slow consumer buffered
//    unboundedly in memory.
//  - VLESS header buffer is capped.
// Self-heal backstop: consecutive dial failures (timeout / network
// error / premature close) with no success between them exit the
// process so the platform restarts it. A proxy refusal proves the
// upstream edge is reachable (exit-side problem), so it resets the
// counter instead of counting toward a restart. A minimum-uptime gate
// prevents restart storms; a fresh process re-arms the gate, so the
// worst case is one self-heal restart per gate window. Idle time
// never counts: only dial outcomes move the counter.
const http = require('http');
const https = require('https');
const tls = require('tls');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 3000;
const CONFIG_URL = process.env.CONFIG_URL || '';
const envNum = (v, d) => { const n = Number(v); return v !== undefined && Number.isFinite(n) && n >= 0 ? n : d; };
const DIAL_TIMEOUT_MS = envNum(process.env.DIAL_TIMEOUT_MS, 45000);
const SELFHEAL_FAIL_THRESHOLD = envNum(process.env.SELFHEAL_FAIL_THRESHOLD, 5);
const SELFHEAL_MIN_UPTIME_MS = envNum(process.env.SELFHEAL_MIN_UPTIME_MS, 5 * 60 * 1000);
const STARTED_AT = Date.now();

let LINES = {}; // path -> {uuidBuf, ur_host, ur_port}

function uuidBytes(u) {
  const hex = String(u).replace(/-/g, '');
  if (!/^[0-9a-f]{32}$/i.test(hex)) return null;
  return Buffer.from(hex, 'hex');
}

// --- self-heal watchdog -------------------------------------------------
let consecutiveDialFailures = 0;
let selfHealExiting = false;

function noteDialSuccess() {
  consecutiveDialFailures = 0;
}

function noteDialReachable() {
  // Upstream edge answered (even with a refusal): the relay itself is
  // healthy, the problem is exit-side. Restarting would not help.
  consecutiveDialFailures = 0;
}

function noteDialFailure(kind) {
  consecutiveDialFailures += 1;
  console.error(`dial failure (${kind}), consecutive: ${consecutiveDialFailures}/${SELFHEAL_FAIL_THRESHOLD}`);
  if (selfHealExiting) return;
  if (consecutiveDialFailures < SELFHEAL_FAIL_THRESHOLD) return;
  const uptimeMs = Date.now() - STARTED_AT;
  if (uptimeMs < SELFHEAL_MIN_UPTIME_MS) {
    console.error(`self-heal: threshold reached but uptime ${Math.round(uptimeMs / 1000)}s < gate ${Math.round(SELFHEAL_MIN_UPTIME_MS / 1000)}s, holding`);
    return;
  }
  selfHealExiting = true;
  console.error(`self-heal: ${consecutiveDialFailures} consecutive dial failures, exiting for platform restart`);
  // Give the log line a moment to flush, then exit nonzero so the
  // platform (Render/Hostly/supervisord) restarts the process.
  setTimeout(() => process.exit(1), 250);
}

// --- config fetch -------------------------------------------------------
let fetchFailures = 0;
let fetchTimer = null;

function scheduleFetch(delayMs) {
  if (fetchTimer) clearTimeout(fetchTimer);
  fetchTimer = setTimeout(fetchConfig, delayMs);
}

function fetchFailed(reason) {
  // Keep serving the last good LINES; retry soon, then back off to
  // the regular 5-minute cycle (2026-12-11: a bare JSON.parse on a
  // non-200/redirect body left a fresh instance with zero lines).
  fetchFailures += 1;
  console.error('config fetch failed:', reason,
    `(consecutive failures: ${fetchFailures})`);
  scheduleFetch(fetchFailures < 3 ? 30 * 1000 : 5 * 60 * 1000);
}

function fetchConfig(url, redirectsLeft) {
  if (!CONFIG_URL) return;
  const target = url || CONFIG_URL;
  const hops = redirectsLeft === undefined ? 3 : redirectsLeft;
  const mod = target.startsWith('http://') ? http : https;
  let settled = false;
  const fail = (reason) => { if (!settled) { settled = true; fetchFailed(reason); } };
  const req = mod.get(target, { headers: { 'User-Agent': 'relay-entry' } }, (res) => {
    const status = res.statusCode || 0;
    if (status >= 300 && status < 400 && res.headers.location) {
      res.resume();
      if (hops <= 0) return fail(`too many redirects (last status ${status})`);
      let nextUrl;
      try { nextUrl = new URL(res.headers.location, target).href; }
      catch { return fail(`bad redirect location (status ${status})`); }
      settled = true;
      return fetchConfig(nextUrl, hops - 1);
    }
    let body = '';
    res.on('data', (d) => {
      body += d;
      if (body.length > 1024 * 1024) { req.destroy(); fail('config body too large'); }
    });
    res.on('end', () => {
      if (settled) return;
      if (status !== 200) {
        return fail(`status ${status} body: ${body.slice(0, 80)}`);
      }
      try {
        const cfg = JSON.parse(body);
        const next = {};
        for (const [id, l] of Object.entries(cfg.lines || {})) {
          const ub = uuidBytes(l.uuid);
          if (ub && l.path && l.ur_host && l.ur_port) {
            next[l.path] = { uuidBuf: ub, ur_host: l.ur_host, ur_port: l.ur_port, id };
          }
        }
        if (Object.keys(next).length) {
          settled = true;
          LINES = next;
          fetchFailures = 0;
          console.log('config loaded:', Object.keys(next).join(','));
          scheduleFetch(5 * 60 * 1000);
        } else {
          fail(`status ${status} but no usable lines, body: ${body.slice(0, 80)}`);
        }
      } catch (e) {
        fail(`parse error (status ${status}) body: ${body.slice(0, 80)}`);
      }
    });
  });
  req.setTimeout(15000, () => { req.destroy(); fail('request timeout'); });
  req.on('error', (e) => fail(`network error: ${e.message}`));
}
fetchConfig();

const server = http.createServer((req, res) => {
  res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' });
  res.end('<!doctype html><title>Notes</title><h1>Notes</h1><p>Personal notes service. Nothing to see here.</p><!-- relay-entry 2026-12-11 selfheal -->');
});

const wss = new WebSocketServer({ noServer: true });

// WS heartbeat: some hosts (Eurobase) kill connections idle >60s.
// Ping every 25s; terminate peers that miss a pong.
const heartbeat = setInterval(() => {
  wss.clients.forEach((ws) => {
    if (ws.isAlive === false) { ws.terminate(); return; }
    ws.isAlive = false;
    try { ws.ping(); } catch {}
  });
}, 25000);
wss.on('close', () => clearInterval(heartbeat));

server.on('upgrade', (req, socket, head) => {
  let pathname;
  try { pathname = new URL(req.url, 'http://x').pathname; } catch { socket.destroy(); return; }
  if (!LINES[pathname]) { socket.destroy(); return; }
  req._line = LINES[pathname];
  wss.handleUpgrade(req, socket, head, (ws) => wss.emit('connection', ws, req));
});

function dialViaProxy(line, host, port, cb) {
  const sock = tls.connect({ host: line.ur_host, port: line.ur_port, servername: line.ur_host }, () => {
    sock.write(`CONNECT ${host}:${port} HTTP/1.1\r\nHost: ${host}:${port}\r\nProxy-Connection: keep-alive\r\n\r\n`);
  });
  let resp = Buffer.alloc(0);
  let done = false;
  const finish = (err, rest) => {
    if (done) return;
    done = true;
    if (err) { sock.destroy(); cb(err); return; }
    sock.removeAllListeners('data');
    cb(null, sock, rest);
  };
  sock.on('data', (d) => {
    if (done) return;
    resp = Buffer.concat([resp, d]);
    const idx = resp.indexOf('\r\n\r\n');
    if (idx === -1) { if (resp.length > 8192) finish(new Error('bad proxy resp')); return; }
    const head = resp.subarray(0, idx).toString('latin1');
    if (!/^HTTP\/1\.[01] 200/.test(head)) {
      console.log('proxy refused:', head.split('\r\n')[0]);
      noteDialReachable();
      finish(new Error('proxy refused'));
      return;
    }
    noteDialSuccess();
    finish(null, resp.subarray(idx + 4));
  });
  sock.on('error', (e) => { if (!done) { console.log('dial error:', e.message); noteDialFailure('error'); finish(e); } });
  sock.on('close', () => { if (!done) { console.log('dial closed before CONNECT response from', line.ur_host); noteDialFailure('close'); finish(new Error('proxy closed')); } });
  sock.setTimeout(DIAL_TIMEOUT_MS, () => { if (!done) { console.log('dial timeout to', line.ur_host); noteDialFailure('timeout'); finish(new Error('proxy timeout')); } });
}

wss.on('connection', (ws, req) => {
  ws.isAlive = true;
  ws.on('pong', () => { ws.isAlive = true; });
  const line = req._line;
  let buf = Buffer.alloc(0);
  let remote = null;
  let headerDone = false;
  let resumeTimer = null;

  function fail() { try { ws.close(); } catch {} if (remote) remote.destroy(); }

  ws.on('message', (data) => {
    const chunk = Buffer.isBuffer(data) ? data : Buffer.from(data);
    if (headerDone) {
      if (remote && remote.writable) {
        if (!remote.write(chunk) && ws._socket) {
          // Upstream is slower than the client: pause reads until drain.
          try { ws._socket.pause(); } catch {}
          remote.once('drain', () => { try { ws._socket.resume(); } catch {} });
        }
      }
      return;
    }
    buf = Buffer.concat([buf, chunk]);
    if (buf.length > 65536) return fail(); // header never completes: drop
    if (buf.length < 18) return;
    if (buf[0] !== 0) return fail();
    if (!buf.subarray(1, 17).equals(line.uuidBuf)) return fail();
    const addonLen = buf[17];
    const base = 18 + addonLen;
    if (buf.length < base + 4) return;
    const cmd = buf[base];
    if (cmd !== 1) return fail(); // TCP only
    const port = buf.readUInt16BE(base + 1);
    const addrType = buf[base + 3];
    let host, headerEnd;
    if (addrType === 1) {
      if (buf.length < base + 8) return;
      host = [...buf.subarray(base + 4, base + 8)].join('.');
      headerEnd = base + 8;
    } else if (addrType === 2) {
      if (buf.length < base + 5) return;
      const len = buf[base + 4];
      if (buf.length < base + 5 + len) return;
      host = buf.subarray(base + 5, base + 5 + len).toString('utf8');
      headerEnd = base + 5 + len;
    } else if (addrType === 3) {
      if (buf.length < base + 20) return;
      const parts = [];
      for (let i = 0; i < 8; i++) parts.push(buf.readUInt16BE(base + 4 + i * 2).toString(16));
      host = parts.join(':');
      headerEnd = base + 20;
    } else return fail();

    headerDone = true;
    const rest = buf.subarray(headerEnd);
    console.log('vless conn', line.id, '->', host + ':' + port);
    dialViaProxy(line, host, port, (err, sock, proxyRest) => {
      if (err) return fail();
      console.log('dial ok', line.id);
      remote = sock;
      remote.setTimeout(0);
      ws.send(Buffer.from([0, 0]));
      if (proxyRest && proxyRest.length && ws.readyState === ws.OPEN) ws.send(proxyRest);
      if (rest.length) remote.write(rest);
      remote.on('data', (d) => {
        if (ws.readyState !== ws.OPEN) return;
        ws.send(d);
        if (ws.bufferedAmount > 1024 * 1024) {
          // Client is slower than upstream: pause until it catches up.
          remote.pause();
          if (!resumeTimer) {
            resumeTimer = setInterval(() => {
              if (ws.readyState !== ws.OPEN || ws.bufferedAmount < 256 * 1024) {
                clearInterval(resumeTimer);
                resumeTimer = null;
                if (remote && !remote.destroyed) remote.resume();
              }
            }, 200);
          }
        }
      });
      remote.on('error', fail);
      remote.on('close', () => { try { ws.close(); } catch {} });
    });
  });

  ws.on('close', () => { if (resumeTimer) clearInterval(resumeTimer); if (remote) remote.destroy(); });
  ws.on('error', fail);
});

server.listen(PORT, '0.0.0.0', () => console.log('listening on', PORT));
