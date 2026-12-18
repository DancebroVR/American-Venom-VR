// American Venom VR: serves the game and relays multiplayer positions. No packages needed.
const http = require('http'), fs = require('fs'), path = require('path'), crypto = require('crypto');
// Use the public folder if it is there; otherwise use the folder next to this file (in case the upload lost the folder).
const PUB = fs.existsSync(path.join(__dirname, 'public', 'index.html')) ? path.join(__dirname, 'public') : __dirname, PORT = process.env.PORT || 3000, MAX_PLAYERS = 20;
const MIME = { '.html': 'text/html; charset=utf-8', '.glb': 'model/gltf-binary', '.png': 'image/png', '.jpg': 'image/jpeg' };

const server = http.createServer((req, res) => {
  let p;
  try { p = decodeURIComponent(req.url.split('?')[0]); } catch { res.writeHead(400); return res.end(); }
  if (p === '/healthz') { res.writeHead(200); return res.end('ok'); }
  if (p.endsWith('/')) p += 'index.html';
  const f = path.join(PUB, path.normalize(p));
  if (!f.startsWith(PUB)) { res.writeHead(403); return res.end(); }
  if (!MIME[path.extname(f)]) { res.writeHead(404); return res.end('Not found'); } // only game files, never server code
  fs.readFile(f, (e, d) => {
    if (e) { res.writeHead(404); return res.end('Not found'); }
    res.writeHead(200, { 'Content-Type': MIME[path.extname(f)] || 'application/octet-stream', 'Cache-Control': 'public, max-age=300' });
    res.end(d);
  });
});

/* ---- minimal WebSocket relay ---- */
const peers = new Map();
let nextId = 1, hostId = null; // the host runs the shared gorillas
function frame(str) {
  const b = Buffer.from(str), n = b.length;
  let h;
  if (n < 126) h = Buffer.from([0x81, n]);
  else if (n < 65536) { h = Buffer.alloc(4); h[0] = 0x81; h[1] = 126; h.writeUInt16BE(n, 2); }
  else { h = Buffer.alloc(10); h[0] = 0x81; h[1] = 127; h.writeBigUInt64BE(BigInt(n), 2); }
  return Buffer.concat([h, b]);
}
const send = (p, o) => { try { p.socket.write(frame(JSON.stringify(o))); } catch {} };
function broadcast(o, except) {
  const f = frame(JSON.stringify(o));
  for (const p of peers.values()) if (p !== except) { try { p.socket.write(f); } catch {} }
}
server.on('upgrade', (req, socket) => {
  const key = req.headers['sec-websocket-key'];
  if (!key || String(req.headers.upgrade).toLowerCase() !== 'websocket' || peers.size >= MAX_PLAYERS) { socket.destroy(); return; }
  const accept = crypto.createHash('sha1').update(key + '258EAFA5-E914-47DA-95CA-C5AB0DC85B11').digest('base64');
  socket.write('HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ' + accept + '\r\n\r\n');
  const id = 'p' + (nextId++).toString(36) + Math.random().toString(36).slice(2, 6);
  const me = { id, socket, presence: {}, buf: Buffer.alloc(0), win: 0, msgs: 0, sigs: 0, evs: 0 };
  peers.set(id, me);
  if (!hostId || !peers.has(hostId)) hostId = id;
  send(me, { t: 'hello', id, host: hostId, peers: [...peers.values()].filter(p => p !== me).map(p => ({ id: p.id, presence: p.presence })) });
  socket.on('data', d => { me.buf = Buffer.concat([me.buf, d]); parse(me); });
  const bye = () => {
    if (!peers.delete(id)) return;
    broadcast({ t: 'leave', id }, null);
    if (hostId === id) { hostId = [...peers.keys()][0] || null; broadcast({ t: 'host', id: hostId }, null); }
  };
  socket.on('close', bye); socket.on('error', bye);
});
function parse(me) {
  for (;;) {
    const b = me.buf;
    if (b.length < 2) return;
    const op = b[0] & 15, masked = b[1] & 128;
    let len = b[1] & 127, off = 2;
    if (len === 126) { if (b.length < 4) return; len = b.readUInt16BE(2); off = 4; }
    else if (len === 127) { if (b.length < 10) return; len = Number(b.readBigUInt64BE(2)); off = 10; }
    if (len > 16384) { me.socket.destroy(); return; }
    const start = off + (masked ? 4 : 0), end = start + len;
    if (b.length < end) return;
    let payload = Buffer.from(b.subarray(start, end));
    if (masked) { const m = b.subarray(off, off + 4); for (let i = 0; i < payload.length; i++) payload[i] ^= m[i & 3]; }
    me.buf = b.subarray(end);
    if (op === 8) { me.socket.end(); return; }
    if (op === 9) { const pl = payload.subarray(0, 125); me.socket.write(Buffer.concat([Buffer.from([0x8A, pl.length]), pl])); continue; }
    if (op === 1) handle(me, payload.toString());
  }
}
function handle(me, txt) {
  const now = Date.now();
  if (now - me.win > 1000) { me.win = now; me.msgs = 0; me.sigs = 0; me.evs = 0; }
  let m;
  try { m = JSON.parse(txt); } catch { return; }
  if (m.t === 's') { // voice set-up messages go to one player only
    const to = peers.get(m.to);
    if (to && m.data && ++me.sigs <= 200) send(to, { t: 's', from: me.id, data: m.data });
    return;
  }
  if (m.t === 'e') { // game events (hits, broken glass...) go to everyone else
    if (++me.evs <= 60 && typeof m.k === 'string' && m.k.length < 8 && JSON.stringify(m.d === undefined ? 0 : m.d).length < 2048)
      broadcast({ t: 'e', from: me.id, k: m.k, d: m.d }, me);
    return;
  }
  if (++me.msgs > 40) return; // at most 40 movement messages a second per player
  if (m.t !== 'p' || !m.patch || typeof m.patch !== 'object' || Array.isArray(m.patch)) return;
  for (const k in m.patch) if (!/^[a-z]{1,4}$/i.test(k)) delete m.patch[k];
  const next = { ...me.presence };
  for (const k in m.patch) { if (m.patch[k] === null) delete next[k]; else next[k] = m.patch[k]; }
  if (JSON.stringify(next).length > 4096) return;
  me.presence = next;
  broadcast({ t: 'p', id: me.id, patch: m.patch }, me);
}
setInterval(() => { for (const p of peers.values()) { try { p.socket.write(Buffer.from([0x89, 0])); } catch {} } }, 25000);
server.listen(PORT, () => console.log('American Venom VR running on port ' + PORT));
