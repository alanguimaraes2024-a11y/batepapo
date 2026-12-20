import http from 'node:http';
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { WebSocketServer } from 'ws';

const dir = path.join(path.dirname(fileURLToPath(import.meta.url)), 'public');
const html = () => fs.readFileSync(path.join(dir, 'index.html'));

const server = http.createServer((req, res) => {
  const p = req.url.split('?')[0];
  if (p === '/health') { res.end('ok'); return; }
  if (p === '/' || p === '/index.html' || p === '/batepapo.html') {
    res.writeHead(200, { 'content-type': 'text/html; charset=utf-8' });
    res.end(html());
    return;
  }
  res.writeHead(404); res.end('not found');
});

const wss = new WebSocketServer({ server, path: '/ws', maxPayload: 2048 });
const peers = new Map(); // id -> {ws, presence}
let nextId = 1;

const send = (ws, o) => { if (ws.readyState === 1) ws.send(JSON.stringify(o)); };
const snapshot = () => [...peers].map(([id, p]) => ({ peer: id, presence: p.presence }));
const broadcast = (o, except) => peers.forEach((p, id) => { if (id !== except) send(p.ws, o); });

wss.on('connection', (ws) => {
  const id = 'p' + nextId++;
  peers.set(id, { ws, presence: {}, last: 0, alive: true });
  send(ws, { t: 'hello', id, peers: snapshot() });
  ws.on('pong', () => { const p = peers.get(id); if (p) p.alive = true; });
  ws.on('message', (data) => {
    let m; try { m = JSON.parse(data); } catch { return; }
    const p = peers.get(id);
    if (!p || m.t !== 'presence' || typeof m.p !== 'object' || !m.p) return;
    const now = Date.now();
    if (now - p.last < 30) return;
    p.last = now;
    const q = m.p, cur = p.presence;
    if ('c' in q) cur.c = typeof q.c === 'string' ? q.c.slice(0, 40) : null;
    if ('x' in q) cur.x = typeof q.x === 'number' ? q.x : null;
    if ('z' in q) cur.z = typeof q.z === 'number' ? q.z : null;
    if ('say' in q) cur.say = q.say && typeof q.say.t === 'string'
      ? { n: Number(q.say.n) || 0, t: q.say.t.slice(0, 140) } : null;
    broadcast({ t: 'update', peer: id, presence: cur }, id);
  });
  ws.on('close', () => { peers.delete(id); broadcast({ t: 'leave', peer: id }); });
});

setInterval(() => peers.forEach((p) => {
  if (!p.alive) return p.ws.terminate();
  p.alive = false; p.ws.ping();
}), 30000);

server.listen(process.env.PORT || 8080, '0.0.0.0', () => console.log('listening'));
