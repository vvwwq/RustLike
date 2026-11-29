// RUSTLIKE — сервер (чат, голос-сигналинг, игроки, группы). Без зависимостей: node server.js
// Переменные окружения: PORT (8080), MAX_PLAYERS (100), TURN_URL / TURN_USER / TURN_PASS (необязательно, для голоса за NAT)
const http = require('http'), fs = require('fs'), path = require('path'), crypto = require('crypto');

const PORT = +process.env.PORT || 8080;
const MAX_PLAYERS = +process.env.MAX_PLAYERS || 100;
const GAME_FILE = path.join(__dirname, 'RUSTLIKE.html');
const ICE = [{ urls: 'stun:stun.l.google.com:19302' }, { urls: 'stun:stun1.l.google.com:19302' }];
if (process.env.TURN_URL) ICE.push({ urls: process.env.TURN_URL, username: process.env.TURN_USER || '', credential: process.env.TURN_PASS || '' });

// ---------- HTTP: отдаём саму игру ----------
const server = http.createServer((req, res) => {
  if (req.url === '/health') { res.writeHead(200); return res.end('ok ' + clients.size); }
  if (req.url === '/' || req.url.startsWith('/?') || req.url === '/index.html') {
    fs.readFile(GAME_FILE, (e, d) => {
      if (e) { res.writeHead(500); return res.end('RUSTLIKE.html не найден рядом с server.js'); }
      res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-cache' });
      res.end(d);
    });
    return;
  }
  res.writeHead(404); res.end('not found');
});

// ---------- Минимальный WebSocket (RFC 6455) ----------
const GUID = '258EAFA5-E914-47DA-95CA-C5AB0DC85B11', MAX_PAYLOAD = 16 * 1024;
function frame(op, buf) {
  const n = buf.length;
  const h = n < 126 ? Buffer.from([0x80 | op, n]) : n < 65536 ? Buffer.from([0x80 | op, 126, n >> 8, n & 255]) : null;
  return Buffer.concat([h, buf]);
}
server.on('upgrade', (req, socket) => {
  const key = req.headers['sec-websocket-key'];
  if (!key || (req.headers.upgrade || '').toLowerCase() !== 'websocket') { socket.destroy(); return; }
  const acc = crypto.createHash('sha1').update(key + GUID).digest('base64');
  socket.write('HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ' + acc + '\r\n\r\n');
  socket.setNoDelay(true);
  const ws = { socket, alive: true, send(o) { if (!socket.destroyed && socket.writable) socket.write(frame(1, Buffer.from(JSON.stringify(o)))); }, close() { try { socket.write(frame(8, Buffer.alloc(0))); } catch (_) {} socket.end(); } };
  let buf = Buffer.alloc(0), msg = [], msgOp = 0;
  socket.on('data', d => {
    buf = Buffer.concat([buf, d]);
    for (;;) {
      if (buf.length < 2) return;
      const fin = buf[0] & 0x80, op = buf[0] & 15, masked = buf[1] & 0x80;
      let len = buf[1] & 127, off = 2;
      if (len === 126) { if (buf.length < 4) return; len = buf.readUInt16BE(2); off = 4; }
      else if (len === 127) { socket.destroy(); return; }
      if (len > MAX_PAYLOAD || !masked) { socket.destroy(); return; }
      if (buf.length < off + 4 + len) return;
      const mask = buf.slice(off, off + 4), data = Buffer.from(buf.slice(off + 4, off + 4 + len));
      for (let i = 0; i < len; i++) data[i] ^= mask[i & 3];
      buf = buf.slice(off + 4 + len);
      if (op === 8) { ws.close(); return; }
      if (op === 9) { socket.write(frame(10, data)); continue; }
      if (op === 10) { ws.alive = true; continue; }
      if (op === 1 || op === 2) { msg = [data]; msgOp = op; } else if (op === 0) msg.push(data);
      if (fin) {
        const full = Buffer.concat(msg); msg = [];
        if (msgOp === 1 && full.length <= MAX_PAYLOAD) { let m; try { m = JSON.parse(full.toString('utf8')); } catch (_) { continue; } if (m && typeof m === 'object') onMessage(ws, m); }
      }
    }
  });
  socket.on('close', () => onClose(ws));
  socket.on('error', () => socket.destroy());
  ws.id = 0;
});

// ---------- Состояние ----------
const clients = new Map(); // id -> клиент
const T0 = Date.now(), tmNow = () => (1 + (Date.now() - T0) / 1000 / 100) % (Math.PI * 2); // время суток: один цикл ≈ 10,5 мин, общее для всех
let nextId = 1;
const gone = {};           // room -> Map(resId -> expireMs)
const num = v => (typeof v === 'number' && isFinite(v)) ? v : 0;
const cleanNick = s => String(s || 'Игрок').replace(/[\u0000-\u001f<>]/g, '').trim().slice(0, 14) || 'Игрок';
const inRoom = room => [...clients.values()].filter(c => c.room === room);
const byNick = (room, n) => inRoom(room).find(c => c.n.toLowerCase() === String(n || '').trim().toLowerCase());
const bcast = (room, o, except) => inRoom(room).forEach(c => { if (c !== except) c.ws.send(o); });
const rate = (c, key, perSec) => { const now = Date.now(), r = c.rl[key] || (c.rl[key] = { t: now, n: 0 }); if (now - r.t > 1000) { r.t = now; r.n = 0; } return ++r.n <= perSec; };

function sendParty(p) { const l = p.members.map(m => ({ n: m.n })); p.members.forEach(m => m.ws.send({ t: 'party', l })); }
function leaveParty(c) {
  const p = c.party; if (!p) return;
  p.members = p.members.filter(m => m !== c); c.party = null; c.ws.send({ t: 'party', l: [] });
  if (p.members.length < 2) { p.members.forEach(m => { m.party = null; m.ws.send({ t: 'party', l: [] }); }); p.members = []; } else sendParty(p);
}

function onMessage(ws, m) {
  let c = ws.c;
  if (m.t === 'join') {
    if (c) return;
    if (clients.size >= MAX_PLAYERS) { ws.send({ t: 'chat', n: 'Сервер', m: 'Сервер полон' }); ws.close(); return; }
    c = ws.c = { id: nextId++, ws, n: cleanNick(m.n), room: Math.max(0, Math.min(99, m.s | 0)), x: 0, y: 10, z: 0, yw: 0, party: null, invFrom: null, rl: {} };
    clients.set(c.id, c);
    ws.send({ t: 'hi', id: c.id, ice: ICE, tm: tmNow() });
    const g = gone[c.room];
    if (g) { const now = Date.now(), l = []; for (const [id, e] of g) { if (e > now) l.push(id); else g.delete(id); } if (l.length) ws.send({ t: 'rmall', l }); }
    bcast(c.room, { t: 'chat', n: 'Сервер', m: c.n + ' зашёл на сервер' }, c);
    ws.send({ t: 'chat', n: 'Сервер', m: 'Онлайн: ' + inRoom(c.room).length + ' игроков. Голос: Y / кнопка 🎤' });
    return;
  }
  if (!c) return;
  switch (m.t) {
    case 'pos': if (rate(c, 'pos', 30)) { c.x = num(m.x); c.y = num(m.y); c.z = num(m.z); c.yw = num(m.yw); } break;
    case 'chat': {
      if (!rate(c, 'chat', 3)) return;
      const txt = String(m.m || '').replace(/[\u0000-\u001f]/g, '').trim().slice(0, 120); if (!txt) return;
      bcast(c.room, { t: 'chat', n: c.n, m: txt });
      break;
    }
    case 'sig': { // WebRTC-сигналинг для голоса: просто пересылаем адресату
      if (!rate(c, 'sig', 80)) return;
      const to = clients.get(m.to | 0); if (to && to.room === c.room && to !== c && m.d && typeof m.d === 'object') to.ws.send({ t: 'sig', from: c.id, d: m.d });
      break;
    }
    case 'rm': { // ресурс убран — запоминаем и рассылаем остальным
      if (!rate(c, 'rm', 20)) return;
      const id = m.id; if (typeof id !== 'number' && typeof id !== 'string') return;
      const ttl = Math.max(10, Math.min(1800, +m.ttl || 240));
      (gone[c.room] || (gone[c.room] = new Map())).set(id, Date.now() + ttl * 1000);
      bcast(c.room, { t: 'rm', id }, c);
      break;
    }
    case 'invite': {
      if (!rate(c, 'inv', 3)) return;
      const to = byNick(c.room, m.n);
      if (!to || to === c) return c.ws.send({ t: 'chat', n: 'Группа', m: 'Игрок не найден' });
      if (to.party) return c.ws.send({ t: 'chat', n: 'Группа', m: to.n + ' уже в группе' });
      if (c.party && c.party.members.length >= 4) return c.ws.send({ t: 'chat', n: 'Группа', m: 'В группе максимум 4 игрока' });
      to.invFrom = c; to.ws.send({ t: 'inv', from: c.n });
      c.ws.send({ t: 'chat', n: 'Группа', m: 'Приглашение отправлено: ' + to.n });
      break;
    }
    case 'acc': {
      const from = c.invFrom && clients.get(c.invFrom.id); c.invFrom = null;
      if (!from || c.party) return;
      if (!from.party) { from.party = { members: [from] }; }
      if (from.party.members.length >= 4) return c.ws.send({ t: 'chat', n: 'Группа', m: 'Группа заполнена' });
      from.party.members.push(c); c.party = from.party; sendParty(c.party);
      break;
    }
    case 'leave': leaveParty(c); break;
  }
}

function onClose(ws) {
  const c = ws.c; if (!c) return;
  leaveParty(c); clients.delete(c.id);
  bcast(c.room, { t: 'left', id: c.id });
  bcast(c.room, { t: 'chat', n: 'Сервер', m: c.n + ' вышел' });
}

// ---------- Рассылка позиций 10 раз в секунду ----------
setInterval(() => {
  const rooms = new Map();
  for (const c of clients.values()) (rooms.get(c.room) || rooms.set(c.room, []).get(c.room)).push(c);
  for (const list of rooms.values()) {
    if (list.length < 2) continue;
    const all = list.map(c => ({ id: c.id, n: c.n, x: c.x, y: c.y, z: c.z, yw: c.yw }));
    for (const c of list) c.ws.send({ t: 'pl', l: all.filter(p => p.id !== c.id) });
  }
}, 100);

// ---------- Общее время суток (раз в 15 с) ----------
setInterval(() => { const v = tmNow(); for (const c of clients.values()) c.ws.send({ t: 'tm', v }); }, 15000);

// ---------- Живые ли соединения ----------
setInterval(() => {
  for (const c of clients.values()) {
    if (!c.ws.alive) { c.ws.socket.destroy(); continue; }
    c.ws.alive = false; try { c.ws.socket.write(frame(9, Buffer.alloc(0))); } catch (_) {}
  }
}, 30000);

// Необязательно: KEEPALIVE=1 — сервер сам пингует свой публичный адрес, чтобы бесплатный хостинг не усыплял его
if (process.env.KEEPALIVE && process.env.RENDER_EXTERNAL_URL) {
  const lib = process.env.RENDER_EXTERNAL_URL.startsWith('https') ? require('https') : http;
  setInterval(() => lib.get(process.env.RENDER_EXTERNAL_URL + '/health', r => r.resume()).on('error', () => {}), 10 * 60 * 1000);
}

server.listen(PORT, () => console.log('RUSTLIKE сервер: http://localhost:' + PORT + '  (ws на том же порту)'));
