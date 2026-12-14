'use strict';
/* Nayi Disha backend: WebSocket game/chat server + admin dashboard.
   Env: PORT, ADMIN_PASSWORD (admin disabled when unset), DATA_FILE (json persistence path). */
const http = require('http'), fs = require('fs'), path = require('path'), crypto = require('crypto');
const { WebSocketServer } = require('ws');

const PORT = Number(process.env.PORT) || 8080;
const ADMIN_PASSWORD = process.env.ADMIN_PASSWORD || '';
const DATA_FILE = process.env.DATA_FILE || path.join(__dirname, 'data.json');
const MAX_ROOM = 8, GRACE_MS = 45000, STARTED = Date.now();

/* ---------- persistence ---------- */
let db = { seq: 1, players: {}, groups: {}, msgs: {}, reports: [] };
try { db = Object.assign(db, JSON.parse(fs.readFileSync(DATA_FILE, 'utf8'))); } catch { /* first run */ }
let dirty = false;
const touch = () => { dirty = true; };
function flush() {
  if (!dirty) return; dirty = false;
  try { fs.writeFileSync(DATA_FILE + '.tmp', JSON.stringify(db)); fs.renameSync(DATA_FILE + '.tmp', DATA_FILE); } catch (e) { console.error('save failed', e.message); }
}
setInterval(flush, 4000).unref();
process.on('SIGTERM', () => { flush(); process.exit(0); });
process.on('SIGINT', () => { flush(); process.exit(0); });

/* ---------- helpers ---------- */
const sha = s => crypto.createHash('sha256').update(String(s)).digest('hex');
const now = () => Date.now();
const clean = (s, n) => String(s == null ? '' : s).replace(/[\u0000-\u001f<>]/g, '').trim().slice(0, n);
const num = (v, lim = 2000) => (typeof v === 'number' && isFinite(v) ? Math.max(-lim, Math.min(lim, v)) : 0);
function newId() { for (;;) { const id = String(crypto.randomInt(10000000, 99999999)); if (!db.players[id]) return id; } }
const online = new Map();   // id -> ws
const rooms = new Map();    // code -> room
const roomOf = new Map();   // id -> code
const send = (ws, o) => { if (ws && ws.readyState === 1) ws.send(JSON.stringify(o)); };
const sendTo = (id, o) => send(online.get(id), o);
const P = id => db.players[id];
const pub = id => ({ id, name: P(id) ? P(id).name : '?' });
const dmKey = (a, b) => 'd:' + [a, b].sort().join(':');
const areFriends = (a, b) => P(a) && P(a).friends.includes(b);
const blockedEither = (a, b) => P(a).blocked.includes(b) || P(b).blocked.includes(a);

/* ---------- friends payload ---------- */
function friendsPayload(id) {
  const p = P(id), mk = f => ({ ...pub(f), online: online.has(f), room: roomOf.get(f) ? true : false });
  return {
    t: 'friends',
    friends: p.friends.map(mk),
    incoming: p.inReq.map(pub), outgoing: p.outReq.map(pub),
    blocked: p.blocked.map(pub),
    groups: Object.values(db.groups).filter(g => g.members.includes(id)).map(g => ({ id: g.id, name: g.name, owner: g.owner, members: g.members.map(pub) })),
  };
}
const pushFriends = id => { if (online.has(id)) sendTo(id, friendsPayload(id)); };
function presenceChanged(id) { const p = P(id); if (p) p.friends.forEach(pushFriends); }

/* ---------- rooms ---------- */
function newCode() { for (;;) { const c = String(crypto.randomInt(100000, 999999)); if (!rooms.has(c)) return c; } }
const roomView = r => ({
  t: 'room', code: r.code, owner: r.owner, public: r.public, state: r.state, max: MAX_ROOM,
  members: [...r.members.values()].map(m => ({ id: m.id, name: m.name, connected: !m.disc })),
});
const roomBroadcast = (r, o, except) => r.members.forEach(m => { if (m.id !== except && !m.disc) sendTo(m.id, o); });
function leaveRoom(id, why) {
  const code = roomOf.get(id); if (!code) return;
  const r = rooms.get(code); roomOf.delete(id);
  if (!r) return;
  const m = r.members.get(id); if (m && m.timer) clearTimeout(m.timer);
  r.members.delete(id);
  sendTo(id, { t: 'room.left', why: why || 'left' });
  if (!r.members.size) { rooms.delete(code); return; }
  if (r.owner === id) r.owner = [...r.members.values()].find(x => !x.disc)?.id || [...r.members.keys()][0];
  roomBroadcast(r, roomView(r));
  roomBroadcast(r, { t: 'room.event', msg: pub(id).name + ' left' });
  pushFriends(id);
}
function closeRoom(code, why) {
  const r = rooms.get(code); if (!r) return false;
  [...r.members.keys()].forEach(id => { roomOf.delete(id); sendTo(id, { t: 'room.left', why }); });
  rooms.delete(code); return true;
}
/* position snapshots at 10 Hz */
setInterval(() => {
  rooms.forEach(r => {
    if (r.state !== 'playing' || r.members.size < 2) return;
    const list = [];
    r.members.forEach(m => { if (m.s && !m.disc) list.push([m.id, ...m.s]); });
    roomBroadcast(r, { t: 'snap', p: list });
  });
}, 100).unref();

/* ---------- chat ---------- */
function pushMsg(chan, from, text) {
  const m = { id: db.seq++, from, t: now(), text };
  const arr = db.msgs[chan] || (db.msgs[chan] = []);
  arr.push(m); if (arr.length > 200) arr.shift();
  touch(); return m;
}
function chanMembers(chan) {
  if (chan.startsWith('d:')) return chan.split(':').slice(1);
  if (chan.startsWith('g:')) return (db.groups[chan.slice(2)] || { members: [] }).members;
  return [];
}
const canUse = (id, chan) => chan === 'r' ? roomOf.has(id) : chanMembers(chan).includes(id);
function unreadFor(id) {
  const out = {}, p = P(id);
  Object.keys(db.msgs).forEach(ch => {
    if (!chanMembers(ch).includes(id)) return;
    const last = p.read[ch] || 0, n = db.msgs[ch].filter(m => m.id > last && m.from !== id).length;
    if (n) out[ch] = n;
  });
  return out;
}

/* ---------- connection handling ---------- */
const bucket = new WeakMap();
function allow(ws, cost = 1) {
  let b = bucket.get(ws); const t = now();
  if (!b) b = { n: 60, t };
  b.n = Math.min(60, b.n + (t - b.t) * 0.06); b.t = t;
  bucket.set(ws, b);
  if (b.n < cost) return false; b.n -= cost; return true;
}
const chatRate = new Map();
function chatAllowed(id) {
  const t = now(), a = (chatRate.get(id) || []).filter(x => t - x < 4000);
  if (a.length >= 6) { chatRate.set(id, a); return false; }
  a.push(t); chatRate.set(id, a); return true;
}

function authOk(ws, id) {
  const old = online.get(id);
  if (old && old !== ws) { send(old, { t: 'kicked', why: 'Logged in from another device' }); old.close(); }
  ws.pid = id; online.set(id, ws);
  const p = P(id); p.lastSeen = now(); touch();
  send(ws, { t: 'auth.ok', me: { id, name: p.name }, unread: unreadFor(id), serverTime: now() });
  send(ws, friendsPayload(id));
  const code = roomOf.get(id);
  if (code && rooms.has(code)) {
    const r = rooms.get(code), m = r.members.get(id);
    if (m) { m.disc = null; if (m.timer) clearTimeout(m.timer); }
    send(ws, roomView(r)); roomBroadcast(r, roomView(r), id);
  }
  presenceChanged(id);
}

const handlers = {
  register(ws, d) {
    if (ws.pid) return;
    const name = clean(d.name, 16) || 'Player';
    const id = newId(), token = crypto.randomBytes(24).toString('hex');
    db.players[id] = { id, name, th: sha(token), created: now(), lastSeen: now(), friends: [], inReq: [], outReq: [], blocked: [], read: {}, banned: null };
    touch(); authOk(ws, id); send(ws, { t: 'registered', id, token });
  },
  auth(ws, d) {
    if (ws.pid) return;
    const p = P(String(d.id));
    if (!p || p.th !== sha(d.token)) return send(ws, { t: 'auth.err', why: 'Invalid login. Create a new profile.' });
    if (p.banned) { send(ws, { t: 'banned', reason: p.banned.reason }); return ws.close(); }
    authOk(ws, p.id);
  },
  rename(ws, d, id) { const n = clean(d.name, 16); if (!n) return; P(id).name = n; touch(); send(ws, { t: 'auth.ok', me: pub(id), unread: unreadFor(id) }); presenceChanged(id); const r = rooms.get(roomOf.get(id)); if (r) { r.members.get(id).name = n; roomBroadcast(r, roomView(r)); } },

  /* rooms */
  'room.create'(ws, d, id) {
    if (roomOf.has(id)) return send(ws, { t: 'err', why: 'Leave your current room first' });
    const code = newCode(), name = P(id).name;
    const r = { code, owner: id, public: !!d.public, state: 'lobby', created: now(), members: new Map([[id, { id, name, s: null, disc: null }]]) };
    rooms.set(code, r); roomOf.set(id, code); send(ws, roomView(r)); pushFriends(id); presenceChanged(id);
  },
  'room.join'(ws, d, id) {
    if (roomOf.has(id)) return send(ws, { t: 'err', why: 'Leave your current room first' });
    const r = rooms.get(String(d.code || '').trim());
    if (!r) return send(ws, { t: 'err', why: 'Room not found. Check the code.' });
    if (r.members.size >= MAX_ROOM) return send(ws, { t: 'err', why: 'Room is full (8/8)' });
    for (const m of r.members.values()) if (blockedEither(id, m.id)) return send(ws, { t: 'err', why: 'You cannot join this room' });
    r.members.set(id, { id, name: P(id).name, s: null, disc: null }); roomOf.set(id, r.code);
    roomBroadcast(r, roomView(r)); roomBroadcast(r, { t: 'room.event', msg: P(id).name + ' joined' }, id);
    send(ws, roomView(r)); presenceChanged(id);
  },
  'room.leave'(ws, d, id) { leaveRoom(id); },
  'room.list'(ws) {
    send(ws, { t: 'room.list', rooms: [...rooms.values()].filter(r => r.public && r.members.size < MAX_ROOM).slice(0, 30).map(r => ({ code: r.code, owner: pub(r.owner).name, n: r.members.size, max: MAX_ROOM, state: r.state })) });
  },
  'room.start'(ws, d, id) {
    const r = rooms.get(roomOf.get(id)); if (!r) return;
    if (r.owner !== id) return send(ws, { t: 'err', why: 'Only the room owner can start' });
    r.state = 'playing'; roomBroadcast(r, roomView(r)); roomBroadcast(r, { t: 'room.start' });
  },
  'room.kick'(ws, d, id) {
    const r = rooms.get(roomOf.get(id)); if (!r || r.owner !== id || d.id === id || !r.members.has(String(d.id))) return;
    leaveRoom(String(d.id), 'kicked');
  },
  state(ws, d, id) {
    const r = rooms.get(roomOf.get(id)); if (!r) return;
    const m = r.members.get(id); if (!m) return;
    // x,z,heading,inside(0/1),vehicle,speed,moving,carx,carz,carheading,weapon,jump
    m.s = [num(d.x), num(d.z), num(d.h, 10), d.i ? 1 : 0, d.v === 1 ? 1 : 0, num(d.sp, 80), num(d.mv, 80), num(d.cx), num(d.cz), num(d.ch, 10), Math.max(0, Math.min(5, d.w | 0)), num(d.j, 5)];
  },

  /* friends */
  'friend.add'(ws, d, id) {
    const t = String(d.id || '').trim(), me = P(id), o = P(t);
    if (!o || t === id) return send(ws, { t: 'err', why: 'No player with that ID' });
    if (o.blocked.includes(id)) return send(ws, { t: 'err', why: 'No player with that ID' });
    if (me.friends.includes(t)) return send(ws, { t: 'err', why: 'Already friends' });
    if (me.inReq.includes(t)) return handlers['friend.accept'](ws, { id: t }, id);
    if (!me.outReq.includes(t)) { me.outReq.push(t); o.inReq.push(id); }
    touch(); pushFriends(id); pushFriends(t); sendTo(t, { t: 'toast', msg: me.name + ' sent you a friend request' });
    send(ws, { t: 'toast', msg: 'Friend request sent' });
  },
  'friend.accept'(ws, d, id) {
    const t = String(d.id), me = P(id), o = P(t);
    if (!o || !me.inReq.includes(t)) return;
    me.inReq = me.inReq.filter(x => x !== t); o.outReq = o.outReq.filter(x => x !== id);
    if (!me.friends.includes(t)) me.friends.push(t); if (!o.friends.includes(id)) o.friends.push(id);
    touch(); pushFriends(id); pushFriends(t); sendTo(t, { t: 'toast', msg: me.name + ' accepted your friend request' });
  },
  'friend.decline'(ws, d, id) {
    const t = String(d.id), me = P(id), o = P(t); if (!o) return;
    me.inReq = me.inReq.filter(x => x !== t); o.outReq = o.outReq.filter(x => x !== id); touch(); pushFriends(id); pushFriends(t);
  },
  'friend.remove'(ws, d, id) {
    const t = String(d.id), me = P(id), o = P(t); if (!o) return;
    me.friends = me.friends.filter(x => x !== t); o.friends = o.friends.filter(x => x !== id); touch(); pushFriends(id); pushFriends(t);
  },
  'friend.invite'(ws, d, id) {
    const t = String(d.id), code = roomOf.get(id);
    if (!code) return send(ws, { t: 'err', why: 'Create or join a room first' });
    if (!areFriends(id, t)) return send(ws, { t: 'err', why: 'Not your friend' });
    if (!online.has(t)) return send(ws, { t: 'err', why: 'Friend is offline' });
    sendTo(t, { t: 'invite', from: pub(id), code }); send(ws, { t: 'toast', msg: 'Invite sent' });
  },
  block(ws, d, id) {
    const t = String(d.id), me = P(id); if (!P(t) || t === id) return;
    if (!me.blocked.includes(t)) me.blocked.push(t);
    handlers['friend.remove'](ws, { id: t }, id); handlers['friend.decline'](ws, { id: t }, id);
    P(t).outReq = P(t).outReq.filter(x => x !== id); me.inReq = me.inReq.filter(x => x !== t); touch(); pushFriends(id);
  },
  unblock(ws, d, id) { const me = P(id); me.blocked = me.blocked.filter(x => x !== String(d.id)); touch(); pushFriends(id); },
  report(ws, d, id) {
    const t = String(d.target || ''); if (!P(t)) return;
    const chan = String(d.chan || ''), ctx = (db.msgs[chan] || []).slice(-8).map(m => ({ from: m.from, text: m.text, t: m.t }));
    db.reports.push({ id: db.seq++, from: id, target: t, reason: clean(d.reason, 200) || 'No reason', chan, ctx, at: now(), status: 'open' });
    if (db.reports.length > 2000) db.reports.shift();
    touch(); send(ws, { t: 'toast', msg: 'Report sent to admins' });
  },

  /* chat */
  'group.create'(ws, d, id) {
    const name = clean(d.name, 24) || 'Group', ids = [...new Set((d.members || []).map(String))].filter(m => areFriends(id, m)).slice(0, 19);
    if (!ids.length) return send(ws, { t: 'err', why: 'Pick at least one friend' });
    const gid = String(db.seq++); db.groups[gid] = { id: gid, name, owner: id, members: [id, ...ids] }; touch();
    db.groups[gid].members.forEach(pushFriends);
    pushMsg('g:' + gid, 'system', name + ' created');
  },
  'group.leave'(ws, d, id) {
    const g = db.groups[String(d.id)]; if (!g || !g.members.includes(id)) return;
    g.members = g.members.filter(x => x !== id); if (!g.members.length) delete db.groups[g.id]; touch(); pushFriends(id); g.members.forEach(pushFriends);
  },
  'chat.send'(ws, d, id) {
    const chan = String(d.chan || ''), text = clean(d.text, 500);
    if (!text) return;
    if (!chatAllowed(id)) return send(ws, { t: 'err', why: 'Slow down' });
    if (!canUse(id, chan)) return send(ws, { t: 'err', why: 'Cannot send here' });
    if (chan === 'r') {
      const r = rooms.get(roomOf.get(id)), m = { id: db.seq++, from: id, t: now(), text };
      r.members.forEach(x => { if (!x.disc && !blockedEither(id, x.id)) sendTo(x.id, { t: 'chat.msg', chan: 'r', m, name: pub(id).name }); }); return;
    }
    let targets = chanMembers(chan);
    if (chan.startsWith('d:')) { const o = targets.find(x => x !== id); if (!areFriends(id, o) || blockedEither(id, o)) return send(ws, { t: 'err', why: 'You can only chat with friends' }); }
    const m = pushMsg(chan, id, text);
    targets.forEach(x => { if (x !== id && P(x) && P(x).blocked.includes(id)) return; sendTo(x, { t: 'chat.msg', chan, m, name: pub(id).name }); });
  },
  'chat.history'(ws, d, id) {
    const chan = String(d.chan || ''); if (chan === 'r' || !canUse(id, chan)) return;
    const names = {}; const msgs = (db.msgs[chan] || []).filter(m => m.from === 'system' || !P(id).blocked.includes(m.from));
    msgs.forEach(m => { if (P(m.from)) names[m.from] = P(m.from).name; });
    send(ws, { t: 'chat.history', chan, msgs, names });
  },
  'chat.read'(ws, d, id) {
    const chan = String(d.chan || ''), arr = db.msgs[chan]; if (!arr || !canUse(id, chan)) return;
    P(id).read[chan] = arr.length ? arr[arr.length - 1].id : 0; touch();
  },
  ping(ws) { send(ws, { t: 'pong' }); },
};
const NEEDS_AUTH = k => k !== 'register' && k !== 'auth' && k !== 'ping';

/* ---------- http + ws ---------- */
const adminSessions = new Map(), loginTries = new Map();
const adminHtml = () => fs.readFileSync(path.join(__dirname, 'admin.html'));
const json = (res, code, o, h = {}) => { res.writeHead(code, { 'content-type': 'application/json', 'cache-control': 'no-store', ...h }); res.end(JSON.stringify(o)); };
const cookie = req => Object.fromEntries((req.headers.cookie || '').split(';').map(x => x.trim().split('=')).filter(x => x[0]));
const isAdmin = req => { const t = cookie(req).nd_admin, s = t && adminSessions.get(t); return !!(s && s > now()); };
function body(req) { return new Promise(r => { let b = ''; req.on('data', c => { b += c; if (b.length > 20000) req.destroy(); }); req.on('end', () => { try { r(JSON.parse(b || '{}')); } catch { r({}); } }); }); }
function banPlayer(id, reason) { const p = P(id); if (!p) return false; p.banned = { reason: clean(reason, 200) || 'Banned by admin', at: now() }; touch(); const ws = online.get(id); if (ws) { send(ws, { t: 'banned', reason: p.banned.reason }); leaveRoom(id, 'banned'); ws.close(); } return true; }

const server = http.createServer(async (req, res) => {
  const url = new URL(req.url, 'http://x'), p = url.pathname;
  if (p === '/health') return json(res, 200, { ok: true, uptime: Math.round((now() - STARTED) / 1000) });
  if (p === '/' ) { res.writeHead(200, { 'content-type': 'text/plain' }); return res.end('Nayi Disha server is running.'); }
  if (p === '/admin') { if (!ADMIN_PASSWORD) { res.writeHead(503); return res.end('Admin disabled: set ADMIN_PASSWORD on the server.'); } res.writeHead(200, { 'content-type': 'text/html', 'cache-control': 'no-store' }); return res.end(adminHtml()); }
  if (!p.startsWith('/admin/api/')) { res.writeHead(404); return res.end('not found'); }
  if (!ADMIN_PASSWORD) return json(res, 503, { error: 'admin disabled' });
  if (req.headers['x-admin'] !== '1') return json(res, 403, { error: 'forbidden' });
  const ip = req.socket.remoteAddress;
  if (p === '/admin/api/login' && req.method === 'POST') {
    const tr = (loginTries.get(ip) || []).filter(t => now() - t < 15 * 60000);
    if (tr.length >= 6) return json(res, 429, { error: 'Too many attempts. Try again later.' });
    const d = await body(req), a = Buffer.from(sha(d.password || '')), b = Buffer.from(sha(ADMIN_PASSWORD));
    if (!crypto.timingSafeEqual(a, b)) { tr.push(now()); loginTries.set(ip, tr); return json(res, 401, { error: 'Wrong password' }); }
    const tok = crypto.randomBytes(24).toString('hex'); adminSessions.set(tok, now() + 12 * 3600e3);
    return json(res, 200, { ok: true }, { 'set-cookie': `nd_admin=${tok}; HttpOnly; SameSite=Strict; Path=/admin; Max-Age=43200${req.headers['x-forwarded-proto'] === 'https' ? '; Secure' : ''}` });
  }
  if (!isAdmin(req)) return json(res, 401, { error: 'login required' });
  const d = req.method === 'POST' ? await body(req) : {};
  switch (p) {
    case '/admin/api/status': return json(res, 200, { uptime: Math.round((now() - STARTED) / 1000), online: online.size, players: Object.keys(db.players).length, rooms: rooms.size, openReports: db.reports.filter(r => r.status === 'open').length, banned: Object.values(db.players).filter(x => x.banned).length, memoryMB: Math.round(process.memoryUsage().rss / 1048576), node: process.version });
    case '/admin/api/players': { const q = (url.searchParams.get('q') || '').toLowerCase(); return json(res, 200, Object.values(db.players).filter(x => !q || x.id.includes(q) || x.name.toLowerCase().includes(q)).sort((a, b) => b.lastSeen - a.lastSeen).slice(0, 200).map(x => ({ id: x.id, name: x.name, online: online.has(x.id), room: roomOf.get(x.id) || null, lastSeen: x.lastSeen, created: x.created, banned: x.banned, friends: x.friends.length }))); }
    case '/admin/api/rooms': return json(res, 200, [...rooms.values()].map(r => ({ code: r.code, owner: pub(r.owner).name, public: r.public, state: r.state, created: r.created, members: [...r.members.values()].map(m => ({ id: m.id, name: m.name, connected: !m.disc })) })));
    case '/admin/api/rooms/close': return json(res, 200, { ok: closeRoom(String(d.code), 'Closed by admin') });
    case '/admin/api/reports': return json(res, 200, db.reports.slice().reverse().slice(0, 300).map(r => ({ ...r, fromName: pub(r.from).name, targetName: pub(r.target).name })));
    case '/admin/api/reports/resolve': { const r = db.reports.find(x => x.id === Number(d.id)); if (!r) return json(res, 404, { error: 'no report' }); r.status = d.action === 'dismiss' ? 'dismissed' : 'actioned'; if (d.action === 'ban') banPlayer(r.target, 'Banned after report: ' + r.reason); touch(); return json(res, 200, { ok: true }); }
    case '/admin/api/ban': return json(res, 200, { ok: banPlayer(String(d.id), d.reason) });
    case '/admin/api/unban': { const x = P(String(d.id)); if (!x) return json(res, 404, { error: 'no player' }); x.banned = null; touch(); return json(res, 200, { ok: true }); }
    case '/admin/api/kick': { const ws = online.get(String(d.id)); if (ws) { send(ws, { t: 'kicked', why: 'Removed by admin' }); leaveRoom(String(d.id), 'kicked'); ws.close(); } return json(res, 200, { ok: !!ws }); }
    case '/admin/api/logout': { const t = cookie(req).nd_admin; adminSessions.delete(t); return json(res, 200, { ok: true }); }
  }
  json(res, 404, { error: 'not found' });
});

const wss = new WebSocketServer({ server, maxPayload: 8192 });
wss.on('connection', ws => {
  ws.alive = true; ws.on('pong', () => { ws.alive = true; });
  ws.on('message', raw => {
    let d; try { d = JSON.parse(raw); } catch { return; }
    if (!d || typeof d.t !== 'string') return;
    if (!allow(ws, d.t === 'state' ? 0.6 : 3)) return;
    const h = handlers[d.t]; if (!h || !Object.prototype.hasOwnProperty.call(handlers, d.t)) return;
    if (NEEDS_AUTH(d.t) && !ws.pid) return send(ws, { t: 'auth.err', why: 'Not logged in' });
    try { h(ws, d, ws.pid); } catch (e) { console.error('handler', d.t, e); }
  });
  ws.on('close', () => {
    const id = ws.pid; if (!id || online.get(id) !== ws) return;
    online.delete(id); P(id).lastSeen = now(); touch();
    const r = rooms.get(roomOf.get(id));
    if (r) { const m = r.members.get(id); if (m) { m.disc = now(); roomBroadcast(r, roomView(r)); m.timer = setTimeout(() => leaveRoom(id, 'timeout'), GRACE_MS); } }
    presenceChanged(id);
  });
  ws.on('error', () => {});
});
setInterval(() => wss.clients.forEach(ws => { if (!ws.alive) return ws.terminate(); ws.alive = false; ws.ping(); }), 20000).unref();

if (require.main === module) server.listen(PORT, () => console.log(`Nayi Disha server on :${PORT}${ADMIN_PASSWORD ? '' : ' (admin disabled: set ADMIN_PASSWORD)'}`));
module.exports = { server, GRACE_MS };
