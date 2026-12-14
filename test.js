'use strict';
/* Integration test: spins up the real server and drives it with real WebSocket clients. */
process.env.PORT = '0'; process.env.ADMIN_PASSWORD = 'testpass'; process.env.DATA_FILE = require('path').join(require('os').tmpdir(), 'nd-test-' + Date.now() + '.json');
const WebSocket = require('ws'), assert = require('assert'), http = require('http');
const { server } = require('./server.js');
let port;
const wait = ms => new Promise(r => setTimeout(r, ms));
function client() {
  const ws = new WebSocket('ws://127.0.0.1:' + port), log = []; let waiters = [];
  ws.on('message', m => { const d = JSON.parse(m); log.push(d); waiters = waiters.filter(w => { if (w.f(d)) { w.r(d); return false; } return true; }); });
  let cur = 0;
  const c = { ws, log, send: o => { cur = log.length; ws.send(JSON.stringify(o)); }, open: () => new Promise(r => ws.on('open', r)),
    next: (f, ms = 2000) => { const hit = log.slice(cur).find(f); if (hit) return Promise.resolve(hit); return new Promise((res, rej) => { const t = setTimeout(() => rej(new Error('timeout waiting ' + f)), ms); waiters.push({ f, r: d => { clearTimeout(t); res(d); } }); }); },
    last: t => [...log].reverse().find(x => x.t === t) };
  return c;
}
const ofType = t => d => d.t === t;
function admin(path, body, cookie) {
  return new Promise(res => { const r = http.request({ port, path: '/admin/api/' + path, method: body ? 'POST' : 'GET', headers: { 'x-admin': '1', 'content-type': 'application/json', cookie: cookie || '' } }, rs => { let b = ''; rs.on('data', c => b += c); rs.on('end', () => res({ code: rs.statusCode, h: rs.headers, j: JSON.parse(b) })); }); if (body) r.write(JSON.stringify(body)); r.end(); });
}
(async () => {
  await new Promise(r => server.listen(0, r)); port = server.address().port;
  const results = []; const ok = n => { results.push(n); console.log('PASS', n); };

  const A = client(), B = client(), C = client();
  await Promise.all([A.open(), B.open(), C.open()]);
  A.send({ t: 'register', name: 'Asha' }); B.send({ t: 'register', name: 'Bhavesh' }); C.send({ t: 'register', name: 'Chitra' });
  const ra = await A.next(ofType('registered')), rb = await B.next(ofType('registered')), rc = await C.next(ofType('registered'));
  assert(/^\d{8}$/.test(ra.id) && ra.id !== rb.id); ok('register gives unique 8-digit player IDs');

  // friends
  A.send({ t: 'friend.add', id: rb.id });
  await B.next(d => d.t === 'friends' && d.incoming.length === 1);
  B.send({ t: 'friend.accept', id: ra.id });
  await A.next(d => d.t === 'friends' && d.friends.length === 1 && d.friends[0].online);
  ok('friend request, accept, online status');

  // rooms
  A.send({ t: 'room.create', public: true });
  const room = await A.next(ofType('room')); assert(/^\d{6}$/.test(room.code)); assert.strictEqual(room.owner, ra.id);
  C.send({ t: 'room.list' }); const list = await C.next(ofType('room.list')); assert(list.rooms.some(r => r.code === room.code)); ok('create room: 6-digit code + public listing');
  B.send({ t: 'room.join', code: '000000' }); assert((await B.next(ofType('err'))).why.includes('not found')); ok('bad code rejected');
  A.send({ t: 'friend.invite', id: rb.id }); assert.strictEqual((await B.next(ofType('invite'))).code, room.code); ok('invite friend with room code');
  B.send({ t: 'room.join', code: room.code }); await A.next(d => d.t === 'room' && d.members.length === 2); ok('join room by code');
  B.send({ t: 'room.start' }); assert((await B.next(ofType('err'))).why.includes('owner')); ok('non-owner cannot start');
  A.send({ t: 'room.start' }); await B.next(ofType('room.start')); ok('owner starts game');

  // position sync
  B.send({ t: 'state', x: 12.5, z: -3, h: 1.2, i: 0, v: 0, sp: 0, mv: 5, cx: 0, cz: 0, ch: 0, w: 0, j: 0 });
  const snap = await A.next(d => d.t === 'snap' && d.p.some(p => p[0] === rb.id));
  const me = snap.p.find(p => p[0] === rb.id); assert.strictEqual(me[1], 12.5); assert.strictEqual(me[2], -3); ok('position snapshots broadcast to room');

  // capacity 8
  const extra = []; for (let i = 0; i < 7; i++) { const x = client(); await x.open(); x.send({ t: 'register', name: 'P' + i }); await x.next(ofType('registered')); x.send({ t: 'room.join', code: room.code }); extra.push(x); await wait(30); }
  await wait(150);
  assert.strictEqual(A.last('room').members.length, 8); ok('room fills to 8 players');
  C.send({ t: 'room.join', code: room.code }); assert((await C.next(ofType('err'))).why.includes('full')); ok('9th player rejected');
  extra.forEach(x => x.ws.close());
  await wait(100);

  // chat: DM, group, room, non-friend refused
  A.send({ t: 'chat.send', chan: 'd:' + [ra.id, rb.id].sort().join(':'), text: 'hello Bhavesh' });
  const dm = await B.next(d => d.t === 'chat.msg' && d.m.text === 'hello Bhavesh'); assert.strictEqual(dm.m.from, ra.id); assert(dm.m.t > 0); ok('1:1 chat delivered with timestamp');
  A.send({ t: 'chat.send', chan: 'd:' + [ra.id, rc.id].sort().join(':'), text: 'hi stranger' }); assert((await A.next(ofType('err'))).why.length); ok('DM to non-friend refused');
  A.send({ t: 'friend.add', id: rc.id }); await C.next(d => d.t === 'friends' && d.incoming.length === 1); C.send({ t: 'friend.accept', id: ra.id });
  B.send({ t: 'friend.add', id: rc.id }); await C.next(d => d.t === 'friends' && d.incoming.length === 1); C.send({ t: 'friend.accept', id: rb.id });
  await A.next(d => d.t === 'friends' && d.friends.length === 2);
  A.send({ t: 'group.create', name: 'Squad', members: [rb.id, rc.id] });
  const gl = await C.next(d => d.t === 'friends' && d.groups.length === 1); const gid = gl.groups[0].id;
  A.send({ t: 'chat.send', chan: 'g:' + gid, text: 'group hello' });
  await C.next(d => d.t === 'chat.msg' && d.m.text === 'group hello'); await B.next(d => d.t === 'chat.msg' && d.m.text === 'group hello'); ok('group chat to all members');
  B.send({ t: 'chat.send', chan: 'r', text: 'room hi' }); await A.next(d => d.t === 'chat.msg' && d.chan === 'r' && d.m.text === 'room hi'); ok('room chat');
  A.send({ t: 'chat.history', chan: 'g:' + gid }); assert((await A.next(ofType('chat.history'))).msgs.some(m => m.text === 'group hello')); ok('chat history');

  // block + report
  C.send({ t: 'block', id: rb.id }); await C.next(d => d.t === 'friends' && d.blocked.length === 1);
  const before = B.log.length; B.send({ t: 'chat.send', chan: 'd:' + [rb.id, rc.id].sort().join(':'), text: 'blocked msg' }); assert((await B.next(d => d.t === 'err' && B.log.indexOf(d) >= before)).why.length); ok('block prevents DMs');
  A.send({ t: 'report', target: rb.id, reason: 'spam', chan: 'g:' + gid }); await A.next(d => d.t === 'toast' && /Report/.test(d.msg)); ok('report accepted');

  // reconnect within grace
  B.ws.close(); await A.next(d => d.t === 'room' && d.members.find(m => m.id === rb.id && !m.connected));
  const B2 = client(); await B2.open(); B2.send({ t: 'auth', id: rb.id, token: rb.token });
  await B2.next(ofType('auth.ok')); const rr = await B2.next(ofType('room')); assert.strictEqual(rr.code, room.code); ok('reconnect restores room membership');
  const bad = client(); await bad.open(); bad.send({ t: 'auth', id: rb.id, token: 'wrong' }); await bad.next(ofType('auth.err')); ok('wrong token rejected');

  // admin
  const nl = await admin('status'); assert.strictEqual(nl.code, 401); ok('admin API requires login');
  const wrong = await admin('login', { password: 'nope' }); assert.strictEqual(wrong.code, 401);
  const li = await admin('login', { password: 'testpass' }); assert.strictEqual(li.code, 200);
  const ck = li.h['set-cookie'][0].split(';')[0];
  const st = await admin('status', null, ck); assert(st.j.online >= 3 && st.j.rooms >= 1); ok('admin login + server status');
  const pl = await admin('players?q=Bhavesh', null, ck); assert.strictEqual(pl.j[0].id, rb.id);
  const rp = await admin('reports', null, ck); assert(rp.j.length === 1 && rp.j[0].ctx.length >= 1); ok('admin sees players and reports with chat context');
  const rm = await admin('rooms', null, ck); assert.strictEqual(rm.j[0].code, room.code); ok('admin lists rooms');
  await admin('ban', { id: rb.id, reason: 'test ban' }, ck);
  const bn = await B2.next(ofType('banned')); assert.strictEqual(bn.reason, 'test ban'); ok('ban disconnects player');
  const B3 = client(); await B3.open(); B3.send({ t: 'auth', id: rb.id, token: rb.token }); await B3.next(ofType('banned')); ok('banned player cannot log in');
  await admin('unban', { id: rb.id }, ck); const B4 = client(); await B4.open(); B4.send({ t: 'auth', id: rb.id, token: rb.token }); await B4.next(ofType('auth.ok')); ok('unban restores access');
  await admin('rooms/close', { code: room.code }, ck); await A.next(ofType('room.left')); ok('admin closes room');
  const nc = await admin('status', null, 'nd_admin=forged'); assert.strictEqual(nc.code, 401); ok('forged admin cookie rejected');

  console.log('\nALL ' + results.length + ' CHECKS PASSED'); process.exit(0);
})().catch(e => { console.error('FAIL', e); process.exit(1); });
