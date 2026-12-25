// Máy chủ của web Gà Con: tài khoản học sinh, trang giáo viên, giao bài tập.
// Chạy trên Vercel, dữ liệu nằm trong Upstash Redis (Vercel tự điền địa chỉ và khóa).
const crypto = require('crypto');

const envEnd = (...ends) => { for (const e of ends) { const k = Object.keys(process.env).find(k => k === e || k.endsWith('_' + e)); if (k && process.env[k]) return process.env[k]; } };
const DAY = 86400, LIFE = 120 * DAY;

async function redis(...cmds) {
  const url = envEnd('KV_REST_API_URL', 'UPSTASH_REDIS_REST_URL'), token = envEnd('KV_REST_API_TOKEN', 'UPSTASH_REDIS_REST_TOKEN');
  if (!url || !token) throw { status: 503, setup: true, error: 'Web chưa được nối kho dữ liệu' };
  const r = await fetch(url.replace(/\/$/, '') + '/pipeline', { method: 'POST', headers: { Authorization: 'Bearer ' + token, 'Content-Type': 'application/json' }, body: JSON.stringify(cmds) });
  if (!r.ok) throw new Error('redis ' + r.status);
  return (await r.json()).map(x => { if (x.error) throw new Error('redis ' + x.error); return x.result; });
}
const J = (s, d) => { try { return JSON.parse(s) ?? d; } catch { return d; } };
const err = (status, error) => { throw { status, error }; };
const sha = s => crypto.createHash('sha256').update(s).digest('hex');
const id = n => crypto.randomBytes(n).toString('hex');
const scrypt = (pw, salt) => new Promise((ok, no) => crypto.scrypt(pw, salt, 32, (e, k) => e ? no(e) : ok(k)));
const hash = async pw => { const s = id(16); return s + ':' + (await scrypt(pw, s)).toString('hex'); };
const same = async (pw, h) => { const [s, k] = h.split(':'); return crypto.timingSafeEqual(await scrypt(pw, s), Buffer.from(k, 'hex')); };
const pairs = a => { const o = {}; if (Array.isArray(a)) for (let i = 0; i < a.length; i += 2) o[a[i]] = a[i + 1]; else Object.assign(o, a); return o; };

const password = (v, min) => { if (typeof v !== 'string' || v.length < min || v.length > 100) err(400, `Mật khẩu cần ít nhất ${min} ký tự`); return v; };
const nice = v => String(v ?? '').normalize('NFC').replace(/[\u0000-\u001f\u007f\u200b-\u200f\u202a-\u202e]/g, '').replace(/\s+/g, ' ').trim();
const num = (v, max) => Math.max(0, Math.min(max, Math.round(Number(v) || 0)));

// giới hạn số lần thử, chống dò mật khẩu
async function limit(key, max, sec) {
  const [n] = await redis(['INCR', 'rl:' + key], ['EXPIRE', 'rl:' + key, sec, 'NX']);
  if (n > max) err(429, 'Thử nhiều lần quá rồi, đợi ít phút rồi thử lại nha');
}

const cookies = req => Object.fromEntries((req.headers.cookie || '').split(/; */).map(c => { const i = c.indexOf('='); return [c.slice(0, i), c.slice(i + 1)]; }));
const setCookie = (res, k, v, age) => res.setHeader('Set-Cookie', `${k}=${v}; Path=/; HttpOnly; Secure; SameSite=Lax; Max-Age=${age}`);
async function open(res, kind, who, v) { const t = id(32); await redis(['SET', `ss:${kind}:${sha(t)}`, who + '.' + v, 'EX', LIFE]); setCookie(res, kind, t, LIFE); }
async function close(req, res, kind) { const t = cookies(req)[kind]; if (t) await redis(['DEL', `ss:${kind}:${sha(t)}`]); setCookie(res, kind, '', 0); }
async function student(req) {
  const t = cookies(req).gs; if (!t) { await redis(['EXISTS', 'teacher']); return null; }
  const [s] = await redis(['GET', 'ss:gs:' + sha(t)]); if (!s) return null;
  const [uid, v] = s.split('.'), [[u, p]] = await redis(['MGET', 'u:' + uid, 'p:' + uid]), user = J(u);
  return user && String(user.v) === v ? { uid, user, p: J(p, {}) } : null;
}
async function teacher(req) {
  const t = cookies(req).gt, [h, s] = await redis(['GET', 'teacher'], t ? ['GET', 'ss:gt:' + sha(t)] : ['EXISTS', 'teacher']);
  return { h, in: !!(t && h && s === 'gv.1') };
}

/* tiến độ */
const words = (o, val) => { const r = {}; let n = 0; if (o && typeof o === 'object') for (const k of Object.keys(o)) { if (k.length > 200 || k === '__proto__' || !o[k]) continue; if (++n > 6000) break; r[k] = val ? num(o[k], 9) : 1; } return r; };
const progress = (p, old = {}) => ({ ok: { ...old.ok, ...words(p?.ok) }, gok: { ...old.gok, ...words(p?.gok) }, kok: { ...old.kok, ...words(p?.kok) }, bad: words(p?.bad, true) });
const slug = v => /^[\w-]{1,40}$/.test(v) ? v : '';
const event = (e, skew) => {
  if (!e || !slug(e.i) || !slug(e.g)) return null;
  const n = num(e.n, 500);
  return { i: e.i, t: Math.min(Date.now(), num(e.t, 9e15) + skew), g: e.g, w: slug(e.w), sc: Math.min(n, num(e.sc, 500)), n, s: num(e.s, 1800), f: e.f ? 1 : 0, ...(e.o ? { o: 1 } : {}), m: (Array.isArray(e.m) ? e.m : []).slice(0, 15).map(x => String(x).slice(0, 60)) };
};

/* bài tập: hash "asg" giữ đề bài, hash "dn:<bài>" giữ kết quả từng bạn */
const isFor = (a, uid) => !a.to.length || a.to.includes(uid);
const allAsg = async () => { const [h] = await redis(['HGETALL', 'asg']); return Object.values(pairs(h)).map(x => J(x)).filter(Boolean).sort((a, b) => b.t - a.t); };
async function asgFor(uid) {
  const L = (await allAsg()).filter(a => isFor(a, uid)); if (!L.length) return [];
  const d = await redis(...L.map(a => ['HGET', 'dn:' + a.id, uid]));
  return L.map(({ to, ...a }, i) => ({ ...a, d: J(d[i], null) }));
}
async function score(uid, evs) {
  const L = await asgFor(uid), out = [];
  for (const a of L) {
    let hit = false; const d = a.d || { g: {}, ids: [] };
    for (const e of evs) {
      if (!e.f || e.o || !e.n || e.w !== a.w || !a.games.includes(e.g) || e.t < a.t || d.ids.includes(e.i)) continue;
      const x = d.g[e.g] ??= { b: 0, n: 0 }, pc = Math.floor(e.sc / e.n * 100);
      x.n++; x.b = Math.max(x.b, pc); if (pc >= a.min) x.ok ??= e.t;
      d.ids = [...d.ids, e.i].slice(-60); hit = true;
      if (!d.done && a.games.every(g => d.g[g]?.ok)) d.done = e.t;
    }
    if (hit) { a.d = d; out.push(['HSET', 'dn:' + a.id, uid, JSON.stringify(d)]); }
  }
  if (out.length) await redis(...out);
  return L;
}

const ACT = {
  async me(b, req) { const s = await student(req); return s ? { uid: s.uid, user: s.user.name, p: s.p, asg: await asgFor(s.uid) } : {}; },
  async login(b, req, res, ip) {
    const key = nice(b.name).toLowerCase().slice(0, 60); await limit('li:' + ip + ':' + sha(key), 10, 600); await limit('ln:' + sha(key), 50, 3600);
    const [uid] = await redis(['GET', 'nm:' + key]), [[u, p]] = uid ? await redis(['MGET', 'u:' + uid, 'p:' + uid]) : [[null, null]], user = J(u);
    if (!user || !await same(String(b.pw ?? '').slice(0, 100), user.h)) err(400, 'Tên hoặc mật khẩu chưa đúng');
    await redis(['HSET', 'seen', uid, Date.now()]); await open(res, 'gs', uid, user.v);
    return { uid, user: user.name, p: J(p, {}), asg: await asgFor(uid) };
  },
  async logout(b, req, res) { await close(req, res, b.teacher ? 'gt' : 'gs'); return {}; },
  async asg(b, req) { const s = await student(req); if (!s) err(401, 'Bạn cần đăng nhập lại'); return { asg: await asgFor(s.uid) }; },
  async save(b, req) {
    const s = await student(req); if (!s || s.uid !== b.uid) err(401, 'Bạn cần đăng nhập lại');
    const now = Date.now(), skew = b.now ? now - num(b.now, 9e15) : 0, ev = (Array.isArray(b.ev) ? b.ev : []).slice(0, 50).map(e => event(e, skew)).filter(Boolean);
    const cmd = [['SET', 'p:' + s.uid, JSON.stringify(progress(b.p, s.p))], ['HSET', 'seen', s.uid, now]];
    if (ev.length) cmd.push(['LPUSH', 'ev:' + s.uid, ...ev.map(e => JSON.stringify(e))], ['LTRIM', 'ev:' + s.uid, 0, 499]);
    await redis(...cmd); return ev.length ? { asg: await score(s.uid, ev) } : {};
  },

  async tstatus(b, req) { const t = await teacher(req); return { claimed: !!t.h, in: t.in }; },
  async tclaim(b, req, res) {
    const h = await hash(password(b.pw, 8)), [ok] = await redis(['SET', 'teacher', h, 'NX']);
    if (!ok) err(409, 'Trang này đã có giáo viên đặt mật khẩu rồi'); await open(res, 'gt', 'gv', 1); return {};
  },
  async tlogin(b, req, res, ip) {
    await limit('tl:' + ip, 10, 600); const t = await teacher(req);
    if (!t.h || !await same(String(b.pw ?? '').slice(0, 100), t.h)) err(400, 'Mật khẩu chưa đúng'); await open(res, 'gt', 'gv', 1); return {};
  },
};
const uidOf = b => /^[0-9a-f]{16}$/.test(b.uid) ? b.uid : err(400, 'Không tìm thấy học sinh');
const roster = async () => { const [h] = await redis(['HGETALL', 'seen']), seen = pairs(h), ids = Object.keys(seen); if (!ids.length) return []; const [us] = await redis(['MGET', ...ids.map(i => 'u:' + i)]); return ids.map((uid, i) => ({ uid, seen: +seen[uid], u: J(us[i]) })).filter(x => x.u); };
// các việc chỉ giáo viên đã đăng nhập mới làm được
const TEACH = {
  async tlist() {
    const L = await roster(); if (!L.length) return { list: [] };
    const evs = await redis(...L.map(x => ['LRANGE', 'ev:' + x.uid, 0, 149])), from = Date.now() - 7 * DAY * 1000;
    return { list: L.map((x, i) => { const all = evs[i].map(e => J(e)).filter(Boolean), wk = all.filter(e => e.t > from), last = all.reduce((a, e) => !a || e.t > a.t ? e : a, null); return { uid: x.uid, name: x.u.name, seen: x.seen, fresh: x.seen === x.u.t, last: last && { g: last.g, w: last.w }, s7: wk.reduce((a, e) => a + e.s, 0), n7: wk.length }; }) };
  },
  async tget(b) {
    const uid = uidOf(b), [[u, p], ev, seen] = await redis(['MGET', 'u:' + uid, 'p:' + uid], ['LRANGE', 'ev:' + uid, 0, 499], ['HGET', 'seen', uid]), user = J(u);
    if (!user) err(404, 'Không tìm thấy học sinh'); return { name: user.name, t: user.t, seen: +seen || user.t, p: J(p, {}), ev: ev.map(e => J(e)).filter(Boolean), asg: await asgFor(uid) };
  },
  async tnew(b) {
    const L = (Array.isArray(b.list) ? b.list : []).slice(0, 40), list = [];
    for (const x of L) {
      const name = nice(x?.name), pw = String(x?.pw ?? '');
      if (name.length < 2 || name.length > 24) { list.push({ name, error: 'Tên cần từ 2 đến 24 ký tự' }); continue; }
      if (pw.length < 6 || pw.length > 100) { list.push({ name, error: 'Mật khẩu cần ít nhất 6 ký tự' }); continue; }
      const uid = id(8), h = await hash(pw), t = Date.now(), [free] = await redis(['SET', 'nm:' + name.toLowerCase(), uid, 'NX']);
      if (!free) { list.push({ name, error: 'Tên này đã có rồi, thêm họ hoặc lớp vào' }); continue; }
      await redis(['SET', 'u:' + uid, JSON.stringify({ name, h, t, v: 1 })], ['SET', 'p:' + uid, '{}'], ['HSET', 'seen', uid, t]);
      list.push({ name, pw });
    }
    return { list };
  },
  async treset(b) {
    const uid = uidOf(b), h = await hash(password(b.pw, 6)), [u] = await redis(['GET', 'u:' + uid]), user = J(u); if (!user) err(404, 'Không tìm thấy học sinh');
    await redis(['SET', 'u:' + uid, JSON.stringify({ ...user, h, v: user.v + 1 })]); return {};
  },
  async tdel(b) {
    const uid = uidOf(b), [u] = await redis(['GET', 'u:' + uid]), user = J(u), L = await allAsg();
    await redis(['DEL', 'u:' + uid, 'p:' + uid, 'ev:' + uid, ...(user ? ['nm:' + user.name.toLowerCase()] : [])], ['HDEL', 'seen', uid], ...L.map(a => ['HDEL', 'dn:' + a.id, uid])); return {};
  },
  async tasg() {
    const L = await allAsg(), R = await roster(), d = L.length ? await redis(...L.map(a => ['HGETALL', 'dn:' + a.id])) : [];
    return { students: R.map(x => ({ uid: x.uid, name: x.u.name })).sort((a, b) => a.name.localeCompare(b.name, 'vi')), list: L.map((a, i) => ({ ...a, d: Object.fromEntries(Object.entries(pairs(d[i])).map(([k, v]) => [k, J(v)])) })) };
  },
  async tadd(b) {
    const x = b.asg || {}, games = [...new Set(Array.isArray(x.games) ? x.games.map(slug).filter(Boolean) : [])].slice(0, 12), w = slug(x.w);
    if (!w) err(400, 'Chọn phần học đã nha'); if (!games.length) err(400, 'Chọn ít nhất một trò');
    const [n] = await redis(['HLEN', 'asg']); if (n >= 200) err(400, 'Đã có 200 bài, xóa bớt bài cũ rồi giao tiếp nha');
    const a = { id: id(6), title: nice(x.title).slice(0, 80), note: nice(x.note).slice(0, 300), w, games, min: num(x.min, 100), due: num(x.due, 9e15), to: (Array.isArray(x.to) ? x.to : []).filter(u => /^[0-9a-f]{16}$/.test(u)).slice(0, 500), t: Date.now() };
    await redis(['HSET', 'asg', a.id, JSON.stringify(a)]); return { id: a.id };
  },
  async tdrop(b) { const i = slug(b.id); if (!i) err(400, 'Không tìm thấy bài'); await redis(['HDEL', 'asg', i], ['DEL', 'dn:' + i]); return {}; },
};

module.exports = async (req, res) => {
  const send = (code, o) => { res.statusCode = code; res.setHeader('Content-Type', 'application/json; charset=utf-8'); res.setHeader('Cache-Control', 'no-store'); res.end(JSON.stringify(o)); };
  try {
    if (req.method !== 'POST' || !/^application\/json/.test(req.headers['content-type'] || '')) return send(405, { ok: false, error: 'Không hỗ trợ' });
    const from = req.headers.origin; if (from && new URL(from).host !== req.headers.host) return send(403, { ok: false, error: 'Không hỗ trợ' });
    const b = req.body && typeof req.body === 'object' ? req.body : {}, ip = String(req.headers['x-real-ip'] || req.headers['x-forwarded-for'] || '?').split(',')[0].trim();
    if (Object.hasOwn(TEACH, b.a)) { if (!(await teacher(req)).in) err(401, 'Bạn cần đăng nhập giáo viên'); return send(200, { ok: true, ...await TEACH[b.a](b) }); }
    if (!Object.hasOwn(ACT, b.a)) err(400, 'Không hỗ trợ');
    send(200, { ok: true, ...await ACT[b.a](b, req, res, ip) });
  } catch (e) {
    if (e && e.status) return send(e.status, { ok: false, error: e.error, ...(e.setup ? { setup: true } : {}) });
    console.error(e); send(500, { ok: false, error: 'Máy chủ trục trặc, thử lại sau nha' });
  }
};
