// تسليم المشاريع: ملفات الطلاب مشفّرة في المتصفح بمفتاح الطالب، والخادم يخزّن قطعاً مشفّرة فقط
const URL_ = () => process.env.KV_REST_API_URL || process.env.UPSTASH_REDIS_REST_URL;
const TOK_ = () => process.env.KV_REST_API_TOKEN || process.env.UPSTASH_REDIS_REST_TOKEN;
async function pipe(cmds) {
  const r = await fetch(URL_() + '/pipeline', { method: 'POST', headers: { Authorization: 'Bearer ' + TOK_(), 'Content-Type': 'application/json' }, body: JSON.stringify(cmds) });
  if (!r.ok) throw new Error('kv ' + r.status);
  return r.json();
}
function send(res, code, obj) { res.statusCode = code; res.setHeader('Content-Type', 'application/json; charset=utf-8'); res.setHeader('Cache-Control', 'no-store'); res.end(JSON.stringify(obj)); }
function readBody(req) {
  return new Promise((ok, bad) => {
    if (req.body && typeof req.body === 'object') return ok(req.body);
    if (typeof req.body === 'string') { try { return ok(JSON.parse(req.body)); } catch (e) { return bad(e); } }
    let s = ''; req.on('data', (c) => { s += c; if (s.length > 1.2e6) { bad(new Error('big')); req.destroy(); } });
    req.on('end', () => { try { ok(JSON.parse(s || '{}')); } catch (e) { bad(e); } });
    req.on('error', bad);
  });
}
const RIDRE = /^[0-9a-f]{32}$/, SIDRE = /^[a-z0-9]{6,24}$/, PIDRE = /^[A-Za-z0-9_-]{1,40}$/, B64RE = /^[A-Za-z0-9+/=]*$/;
const MIMES = ['application/pdf', 'image/jpeg', 'image/png', 'image/webp', 'image/gif'];
const MAXN = 8, CH = 700000, MAXLEN = 4200000, QUOTA = 150e6, MAXRAW = 3200000;
const MAXF = 10;
function filesOf(m) { if (!m) return []; if (Array.isArray(m.fs)) return m.fs; return m.sid ? [{ sid: m.sid, n: m.n, len: m.len, name: m.name, mime: m.mime, size: m.size }] : []; }
const DEF = [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 18].map((i) => ({ id: 'w' + i, n: 'ورقة عمل ' + i }));
async function projs() {
  try {
    const c = JSON.parse((await pipe([['GET', 'ofuq:cfg']]))[0].result);
    if (c && Array.isArray(c.proj)) return c.proj.filter((p) => p && PIDRE.test(p.id) && typeof p.n === 'string').map((p) => { const o = { id: p.id, n: p.n.slice(0, 60) }; if (typeof p.dl === 'string' && /^\d{4}-\d\d-\d\d$/.test(p.dl)) o.dl = p.dl; return o; });
  } catch (e) { }
  return DEF;
}
module.exports = async function (req, res) {
  try {
    if (!URL_() || !TOK_()) return send(res, 503, { error: 'not-configured' });
    const ip = String(req.headers['x-forwarded-for'] || (req.socket && req.socket.remoteAddress) || '').split(',')[0].trim() || 'x';
    const rk = 'ofuq:rls:' + ip;
    const c = await pipe([['SET', rk, 0, 'EX', 60, 'NX'], ['INCR', rk]]);
    if (Number(c[1].result) > 150) return send(res, 429, { error: 'too-many' });
    if (req.method === 'GET') {
      const q = new URLSearchParams(String(req.url || '').split('?')[1] || '');
      if (q.get('types')) return send(res, 200, { proj: await projs() });
      const rid = q.get('rid') || '';
      if (!RIDRE.test(rid)) return send(res, 400, { error: 'rid' });
      const pid = q.get('pid');
      if (pid) {
        if (!PIDRE.test(pid)) return send(res, 400, { error: 'pid' });
        const h = (await pipe([['HGET', 'ofuq:sub:' + rid, pid]]))[0].result;
        if (!h) return send(res, 404, { error: 'none' });
        let m; try { m = JSON.parse(h); } catch (e) { return send(res, 500, { error: 'bad' }); }
        const fl = filesOf(m), fi = parseInt(q.get('f') || '0', 10), F = fl[fi];
        if (!F) return send(res, 400, { error: 'f' });
        const i = parseInt(q.get('c'), 10);
        if (!(i >= 0 && i < F.n)) return send(res, 400, { error: 'c' });
        const d = (await pipe([['GET', 'ofuq:sc:' + rid + ':' + pid + ':' + F.sid + ':' + i]]))[0].result;
        if (!d) return send(res, 404, { error: 'none' });
        return send(res, 200, { d });
      }
      const pr = await pipe([['HGETALL', 'ofuq:sub:' + rid], ['GET', 'ofuq:tm:' + rid]]);
      const a = pr[0].result || [];
      const subs = {};
      for (let j = 0; j < a.length; j += 2) { try { subs[a[j]] = JSON.parse(a[j + 1]); } catch (e) { } }
      let tm = []; try { const x = pr[1].result ? JSON.parse(pr[1].result) : null; tm = (Array.isArray(x) ? x : (x ? [x] : [])).filter((m) => m && typeof m.msg === 'string').map((m) => ({ id: String(m.id || m.upd || ''), msg: m.msg, upd: m.upd })); } catch (e) { tm = []; }
      return send(res, 200, { subs, tm });
    }
    if (req.method !== 'POST') return send(res, 405, { error: 'method' });
    const b = await readBody(req);
    const rid = String(b.rid || ''), pid = String(b.pid || ''), sid = String(b.sid || '');
    if (!RIDRE.test(rid) || !PIDRE.test(pid) || (b.a !== 'del' && !SIDRE.test(sid))) return send(res, 400, { error: 'args' });
    const ex = (await pipe([['EXISTS', 'ofuq:rep:' + rid]]))[0].result;
    if (Number(ex) !== 1) return send(res, 404, { error: 'none' });
    const list = await projs();
    const pj = list.find((p) => p.id === pid);
    if (!pj) return send(res, 400, { error: 'type' });
    if (pj.dl && new Date(Date.now() + 3 * 3600 * 1000).toISOString().slice(0, 10) > pj.dl) return send(res, 403, { error: 'closed' });
    { let lm = null; try { lm = JSON.parse((await pipe([['HGET', 'ofuq:sub:' + rid, pid]]))[0].result); } catch (e) { } if (lm && lm.ap) return send(res, 409, { error: 'locked' }); }
    if (b.a === 'del') {
      const r0 = await pipe([['HGET', 'ofuq:sub:' + rid, pid]]);
      let m0 = null; try { m0 = JSON.parse(r0[0].result); } catch (e) { }
      const fs0 = filesOf(m0).filter((f) => f && f.sid && SIDRE.test(String(f.sid)));
      if (!m0 || m0.rj || !fs0.length) return send(res, 200, { ok: true });
      const dc = []; let dl = 0;
      fs0.forEach((f) => { dl += f.len || 0; for (let i = 0; i < (f.n || 0) && i < 10; i++) dc.push(['DEL', 'ofuq:sc:' + rid + ':' + pid + ':' + f.sid + ':' + i]); });
      dc.push(['HDEL', 'ofuq:sub:' + rid, pid], ['HDEL', 'ofuq:subk:' + pid, rid], ['DECRBY', 'ofuq:subbytes', dl]);
      await pipe(dc);
      return send(res, 200, { ok: true });
    }
    const base = 'ofuq:sc:' + rid + ':' + pid + ':' + sid + ':';
    const n = parseInt(b.n, 10);
    if (!(n >= 1 && n <= MAXN)) return send(res, 400, { error: 'n' });
    if (b.a === 'chunk') {
      const i = parseInt(b.i, 10), d = b.d;
      if (!(i >= 0 && i < n) || typeof d !== 'string' || !d.length || d.length > CH || !B64RE.test(d)) return send(res, 400, { error: 'chunk' });
      await pipe([['SET', base + i, d, 'EX', 86400]]);
      return send(res, 200, { ok: true });
    }
    if (b.a === 'commit') {
      const mime = String(b.mime || '');
      const size = Number(b.size);
      if (MIMES.indexOf(mime) < 0 || !(size > 0 && size <= MAXRAW)) return send(res, 400, { error: 'file' });
      const name = String(b.name || 'file').replace(/[\u0000-\u001f<>"\\/]/g, '').slice(0, 80) || 'file';
      const fslot = parseInt(b.f || '0', 10);
      if (!(fslot >= 0 && fslot < MAXF)) return send(res, 400, { error: 'f' });
      const keys = []; for (let i = 0; i < n; i++) keys.push(base + i);
      const lens = (await pipe(keys.map((k) => ['STRLEN', k]))).map((x) => Number(x.result) || 0);
      if (lens.some((l) => l === 0)) return send(res, 400, { error: 'missing' });
      const total = lens.reduce((s, l) => s + l, 0);
      if (total > MAXLEN) { await pipe(keys.map((k) => ['DEL', k])); return send(res, 413, { error: 'big' }); }
      const r = await pipe([['GET', 'ofuq:subbytes'], ['HGET', 'ofuq:sub:' + rid, pid], ['HGET', 'ofuq:subk:' + pid, rid]]);
      let old = null; try { old = JSON.parse(r[1].result); } catch (e) { }
      const oldFs = filesOf(old), cur = Number(r[0].result || 0), oldLen = oldFs.reduce((s, f) => s + (f.len || 0), 0);
      if (mime === 'application/pdf' && fslot !== 0) { await pipe(keys.map((k) => ['DEL', k])); return send(res, 400, { error: 'pdf' }); }
      if (fslot > 0 && oldFs.length && oldFs[0].mime === 'application/pdf') { await pipe(keys.map((k) => ['DEL', k])); return send(res, 400, { error: 'pdf' }); }
      if (fslot > 0 && oldFs.length !== fslot) { await pipe(keys.map((k) => ['DEL', k])); return send(res, 400, { error: 'order' }); }
      const hh = /^(d[0-9a-f]{64}|s[0-9a-f]{32})$/.test(String(b.h || '')) ? String(b.h) : '';
      const nf = { sid, n, len: total, name, mime, size }; if (hh) nf.h = hh;
      const kk0 = String(b.k || ''), kk = (kk0.length >= 300 && kk0.length <= 14000 && /^[A-Za-z0-9+/=]+$/.test(kk0)) ? kk0 : '';
      let ka = []; try { const x = JSON.parse(r[2].result); if (Array.isArray(x)) ka = x.map((v) => (typeof v === 'string' ? v : '')); } catch (e) { }
      if (fslot === 0) ka = [kk]; else { ka = ka.slice(0, fslot); while (ka.length < fslot) ka.push(''); ka.push(kk); }
      const newFs = fslot === 0 ? [nf] : oldFs.concat([nf]);
      const newLen = newFs.reduce((s, f) => s + (f.len || 0), 0);
      if (cur + newLen - oldLen > QUOTA) { await pipe(keys.map((k) => ['DEL', k])); return send(res, 507, { error: 'full' }); }
      const meta = { fs: newFs, len: newLen, name: newFs[0].name, mime: newFs[0].mime, size: newFs.reduce((s, f) => s + (f.size || 0), 0), upd: new Date().toISOString() };
      const cmds = keys.map((k) => ['PERSIST', k]);
      cmds.push(['HSET', 'ofuq:sub:' + rid, pid, JSON.stringify(meta)], ['SADD', 'ofuq:subrids', rid], ['INCRBY', 'ofuq:subbytes', newLen - oldLen]);
      if (ka.some((v) => v)) cmds.push(['HSET', 'ofuq:subk:' + pid, rid, JSON.stringify(ka)]); else cmds.push(['HDEL', 'ofuq:subk:' + pid, rid]);
      if (fslot === 0) oldFs.forEach((f) => { if (f.sid && f.sid !== sid) for (let i = 0; i < (f.n || 0) && i < 10; i++) cmds.push(['DEL', 'ofuq:sc:' + rid + ':' + pid + ':' + f.sid + ':' + i]); });
      await pipe(cmds);
      return send(res, 200, { ok: true, meta });
    }
    return send(res, 400, { error: 'a' });
  } catch (e) { return send(res, 500, { error: 'server' }); }
};
