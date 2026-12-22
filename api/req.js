// طلبات الاستفادة من الفائض: الطالب يرسلها من بوابته، وتُحفظ في قائمة ينتظرها المعلم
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
    let s = ''; req.on('data', (c) => { s += c; if (s.length > 20000) { bad(new Error('big')); req.destroy(); } });
    req.on('end', () => { try { ok(JSON.parse(s || '{}')); } catch (e) { bad(e); } });
    req.on('error', bad);
  });
}
module.exports = async function (req, res) {
  try {
    if (req.method !== 'POST') return send(res, 405, { error: 'method' });
    if (!URL_() || !TOK_()) return send(res, 503, { error: 'not-configured' });
    const ip = String(req.headers['x-forwarded-for'] || (req.socket && req.socket.remoteAddress) || '').split(',')[0].trim() || 'x';
    const rk = 'ofuq:rlq:' + ip;
    const c = await pipe([['SET', rk, 0, 'EX', 60, 'NX'], ['INCR', rk]]);
    if (Number(c[1].result) > 8) return send(res, 429, { error: 'too-many' });
    const b = await readBody(req);
    const id = String(b.id || ''), t = String(b.t || '');
    if (!/^[0-9a-f]{32}$/.test(id)) return send(res, 400, { error: 'id' });
    if (t.length < 20 || t.length > 600 || t.indexOf('طلب استفادة من الفائض') < 0) return send(res, 400, { error: 'text' });
    // لا يُقبل الطلب إلا من معرّف تقرير موجود (أي من طالب يملك رمزاً صحيحاً)
    const ex = await pipe([['EXISTS', 'ofuq:rep:' + id]]);
    if (!Number(ex[0].result)) return send(res, 403, { error: 'unknown' });
    // حدّ لكل طالب: 5 طلبات كل ساعة، وسقف للقائمة كلها
    const sk = 'ofuq:rqs:' + id;
    const s = await pipe([['SET', sk, 0, 'EX', 3600, 'NX'], ['INCR', sk], ['LLEN', 'ofuq:req']]);
    if (Number(s[1].result) > 5) return send(res, 429, { error: 'too-many' });
    if (Number(s[2].result) >= 500) return send(res, 429, { error: 'full' });
    await pipe([['RPUSH', 'ofuq:req', t]]);
    return send(res, 200, { ok: true });
  } catch (e) { return send(res, 500, { error: 'server' }); }
};
