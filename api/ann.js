// شريط الإعلانات (قراءة عامة فقط)
module.exports = async function (req, res) {
  const url = process.env.KV_REST_API_URL || process.env.UPSTASH_REDIS_REST_URL;
  const token = process.env.KV_REST_API_TOKEN || process.env.UPSTASH_REDIS_REST_TOKEN;
  res.setHeader('Cache-Control', 'no-store');
  res.setHeader('Content-Type', 'application/json; charset=utf-8');
  const empty = '{"items":[]}';
  if (!url || !token) { res.statusCode = 200; res.end(empty); return; }
  try {
    const r = await fetch(url + '/get/ofuq:ann', { headers: { Authorization: 'Bearer ' + token } });
    const j = await r.json();
    let a = null; try { a = j.result ? JSON.parse(j.result) : null; } catch (e) { }
    const today = new Date(Date.now() + 3 * 3600e3).toISOString().slice(0, 10);
    const items = ((a && Array.isArray(a.items)) ? a.items : []).filter((x) => x && typeof x.t === 'string' && x.t && (!x.u || x.u >= today)).slice(0, 8);
    res.statusCode = 200;
    res.end(JSON.stringify({ items }));
  } catch (e) {
    res.statusCode = 200;
    res.end(empty);
  }
};
