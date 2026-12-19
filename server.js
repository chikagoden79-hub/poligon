// Сервер «Полигона» для Render: раздаёт игру и работает сервером комнат (WebSocket, /ws).
const http = require('http'), fs = require('fs'), path = require('path'), zlib = require('zlib'), crypto = require('crypto');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 3000;
const html = fs.readFileSync(path.join(__dirname, 'index.html'));
const gz = zlib.gzipSync(html, { level: 9 });
const etag = '"' + crypto.createHash('md5').update(html).digest('hex') + '"';

const server = http.createServer((req, res) => {
  const u = (req.url || '/').split('?')[0];
  if (u === '/health') { res.writeHead(200, { 'Content-Type': 'text/plain' }); res.end('ok'); return; }
  if (u === '/' || u.endsWith('.html')) {
    if (req.headers['if-none-match'] === etag) { res.writeHead(304); res.end(); return; }
    const useGz = /\bgzip\b/.test(req.headers['accept-encoding'] || '');
    const h = { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-cache', 'ETag': etag, 'Vary': 'Accept-Encoding' };
    if (useGz) h['Content-Encoding'] = 'gzip';
    res.writeHead(200, h); res.end(useGz ? gz : html); return;
  }
  res.writeHead(404, { 'Content-Type': 'text/plain' }); res.end('not found');
});

// ---- комнаты: простая рассылка по темам (как MQTT, только своё) ----
const wss = new WebSocketServer({ server, path: '/ws', maxPayload: 64 * 1024 });
const topics = new Map(); // тема -> Set<ws>
const PREFIX = 'poligon-vk3/';

function unsub(ws, t) {
  ws.subs.delete(t);
  const s = topics.get(t);
  if (s) { s.delete(ws); if (!s.size) topics.delete(t); }
}

wss.on('connection', ws => {
  ws.subs = new Set(); ws.alive = true; ws.tokens = 400;
  ws.on('pong', () => { ws.alive = true; });
  ws.on('error', () => {});
  ws.on('message', (data, isBinary) => {
    ws.alive = true;
    if (isBinary || --ws.tokens < 0) return;
    let m; try { m = JSON.parse(data.toString()); } catch (_) { return; }
    if (!m || m.a === 'k') return;
    const t = m.t;
    if (typeof t !== 'string' || t.length > 80 || !t.startsWith(PREFIX)) return;
    if (m.a === 's') {
      if (ws.subs.size >= 16) return;
      ws.subs.add(t);
      let s = topics.get(t); if (!s) { s = new Set(); topics.set(t, s); }
      s.add(ws);
    } else if (m.a === 'u') {
      unsub(ws, t);
    } else if (m.a === 'p') {
      const s = topics.get(t); if (!s || typeof m.x !== 'string') return;
      const out = JSON.stringify({ t, x: m.x });
      for (const c of s) if (c !== ws && c.readyState === 1) c.send(out);
    }
  });
  ws.on('close', () => { for (const t of [...ws.subs]) unsub(ws, t); });
});

// лимит сообщений (восстанавливается) и проверка, что клиент жив
setInterval(() => { for (const ws of wss.clients) ws.tokens = Math.min(400, ws.tokens + 250); }, 1000);
setInterval(() => {
  for (const ws of wss.clients) {
    if (!ws.alive) { ws.terminate(); continue; }
    ws.alive = false; try { ws.ping(); } catch (_) {}
  }
}, 30000);

server.listen(PORT, () => console.log('Полигон: сервер запущен на порту ' + PORT));
