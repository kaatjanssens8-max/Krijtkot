// Krijtkot-server: serveert de pagina en geeft berichten door binnen een kot.
// Geen extra pakketten nodig. Starten: node server.js  (Node 18 of nieuwer)
const http = require('http'), fs = require('fs'), path = require('path'), crypto = require('crypto');
const PORT = process.env.PORT || 3000;
const PAGE = path.join(__dirname, 'public', 'index.html');
const MAX_ROOMS = 500, MAX_CLIENTS = 14, MAX_BODY = 8192, PER_SEC = 60;
const rooms = new Map(); // code -> Map(token -> {peer, res, n, t})

const send = (c, ev, data) => c.res.write(`event: ${ev}\ndata: ${JSON.stringify(data)}\n\n`);
const peers = room => { const list = [...room.values()].map(c => c.peer); for (const c of room.values()) send(c, 'peers', list); };

http.createServer((req, res) => {
  const url = req.url.split('?')[0];
  const end = (code, text = '') => { res.writeHead(code, { 'Content-Type': 'text/plain; charset=utf-8' }); res.end(text); };
  if (url === '/api/ping') return end(200, 'krijtkot');

  const m = /^\/api\/room\/([A-Z]{4})$/.exec(url);
  if (m && req.method === 'GET') {
    let room = rooms.get(m[1]);
    if (!room) { if (rooms.size >= MAX_ROOMS) return end(503, 'vol'); rooms.set(m[1], room = new Map()); }
    if (room.size >= MAX_CLIENTS) return end(503, 'vol');
    res.writeHead(200, { 'Content-Type': 'text/event-stream', 'Cache-Control': 'no-cache', 'X-Accel-Buffering': 'no' });
    const tok = crypto.randomUUID(), c = { peer: crypto.randomBytes(6).toString('hex'), res, n: 0, t: 0 };
    room.set(tok, c);
    send(c, 'you', { peer: c.peer, tok });
    peers(room);
    const beat = setInterval(() => res.write(': hartslag\n\n'), 20000);
    res.on('close', () => { clearInterval(beat); room.delete(tok); if (room.size) peers(room); else if (rooms.get(m[1]) === room) rooms.delete(m[1]); });
    return;
  }
  if (m && req.method === 'POST') {
    let body = '', big = false;
    req.on('data', d => { body += d; if (body.length > MAX_BODY && !big) { big = true; end(413); req.destroy(); } });
    req.on('end', () => {
      if (big) return;
      let msg; try { msg = JSON.parse(body); } catch { return end(400); }
      const room = rooms.get(m[1]), me = room && room.get(msg && msg.tok);
      if (!me) return end(403);
      const now = Date.now(); if (now - me.t > 1000) { me.t = now; me.n = 0; }
      if (++me.n > PER_SEC) return end(429);
      for (const c of room.values()) if (c !== me) send(c, 'm', { peer: me.peer, d: msg.d });
      end(204);
    });
    return;
  }
  if (req.method === 'GET' && (url === '/' || url === '/index.html')) {
    res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' });
    return fs.createReadStream(PAGE).pipe(res);
  }
  end(404, 'Niet gevonden');
}).listen(PORT, () => console.log('Krijtkot draait op http://localhost:' + PORT));
