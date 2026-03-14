const http = require('http');
const { readFileSync, readFile } = require('fs');
const { join, extname, sep } = require('path');
const { WebSocketServer } = require('ws');
const crypto = require('crypto');

const PORT = parseInt(process.argv.find((_, i, a) => a[i-1] === '--port') || '9444');
const TRUST_PROXY = process.argv.includes('--trust-proxy');
const STATIC = process.argv.includes('--static');
const rooms = new Map();
const ipCount = new Map();

const MAX_MSG_SIZE = 1024 * 1024;
const MAX_ROOMS_PER_IP = 5;
const SEC_HEADERS = {'X-Content-Type-Options':'nosniff','X-Frame-Options':'DENY'};
const TYPES = {'.html':'text/html','.css':'text/css','.js':'text/javascript','.png':'image/png','.json':'application/json','.ico':'image/x-icon'};

// ── HTTP + static files (--static mode) ──
var appHtml, ROOT;
if (STATIC) {
  ROOT = join(__dirname, '..');
  appHtml = readFileSync(join(ROOT, 'pwa/app.html'), 'utf8');
  if (process.env.RELAY_URL) {
    var ro = new URL(process.env.RELAY_URL);
    appHtml = appHtml.replace("'wss://relay.arnon.app/ws'", "'" + process.env.RELAY_URL + "'");
    appHtml = appHtml.replace('connect-src wss://relay.arnon.app', 'connect-src ' + ro.protocol + '//' + ro.host);
  } else {
    appHtml = appHtml.replace("'wss://relay.arnon.app/ws'", "(location.protocol==='https:'?'wss:':'ws:')+'//'+location.host+'/ws'");
    appHtml = appHtml.replace('connect-src wss://relay.arnon.app', 'connect-src ws: wss:');
  }
}

var server = STATIC ? http.createServer(function(req, res) {
  var url = req.url.split('?')[0];
  if (url === '/') url = '/index.html';
  if (url === '/pwa/app.html') { res.writeHead(200, Object.assign({'Content-Type':'text/html'}, SEC_HEADERS)); return res.end(appHtml); }
  var file = join(ROOT, url);
  if (!file.startsWith(ROOT + sep)) { res.writeHead(403); return res.end(); }
  readFile(file, function(err, data) {
    if (err) { res.writeHead(404); return res.end('Not found'); }
    res.writeHead(200, Object.assign({'Content-Type': TYPES[extname(file)] || 'application/octet-stream'}, SEC_HEADERS));
    res.end(data);
  });
}) : http.createServer(function(_, res) { res.writeHead(426); res.end(); });

// ── WebSocket relay ──
const wss = new WebSocketServer({ server: server, path: STATIC ? '/ws' : undefined, maxPayload: MAX_MSG_SIZE });

wss.on('connection', function(ws, req) {
  var ip = TRUST_PROXY ? (req.headers['x-forwarded-for'] || '').split(',')[0].trim() || req.socket.remoteAddress : req.socket.remoteAddress;
  var room = null;

  ws.on('message', function(raw) {
    if (raw.length > MAX_MSG_SIZE) return;
    var m;
    try { m = JSON.parse(raw); } catch(e) { return; }

    if (m.type === 'create') {
      var count = ipCount.get(ip) || 0;
      if (count >= MAX_ROOMS_PER_IP) { ws.send(JSON.stringify({ type: 'error', msg: 'rate_limited' })); return; }
      var id = crypto.randomBytes(12).toString('hex');
      var ttl = Math.min(Math.max(parseInt(m.ttl) || 0, 0), 3600);
      var r = { peers: new Set([ws]), created: Date.now(), ttl: ttl, ip: ip };
      if (ttl > 0) r.timer = setTimeout(function() { destroyRoom(id); }, ttl * 1000);
      rooms.set(id, r);
      room = id;
      ipCount.set(ip, count + 1);
      ws.send(JSON.stringify({ type: 'created', room: id, ttl: ttl }));
    }
    else if (m.type === 'join') {
      if (!m.room || !rooms.has(m.room)) return ws.send(JSON.stringify({ type: 'error', msg: 'not_found' }));
      var r = rooms.get(m.room);
      if (r.peers.size >= 2) return ws.send(JSON.stringify({ type: 'error', msg: 'full' }));
      r.peers.add(ws);
      room = m.room;
      ws.send(JSON.stringify({ type: 'joined', ttl: r.ttl, elapsed: Math.floor((Date.now() - r.created) / 1000) }));
      r.peers.forEach(function(p) { if (p !== ws && p.readyState === 1) p.send(JSON.stringify({ type: 'peer_joined', ttl: r.ttl, elapsed: Math.floor((Date.now() - r.created) / 1000) })); });
    }
    else if (m.type === 'key' || m.type === 'msg' || m.type === 'voice') {
      if (!room || !rooms.has(room)) return;
      rooms.get(room).peers.forEach(function(p) { if (p !== ws && p.readyState === 1) p.send(raw); });
    }
  });

  ws.on('close', function() {
    if (!room || !rooms.has(room)) return;
    var r = rooms.get(room);
    r.peers.delete(ws);
    r.peers.forEach(function(p) { if (p.readyState === 1) p.send(JSON.stringify({ type: 'peer_left' })); });
    if (r.peers.size === 0) destroyRoom(room);
  });
});

function destroyRoom(id) {
  if (!rooms.has(id)) return;
  var r = rooms.get(id);
  if (r.timer) clearTimeout(r.timer);
  var count = ipCount.get(r.ip) || 1;
  if (count <= 1) ipCount.delete(r.ip); else ipCount.set(r.ip, count - 1);
  r.peers.forEach(function(p) {
    if (p.readyState === 1) { p.send(JSON.stringify({ type: 'destroyed' })); p.close(); }
  });
  rooms.delete(id);
}

setInterval(function() {
  rooms.forEach(function(r, id) {
    r.peers.forEach(function(ws) { if (ws.readyState !== 1) r.peers.delete(ws); });
    if (r.peers.size === 0) destroyRoom(id);
  });
}, 60000);

server.listen(PORT, function() { console.log('[arnon] :' + PORT + (STATIC ? ' (static+relay)' : ' (relay only)')); });
