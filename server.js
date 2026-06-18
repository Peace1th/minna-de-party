const express = require('express');
const { WebSocketServer } = require('ws');
const http = require('http');
const path = require('path');
const os = require('os');
const QRCode = require('qrcode');

const app = express();
const server = http.createServer(app);
const wss = new WebSocketServer({ server });

app.use(express.static(path.join(__dirname, 'public')));

// QR code endpoint
app.get('/qr', async (req, res) => {
  const url = req.query.url;
  try {
    const svg = await QRCode.toString(url, { type: 'svg', width: 200, margin: 1, color: { dark:'#ffffff', light:'#00000000' } });
    res.type('image/svg+xml').send(svg);
  } catch { res.status(500).send(''); }
});

// Get local IP
app.get('/localip', (req, res) => {
  res.json({ ip: getLocalIP(), port: PORT });
});

// ── ROOM MANAGEMENT ──────────────────────────────────────────────
const rooms = new Map();
let nextConnId = 1;

function genRoomCode() {
  let code;
  do { code = String(Math.floor(1000 + Math.random() * 9000)); } while (rooms.has(code));
  return code;
}

function getLocalIP() {
  const nets = os.networkInterfaces();
  for (const name of Object.keys(nets)) {
    for (const net of nets[name]) {
      if (net.family === 'IPv4' && !net.internal) return net.address;
    }
  }
  return 'localhost';
}

function send(ws, msg) {
  if (ws && ws.readyState === 1) ws.send(JSON.stringify(msg));
}

function broadcastRoom(room, msg, exclude = null) {
  const d = JSON.stringify(msg);
  if (room.host && room.host !== exclude && room.host.readyState === 1) room.host.send(d);
  room.players.forEach(pw => { if (pw !== exclude && pw.readyState === 1) pw.send(d); });
}

// ── WEBSOCKET HANDLER ─────────────────────────────────────────────
wss.on('connection', (ws, req) => {
  ws._id = nextConnId++;
  ws._room = null;
  ws._role = null;
  ws._pid = null;
  ws._name = 'プレイヤー';

  ws.on('message', (raw) => {
    let msg;
    try { msg = JSON.parse(raw); } catch { return; }

    switch (msg.type) {

      case 'host:create': {
        const code = genRoomCode();
        const room = {
          code, host: ws,
          players: new Map(), // pid → ws
          playerMeta: new Map(), // pid → {name, avatar, color}
          gameState: { phase: 'lobby' }
        };
        rooms.set(code, room);
        ws._room = room; ws._role = 'host';
        send(ws, { type: 'host:created', code, ip: getLocalIP(), port: PORT });
        break;
      }

      case 'player:join': {
        const room = rooms.get(msg.code);
        if (!room) { send(ws, { type: 'error', msg: 'ルームが見つかりません' }); return; }
        if (room.players.size >= 4) { send(ws, { type: 'error', msg: '満員です（最大4人）' }); return; }
        ws._room = room; ws._role = 'player';
        ws._pid = ws._id;
        ws._name = (msg.name || 'プレイヤー').slice(0, 8);
        const colorIdx = room.players.size;
        room.players.set(ws._pid, ws);
        room.playerMeta.set(ws._pid, { name: ws._name, colorIdx, avatar: msg.avatar || '⭐' });
        send(ws, { type: 'player:joined', pid: ws._pid, colorIdx, playerCount: room.players.size });
        // Notify host
        const meta = [...room.playerMeta.values()];
        send(room.host, { type: 'room:players', players: [...room.playerMeta.entries()].map(([pid, m]) => ({ pid, ...m })) });
        // Send current game state to new player
        send(ws, { type: 'game:state', state: room.gameState });
        break;
      }

      case 'player:rename': {
        if (!ws._room || ws._role !== 'player') return;
        ws._name = (msg.name || 'プレイヤー').slice(0, 8);
        ws._room.playerMeta.get(ws._pid)?.['name']; // update
        if (ws._room.playerMeta.has(ws._pid)) ws._room.playerMeta.get(ws._pid).name = ws._name;
        const meta2 = [...ws._room.playerMeta.entries()].map(([pid, m]) => ({ pid, ...m }));
        send(ws._room.host, { type: 'room:players', players: meta2 });
        break;
      }

      case 'player:input': {
        if (!ws._room || ws._role !== 'player') return;
        send(ws._room.host, { type: 'player:input', pid: ws._pid, input: msg.input, data: msg.data || null });
        break;
      }

      case 'player:reaction': {
        if (!ws._room) return;
        broadcastRoom(ws._room, { type: 'reaction', pid: ws._pid, name: ws._name, emoji: msg.emoji }, ws);
        break;
      }

      case 'host:broadcast': {
        if (!ws._room || ws._role !== 'host') return;
        ws._room.gameState = msg.state || ws._room.gameState;
        ws._room.players.forEach(pw => send(pw, { type: 'game:state', state: msg.state }));
        break;
      }

      case 'host:feedback': {
        // Send feedback to specific player
        if (!ws._room || ws._role !== 'host') return;
        const pw = ws._room.players.get(msg.pid);
        if (pw) send(pw, { type: 'feedback', event: msg.event, data: msg.data });
        break;
      }

      case 'ping': send(ws, { type: 'pong' }); break;
    }
  });

  ws.on('close', () => {
    if (!ws._room) return;
    const room = ws._room;
    if (ws._role === 'host') {
      broadcastRoom(room, { type: 'host:left' });
      rooms.delete(room.code);
    } else {
      room.players.delete(ws._pid);
      room.playerMeta.delete(ws._pid);
      const meta = [...room.playerMeta.entries()].map(([pid, m]) => ({ pid, ...m }));
      send(room.host, { type: 'room:players', players: meta });
      send(room.host, { type: 'player:left', pid: ws._pid });
    }
  });

  ws.on('error', () => {});
});

// ── STARTUP ───────────────────────────────────────────────────────
const PORT = process.env.PORT || 3000;
server.listen(PORT, () => {
  const ip = getLocalIP();
  console.log('\n╔══════════════════════════════════════════════╗');
  console.log('║   🎮  みんなでパーティ！v2.0  サーバー起動！   ║');
  console.log('╠══════════════════════════════════════════════╣');
  console.log(`║  📺  ゲーム画面  http://localhost:${PORT}       ║`);
  console.log(`║  📱  コントローラー接続先:                    ║`);
  console.log(`║      http://${ip}:${PORT}/controller.html     ║`);
  console.log('║  ℹ️   同じWiFi内のデバイスから上記URLへ接続！ ║');
  console.log('╚══════════════════════════════════════════════╝\n');
});
