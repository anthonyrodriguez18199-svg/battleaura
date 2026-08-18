// server.js — Servidor de matchmaking + señalización WebRTC para Aura Battle
//
// Qué hace:
//  1. Recibe conexiones WebSocket de jugadores.
//  2. Empareja de a dos (matchmaking simple: cola FIFO).
//  3. Retransmite mensajes de señalización WebRTC (offer/answer/ice) entre
//     los dos jugadores emparejados, para que puedan armar la conexión
//     peer-to-peer (cámara a cámara) directamente entre sus navegadores.
//  4. Sincroniza el arranque de la ronda (30s) mandando el mismo timestamp
//     a ambos jugadores.
//  5. Relay del botón de "Reportar" (stub de moderación).
//
// Cómo correrlo:
//   npm install
//   node server.js
//   -> sirve en ws://localhost:8080 y los archivos estáticos de /public en
//      http://localhost:8080
//
// Para probarlo de verdad con dos personas necesitás desplegar esto en un
// host accesible por internet (Render, Railway, Fly.io, un VPS, etc.) y
// servir el HTML por HTTPS, porque getUserMedia (acceso a cámara) requiere
// contexto seguro (https o localhost).

const http = require('http');
const fs = require('fs');
const path = require('path');
const WebSocket = require('ws');

const PORT = process.env.PORT || 8080;
const PUBLIC_DIR = path.join(__dirname, 'public');

// --- servidor HTTP simple para los archivos estáticos ---
const server = http.createServer((req, res) => {
  let filePath = req.url === '/' ? '/aura-battle.html' : req.url;
  filePath = path.join(PUBLIC_DIR, filePath);

  if (!filePath.startsWith(PUBLIC_DIR)) {
    res.writeHead(403);
    return res.end('forbidden');
  }

  fs.readFile(filePath, (err, data) => {
    if (err) {
      res.writeHead(404);
      return res.end('not found');
    }
    const ext = path.extname(filePath);
    const type = { '.html': 'text/html', '.js': 'text/javascript', '.css': 'text/css' }[ext] || 'application/octet-stream';
    res.writeHead(200, { 'Content-Type': type });
    res.end(data);
  });
});

const wss = new WebSocket.Server({ server });

let waiting = null; // socket esperando rival
const rooms = new Map(); // ws -> { partner, roomId }

function send(ws, obj) {
  if (ws.readyState === WebSocket.OPEN) ws.send(JSON.stringify(obj));
}

function pair(a, b) {
  const roomId = Math.random().toString(36).slice(2, 9);
  rooms.set(a, { partner: b, roomId });
  rooms.set(b, { partner: a, roomId });
  // 'A' hace la offer WebRTC (rol determinístico para evitar glare)
  send(a, { type: 'matched', role: 'offerer', roomId });
  send(b, { type: 'matched', role: 'answerer', roomId });
}

wss.on('connection', (ws) => {
  if (waiting && waiting.readyState === WebSocket.OPEN) {
    const partner = waiting;
    waiting = null;
    pair(partner, ws);
  } else {
    waiting = ws;
    send(ws, { type: 'waiting' });
  }

  ws.on('message', (raw) => {
    let msg;
    try { msg = JSON.parse(raw); } catch { return; }

    const room = rooms.get(ws);
    if (!room) return;
    const { partner } = room;

    // Todo lo que no sea de control (offer/answer/ice/ready/start/tick/score/report)
    // simplemente se retransmite al rival tal cual.
    switch (msg.type) {
      case 'ready': {
        // ambos listos -> arrancar cuenta regresiva sincronizada
        room.ready = true;
        const other = rooms.get(partner);
        if (other && other.ready) {
          const startAt = Date.now() + 3200; // margen para la cuenta regresiva 3-2-1
          send(ws, { type: 'start', startAt });
          send(partner, { type: 'start', startAt });
        }
        break;
      }
      case 'offer':
      case 'answer':
      case 'ice':
      case 'tick':
      case 'score':
      case 'report':
      case 'leave':
        send(partner, msg);
        break;
      default:
        break;
    }
  });

  ws.on('close', () => {
    if (waiting === ws) waiting = null;
    const room = rooms.get(ws);
    if (room) {
      send(room.partner, { type: 'opponent-left' });
      rooms.delete(room.partner);
      rooms.delete(ws);
    }
  });
});

server.listen(PORT, () => {
  console.log(`Aura Battle escuchando en http://localhost:${PORT}`);
});
