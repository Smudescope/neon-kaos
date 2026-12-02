// Neon Kaos relay: players meet in rooms with a 4-letter code.
// The room creator is the host (id 1). Clients only talk to the host; the host can talk to anyone.
// Binary frames: [int32 little-endian peer id][game data]
//   client -> server: id is ignored, the data goes to the host
//   host   -> server: id = target (0 = all clients, -n = all clients except n, n = that client)
//   server -> anyone: id = sender
// Text frames (JSON) are control messages: create, join, joined, peer_join, peer_leave, error.
// The same server also serves the game itself (the "public" folder), so one link is all you need.
const http = require("http");
const fs = require("fs");
const path = require("path");
const { WebSocketServer } = require("ws");

const PORT = process.env.PORT || 8080;
const MAX_PLAYERS = 4;
const LETTERS = "ABCDEFGHJKLMNPQRSTUVWXYZ"; // no I/O to avoid mix-ups
const rooms = new Map(); // code -> { peers: Map(id -> ws), next: 2 }

const PUBLIC = path.join(__dirname, "public");
const TYPES = { ".html": "text/html; charset=utf-8", ".js": "text/javascript", ".wasm": "application/wasm",
  ".pck": "application/octet-stream", ".png": "image/png", ".ico": "image/x-icon", ".json": "application/json" };

const server = http.createServer((req, res) => {
  let p = decodeURIComponent((req.url || "/").split("?")[0]);
  if (p === "/") p = "/index.html";
  if (p === "/health") {
    res.writeHead(200, { "content-type": "text/plain" });
    return res.end(`Neon Kaos relay OK - ${rooms.size} rooms\n`);
  }
  const file = path.normalize(path.join(PUBLIC, p));
  if (!file.startsWith(PUBLIC)) { res.writeHead(403); return res.end(); }
  const headers = { "content-type": TYPES[path.extname(file)] || "application/octet-stream",
    "cache-control": p.endsWith(".html") ? "no-cache" : "public, max-age=300" };
  // big files are stored gzipped (index.wasm.gz) - the browser unpacks them itself
  if (!fs.existsSync(file) && fs.existsSync(file + ".gz")) {
    headers["content-encoding"] = "gzip";
    res.writeHead(200, headers);
    return fs.createReadStream(file + ".gz").pipe(res);
  }
  fs.stat(file, (err, st) => {
    if (err || !st.isFile()) { res.writeHead(404); return res.end("Not found"); }
    headers["content-length"] = st.size;
    res.writeHead(200, headers);
    fs.createReadStream(file).pipe(res);
  });
});
const wss = new WebSocketServer({ server, maxPayload: 1 << 20 });

function newCode() {
  for (;;) {
    let c = "";
    for (let i = 0; i < 4; i++) c += LETTERS[Math.floor(Math.random() * LETTERS.length)];
    if (!rooms.has(c)) return c;
  }
}

function send(ws, obj) {
  if (ws.readyState === 1) ws.send(JSON.stringify(obj));
}

function forward(to, fromId, data) {
  if (to.readyState !== 1) return;
  const out = Buffer.allocUnsafe(data.length);
  data.copy(out);
  out.writeInt32LE(fromId, 0);
  to.send(out, { binary: true });
}

wss.on("connection", (ws) => {
  ws.alive = true;
  ws.on("pong", () => (ws.alive = true));

  ws.on("message", (data, isBinary) => {
    if (!isBinary) {
      let m;
      try { m = JSON.parse(data.toString()); } catch { return; }
      if (ws.room) return; // already in a room
      if (m.t === "create") {
        const code = newCode();
        const room = { peers: new Map([[1, ws]]), next: 2 };
        rooms.set(code, room);
        ws.room = code; ws.pid = 1;
        send(ws, { t: "joined", id: 1, room: code });
      } else if (m.t === "join") {
        const code = String(m.room || "").toUpperCase().trim();
        const room = rooms.get(code);
        if (!room) return send(ws, { t: "error", msg: "No room with code " + code });
        if (room.peers.size >= MAX_PLAYERS) return send(ws, { t: "error", msg: "Room " + code + " is full" });
        const id = room.next++;
        room.peers.set(id, ws);
        ws.room = code; ws.pid = id;
        send(ws, { t: "joined", id, room: code });
        send(room.peers.get(1), { t: "peer_join", id });
      }
      return;
    }
    const room = rooms.get(ws.room);
    if (!room || data.length < 4) return;
    if (ws.pid !== 1) {
      const host = room.peers.get(1);
      if (host) forward(host, ws.pid, data);
      return;
    }
    const target = data.readInt32LE(0);
    for (const [id, peer] of room.peers) {
      if (id === 1) continue;
      if (target === 0 || (target > 0 && id === target) || (target < 0 && id !== -target)) forward(peer, 1, data);
    }
  });

  ws.on("close", () => {
    const room = rooms.get(ws.room);
    if (!room) return;
    room.peers.delete(ws.pid);
    if (ws.pid === 1) {
      for (const peer of room.peers.values()) peer.close(4000, "host left");
      rooms.delete(ws.room);
    } else {
      const host = room.peers.get(1);
      if (host) send(host, { t: "peer_leave", id: ws.pid });
    }
  });
});

// keep connections alive through proxies and drop dead ones
setInterval(() => {
  for (const ws of wss.clients) {
    if (!ws.alive) { ws.terminate(); continue; }
    ws.alive = false;
    ws.ping();
  }
}, 20000);

server.listen(PORT, () => console.log("Neon Kaos relay listening on " + PORT));
