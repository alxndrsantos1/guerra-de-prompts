// Guerra de Prompts — servidor de tempo real (sem dependências).
// O painel central envia o estado do jogo; as equipes enviam sua "presença"
// (progresso e acertos). Tudo é repassado por Server-Sent Events.
const http = require("http");
const fs = require("fs");
const path = require("path");

const PORT = process.env.PORT || 3000;
const INDEX = fs.readFileSync(path.join(__dirname, "public", "index.html"));

const clients = new Map();   // peer -> res (conexão SSE)
const presences = new Map(); // peer -> objeto de presença
let lastMsg = null;          // último estado enviado pelo painel

const validPeer = p => typeof p === "string" && /^[a-z0-9]{4,20}$/.test(p);
const send = (res, ev, data) => res.write(`event: ${ev}\ndata: ${JSON.stringify(data)}\n\n`);

let peersTimer = null;
function broadcastPeers() {
  if (peersTimer) return;
  peersTimer = setTimeout(() => {
    peersTimer = null;
    const list = [...clients.keys()].map(peer => ({ peer, presence: presences.get(peer) || {} }));
    for (const res of clients.values()) send(res, "peers", list);
  }, 50);
}

function readBody(req, cb) {
  let size = 0, chunks = [];
  req.on("data", c => { size += c.length; if (size > 16384) req.destroy(); else chunks.push(c); });
  req.on("end", () => { try { cb(JSON.parse(Buffer.concat(chunks).toString("utf8"))); } catch { cb(null); } });
}

const server = http.createServer((req, res) => {
  const url = new URL(req.url, "http://x");

  if (req.method === "GET" && (url.pathname === "/" || url.pathname === "/index.html")) {
    res.writeHead(200, { "content-type": "text/html; charset=utf-8", "cache-control": "no-cache" });
    return res.end(INDEX);
  }
  if (req.method === "GET" && url.pathname === "/healthz") { res.writeHead(200); return res.end("ok"); }

  if (req.method === "GET" && url.pathname === "/events") {
    const peer = url.searchParams.get("peer");
    if (!validPeer(peer)) { res.writeHead(400); return res.end(); }
    res.writeHead(200, {
      "content-type": "text/event-stream", "cache-control": "no-cache, no-transform",
      connection: "keep-alive", "x-accel-buffering": "no"
    });
    res.write("retry: 1500\n\n");
    const old = clients.get(peer); if (old && old !== res) old.end();
    clients.set(peer, res);
    if (lastMsg) send(res, "msg", lastMsg);
    broadcastPeers();
    req.on("close", () => {
      if (clients.get(peer) === res) { clients.delete(peer); presences.delete(peer); broadcastPeers(); }
    });
    return;
  }

  if (req.method === "POST" && url.pathname === "/emit") {
    return readBody(req, b => {
      if (!b || !validPeer(b.peer) || typeof b.topic !== "string") { res.writeHead(400); return res.end(); }
      const msg = { topic: b.topic, data: b.data, peer: b.peer };
      if (b.topic === "state") lastMsg = msg;
      for (const r of clients.values()) send(r, "msg", msg);
      res.writeHead(204); res.end();
    });
  }

  if (req.method === "POST" && url.pathname === "/presence") {
    return readBody(req, b => {
      if (!b || !validPeer(b.peer) || typeof b.presence !== "object" || !b.presence) { res.writeHead(400); return res.end(); }
      presences.set(b.peer, b.presence);
      if (clients.has(b.peer)) broadcastPeers();
      res.writeHead(204); res.end();
    });
  }

  res.writeHead(404); res.end("não encontrado");
});

// mantém as conexões SSE vivas através de proxies
setInterval(() => { for (const r of clients.values()) r.write(": ping\n\n"); }, 20000);

server.listen(PORT, () => console.log(`Guerra de Prompts em http://localhost:${PORT}`));
