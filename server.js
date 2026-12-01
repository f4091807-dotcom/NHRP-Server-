// NEW HORIZON RP online server.
// It passes messages between the owner's game and everyone else's, so players
// anywhere can meet without IP addresses. The game itself (accounts, money,
// rules) still runs on the owner's device.
//
// Settings (environment variables):
//   OWNER_KEY  a secret word only the owner knows. Needed to start the server.
//   PORT       set by the hosting company.

const http = require("http");
const { WebSocketServer, WebSocket } = require("ws");

const PORT = process.env.PORT || 10000;
const OWNER_KEY = (process.env.OWNER_KEY || "").trim();
const MAX_PLAYERS = 16; // including the owner
const MAX_MESSAGE = 256 * 1024;
const MAX_WAITING = 4 * 1024 * 1024; // unsent bytes before a slow phone is dropped
const BEAT_MS = 20000;
const MISSED_LIMIT = 4;

let owner = null; // the owner's connection
let ownerName = "";
let ownerVersion = "";
const players = new Map(); // id -> connection

const server = http.createServer((request, response) => {
  if (request.url.split("?")[0] === "/status") {
    response.writeHead(200, { "Content-Type": "application/json", "Cache-Control": "no-store" });
    response.end(JSON.stringify({
      online: owner !== null,
      players: owner ? players.size + 1 : 0,
      max: MAX_PLAYERS,
      owner: ownerName,
    }));
    return;
  }
  response.writeHead(200, { "Content-Type": "text/plain; charset=utf-8" });
  response.end("NEW HORIZON RP server is running.");
});

const sockets = new WebSocketServer({ server, maxPayload: MAX_MESSAGE, perMessageDeflate: false });

function send(socket, data) {
  if (!socket || socket.readyState !== WebSocket.OPEN) return;
  if (socket.bufferedAmount > MAX_WAITING) {
    socket.terminate();
    return;
  }
  socket.send(data);
}

function tell(socket, note) {
  send(socket, JSON.stringify(note));
}

function closeServer() {
  owner = null;
  ownerName = "";
  ownerVersion = "";
  for (const socket of players.values()) socket.close(4002, "The server closed.");
  players.clear();
}

function addOwner(socket, query) {
  if (OWNER_KEY && (query.get("key") || "").trim() !== OWNER_KEY) {
    socket.close(4001, "Wrong owner key.");
    return;
  }
  if (owner) {
    // With the right key the owner may restart a connection that got stuck.
    if (!OWNER_KEY) {
      socket.close(4006, "The server is already started.");
      return;
    }
    const old = owner;
    closeServer();
    old.close(4007, "The server was started on another device.");
  }
  owner = socket;
  ownerName = (query.get("name") || "").slice(0, 20);
  ownerVersion = query.get("v") || "";

  // From the owner: 4 bytes saying who it is for, then the message.
  // 0 means everyone, a negative number means everyone except that player.
  socket.on("message", (data, isBinary) => {
    if (owner !== socket) return;
    if (isBinary) {
      if (data.length <= 4) return;
      const target = data.readInt32LE(0);
      const message = data.subarray(4);
      if (target > 0) {
        send(players.get(target), message);
      } else {
        for (const [id, player] of players) {
          if (id !== -target) send(player, message);
        }
      }
      return;
    }
    const text = data.toString();
    if (!text.startsWith("{")) return; // keep-alive
    try {
      const player = players.get(JSON.parse(text).kick);
      if (player) player.close(4003, "Removed from the server.");
    } catch (error) {
      // not a note we understand
    }
  });
  socket.on("close", () => {
    if (owner === socket) closeServer();
  });
  tell(socket, { hosting: true });
  console.log("Server started by", ownerName);
}

function addPlayer(socket, query) {
  if (!owner) {
    socket.close(4004, "The server is not started yet. Ask the owner to start it.");
    return;
  }
  if ((query.get("v") || "") !== ownerVersion) {
    socket.close(4008, "Use the same game version as the owner: " + ownerVersion.slice(0, 20));
    return;
  }
  if (players.size >= MAX_PLAYERS - 1) {
    socket.close(4005, "The server is full.");
    return;
  }
  let id = 0;
  while (id < 2 || players.has(id)) id = Math.floor(Math.random() * 0x7fffffff);
  players.set(id, socket);

  socket.on("message", (data, isBinary) => {
    if (!isBinary || players.get(id) !== socket) return;
    const from = Buffer.alloc(4);
    from.writeInt32LE(id, 0);
    send(owner, Buffer.concat([from, data]));
  });
  socket.on("close", () => {
    if (players.get(id) !== socket) return;
    players.delete(id);
    tell(owner, { leave: id });
  });
  tell(socket, { id: id }); // the player first, so nothing arrives before it
  tell(owner, { join: id });
}

sockets.on("connection", (socket, request) => {
  const query = new URL(request.url, "http://localhost").searchParams;
  socket.missed = 0;
  socket.on("pong", () => { socket.missed = 0; });
  socket.on("message", () => { socket.missed = 0; });
  socket.on("error", () => {});
  if (query.get("role") === "host") addOwner(socket, query);
  else addPlayer(socket, query);
});

// Drops connections that stopped answering, and keeps the others awake.
setInterval(() => {
  for (const socket of sockets.clients) {
    if (socket.readyState !== WebSocket.OPEN) continue;
    if (socket.missed >= MISSED_LIMIT) {
      socket.terminate();
      continue;
    }
    socket.missed += 1;
    socket.ping();
    socket.send("ping");
  }
}, BEAT_MS);

server.listen(PORT, () => {
  console.log("NHRP server listening on port " + PORT);
  if (!OWNER_KEY) console.log("Warning: OWNER_KEY is not set, so anyone can start the server.");
});
