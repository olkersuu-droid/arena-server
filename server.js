const express = require("express");
const http = require("http");
const { Server } = require("socket.io");
const cors = require("cors");

const app = express();
app.disable("x-powered-by");
app.use(cors({ origin: process.env.ALLOWED_ORIGIN ? process.env.ALLOWED_ORIGIN.split(",") : "*" }));
app.get("/", (_req, res) => res.status(200).send("Eyüp Baba Arena • Socket.IO server online"));
app.get("/health", (_req, res) => res.json({
  ok: true,
  service: "eyup-baba-arena",
  uptime: Math.round(process.uptime()),
  rooms: rooms.size,
  timestamp: new Date().toISOString()
}));

const server = http.createServer(app);
const io = new Server(server, {
  cors: {
    origin: process.env.ALLOWED_ORIGIN ? process.env.ALLOWED_ORIGIN.split(",") : "*",
    methods: ["GET", "POST"]
  },
  transports: ["websocket", "polling"],
  pingInterval: 25000,
  pingTimeout: 20000,
  maxHttpBufferSize: 1e6,
  connectTimeout: 20000
});

const rooms = new Map();
const ROOM_TTL_MS = 6 * 60 * 60 * 1000;
const MAX_ROOMS = 250;
const MAX_CHAT_LENGTH = 160;
const CODE_RE = /^#[A-Z0-9]{5,8}$/;
const cleanText = (value, max, fallback = "") =>
  String(value ?? "").replace(/[<>]/g, "").trim().slice(0, max) || fallback;
const intIn = (value, min, max, fallback) => {
  const n = Number.parseInt(value, 10);
  return Number.isFinite(n) ? Math.max(min, Math.min(max, n)) : fallback;
};
const safeMember = (m) => ({
  id: cleanText(m?.id, 80),
  name: cleanText(m?.name, 14, "Oyuncu"),
  team: ["red", "blue", "spec"].includes(m?.team) ? m.team : "spec",
  isAdmin: !!m?.isAdmin,
  isBot: !!m?.isBot,
  avatar: cleanText(m?.avatar, 4, "10"),
  role: ["AUTO", "GK", "DEF", "MID", "FWD"].includes(m?.role) ? m.role : "AUTO",
  ping: intIn(m?.ping, 0, 999, 0)
});
const publicRoom = (r) => ({
  code: r.code,
  title: r.title,
  hasPassword: !!r.password,
  players: r.members.filter(m => !m.isBot).length,
  maxPlayers: r.maxPlayers,
  mapId: r.mapId,
  isPublic: r.isPublic,
  locked: r.locked,
  isMatchActive: r.isMatchActive
});
function emitRooms() {
  const list = [...rooms.values()].filter(r => r.isPublic).map(publicRoom);
  io.emit("rooms_list", list);
}
function roomForSocket(socket) {
  const code = socket.data.roomCode;
  return code ? rooms.get(code) : null;
}
function leaveRoom(socket, reason = "left") {
  const code = socket.data.roomCode;
  if (!code) return;
  const room = rooms.get(code);
  socket.leave(code);
  socket.data.roomCode = null;
  socket.data.isHost = false;
  if (!room) return;
  room.members = room.members.filter(m => m.id !== socket.data.tabId);
  if (room.memberSockets) room.memberSockets.delete(socket.data.tabId);
  if (room.hostSocketId === socket.id) {
    // Host-authoritative physics currently lives in the host's browser.
    // Close the room cleanly rather than leave a broken, unplayable match.
    rooms.delete(code);
    io.to(code).emit("room_closed", { reason: "host_left" });
  } else {
    io.to(code).emit("room_sync", {
      type: "LOBBY_MEMBER_LEFT",
      roomCode: code,
      senderTab: "server",
      memberId: socket.data.tabId,
      reason
    });
  }
  emitRooms();
}
function sendJoinError(socket, message) {
  socket.emit("join_error", { message });
}

io.on("connection", (socket) => {
  socket.emit("server_info", { ok: true, online: true });

  socket.on("get_rooms", () => emitRooms());

  socket.on("create_room", (raw) => {
    if (!raw || typeof raw !== "object") return;
    if (rooms.size >= MAX_ROOMS) return sendJoinError(socket, "Sunucu oda kapasitesine ulaştı.");
    const code = cleanText(raw.code, 12).toUpperCase();
    if (!CODE_RE.test(code)) return sendJoinError(socket, "Geçersiz oda kodu.");
    if (rooms.has(code)) return sendJoinError(socket, "Bu oda kodu zaten kullanılıyor.");
    const members = Array.isArray(raw.members) ? raw.members.slice(0, 20).map(safeMember) : [];
    const host = members.find(m => m.isAdmin) || safeMember({
      id: cleanText(raw.hostTabId, 80, "host"), name: raw.hostName || "Oda Sahibi", isAdmin: true, team: "spec"
    });
    host.isAdmin = true;
    const hostTabId = host.id || "host";
    if (!members.some(m => m.id === hostTabId)) members.unshift(host);
    const room = {
      code,
      title: cleanText(raw.title, 28, "Arena Odası"),
      password: cleanText(raw.password, 32),
      maxPlayers: intIn(raw.maxPlayers, 2, 20, 12),
      isPublic: raw.isPublic !== false,
      locked: !!raw.locked,
      timeLimitMin: intIn(raw.timeLimitMin, 0, 30, 3),
      scoreLimit: intIn(raw.scoreLimit, 0, 99, 3),
      mapId: cleanText(raw.mapId, 20, "classic"),
      isMatchActive: false,
      members,
      memberSockets: new Map([[hostTabId, socket.id]]),
      hostTabId,
      hostSocketId: socket.id,
      createdAt: Date.now(),
      updatedAt: Date.now()
    };
    rooms.set(code, room);
    socket.join(code);
    socket.data.roomCode = code;
    socket.data.isHost = true;
    socket.data.tabId = hostTabId;
    socket.emit("room_created", { code });
    emitRooms();
  });

  socket.on("join_room", (payload) => {
    if (!payload || typeof payload !== "object") return;
    const code = cleanText(payload.roomCode, 12).toUpperCase();
    const room = rooms.get(code);
    if (!room) return sendJoinError(socket, "Bu koda sahip aktif bir oda bulunamadı.");
    if (room.locked) return sendJoinError(socket, "Oda şu anda kilitli.");
    if (room.password && room.password !== String(payload.password || "")) {
      return sendJoinError(socket, "Hatalı oda şifresi.");
    }
    if (room.members.filter(m => !m.isBot).length >= room.maxPlayers) {
      return sendJoinError(socket, "Oda dolu.");
    }
    if (socket.data.roomCode && socket.data.roomCode !== code) leaveRoom(socket, "switch");
    const tabId = cleanText(payload.senderTab, 80, socket.id);
    const member = safeMember({
      id: tabId,
      name: payload.name,
      avatar: payload.avatar,
      role: payload.role,
      team: "spec"
    });
    room.members = room.members.filter(m => m.id !== tabId);
    room.members.push(member);
    room.memberSockets.set(tabId, socket.id);
    room.updatedAt = Date.now();
    socket.join(code);
    socket.data.roomCode = code;
    socket.data.isHost = false;
    socket.data.tabId = tabId;
    socket.emit("join_accepted", {
      code: room.code,
      title: room.title,
      locked: room.locked,
      timeLimitMin: room.timeLimitMin,
      scoreLimit: room.scoreLimit,
      mapId: room.mapId,
      isMatchActive: room.isMatchActive,
      members: room.members
    });
    socket.to(code).emit("room_sync", {
      type: "LOBBY_JOIN_REQ",
      roomCode: code,
      senderTab: tabId,
      socketId: socket.id,
      name: member.name,
      avatar: member.avatar,
      role: member.role
    });
    emitRooms();
  });

  socket.on("room_sync", (msg) => {
    if (!msg || typeof msg !== "object") return;
    const room = roomForSocket(socket);
    if (!room || msg.roomCode !== room.code) return;
    const type = String(msg.type || "");
    room.updatedAt = Date.now();
    const hostOnly = new Set(["LOBBY_STATE_SYNC", "WORLD_SNAPSHOT", "ROOM_ANNOUNCE"]);
    const guestOnly = new Set(["REMOTE_INPUT", "LOBBY_JOIN_REQ", "LOBBY_TEAM_CHANGE_REQ"]);
    if (hostOnly.has(type) && !socket.data.isHost) return;
    if (guestOnly.has(type) && socket.data.isHost) return;
    if (type === "REMOTE_INPUT") {
      const k = msg.keys || {};
      msg.keys = {
        up: !!k.up, down: !!k.down, left: !!k.left, right: !!k.right, shoot: !!k.shoot
      };
    }
    if (type === "LOBBY_STATE_SYNC") {
      room.title = cleanText(msg.title, 28, room.title);
      room.locked = !!msg.locked;
      room.timeLimitMin = intIn(msg.timeLimitMin, 0, 30, room.timeLimitMin);
      room.scoreLimit = intIn(msg.scoreLimit, 0, 99, room.scoreLimit);
      room.mapId = cleanText(msg.mapId, 20, room.mapId);
      room.isMatchActive = !!msg.isMatchActive;
      if (Array.isArray(msg.members)) {
        const incoming = msg.members.slice(0, 20).map(safeMember);
        // Keep the real socket identity for connected humans; bots are client-simulated.
        room.members = incoming.filter(m => m.isBot || room.memberSockets.has(m.id));
        if (!room.members.some(m => m.id === room.hostTabId)) {
          room.members.unshift(safeMember({ id: room.hostTabId, name: "Oda Sahibi", isAdmin: true }));
        }
      }
      room.updatedAt = Date.now();
      emitRooms();
    }
    if (type === "LOBBY_MEMBER_LEFT" || type === "CHAT_MSG") return;
    const outbound = { ...msg, senderTab: msg.senderTab || socket.data.tabId, roomCode: room.code, ts: Date.now() };
    socket.to(room.code).emit("room_sync", outbound);
  });

  socket.on("chat_message", (msg) => {
    const room = roomForSocket(socket);
    if (!room || !msg || msg.roomCode !== room.code) return;
    const text = cleanText(msg.text, MAX_CHAT_LENGTH);
    if (!text) return;
    socket.to(room.code).emit("chat_message", {
      roomCode: room.code,
      senderId: socket.id,
      senderName: cleanText(msg.senderName, 14, "Oyuncu"),
      text
    });
  });

  socket.on("leave_room", () => leaveRoom(socket));
  socket.on("disconnect", () => leaveRoom(socket, "disconnect"));
});

setInterval(() => {
  const now = Date.now();
  for (const [code, room] of rooms) {
    if (now - room.updatedAt > ROOM_TTL_MS) {
      rooms.delete(code);
      io.to(code).emit("room_closed", { reason: "expired" });
    }
  }
  emitRooms();
}, 60_000).unref();

const PORT = process.env.PORT || 3000;
server.listen(PORT, "0.0.0.0", () => {
  console.log(`Eyüp Baba Arena Socket.IO listening on ${PORT}`);
});
