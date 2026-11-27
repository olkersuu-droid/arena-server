const express = require('express');
const http = require('http');
const { Server } = require('socket.io');
const cors = require('cors');

const app = express();
app.use(cors());

app.get('/', (req, res) => {
  res.send('Eyüp Baba Arena Sunucusu Aktif!');
});

const server = http.createServer(app);
const io = new Server(server, {
  cors: {
    origin: '*',
    methods: ['GET', 'POST']
  }
});

const rooms = new Map();

io.on('connection', (socket) => {
  socket.on('get_rooms', () => {
    const publicList = [];
    rooms.forEach((r) => {
      if (r.isPublic) {
        publicList.push({
          code: r.code,
          title: r.title,
          hasPassword: !!r.password,
          players: r.members.length,
          maxPlayers: r.maxPlayers,
          mapId: r.mapId
        });
      }
    });
    socket.emit('rooms_list', publicList);
  });

  socket.on('create_room', (roomData) => {
    if (!roomData || !roomData.code) return;
    socket.join(roomData.code);
    socket.data.roomCode = roomData.code;
    rooms.set(roomData.code, {
      ...roomData,
      hostSocketId: socket.id,
      members: roomData.members || []
    });
    io.emit('rooms_list', Array.from(rooms.values()).filter(r => r.isPublic));
  });

  socket.on('join_room', (payload) => {
    if (!payload || !payload.roomCode) return;
    const code = payload.roomCode.toUpperCase();
    const room = rooms.get(code);

    if (!room) {
      socket.emit('join_error', { message: 'Bu koda sahip aktif bir oda bulunamadı!' });
      return;
    }
    if (room.password && room.password !== payload.password) {
      socket.emit('join_error', { message: 'Hatalı oda şifresi!' });
      return;
    }

    socket.join(code);
    socket.data.roomCode = code;

    socket.emit('join_accepted', {
      code: room.code,
      title: room.title,
      locked: room.locked,
      timeLimitMin: room.timeLimitMin,
      scoreLimit: room.scoreLimit,
      mapId: room.mapId,
      isMatchActive: room.isMatchActive,
      members: room.members
    });

    socket.to(code).emit('room_sync', {
      type: 'LOBBY_JOIN_REQ',
      roomCode: code,
      senderTab: payload.senderTab,
      socketId: socket.id,
      name: payload.name,
      avatar: payload.avatar,
      role: payload.role
    });
  });

  socket.on('room_sync', (msg) => {
    if (!msg || !msg.roomCode) return;
    const room = rooms.get(msg.roomCode);
    if (room && msg.type === 'LOBBY_STATE_SYNC') {
      room.title = msg.title;
      room.locked = msg.locked;
      room.timeLimitMin = msg.timeLimitMin;
      room.scoreLimit = msg.scoreLimit;
      room.mapId = msg.mapId;
      room.isMatchActive = msg.isMatchActive;
      room.members = msg.members;
    }
    socket.to(msg.roomCode).emit('room_sync', msg);
  });

  socket.on('chat_message', (msg) => {
    if (!msg || !msg.roomCode) return;
    socket.to(msg.roomCode).emit('chat_message', msg);
  });

  socket.on('disconnect', () => {
    const code = socket.data.roomCode;
    if (!code || !rooms.has(code)) return;
    const room = rooms.get(code);
    if (room.hostSocketId === socket.id) {
      rooms.delete(code);
      io.to(code).emit('room_closed');
    }
  });
});

const PORT = process.env.PORT || 3000;
server.listen(PORT, () => {
  console.log(`Sunucu ${PORT} portunda çalışıyor`);
});
