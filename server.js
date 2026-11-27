const express = require('express');
const http = require('http');
const { Server } = require('socket.io');
const cors = require('cors');

const app = express();
app.use(cors());

const server = http.createServer(app);
const io = new Server(server, {
  cors: {
    origin: '*',
    methods: ['GET', 'POST']
  }
});

const rooms = new Map();

app.get('/', (req, res) => {
  res.send('ARENA Socket Server calisiyor.');
});

io.on('connection', (socket) => {
  socket.on('create-room', ({ roomCode, roomData, player }) => {
    const code = (roomCode || Math.random().toString(36).substring(2, 7)).toUpperCase();
    const room = {
      code,
      hostId: socket.id,
      settings: roomData || { mode: '3v3', map: 'classic', isPublic: true },
      players: [
        {
          id: socket.id,
          name: player?.name || 'Oyuncu',
          team: player?.team || 'red',
          posRole: player?.posRole || 'AUTO',
          avatar: player?.avatar || '1'
        }
      ]
    };
    rooms.set(code, room);
    socket.join(code);
    socket.emit('room-joined', room);
    io.emit('public-rooms-update', getPublicRooms());
  });

  socket.on('join-room', ({ roomCode, player }) => {
    const code = (roomCode || '').trim().toUpperCase();
    const room = rooms.get(code);
    if (!room) {
      socket.emit('room-error', 'Bu kodla acik bir oda bulunamadi.');
      return;
    }

    const newPlayer = {
      id: socket.id,
      name: player?.name || 'Misafir',
      team: player?.team || 'blue',
      posRole: player?.posRole || 'AUTO',
      avatar: player?.avatar || '2'
    };

    room.players = room.players.filter((p) => p.id !== socket.id);
    room.players.push(newPlayer);
    socket.join(code);

    io.to(code).emit('room-updated', room);
    socket.emit('room-joined', room);
    io.emit('public-rooms-update', getPublicRooms());
  });

  socket.on('player-input', ({ roomCode, input, state }) => {
    if (!roomCode) return;
    socket.to(roomCode).emit('remote-player-state', {
      playerId: socket.id,
      input,
      state
    });
  });

  socket.on('chat-message', ({ roomCode, sender, text }) => {
    if (!roomCode || !text) return;
    io.to(roomCode).emit('chat-message', {
      sender,
      text,
      time: Date.now()
    });
  });

  socket.on('disconnect', () => {
    for (const [code, room] of rooms.entries()) {
      const beforeCount = room.players.length;
      room.players = room.players.filter((p) => p.id !== socket.id);
      if (room.players.length !== beforeCount) {
        if (room.players.length === 0) {
          rooms.delete(code);
        } else {
          if (room.hostId === socket.id) {
            room.hostId = room.players[0].id;
          }
          io.to(code).emit('room-updated', room);
        }
        io.emit('public-rooms-update', getPublicRooms());
      }
    }
  });
});

function getPublicRooms() {
  const list = [];
  for (const room of rooms.values()) {
    if (room.settings?.isPublic !== false) {
      list.push({
        code: room.code,
        mode: room.settings?.mode || '3v3',
        map: room.settings?.map || 'classic',
        playerCount: room.players.length
      });
    }
  }
  return list;
}

const PORT = process.env.PORT || 3000;
server.listen(PORT, () => {
  console.log(`Server listening on port ${PORT}`);
});