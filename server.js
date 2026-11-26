// This file is a separate Node.js server, not an RPG Maker plugin.
(() => {
  if (typeof require !== 'function') {
    console.error('Local co-op server must be started with Node.js (node server.js). Do not add server.js to RPG Maker Plugin Manager.');
    return;
  }

/**
 * Local Co-op Multiplayer Server for RPG Maker MZ (Phase 2)
 * Designed for offline hotspot / local Wi-Fi or cloud deployment.
 * Zero external dependencies (uses Node.js native http + crypto).
 *
 * Supported Co-op Features:
 *   1. Room Lobby & Matchmaking (Host creates, up to 4 players join).
 *   2. Real-Time Map Movement Synchronization with Direction & Smooth Stepping.
 *   3. Shared Party Health System (HP, MHP, MP, MMP, KO state).
 *   4. Sang Hendrix ARPG Attack & Animation Synchronization on Map.
 *   5. Real-Time Enemy Event Damage, HP Sync, & Erase/Defeat Relay.
 *   6. Synchronized Turn-Based Battle Triggers (Shared 4-Slot Party).
 *   7. Auto-migration of Host if original Host disconnects.
 *
 * Usage:
 *   node server.js
 *   (or specify port: PORT=8080 node server.js)
 */

const http = require('http');
const crypto = require('crypto');
const os = require('os');

const PORT = process.env.PORT || 8080;

// Rooms storage: roomId -> { id, hostId, status, players: Map<clientId, playerObj>, battleState }
const rooms = new Map();
// Sockets mapping: clientId -> { socket, roomId, clientId, name }
const clients = new Map();

let clientCounter = 1;

function generateRoomId() {
  let id;
  do {
    id = Math.floor(1000 + Math.random() * 9000).toString();
  } while (rooms.has(id));
  return id;
}

// Minimal RFC 6455 WebSocket Frame Decoder / Encoder
function encodeFrame(data) {
  const payload = Buffer.from(typeof data === 'string' ? data : JSON.stringify(data), 'utf8');
  const length = payload.length;
  let header;

  if (length <= 125) {
    header = Buffer.from([0x81, length]);
  } else if (length <= 65535) {
    header = Buffer.alloc(4);
    header[0] = 0x81;
    header[1] = 126;
    header.writeUInt16BE(length, 2);
  } else {
    header = Buffer.alloc(10);
    header[0] = 0x81;
    header[1] = 127;
    header.writeBigUInt64BE(BigInt(length), 2);
  }
  return Buffer.concat([header, payload]);
}

function sendPacket(socket, payload) {
  if (socket && !socket.destroyed && socket.writable) {
    try {
      socket.write(encodeFrame(payload));
    } catch (err) {
      // Socket error handled in close
    }
  }
}

function broadcastRoom(roomId, payload, excludeClientId = null) {
  const room = rooms.get(roomId);
  if (!room) return;
  for (const [cId, pData] of room.players.entries()) {
    if (excludeClientId && cId === excludeClientId) continue;
    const client = clients.get(cId);
    if (client && client.socket) {
      sendPacket(client.socket, payload);
    }
  }
}

function broadcastRoomMap(roomId, mapId, payload, excludeClientId = null) {
  const room = rooms.get(roomId);
  if (!room) return;
  for (const [cId, pData] of room.players.entries()) {
    if (excludeClientId && cId === excludeClientId) continue;
    // Only skip if the peer is confirmed to be on a different non-zero map
    if (mapId && pData.mapId && pData.mapId !== mapId) continue;
    const client = clients.get(cId);
    if (client && client.socket) {
      sendPacket(client.socket, payload);
    }
  }
}

function getRoomPublicState(room) {
  return {
    type: 'room_state',
    roomId: room.id,
    hostId: room.hostId,
    status: room.status,
    players: Array.from(room.players.values()).map(p => ({
      clientId: p.clientId,
      name: p.name,
      isHost: p.clientId === room.hostId,
      ready: p.ready,
      characterName: p.characterName,
      characterIndex: p.characterIndex,
      hp: p.hp || 1,
      mhp: p.mhp || 1,
      mp: p.mp || 0,
      mmp: p.mmp || 0,
      isDead: !!p.isDead
    }))
  };
}

const server = http.createServer((req, res) => {
  res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' });
  res.end(`
    <h2>RPG Maker MZ Local Co-op Server (Phase 2 Active)</h2>
    <p>Status: <strong>Online</strong></p>
    <p>Active Rooms: ${rooms.size}</p>
    <p>Connected Players: ${clients.size}</p>
    <p>Features: Map Movement Sync, Overhead & HUD Health Sync, Sang Hendrix ARPG Attack Sync, Enemy HP Sync, Turn-Based Encounter Relay</p>
  `);
});

server.on('upgrade', (req, socket, head) => {
  const key = req.headers['sec-websocket-key'];
  if (!key) {
    socket.destroy();
    return;
  }

  const acceptKey = crypto.createHash('sha1')
    .update(key + '258EAFA5-E914-47DA-95CA-C5AB0DC85B11')
    .digest('base64');

  const headers = [
    'HTTP/1.1 101 Switching Protocols',
    'Upgrade: websocket',
    'Connection: Upgrade',
    'Sec-WebSocket-Accept: ' + acceptKey
  ];
  socket.write(headers.join('\r\n') + '\r\n\r\n');

  const clientId = 'p_' + (clientCounter++) + '_' + Date.now().toString(36);
  const clientInfo = {
    socket,
    clientId,
    roomId: null,
    name: 'Player ' + (clientCounter - 1)
  };
  clients.set(clientId, clientInfo);

  // Send initial handshake
  sendPacket(socket, { type: 'connected', clientId });

  let bufferQueue = Buffer.alloc(0);

  socket.on('data', chunk => {
    bufferQueue = Buffer.concat([bufferQueue, chunk]);

    while (bufferQueue.length >= 2) {
      const firstByte = bufferQueue[0];
      const secondByte = bufferQueue[1];

      const opcode = firstByte & 0x0f;
      const isMasked = (secondByte & 0x80) !== 0;
      let payloadLength = secondByte & 0x7f;
      let headerLength = 2;

      if (payloadLength === 126) {
        if (bufferQueue.length < 4) break;
        payloadLength = bufferQueue.readUInt16BE(2);
        headerLength = 4;
      } else if (payloadLength === 127) {
        if (bufferQueue.length < 10) break;
        payloadLength = Number(bufferQueue.readBigUInt64BE(2));
        headerLength = 10;
      }

      const maskLength = isMasked ? 4 : 0;
      const totalFrameSize = headerLength + maskLength + payloadLength;
      if (bufferQueue.length < totalFrameSize) break;

      let mask = null;
      if (isMasked) {
        mask = bufferQueue.subarray(headerLength, headerLength + 4);
      }

      const payload = Buffer.alloc(payloadLength);
      const payloadStart = headerLength + maskLength;
      bufferQueue.copy(payload, 0, payloadStart, payloadStart + payloadLength);

      // Advance queue buffer
      bufferQueue = bufferQueue.subarray(totalFrameSize);

      if (opcode === 0x08) {
        // Close frame
        socket.end();
        return;
      }

      if (opcode === 0x09) {
        // Ping -> respond with Pong
        socket.write(Buffer.from([0x8a, 0x00]));
        continue;
      }

      if (isMasked && mask) {
        for (let i = 0; i < payload.length; i++) {
          payload[i] ^= mask[i % 4];
        }
      }

      try {
        const text = payload.toString('utf8');
        const msg = JSON.parse(text);
        handleMessage(clientInfo, msg);
      } catch (err) {
        console.error('Frame decode/parse error:', err.message);
      }
    }
  });

  socket.on('close', () => {
    handleDisconnect(clientInfo);
  });

  socket.on('error', () => {
    socket.destroy();
  });
});

function handleMessage(client, msg) {
  if (!msg || !msg.type) return;

  switch (msg.type) {
    case 'create_room': {
      const roomId = generateRoomId();
      const playerName = msg.name || client.name;
      client.name = playerName;
      client.roomId = roomId;

      const room = {
        id: roomId,
        hostId: client.clientId,
        status: 'lobby',
        players: new Map()
      };

      room.players.set(client.clientId, {
        clientId: client.clientId,
        name: playerName,
        ready: true, // host is auto-ready
        characterName: msg.characterName || '',
        characterIndex: msg.characterIndex || 0,
        hp: msg.hp || 100,
        mhp: msg.mhp || 100,
        mp: msg.mp || 0,
        mmp: msg.mmp || 0,
        isDead: false,
        mapId: 0,
        x: 0,
        y: 0,
        direction: 2
      });

      rooms.set(roomId, room);
      console.log(`[ROOM ${roomId}] Created by ${playerName} (${client.clientId})`);

      sendPacket(client.socket, {
        type: 'room_created',
        roomId,
        hostId: client.clientId,
        isHost: true
      });
      broadcastRoom(roomId, getRoomPublicState(room));
      break;
    }

    case 'join_room': {
      const roomId = (msg.roomId || '').toString().trim();
      const room = rooms.get(roomId);

      if (!room) {
        sendPacket(client.socket, { type: 'error', message: 'Room not found.' });
        return;
      }
      if (room.players.size >= 4) {
        sendPacket(client.socket, { type: 'error', message: 'Room is full (max 4 players).' });
        return;
      }
      if (room.status === 'playing') {
        sendPacket(client.socket, { type: 'error', message: 'Game has already started.' });
        return;
      }

      const playerName = msg.name || client.name;
      client.name = playerName;
      client.roomId = roomId;

      room.players.set(client.clientId, {
        clientId: client.clientId,
        name: playerName,
        ready: false,
        characterName: msg.characterName || '',
        characterIndex: msg.characterIndex || 0,
        hp: msg.hp || 100,
        mhp: msg.mhp || 100,
        mp: msg.mp || 0,
        mmp: msg.mmp || 0,
        isDead: false,
        mapId: 0,
        x: 0,
        y: 0,
        direction: 2
      });

      console.log(`[ROOM ${roomId}] ${playerName} joined (${room.players.size}/4)`);

      sendPacket(client.socket, {
        type: 'room_joined',
        roomId,
        hostId: room.hostId,
        isHost: false
      });
      broadcastRoom(roomId, getRoomPublicState(room));
      break;
    }

    case 'toggle_ready': {
      const room = rooms.get(client.roomId);
      if (!room) return;
      const player = room.players.get(client.clientId);
      if (player && client.clientId !== room.hostId) {
        player.ready = !player.ready;
        broadcastRoom(room.id, getRoomPublicState(room));
      }
      break;
    }

    case 'start_game': {
      const room = rooms.get(client.roomId);
      if (!room) return;
      if (room.hostId !== client.clientId) {
        sendPacket(client.socket, { type: 'error', message: 'Only host can start the game.' });
        return;
      }

      room.status = 'playing';
      console.log(`[ROOM ${room.id}] Host launched game!`);
      broadcastRoom(room.id, {
        type: 'game_start',
        roomId: room.id,
        hostId: room.hostId,
        mapId: msg.mapId || 1,
        x: msg.x !== undefined ? msg.x : 0,
        y: msg.y !== undefined ? msg.y : 0,
        party: Array.from(room.players.values()).map(p => ({
          clientId: p.clientId,
          name: p.name,
          characterName: p.characterName,
          characterIndex: p.characterIndex,
          hp: p.hp,
          mhp: p.mhp,
          mp: p.mp,
          mmp: p.mmp
        }))
      });
      break;
    }

    case 'sync_move': {
      const room = rooms.get(client.roomId);
      if (!room || room.status !== 'playing') return;

      const player = room.players.get(client.clientId);
      if (player) {
        player.mapId = msg.mapId;
        player.x = msg.x;
        player.y = msg.y;
        player.direction = msg.direction;
        player.isMoving = msg.isMoving;
        player.characterName = msg.characterName || player.characterName;
        player.characterIndex = msg.characterIndex !== undefined ? msg.characterIndex : player.characterIndex;
      }

      // Relay to other players on the same map
      broadcastRoomMap(room.id, msg.mapId, {
        type: 'peer_move',
        clientId: client.clientId,
        name: client.name,
        mapId: msg.mapId,
        x: msg.x,
        y: msg.y,
        direction: msg.direction,
        isMoving: msg.isMoving,
        characterName: msg.characterName,
        characterIndex: msg.characterIndex
      }, client.clientId);
      break;
    }

    case 'sync_health': {
      const room = rooms.get(client.roomId);
      if (!room) return;
      const player = room.players.get(client.clientId);
      if (player) {
        player.hp = typeof msg.hp === 'number' ? msg.hp : player.hp;
        player.mhp = typeof msg.mhp === 'number' ? msg.mhp : player.mhp;
        player.mp = typeof msg.mp === 'number' ? msg.mp : player.mp;
        player.mmp = typeof msg.mmp === 'number' ? msg.mmp : player.mmp;
        player.isDead = !!msg.isDead;
      }

      // Broadcast health update to all room members
      broadcastRoom(room.id, {
        type: 'peer_health',
        clientId: client.clientId,
        name: client.name,
        hp: player ? player.hp : msg.hp,
        mhp: player ? player.mhp : msg.mhp,
        mp: player ? player.mp : msg.mp,
        mmp: player ? player.mmp : msg.mmp,
        isDead: player ? player.isDead : !!msg.isDead
      }, client.clientId);
      break;
    }

    case 'arpg_attack': {
      const room = rooms.get(client.roomId);
      if (!room || room.status !== 'playing') return;

      // Relay ARPG attack animation & direction to peers on the same map
      broadcastRoomMap(room.id, msg.mapId, {
        type: 'peer_arpg_attack',
        clientId: client.clientId,
        name: client.name,
        mapId: msg.mapId,
        skillId: msg.skillId || 1,
        animationId: msg.animationId || 0,
        direction: msg.direction || 2,
        x: msg.x,
        y: msg.y,
        actionType: msg.actionType || 'weapon'
      }, client.clientId);
      break;
    }

    case 'arpg_enemy_damage': {
      const room = rooms.get(client.roomId);
      if (!room || room.status !== 'playing') return;

      // Relay enemy damage / defeat to all peers on the map
      broadcastRoomMap(room.id, msg.mapId, {
        type: 'peer_arpg_enemy_damage',
        clientId: client.clientId,
        mapId: msg.mapId,
        eventId: msg.eventId,
        damage: msg.damage,
        currentHp: msg.currentHp,
        maxHp: msg.maxHp,
        isDead: !!msg.isDead,
        animationId: msg.animationId || 0
      });
      break;
    }

    case 'trigger_battle': {
      const room = rooms.get(client.roomId);
      if (!room || room.status !== 'playing') return;

      console.log(`[ROOM ${room.id}] Battle triggered! Troop ID: ${msg.troopId} by ${client.name}`);

      // Broadcast battle start to EVERY player in the room so all enter Scene_Battle
      broadcastRoom(room.id, {
        type: 'battle_start',
        initiatorId: client.clientId,
        initiatorName: client.name,
        troopId: msg.troopId || 1,
        canEscape: msg.canEscape !== false,
        canLose: !!msg.canLose,
        eventId: msg.eventId || 0,
        mapId: msg.mapId || 0
      });
      break;
    }

    case 'battle_action': {
      const room = rooms.get(client.roomId);
      if (!room) return;

      // Relay turn-based battle selection to other players
      broadcastRoom(room.id, {
        type: 'peer_battle_action',
        clientId: client.clientId,
        actorSlot: msg.actorSlot,
        action: msg.action
      }, client.clientId);
      break;
    }

    case 'sync_loot': {
      const room = rooms.get(client.roomId);
      if (!room || room.status !== 'playing') return;

      broadcastRoomMap(room.id, msg.mapId, {
        type: 'peer_gain_item',
        senderId: client.clientId,
        senderName: client.name,
        itemKind: msg.itemKind || 'item',
        itemId: msg.itemId,
        amount: msg.amount || 1
      }, client.clientId);
      break;
    }

    case 'battle_end': {
      const room = rooms.get(client.roomId);
      if (!room) return;

      console.log(`[ROOM ${room.id}] Battle concluded with result: ${msg.result}`);
      broadcastRoom(room.id, {
        type: 'peer_battle_end',
        result: msg.result, // 0: win, 1: escape, 2: lose
        eventId: msg.eventId || 0,
        mapId: msg.mapId || 0
      });
      break;
    }

    case 'leave_room': {
      handleDisconnect(client);
      break;
    }
  }
}

function handleDisconnect(client) {
  if (!client) return;
  const roomId = client.roomId;
  if (roomId && rooms.has(roomId)) {
    const room = rooms.get(roomId);
    room.players.delete(client.clientId);
    console.log(`[ROOM ${roomId}] ${client.name} left. Remaining: ${room.players.size}`);

    if (room.players.size === 0) {
      rooms.delete(roomId);
      console.log(`[ROOM ${roomId}] Closed (empty).`);
    } else {
      if (room.hostId === client.clientId) {
        // Elect new host
        const nextHostId = room.players.keys().next().value;
        room.hostId = nextHostId;
        const newHost = room.players.get(nextHostId);
        if (newHost) newHost.ready = true;
        console.log(`[ROOM ${roomId}] New Host elected: ${newHost ? newHost.name : nextHostId}`);
      }
      broadcastRoom(roomId, {
        type: 'peer_left',
        clientId: client.clientId,
        name: client.name
      });
      broadcastRoom(roomId, getRoomPublicState(room));
    }
  }
  clients.delete(client.clientId);
}

server.listen(PORT, '0.0.0.0', () => {
  console.log('========================================================');
  console.log(`RPG Maker MZ Co-op Server (Phase 2) listening on port ${PORT}`);
  console.log('Available Local Network IP addresses:');

  const interfaces = os.networkInterfaces();
  for (const name of Object.keys(interfaces)) {
    for (const iface of interfaces[name]) {
      if (iface.family === 'IPv4') {
        console.log(`  -> ${name}: ws://${iface.address}:${PORT}`);
      }
    }
  }
  console.log('--------------------------------------------------------');
  console.log('Android Hotspot default host address: ws://192.168.43.1:' + PORT);
  console.log('========================================================');
});

})();
