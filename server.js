const express = require("express");
const http = require("http");
const path = require("path");
const { WebSocketServer } = require("ws");

const app = express();
const server = http.createServer(app);
const wss = new WebSocketServer({ server });
const rooms = new Map();

// Serve static files
app.use(express.static(__dirname));

/**
 * Remove a WebSocket from a room and clean up empty rooms
 */
function removeSocketFromRoom(socket, roomId) {
  if (!roomId) return;
  const room = rooms.get(roomId);
  if (!room) return;
  room.delete(socket);
  if (room.size === 0) {
    rooms.delete(roomId);
  }
}

/**
 * Route GET requests to index.html
 */
app.get("/", (req, res) => {
  res.sendFile(path.join(__dirname, "index.html"));
});

/**
 * Broadcast a message to all sockets in a room, optionally excluding sender
 */
function broadcastToRoom(roomId, sender, payload, includeSender = false) {
  const room = rooms.get(roomId);
  if (!room) return;
  room.forEach((socket) => {
    if (includeSender || socket !== sender) {
      try {
        socket.send(JSON.stringify(payload));
      } catch (error) {
        console.warn("Failed to send message to socket:", error.message);
      }
    }
  });
}

/**
 * Send a message to a specific socket
 */
function sendToSocket(socket, payload) {
  try {
    if (socket && socket.readyState === 1) {
      socket.send(JSON.stringify(payload));
    }
  } catch (error) {
    console.warn("Failed to send message to socket:", error.message);
  }
}

/**
 * WebSocket Connection Handler
 */
wss.on("connection", (socket) => {
  console.log("New WebSocket connection");
  socket.roomId = null;
  socket.isAlive = true;

  /**
   * Handle incoming messages
   */
  socket.on("message", (raw) => {
    try {
      const data = JSON.parse(raw.toString());

      // Handle join room request
      if (data.type === "join") {
        const roomId = String(data.roomId || "").trim();
        if (!roomId || !/^\d{4}$/.test(roomId)) {
          console.warn("Invalid room ID format:", roomId);
          return;
        }

        // Remove from previous room if connected
        if (socket.roomId && socket.roomId !== roomId) {
          removeSocketFromRoom(socket, socket.roomId);
        }

        // Get or create room
        let room = rooms.get(roomId);
        if (!room) {
          room = new Set();
          rooms.set(roomId, room);
          console.log(`Created new room: ${roomId}`);
        }

        // Add socket to room
        room.add(socket);
        socket.roomId = roomId;
        console.log(`Socket joined room ${roomId}. Room size: ${room.size}`);

        // Notify both peers when room has exactly 2 sockets
        if (room.size === 2) {
          console.log(`Room ${roomId} is ready (2 peers connected)`);
          broadcastToRoom(roomId, null, { type: "room-ready", roomId }, true);
          broadcastToRoom(
            roomId,
            null,
            { type: "peer-joined", roomId },
            true
          );
        }
        return;
      }

      // Route all other messages through the room (device-independent)
      if (data.roomId) {
        const room = rooms.get(data.roomId);
        if (!room) {
          console.warn(`Room not found: ${data.roomId}`);
          return;
        }

        // Broadcast signaling messages to peers
        broadcastToRoom(data.roomId, socket, data);
      }
    } catch (error) {
      console.error("Error processing message:", error.message);
      // Keep signaling lightweight - don't crash on malformed messages
    }
  });

  /**
   * Handle socket close
   */
  socket.on("close", () => {
    console.log(`Socket disconnected from room: ${socket.roomId}`);
    removeSocketFromRoom(socket, socket.roomId);
    socket.roomId = null;
  });

  /**
   * Handle socket errors
   */
  socket.on("error", (error) => {
    console.error("WebSocket error:", error.message);
  });
});

/**
 * Keep-alive mechanism to detect stale connections
 */
const keepAliveInterval = setInterval(() => {
  wss.clients.forEach((socket) => {
    if (socket.isAlive === false) {
      socket.terminate();
      removeSocketFromRoom(socket, socket.roomId);
      return;
    }
    socket.isAlive = false;
    socket.ping();
  });
}, 30000); // Check every 30 seconds

wss.on("close", () => {
  clearInterval(keepAliveInterval);
});

/**
 * Handle ping/pong for keep-alive
 */
wss.on("connection", (socket) => {
  socket.on("pong", () => {
    socket.isAlive = true;
  });
});

/**
 * Start the server
 */
server.listen(3000, () => {
  console.log("WebRTC File-Sharing Server running at http://localhost:3000");
  console.log(
    "Signaling server ready for WebRTC peer connections (LAN + Internet)"
  );
});