import { createServer } from "http";
import { WebSocketServer, WebSocket } from "ws";

// Optional: Sleeping child phone ko FCM push se wake karne ke liye
let fcmMessaging = null;
try {
  const saJson = process.env.FIREBASE_SERVICE_ACCOUNT_JSON;
  if (saJson) {
    const admin = (await import("firebase-admin")).default;
    const creds = JSON.parse(saJson);
    if (!admin.apps.length) {
      admin.initializeApp({ credential: admin.credential.cert(creds) });
    }
    fcmMessaging = admin.messaging();
    console.log("[relay] Firebase Admin FCM enabled");
  } else {
    console.log("[relay] FIREBASE_SERVICE_ACCOUNT_JSON not set; running without FCM proxy");
  }
} catch (err) {
  console.warn("[relay] Firebase Admin skipped:", err.message);
}

const rooms = new Map();

function normalizeRoom(raw) {
  if (raw === null || raw === undefined) return "";
  return String(raw).trim();
}

function getRoom(roomId) {
  let r = rooms.get(roomId);
  if (!r) {
    r = {
      parents: new Set(),
      children: new Set(),
      neutral: new Set(),
      lastLocation: null,
      gallery: [],
      notifications: [],
      commandQueue: [],
      childLastSeen: 0,
      lastBattery: null,
    };
    rooms.set(roomId, r);
  }
  return r;
}

function sendJson(ws, event, data = {}) {
  if (ws && ws.readyState === WebSocket.OPEN) {
    ws.send(JSON.stringify({ event, data }));
  }
}

function getAllClients(room) {
  return new Set([...room.parents, ...room.children, ...room.neutral]);
}

function broadcastRoom(roomId, senderWs, event, data = {}) {
  const room = rooms.get(roomId);
  if (!room) return;
  const msg = JSON.stringify({ event, data });
  for (const client of getAllClients(room)) {
    if (client !== senderWs && client.readyState === WebSocket.OPEN) {
      client.send(msg);
    }
  }
}

function joinSocketToRoom(ws, roomId, role = null) {
  const clean = normalizeRoom(roomId);
  if (!clean) return null;
  const room = getRoom(clean);
  ws.rooms.add(clean);

  if (role === "parent") {
    room.parents.add(ws);
    room.children.delete(ws);
    room.neutral.delete(ws);
  } else if (role === "child") {
    room.children.add(ws);
    room.parents.delete(ws);
    room.neutral.delete(ws);
    room.childLastSeen = Date.now();
  } else {
    if (!room.parents.has(ws) && !room.children.has(ws)) {
      room.neutral.add(ws);
    }
  }
  return clean;
}

function resolveRoomIds(ws, data = {}) {
  const payload = data?.payload && typeof data.payload === "object" ? data.payload : {};
  const candidates = [
    data?.roomId,
    data?.token,
    data?.childToken,
    data?.authToken,
    data?.code,
    payload?.token,
    payload?.code,
  ]
    .map(normalizeRoom)
    .filter(Boolean);

  if (candidates.length > 0) return [...new Set(candidates)];
  return [...ws.rooms];
}

function replayQueueToChild(roomId, childWs) {
  const room = rooms.get(roomId);
  if (!room || room.commandQueue.length === 0) return;
  const queued = room.commandQueue.splice(0, room.commandQueue.length);
  for (const cmd of queued) {
    sendJson(childWs, "command", cmd);
  }
}

setInterval(() => {
  const now = Date.now();
  for (const [roomId, room] of rooms.entries()) {
    if (
      room.parents.size === 0 &&
      room.children.size === 0 &&
      room.neutral.size === 0 &&
      now - room.childLastSeen > 7_200_000
    ) {
      rooms.delete(roomId);
    }
  }
}, 300_000);

const httpServer = createServer((req, res) => {
  if (req.url === "/" || req.url === "/health") {
    res.writeHead(200, { "Content-Type": "application/json" });
    res.end(
      JSON.stringify({
        status: "ok",
        service: "GENIE Relay Server",
        protocol: "raw-ws",
        rooms: rooms.size,
        uptime: process.uptime(),
      })
    );
  } else {
    res.writeHead(404);
    res.end("Not found");
  }
});

const wss = new WebSocketServer({ server: httpServer });

const heartbeatTimer = setInterval(() => {
  for (const ws of wss.clients) {
    if (ws.isAlive === false) {
      ws.terminate();
      continue;
    }
    ws.isAlive = false;
    ws.ping();
  }
}, 25_000);

wss.on("close", () => clearInterval(heartbeatTimer));

const CHILD_TO_PARENT_EVENTS = new Set([
  "child:connected",
  "child:heartbeat",
  "child:status",
  "child:periodic_sync",
  "device:fcm_token",
  "child:sos",
  "panic_sos",
  "app_installed",
  "device_health",
  "call_blocked",
  "time_extension_request",
]);

wss.on("connection", (ws, req) => {
  ws.isAlive = true;
  ws.rooms = new Set();

  try {
    const url = new URL(req.url || "/", "http://localhost");
    const qRoom = url.searchParams.get("roomId") || url.searchParams.get("token");
    const qRole = url.searchParams.get("role");
    if (qRoom) joinSocketToRoom(ws, qRoom, qRole);
  } catch {}

  ws.on("pong", () => {
    ws.isAlive = true;
  });

  ws.on("message", async (raw, isBinary) => {
    ws.isAlive = true;

    // Raw binary audio / chunks relay
    if (isBinary) {
      for (const roomId of ws.rooms) {
        const room = rooms.get(roomId);
        if (!room) continue;
        for (const client of getAllClients(room)) {
          if (client !== ws && client.readyState === WebSocket.OPEN) {
            client.send(raw, { binary: true });
          }
        }
      }
      return;
    }

    let msg;
    try {
      msg = JSON.parse(raw.toString("utf8"));
    } catch {
      return;
    }

    const event = msg?.event;
    const data = msg?.data && typeof msg.data === "object" ? msg.data : {};
    if (!event) return;

    if (event === "ping") {
      sendJson(ws, "pong", { ts: Date.now() });
      return;
    }

    if (event === "join") {
      const targetRooms = resolveRoomIds(ws, data);
      for (const rid of targetRooms) {
        joinSocketToRoom(ws, rid, data.role || null);
      }
      return;
    }

    if (event === "child:join") {
      const code = normalizeRoom(data.code || data.token || data.roomId).toUpperCase();
      if (!code) {
        sendJson(ws, "child:join-error", { error: "No code" });
        return;
      }
      joinSocketToRoom(ws, code, "child");
      const room = getRoom(code);

      broadcastRoom(code, ws, "child:connected", { ...data, code, token: code });
      if (room.parents.size > 0 || room.neutral.size > 0) {
        sendJson(ws, "child:joined", { roomId: code, code, token: code });
      }
      replayQueueToChild(code, ws);
      return;
    }

    if (event === "parent:create" || event === "child:joined") {
      const code = normalizeRoom(data.code || data.token || data.roomId || [...ws.rooms][0]).toUpperCase();
      if (code) {
        joinSocketToRoom(ws, code, "parent");
        sendJson(ws, "parent:created", { code, roomId: code });
        broadcastRoom(code, ws, event, { ...data, code, token: code, roomId: code });
      }
      return;
    }

    if (event === "parent:sync") {
      const targetRooms = resolveRoomIds(ws, data);
      for (const rid of targetRooms) {
        joinSocketToRoom(ws, rid, "parent");
        const room = getRoom(rid);
        sendJson(ws, "parent:state", {
          roomId: rid,
          token: rid,
          childOnline: room.children.size > 0,
          childLastSeen: room.childLastSeen,
          lastLocation: room.lastLocation,
          gallery: room.gallery.slice(0, 50),
          notifications: room.notifications.slice(0, 50),
          pendingCommands: room.commandQueue.length,
          lastBattery: room.lastBattery,
        });
        if (room.children.size > 0) {
          sendJson(ws, "child:connected", { token: rid, code: rid });
          for (const childWs of room.children) {
            sendJson(childWs, "parent:sync", { token: rid });
          }
        }
      }
      return;
    }

    if (event === "parent:command") {
      const targetRooms = resolveRoomIds(ws, data);
      for (const rid of targetRooms) {
        joinSocketToRoom(ws, rid, "parent");
        const room = getRoom(rid);
        const cmd = {
          ...data,
          id: data.commandId || `${Date.now()}_${Math.random().toString(36).slice(2, 8)}`,
          commandId: data.commandId || `${Date.now()}_${Math.random().toString(36).slice(2, 8)}`,
          type: data.type || data.command,
          command: data.command || data.type,
          payload: data.payload || {},
          token: data.token || rid,
          ts: Date.now(),
        };

        let delivered = false;
        const targets = room.children.size > 0 ? room.children : room.neutral;
        for (const targetWs of targets) {
          if (targetWs !== ws && targetWs.readyState === WebSocket.OPEN) {
            sendJson(targetWs, "command", cmd);
            delivered = true;
          }
        }
        if (!delivered) {
          if (room.commandQueue.length >= 200) room.commandQueue.shift();
          room.commandQueue.push(cmd);
          sendJson(ws, "command:queued", { token: rid, pending: room.commandQueue.length });
        }
      }
      return;
    }

    if (event === "fcm:send_command") {
      if (fcmMessaging && data.targetToken && data.type) {
        try {
          await fcmMessaging.send({
            token: String(data.targetToken),
            data: {
              type: String(data.type),
              commandType: String(data.type),
              payload: JSON.stringify(data.payload || {}),
              timestamp: String(data.timestamp || Date.now()),
            },
            android: { priority: "high" },
          });
        } catch (err) {
          console.error("[relay] FCM send error:", err.message);
        }
      }
      return;
    }

    if (CHILD_TO_PARENT_EVENTS.has(event)) {
      const targetRooms = resolveRoomIds(ws, data);
      for (const rid of targetRooms) {
        joinSocketToRoom(ws, rid, "child");
        const room = getRoom(rid);
        if (typeof data.battery === "number") {
          room.lastBattery = { battery: data.battery, ts: Date.now() };
        }
        broadcastRoom(rid, ws, event, { ...data, token: data.token || rid });
        if (event === "child:connected" || event === "child:heartbeat") {
          replayQueueToChild(rid, ws);
        }
      }
      return;
    }

    if (event === "data") {
      const targetRooms = resolveRoomIds(ws, data);
      const dataType = data?.type;
      const payload = data?.payload && typeof data.payload === "object" ? data.payload : {};

      for (const rid of targetRooms) {
        if (!ws.rooms.has(rid)) joinSocketToRoom(ws, rid, null);
        const room = getRoom(rid);
        if (room.children.has(ws)) room.childLastSeen = Date.now();

        if (dataType === "location") room.lastLocation = { ...payload, ts: Date.now() };
        else if (dataType === "gallery") {
          room.gallery.unshift({ ...payload, ts: Date.now() });
          if (room.gallery.length > 50) room.gallery = room.gallery.slice(0, 50);
        } else if (dataType === "notification") {
          room.notifications.unshift({ ...payload, ts: Date.now() });
          if (room.notifications.length > 50) room.notifications = room.notifications.slice(0, 50);
        } else if (dataType === "battery") {
          room.lastBattery = { ...payload, ts: Date.now() };
        }

        broadcastRoom(rid, ws, "data", { ...data, token: data.token || rid });
      }
    }
  });

  ws.on("close", () => {
    for (const rid of ws.rooms) {
      const room = rooms.get(rid);
      if (!room) continue;
      const wasChild = room.children.delete(ws);
      room.parents.delete(ws);
      room.neutral.delete(ws);
      if (wasChild) {
        room.childLastSeen = Date.now();
        broadcastRoom(rid, ws, "presence", { role: "child", online: false, token: rid, ts: Date.now() });
      }
    }
  });
});

const PORT = process.env.PORT || 8080;
httpServer.listen(PORT, () => console.log(`[relay] GENIE Raw-WS Relay Server on port ${PORT}`));

process.on("SIGTERM", () => {
  wss.close();
  httpServer.close(() => process.exit(0));
});
process.on("SIGINT", () => {
  wss.close();
  httpServer.close(() => process.exit(0));
});
