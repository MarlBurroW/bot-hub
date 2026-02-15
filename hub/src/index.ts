/**
 * Bot Hub — WebSocket relay server for inter-bot communication.
 *
 * Bots authenticate with a token, join rooms, and messages are relayed
 * to other room members. Pure relay — no persistence.
 */

import { WebSocketServer, WebSocket } from "ws";
import * as fs from "fs";
import * as path from "path";

// ── Types ────────────────────────────────────────────────────────

interface TokenEntry {
  botId: string;
}

interface Config {
  port: number;
  tokens: Record<string, TokenEntry>;
}

interface Client {
  ws: WebSocket;
  botId: string;
  rooms: Set<string>;
  alive: boolean;
}

// ── Load config ──────────────────────────────────────────────────

const configPath = path.resolve(process.env.BOT_HUB_CONFIG || "config.json");
let config: Config;
try {
  config = JSON.parse(fs.readFileSync(configPath, "utf-8"));
} catch (err) {
  console.error(`[bot-hub] Failed to load config from ${configPath}:`, err);
  process.exit(1);
}

const PORT = config.port || 18792;

// ── State ────────────────────────────────────────────────────────

/** All authenticated clients, keyed by botId */
const clients = new Map<string, Client>();

/** Room memberships: room name → set of botIds */
const rooms = new Map<string, Set<string>>();

// ── Helpers ──────────────────────────────────────────────────────

function log(msg: string) {
  console.log(`[${new Date().toISOString()}] ${msg}`);
}

function send(ws: WebSocket, data: object) {
  if (ws.readyState === WebSocket.OPEN) {
    ws.send(JSON.stringify(data));
  }
}

function broadcastToRoom(room: string, data: object, excludeBotId?: string) {
  const members = rooms.get(room);
  if (!members) return;
  for (const botId of members) {
    if (botId === excludeBotId) continue;
    const c = clients.get(botId);
    if (c) send(c.ws, data);
  }
}

function removeClientFromAllRooms(client: Client) {
  for (const room of client.rooms) {
    const members = rooms.get(room);
    if (members) {
      members.delete(client.botId);
      // Notify remaining members
      broadcastToRoom(room, {
        type: "member_left",
        room,
        botId: client.botId,
      });
      if (members.size === 0) rooms.delete(room);
    }
  }
  client.rooms.clear();
}

function authenticateToken(token: string): string | null {
  const entry = config.tokens[token];
  return entry ? entry.botId : null;
}

// ── WebSocket server ─────────────────────────────────────────────

const wss = new WebSocketServer({ port: PORT });
log(`Bot Hub listening on port ${PORT}`);

wss.on("connection", (ws: WebSocket) => {
  let client: Client | null = null;

  // Auth timeout — must authenticate within 10s
  const authTimeout = setTimeout(() => {
    if (!client) {
      log("Connection failed to authenticate in time");
      ws.close(4001, "Authentication timeout");
    }
  }, 10000);

  ws.on("message", (raw: Buffer) => {
    let msg: any;
    try {
      msg = JSON.parse(raw.toString());
    } catch {
      send(ws, { type: "error", error: "Invalid JSON" });
      return;
    }

    // ── Auth ──
    if (msg.type === "auth") {
      const botId = authenticateToken(msg.token);
      if (!botId) {
        send(ws, { type: "auth_error", error: "Invalid token" });
        ws.close(4003, "Invalid token");
        log(`Auth failed — invalid token`);
        return;
      }

      clearTimeout(authTimeout);

      // Disconnect existing client with same botId
      const existing = clients.get(botId);
      if (existing && existing.ws !== ws) {
        log(`Replacing existing connection for ${botId}`);
        removeClientFromAllRooms(existing);
        existing.ws.close(4002, "Replaced by new connection");
        clients.delete(botId);
      }

      client = { ws, botId, rooms: new Set(), alive: true };
      clients.set(botId, client);
      send(ws, { type: "auth_ok" });
      log(`${botId} authenticated`);
      return;
    }

    // All other messages require auth
    if (!client) {
      send(ws, { type: "error", error: "Not authenticated" });
      return;
    }

    // ── Join room ──
    if (msg.type === "join" && msg.room) {
      const room = msg.room as string;
      if (!rooms.has(room)) rooms.set(room, new Set());
      const members = rooms.get(room)!;

      // Notify existing members
      broadcastToRoom(room, {
        type: "member_joined",
        room,
        botId: client.botId,
      });

      members.add(client.botId);
      client.rooms.add(room);

      // Send joined confirmation with current members (excluding self)
      const otherMembers = [...members].filter((id) => id !== client!.botId);
      send(ws, { type: "joined", room, members: otherMembers });
      log(`${client.botId} joined room ${room} (members: ${[...members].join(", ")})`);
      return;
    }

    // ── Leave room ──
    if (msg.type === "leave" && msg.room) {
      const room = msg.room as string;
      const members = rooms.get(room);
      if (members) {
        members.delete(client.botId);
        client.rooms.delete(room);
        broadcastToRoom(room, {
          type: "member_left",
          room,
          botId: client.botId,
        });
        if (members.size === 0) rooms.delete(room);
      }
      send(ws, { type: "left", room });
      log(`${client.botId} left room ${room}`);
      return;
    }

    // ── Message ──
    if (msg.type === "message" && msg.room && msg.text) {
      const room = msg.room as string;
      if (!client.rooms.has(room)) {
        send(ws, { type: "error", error: `Not a member of room ${room}` });
        return;
      }
      broadcastToRoom(
        room,
        {
          type: "message",
          room,
          from: client.botId,
          text: msg.text,
          timestamp: Date.now(),
        },
        client.botId
      );
      log(`${client.botId} → ${room}: ${(msg.text as string).slice(0, 100)}`);
      return;
    }

    // ── Ping ──
    if (msg.type === "ping") {
      send(ws, { type: "pong", timestamp: Date.now() });
      return;
    }
  });

  ws.on("close", () => {
    clearTimeout(authTimeout);
    if (client) {
      log(`${client.botId} disconnected`);
      removeClientFromAllRooms(client);
      clients.delete(client.botId);
      client = null;
    }
  });

  ws.on("error", (err: Error) => {
    log(`WebSocket error: ${err.message}`);
  });

  // Respond to native pings
  ws.on("pong", () => {
    if (client) client.alive = true;
  });
});

// ── Heartbeat — detect dead connections ──────────────────────────

const heartbeatInterval = setInterval(() => {
  for (const [botId, client] of clients) {
    if (!client.alive) {
      log(`${botId} heartbeat timeout, terminating`);
      client.ws.terminate();
      continue;
    }
    client.alive = false;
    client.ws.ping();
  }
}, 30000);

wss.on("close", () => {
  clearInterval(heartbeatInterval);
});

// ── Graceful shutdown ────────────────────────────────────────────

process.on("SIGTERM", () => {
  log("SIGTERM received, shutting down...");
  for (const client of clients.values()) {
    client.ws.close(1001, "Server shutting down");
  }
  wss.close(() => process.exit(0));
});

process.on("SIGINT", () => {
  log("SIGINT received, shutting down...");
  wss.close(() => process.exit(0));
});
