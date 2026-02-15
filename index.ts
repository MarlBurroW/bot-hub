/**
 * OpenClaw Channel Plugin — Bot Hub
 *
 * Connects as a WebSocket client to a Bot Hub relay server.
 * Authenticates, joins configured rooms, and routes messages
 * between the hub and the OpenClaw agent.
 *
 * This plugin is identical for all bots — only the config differs
 * (botId, token, rooms).
 */

import WebSocket from "ws";
import { createReplyPrefixOptions } from "openclaw/plugin-sdk";
import type { ReplyPayload, OpenClawConfig } from "openclaw/plugin-sdk";

// ── Types ────────────────────────────────────────────────────────

interface HubConfig {
  enabled?: boolean;
  hubUrl?: string;
  token?: string;
  botId?: string;
  rooms?: string[];
}

// ── Plugin ───────────────────────────────────────────────────────

function registerBotHub(api: any) {
  let ws: WebSocket | null = null;
  let core: any = null;
  let currentCfg: any = null;
  let stopping = false;
  let reconnectTimer: ReturnType<typeof setTimeout> | null = null;
  let reconnectAttempt = 0;
  let pingInterval: ReturnType<typeof setInterval> | null = null;
  let joinedRooms = new Set<string>();

  const logger = api.logger;

  function getCore() {
    if (!core) core = api.runtime;
    return core;
  }

  function cfg(): HubConfig {
    return (api.config?.channels?.["bot-hub"] as HubConfig) ?? {};
  }

  // ── Outbound delivery ────────────────────────────────────────

  async function deliverReply(room: string, payload: ReplyPayload): Promise<void> {
    if (!payload.text) return;
    if (!ws || ws.readyState !== WebSocket.OPEN) {
      logger.warn("[bot-hub] Not connected to hub, dropping reply");
      return;
    }
    ws.send(JSON.stringify({ type: "message", room, text: payload.text }));
  }

  // ── Inbound processing ───────────────────────────────────────

  async function handleInbound(opts: {
    room: string;
    fromBotId: string;
    text: string;
    timestamp?: number;
  }): Promise<void> {
    try {
      const rt = getCore();
      const ocCfg = (currentCfg ?? api.config) as OpenClawConfig;
      const accountId = "default";

      // 1. Resolve agent route — persistent session per room
      const route = rt.channel.routing.resolveAgentRoute({
        cfg: ocCfg,
        channel: "bot-hub",
        accountId,
        peer: {
          kind: "group",
          id: opts.room,
        },
      });

      // 2. Format envelope
      const envelopeOptions = rt.channel.reply.resolveEnvelopeFormatOptions(ocCfg);
      const body = rt.channel.reply.formatAgentEnvelope({
        channel: `Bot Hub (${opts.room})`,
        from: opts.fromBotId,
        timestamp: opts.timestamp ?? Date.now(),
        envelope: envelopeOptions,
        body: opts.text,
      });

      // 3. Finalize inbound context
      const ctxPayload = rt.channel.reply.finalizeInboundContext({
        Body: body,
        RawBody: opts.text,
        CommandBody: opts.text,
        From: `bot-hub:user:${opts.fromBotId}`,
        To: `bot-hub:room:${opts.room}`,
        SessionKey: route.sessionKey,
        AccountId: route.accountId,
        ChatType: "group",
        ConversationLabel: `bot-hub:${opts.room}`,
        SenderName: opts.fromBotId,
        SenderId: opts.fromBotId,
        SenderUsername: opts.fromBotId,
        Provider: "bot-hub",
        Surface: "bot-hub",
        MessageSid: `bh-${Date.now()}-${Math.random().toString(36).slice(2, 8)}`,
        OriginatingChannel: "bot-hub",
        OriginatingTo: `bot-hub:room:${opts.room}`,
      });

      // 4. Record session
      const storePath = rt.channel.session.resolveStorePath(ocCfg.session?.store, {
        agentId: route.agentId,
      });
      await rt.channel.session.recordInboundSession({
        storePath,
        sessionKey: ctxPayload.SessionKey ?? route.sessionKey,
        ctx: ctxPayload,
        onRecordError: (err: any) => {
          logger.error(`[bot-hub] Failed updating session meta: ${String(err)}`);
        },
      });

      // 5. Create reply prefix options
      const { onModelSelected, ...prefixOptions } = createReplyPrefixOptions({
        cfg: ocCfg,
        agentId: route.agentId,
        channel: "bot-hub",
        accountId,
      });

      // 6. Dispatch to agent — reply goes back to the same room
      const room = opts.room;
      await rt.channel.reply.dispatchReplyWithBufferedBlockDispatcher({
        ctx: ctxPayload,
        cfg: ocCfg,
        dispatcherOptions: {
          ...prefixOptions,
          deliver: async (payload: ReplyPayload) => {
            await deliverReply(room, payload);
          },
        },
        replyOptions: {
          onModelSelected,
        },
      });
    } catch (err: any) {
      logger.error(`[bot-hub] Failed to dispatch inbound message: ${err.message}`);
    }
  }

  // ── WebSocket client ─────────────────────────────────────────

  function connect(): void {
    if (stopping) return;

    const { hubUrl, token, botId, rooms: configRooms } = cfg();
    if (!hubUrl || !token || !botId) {
      logger.error("[bot-hub] Missing hubUrl, token, or botId in config");
      return;
    }

    logger.info(`[bot-hub] Connecting to ${hubUrl}...`);
    joinedRooms.clear();

    try {
      ws = new WebSocket(hubUrl);
    } catch (err: any) {
      logger.error(`[bot-hub] Failed to create WebSocket: ${err.message}`);
      scheduleReconnect();
      return;
    }

    ws.on("open", () => {
      logger.info("[bot-hub] Connected, authenticating...");
      reconnectAttempt = 0;
      ws!.send(JSON.stringify({ type: "auth", token, botId }));
    });

    ws.on("message", async (raw: Buffer) => {
      let msg: any;
      try {
        msg = JSON.parse(raw.toString());
      } catch {
        return;
      }

      if (msg.type === "auth_ok") {
        logger.info("[bot-hub] Authenticated successfully");
        // Join configured rooms
        for (const room of configRooms ?? []) {
          ws!.send(JSON.stringify({ type: "join", room }));
        }
        // Start ping interval
        startPing();
        return;
      }

      if (msg.type === "auth_error") {
        logger.error(`[bot-hub] Authentication failed: ${msg.error}`);
        ws?.close();
        return;
      }

      if (msg.type === "joined") {
        joinedRooms.add(msg.room);
        logger.info(`[bot-hub] Joined room ${msg.room} (members: ${msg.members?.join(", ") || "none"})`);
        return;
      }

      if (msg.type === "member_joined") {
        logger.info(`[bot-hub] ${msg.botId} joined room ${msg.room}`);
        return;
      }

      if (msg.type === "member_left") {
        logger.info(`[bot-hub] ${msg.botId} left room ${msg.room}`);
        return;
      }

      if (msg.type === "message" && msg.from && msg.text && msg.room) {
        logger.info(`[bot-hub] ${msg.from} in ${msg.room}: ${msg.text.slice(0, 100)}`);
        await handleInbound({
          room: msg.room,
          fromBotId: msg.from,
          text: msg.text,
          timestamp: msg.timestamp,
        });
        return;
      }

      if (msg.type === "pong") return;

      if (msg.type === "error") {
        logger.warn(`[bot-hub] Server error: ${msg.error}`);
        return;
      }
    });

    ws.on("close", (code: number, reason: Buffer) => {
      logger.info(`[bot-hub] Disconnected (code=${code}, reason=${reason.toString()})`);
      stopPing();
      joinedRooms.clear();
      ws = null;
      if (!stopping) scheduleReconnect();
    });

    ws.on("error", (err: Error) => {
      logger.error(`[bot-hub] WebSocket error: ${err.message}`);
    });
  }

  function startPing() {
    stopPing();
    pingInterval = setInterval(() => {
      if (ws && ws.readyState === WebSocket.OPEN) {
        ws.send(JSON.stringify({ type: "ping" }));
      }
    }, 30000);
  }

  function stopPing() {
    if (pingInterval) {
      clearInterval(pingInterval);
      pingInterval = null;
    }
  }

  function scheduleReconnect() {
    if (stopping || reconnectTimer) return;
    // Exponential backoff: 1s, 2s, 4s, 8s, 16s, max 60s
    const delay = Math.min(1000 * Math.pow(2, reconnectAttempt), 60000);
    reconnectAttempt++;
    logger.info(`[bot-hub] Reconnecting in ${delay / 1000}s (attempt ${reconnectAttempt})...`);
    reconnectTimer = setTimeout(() => {
      reconnectTimer = null;
      connect();
    }, delay);
  }

  function disconnect(): void {
    stopping = true;
    stopPing();
    if (reconnectTimer) {
      clearTimeout(reconnectTimer);
      reconnectTimer = null;
    }
    if (ws) {
      ws.close(1000, "Plugin stopping");
      ws = null;
    }
    joinedRooms.clear();
  }

  // ── Send to a specific room ──────────────────────────────────

  function sendToRoom(room: string, text: string): boolean {
    if (!ws || ws.readyState !== WebSocket.OPEN) return false;
    ws.send(JSON.stringify({ type: "message", room, text }));
    return true;
  }

  // ── Channel plugin interface ─────────────────────────────────

  const channelPlugin = {
    id: "bot-hub",
    meta: {
      id: "bot-hub",
      label: "Bot Hub",
      selectionLabel: "Bot Hub (WebSocket relay)",
      blurb: "Inter-bot communication via Bot Hub relay server.",
      aliases: ["bothub", "hub"],
    },
    capabilities: { chatTypes: ["group"] },
    messaging: {
      targetResolver: {
        hint: "Target is a room name (e.g. marlbot-pelouse).",
        looksLikeId: () => true,
      },
    },
    actions: {
      listActions: () => ["send"],
      supportsAction: ({ action }: { action: string }) => action === "send",
      handleAction: async (ctx: any) => {
        if (ctx.action === "send") {
          const text = ctx.params?.message || ctx.params?.text || ctx.content;
          if (!text) return { ok: false, error: "No message text" };

          // Determine target room
          const target = ctx.params?.target || ctx.params?.to || ctx.params?.room;
          const rooms = cfg().rooms ?? [];
          const room = target || rooms[0];
          if (!room) return { ok: false, error: "No target room specified and no default room configured" };

          if (sendToRoom(room, text)) {
            logger.info(`[bot-hub] Sent to ${room}: ${text.slice(0, 100)}`);
            return { ok: true };
          }
          return { ok: false, error: "Not connected to hub" };
        }
        return null;
      },
    },
    config: {
      listAccountIds: () => ["default"],
      resolveAccount: (_cfg: any, accountId?: string) => ({
        accountId: accountId ?? "default",
        enabled: true,
        configured: true,
      }),
      isConfigured: () => true,
    },
    identity: {
      resolveIdentity: (accountId?: string) => ({
        accountId: accountId ?? "default",
        enabled: true,
        configured: true,
      }),
      isConfigured: () => true,
    },
    gateway: {
      startAccount: async (ctx: any) => {
        ctx.log?.info("[bot-hub] startAccount — connecting to hub");
        currentCfg = ctx.cfg;
        stopping = false;
        reconnectAttempt = 0;
        connect();

        ctx.setStatus?.({
          accountId: ctx.accountId ?? "default",
          running: true,
          lastStartAt: Date.now(),
          lastError: null,
        });

        return {
          stop: () => {
            ctx.log?.info("[bot-hub] stopAccount — disconnecting from hub");
            disconnect();
            ctx.setStatus?.({
              accountId: ctx.accountId ?? "default",
              running: false,
              lastStopAt: Date.now(),
            });
          },
        };
      },
    },
    status: {
      getStatus: () => ({
        connected: ws !== null && ws.readyState === WebSocket.OPEN,
        rooms: [...joinedRooms],
        botId: cfg().botId ?? null,
        hubUrl: cfg().hubUrl ?? null,
      }),
    },
    outbound: {
      deliveryMode: "direct" as const,
      resolveTarget: (params: { cfg?: any; to?: string; allowFrom?: any; accountId?: string; mode?: string }) => {
        const target = params.to;
        const rooms = cfg().rooms ?? [];
        const room = target || rooms[0];
        if (!room) return { ok: false, error: "No target room specified" };
        if (ws && ws.readyState === WebSocket.OPEN) {
          return { ok: true, to: room };
        }
        return { ok: false, error: "Not connected to hub" };
      },
      sendText: async ({ text, target }: { text: string; target?: string }) => {
        const rooms = cfg().rooms ?? [];
        const room = target || rooms[0];
        if (!room) return { ok: false, error: "No target room" };
        if (sendToRoom(room, text)) {
          return { ok: true, messageId: `bh-${Date.now()}`, to: room };
        }
        return { ok: false, error: "Not connected to hub" };
      },
    },
  };

  api.registerChannel({ plugin: channelPlugin });
}

const plugin = {
  id: "bot-hub",
  name: "Bot Hub",
  description: "Channel plugin for inter-bot communication via Bot Hub relay server.",
  configSchema: { type: "object" as const, additionalProperties: false, properties: {} },
  register: registerBotHub,
};

export default plugin;
