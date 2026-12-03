// lib/cloud-sync.ts
// 多设备实时同步：聊天消息/联系人/会话经 Supabase Postgres(REST) + Realtime 双向同步。
// 写入：Dexie 钩子捕获本地写入 → 批量异步上云（不阻塞 UI，失败静默）。
// 接收：Realtime 订阅远端变更 → 落本地 IndexedDB，UI 自动刷新。
// 依赖：仅 @supabase/realtime-js（项目已有）；REST 用原生 fetch，不新增依赖。

import { RealtimeClient, type RealtimeChannel } from "@supabase/realtime-js";

import { chatDb } from "./chat-db";
import { kvGet, kvSet } from "./kv-db";
import type { ChatMessage, ChatSession, ChatContact } from "./chat-storage";

const SUPABASE_URL = process.env.NEXT_PUBLIC_SUPABASE_URL || "";
const SUPABASE_ANON_KEY =
  process.env.NEXT_PUBLIC_SUPABASE_ANON_KEY ||
  process.env.NEXT_PUBLIC_SUPABASE_PUBLISHABLE_KEY ||
  "";

const CONFIG_KEY = "ai_phone_cloud_sync_config_v1";
const STATE_KEY = "ai_phone_cloud_sync_state_v1";
const DEVICE_ID_KEY = "ai_phone_cloud_sync_device_id_v1";
const OUTBOX_MAX = 300;
const PULL_LIMIT = 300;
const MAX_ROW_BYTES = 512 * 1024; // 超大媒体消息跳过，避免拖垮上传
const REMOTE_TTL_MS = 10_000;

export type CloudSyncConfig = {
  enabled: boolean;
  url: string;
  anonKey: string;
};

export type CloudSyncState = {
  lastError?: string;
  lastSyncAt?: string;
  uploadedCount?: number;
  downloadedCount?: number;
};

let client: RealtimeClient | null = null;
let channel: RealtimeChannel | null = null;
let started = false;
let outboxTimer: ReturnType<typeof setTimeout> | null = null;
let hooksInstalled = false;
const outbox = new Map<string, { table: "messages" | "sessions" | "contacts"; row: Record<string, unknown> }>();
/** 本设备刚从云端收到的记录 id：避免收到的数据又被钩子推回云端形成回声 */
const remoteEcho = new Map<string, number>();

function markRemoteEcho(id: string): void {
  remoteEcho.set(id, Date.now());
  if (remoteEcho.size > 500) {
    const cutoff = Date.now() - REMOTE_TTL_MS;
    for (const [k, t] of remoteEcho) if (t < cutoff) remoteEcho.delete(k);
  }
}

function isRemoteEcho(table: string, id: string): boolean {
  if (table !== "messages") return false;
  const t = remoteEcho.get(id);
  if (!t) return false;
  if (Date.now() - t > REMOTE_TTL_MS) {
    remoteEcho.delete(id);
    return false;
  }
  return true;
}

// ── 配置 / 状态 ──────────────────────────────────────────

function loadConfig(): CloudSyncConfig {
  try {
    const raw = kvGet(CONFIG_KEY);
    if (!raw) return { enabled: false, url: SUPABASE_URL, anonKey: SUPABASE_ANON_KEY };
    const p = JSON.parse(raw) as Partial<CloudSyncConfig>;
    return {
      enabled: Boolean(p.enabled),
      url: (p.url || SUPABASE_URL || "").replace(/\/+$/, ""),
      anonKey: p.anonKey || SUPABASE_ANON_KEY || "",
    };
  } catch {
    return { enabled: false, url: SUPABASE_URL, anonKey: SUPABASE_ANON_KEY };
  }
}

function saveConfig(config: CloudSyncConfig): void {
  kvSet(CONFIG_KEY, JSON.stringify(config));
}

export function loadCloudSyncState(): CloudSyncState {
  try {
    const raw = kvGet(STATE_KEY);
    return raw ? (JSON.parse(raw) as CloudSyncState) : {};
  } catch {
    return {};
  }
}

function patchState(patch: Partial<CloudSyncState>): void {
  kvSet(STATE_KEY, JSON.stringify({ ...loadCloudSyncState(), ...patch }));
}

function deviceId(): string {
  try {
    const saved = kvGet(DEVICE_ID_KEY);
    if (saved) return JSON.parse(saved) as string;
    const id =
      typeof crypto !== "undefined" && crypto.randomUUID
        ? crypto.randomUUID()
        : Math.random().toString(36).slice(2) + Date.now().toString(36);
    kvSet(DEVICE_ID_KEY, JSON.stringify(id));
    return id;
  } catch {
    return "unknown-device";
  }
}

function activeConfig(): CloudSyncConfig | null {
  const cfg = loadConfig();
  if (!cfg.enabled || !cfg.url || !cfg.anonKey) return null;
  return cfg;
}

function restHeaders(anonKey: string, prefer?: string): HeadersInit {
  const h: Record<string, string> = {
    apikey: anonKey,
    Authorization: `Bearer ${anonKey}`,
    "Content-Type": "application/json",
  };
  if (prefer) h.Prefer = prefer;
  return h;
}

function emit(kind: string, detail?: Record<string, unknown>): void {
  try {
    window.dispatchEvent(new CustomEvent(`cloud-sync:${kind}`, { detail }));
  } catch {
    /* silent */
  }
}

// ── Dexie 钩子：本地写入自动进 outbox ─────────────────

export function installHooksIfNeeded(db: typeof chatDb): void {
  if (hooksInstalled || typeof window === "undefined") return;
  hooksInstalled = true;

  db.messages.hook("creating", (_pk, obj) => {
    if (obj && !isRemoteEcho("messages", obj.id)) enqueue("messages", obj.id, obj);
  });
  db.messages.hook("updating", (mods, pk) => {
    void db.messages.get(String(pk)).then((full) => {
      if (full && !isRemoteEcho("messages", full.id)) enqueue("messages", full.id, full);
    }).catch(() => {});
    return mods;
  });
  db.sessions.hook("creating", (_pk, obj) => {
    if (obj?.id) enqueue("sessions", obj.id, obj);
  });
  db.sessions.hook("updating", (mods, pk) => {
    void db.sessions.get(String(pk)).then((full) => {
      if (full?.id) enqueue("sessions", full.id, full);
    }).catch(() => {});
    return mods;
  });
  db.contacts.hook("creating", (_pk, obj) => {
    if (obj?.id) enqueue("contacts", obj.id, obj);
  });
}

type OutboxKind = "messages" | "sessions" | "contacts";

function enqueue(kind: OutboxKind, id: string, obj: unknown): void {
  if (!activeConfig()) return;
  const row = toRow(kind, id, obj);
  if (!row) return;
  outbox.set(`${kind}:${id}`, { table: kind, row });
  if (outbox.size > OUTBOX_MAX) {
    const first = outbox.keys().next().value;
    if (first) outbox.delete(first);
  }
  if (outboxTimer) return;
  outboxTimer = setTimeout(() => {
    outboxTimer = null;
    void flushOutbox();
  }, 800);
}

function toRow(kind: OutboxKind, id: string, obj: unknown): Record<string, unknown> | null {
  try {
    const payload = JSON.stringify(obj);
    if (payload.length > MAX_ROW_BYTES) return null; // 媒体重消息跳过
    const now = new Date().toISOString();
    if (kind === "messages") {
      const m = obj as ChatMessage;
      return {
        id: m.id, session_id: m.sessionId, role: m.role, content: (m.content || "").slice(0, 8000),
        media_type: m.mediaType || null, created_at: m.createdAt,
        device_id: deviceId(), payload, updated_at: now,
      };
    }
    if (kind === "sessions") {
      const s = obj as ChatSession;
      return { id: s.id, contact_id: s.contactId, session_id: s.id, payload, device_id: deviceId(), updated_at: now };
    }
    const c = obj as ChatContact;
    return { id: c.id, contact_id: c.characterId, payload, device_id: deviceId(), updated_at: now };
  } catch {
    return null;
  }
}

async function flushOutbox(): Promise<void> {
  const cfg = activeConfig();
  if (!cfg) return;
  const batch = [...outbox.values()];
  outbox.clear();
  if (!batch.length) return;

  const byTable = new Map<OutboxKind, Record<string, unknown>[]>()
  for (const item of batch) {
    const list = byTable.get(item.table) || [];
    list.push(item.row);
    byTable.set(item.table, list);
  }

  let uploaded = 0;
  let firstError = "";
  for (const [table, rows] of byTable) {
    try {
      const res = await fetch(`${cfg.url}/rest/v1/sync_${table}`, {
        method: "POST",
        headers: restHeaders(cfg.anonKey, "resolution=merge-duplicates,return=minimal"),
        body: JSON.stringify(rows),
      });
      if (!res.ok) throw new Error(`${table} upsert ${res.status}`);
      uploaded += rows.length;
    } catch (err) {
      firstError = firstError || String((err as Error)?.message || err).slice(0, 160);
    }
  }
  patchState({
    uploadedCount: (loadCloudSyncState().uploadedCount || 0) + uploaded,
    lastSyncAt: new Date().toISOString(),
    lastError: firstError,
  });
}

// ── 接收：远端行落本地库 ──────────────────────────

async function applyRemoteRow(table: OutboxKind, row: Record<string, unknown>): Promise<void> {
  if (!row || row.device_id === deviceId()) return;
  try {
    const payload = typeof row.payload === "string" ? JSON.parse(row.payload) : null;
    if (!payload || typeof payload !== "object") return;
    if (table === "messages") {
      const message = payload as ChatMessage;
      if (!message?.id || !message?.sessionId || !message?.role) return;
      const existing = await chatDb.messages.get(message.id);
      if (existing) return;
      markRemoteEcho(message.id);
      await chatDb.messages.put(message);
      emit("incoming", { kind: "message", sessionId: message.sessionId, messageId: message.id });
    } else if (table === "sessions") {
      const session = payload as ChatSession;
      if (!session?.id) return;
      const existing = await chatDb.sessions.get(session.id);
      if (existing && existing.updatedAt >= (session.updatedAt || "")) return;
      markRemoteEcho(session.id);
      await chatDb.sessions.put(session);
      emit("incoming", { kind: "session", sessionId: session.id });
    } else {
      const contact = payload as ChatContact;
      if (!contact?.id) return;
      const existing = await chatDb.contacts.get(contact.id);
      if (existing) return;
      markRemoteEcho(contact.id);
      await chatDb.contacts.put(contact);
      emit("incoming", { kind: "contact", contactId: contact.id });
    }
    patchState({
      downloadedCount: (loadCloudSyncState().downloadedCount || 0) + 1,
      lastSyncAt: new Date().toISOString(),
    });
  } catch {
    /* silent */
  }
}

// ── Realtime ─────────────────────────────────────

function startRealtime(cfg: CloudSyncConfig): void {
  if (channel) return;
  try {
    const wsUrl = `${cfg.url.replace(/^http/, "ws")}/realtime/v1`;
    client = new RealtimeClient(wsUrl, { params: { apikey: cfg.anonKey, eventsPerSecond: 10 } });
    client.connect();
    channel = client.channel("ai-phone-sync");
    const makeHandler = (table: OutboxKind) => (payload: { new: Record<string, unknown> }) => {
      void applyRemoteRow(table, payload?.new);
    };
    for (const table of ["messages", "sessions", "contacts"] as OutboxKind[]) {
      channel.on("postgres_changes", { event: "INSERT", schema: "public", table: `sync_${table}` }, makeHandler(table));
      channel.on("postgres_changes", { event: "UPDATE", schema: "public", table: `sync_${table}` }, makeHandler(table));
      channel.on("postgres_changes", { event: "DELETE", schema: "public", table: `sync_${table}` }, (payload: { old: Record<string, unknown> }) => {
        void (async () => {
          const id = payload?.old?.id;
          if (!id) return;
          if (table === "messages") await chatDb.messages.delete(String(id)).catch(() => {});
          if (table === "sessions") await chatDb.sessions.delete(String(id)).catch(() => {});
          if (table === "contacts") await chatDb.contacts.delete(String(id)).catch(() => {});
        })();
      });
    }
    channel.subscribe((status) => {
      if (status === "SUBSCRIBED") patchState({ lastError: "" });
      if (status === "CHANNEL_ERROR" || status === "TIMED_OUT") {
        patchState({ lastError: `realtime ${status}` });
      }
    });
  } catch (err) {
    patchState({ lastError: String((err as Error)?.message || err).slice(0, 200) });
  }
}

function stopRealtime(): void {
  try {
    channel?.unsubscribe();
    client?.disconnect();
  } catch {
    /* silent */
  }
  channel = null;
  client = null;
}

// ── 首次/启动拉取 ───────────────────────────────

async function pullAll(cfg: CloudSyncConfig): Promise<void> {
  const pullTable = async (table: OutboxKind) => {
    const res = await fetch(
      `${cfg.url}/rest/v1/sync_${table}?select=payload,device_id&order=updated_at.desc&limit=${PULL_LIMIT}`,
      { headers: restHeaders(cfg.anonKey) },
    );
    if (!res.ok) return;
    const rows = (await res.json()) as Record<string, unknown>[];
    for (const row of rows || []) await applyRemoteRow(table, row);
  };
  try {
    await pullTable("contacts");
    await pullTable("sessions");
    // 消息按本地最新时间增量拉
    const all = await chatDb.messages.toArray();
    all.sort((a, b) => (a.createdAt < b.createdAt ? 1 : -1));
    const latestLocal = all[0]?.createdAt || new Date(0).toISOString();
    const res = await fetch(
      `${cfg.url}/rest/v1/sync_messages?select=payload,device_id&created_at=gt.${encodeURIComponent(latestLocal)}&order=created_at.asc&limit=${PULL_LIMIT}`,
      { headers: restHeaders(cfg.anonKey) },
    );
    if (res.ok) {
      const rows = (await res.json()) as Record<string, unknown>[];
      for (const row of rows || []) await applyRemoteRow("messages", row);
    }
    emit("pulled");
  } catch {
    /* silent */
  }
}

// ── 公开 API ─────────────────────────────────────

export function getCloudSyncConfig(): CloudSyncConfig {
  return loadConfig();
}

export function hasCloudSyncEnv(): boolean {
  return Boolean(SUPABASE_URL && SUPABASE_ANON_KEY);
}

export function isCloudSyncEnabled(): boolean {
  return Boolean(activeConfig());
}

export function saveCloudSyncConfig(config: CloudSyncConfig): void {
  saveConfig(config);
  if (started) stopCloudSync();
  if (config.enabled) void startCloudSync();
}

export async function startCloudSync(): Promise<void> {
  if (started || typeof window === "undefined") return;
  const cfg = activeConfig();
  if (!cfg) return;
  started = true;
  installHooksIfNeeded(chatDb);
  startRealtime(cfg);
  void pullAll(cfg);
}

export function stopCloudSync(): void {
  started = false;
  stopRealtime();
}

/** 便捷入口：外部直接推送一条消息上云 */
export function enqueueMessageUploadFor(message: ChatMessage): void {
  if (!message?.id) return;
  enqueue("messages", message.id, message);
}
