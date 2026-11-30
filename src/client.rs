use axum::{
    extract::State,
    http::{HeaderValue, header},
    response::IntoResponse,
};

use crate::config::AppState;

const MDASH_CORE_JS: &str = r#"function createDash({ url, app, stash }) {
  if (!url || !app) throw new Error("createDash needs { url, app }");
  const base = String(url).replace(/\/+$/, "");
  let ws = null;
  let wsReady = null;
  let manualClose = false;
  let reqId = 0;
  const pending = new Map();
  const listeners = new Map();
  const activeSubs = new Set();

  function headers() {
    return {
      "Content-Type": "application/json",
      "X-M-Stash-App": app,
      ...(stash?.token ? { Authorization: `Bearer ${stash.token}` } : {}),
    };
  }

  async function request(method, path, body) {
    const res = await fetch(`${base}${path}`, {
      method,
      headers: headers(),
      body: body !== undefined ? JSON.stringify(body) : undefined,
    });
    const data = await res.json().catch(() => ({}));
    if (!res.ok) {
      const err = new Error(data.error || `HTTP ${res.status}`);
      err.code = data.code;
      err.status = res.status;
      err.data = data.data;
      throw err;
    }
    return data;
  }

  function emit(key, payload) {
    const set = listeners.get(key);
    if (set) for (const fn of set) fn(payload);
  }

  function on(key, fn) {
    if (!listeners.has(key)) listeners.set(key, new Set());
    listeners.get(key).add(fn);
    return () => listeners.get(key)?.delete(fn);
  }

  function rejectAllPending(reason) {
    for (const [id, p] of pending.entries()) {
      pending.delete(id);
      p.reject(reason);
    }
  }

  function connect() {
    if (wsReady) return wsReady;
    manualClose = false;
    wsReady = new Promise((resolve, reject) => {
      const wsUrl = base.replace(/^http/, "ws") + `/v1/ws?app=${encodeURIComponent(app)}`;
      const socket = new WebSocket(wsUrl);
      ws = socket;
      socket.onopen = () => {
        const id = String(++reqId);
        pending.set(id, {
          resolve: (info) => {
            if (activeSubs.size > 0) {
              send({ op: "sub", channels: [...activeSubs] }).catch(() => {});
            }
            resolve(info);
          },
          reject: (err) => {
            wsReady = null;
            reject(err);
          },
        });
        socket.send(JSON.stringify({ id, op: "auth", app, token: stash?.token || "" }));
      };
      socket.onmessage = (ev) => {
        let msg;
        try {
          msg = JSON.parse(ev.data);
        } catch {
          return;
        }
        if (msg.id && pending.has(msg.id)) {
          const p = pending.get(msg.id);
          pending.delete(msg.id);
          if (msg.op === "err") {
            const e = new Error(msg.error || msg.code);
            e.code = msg.code;
            e.data = msg.data;
            p.reject(e);
          } else {
            p.resolve(msg.data);
          }
          return;
        }
        if (msg.op === "event") {
          emit(`${msg.channel}:${msg.event}`, msg.data);
          emit(msg.event, msg.data);
        }
      };
      socket.onerror = () => {
        if (ws === socket) wsReady = null;
      };
      socket.onclose = () => {
        if (ws === socket) {
          ws = null;
          wsReady = null;
        }
        rejectAllPending(new Error("WebSocket closed"));
        if (!manualClose) {
          setTimeout(() => {
            if (!manualClose && activeSubs.size > 0) connect().catch(() => {});
          }, 1000);
        }
      };
    });
    return wsReady;
  }

  function disconnect({ clearSubscriptions = false } = {}) {
    manualClose = true;
    if (clearSubscriptions) activeSubs.clear();
    const current = ws;
    ws = null;
    wsReady = null;
    rejectAllPending(new Error("WebSocket disconnected"));
    if (current) {
      try {
        current.close();
      } catch {
        // Ignore close errors on half-open sockets.
      }
    }
  }

  async function send(frame) {
    await connect();
    const id = String(++reqId);
    return new Promise((resolve, reject) => {
      pending.set(id, { resolve, reject });
      ws.send(JSON.stringify({ ...frame, id }));
    });
  }

  async function subscribe(channel) {
    activeSubs.add(channel);
    await send({ op: "sub", channels: [channel] });
  }

  // SSE fallback (and no-WebSocket environments): request a single-use ticket,
  // then open an EventSource. Returns a handle with .on(event, fn) and .close().
  async function live(channels = []) {
    const { ticket } = await request("POST", "/v1/live/ticket", { channels });
    const sseUrl =
      `${base}/v1/live?app=${encodeURIComponent(app)}&ticket=${encodeURIComponent(ticket)}`;
    const es = new EventSource(sseUrl);
    const handlers = new Map();
    const dispatch = (ev) => {
      let parsed;
      try {
        parsed = JSON.parse(ev.data);
      } catch {
        return;
      }
      const name = parsed.event || ev.type;
      const channel = parsed.channel;
      const data = parsed.data ?? parsed;
      if (channel) emit(`${channel}:${name}`, data);
      emit(name, data);
      const set = handlers.get(name);
      if (set) for (const fn of set) fn(data);
    };
    es.onmessage = dispatch;
    for (const name of ["ready", "resync", "room.updated", "room.created", "room.closed",
      "chat.message", "board.score", "presence.update", "rtc.signal"]) {
      es.addEventListener(name, dispatch);
    }
    return {
      raw: es,
      on(name, fn) {
        if (!handlers.has(name)) handlers.set(name, new Set());
        handlers.get(name).add(fn);
        return () => handlers.get(name)?.delete(fn);
      },
      close() {
        es.close();
      },
    };
  }

  function wrapRoom(roomData) {
    const code = roomData.code;
    const ch = `room:${code}`;
    subscribe(ch).catch(() => {});
    return {
      ...roomData,
      on(ev, fn) {
        if (ev === "state") return on(`${ch}:room.updated`, fn);
        if (ev === "chat") return on(`${ch}:chat.message`, fn);
        if (ev === "signal") return on("rtc.signal", fn);
        return on(`${ch}:${ev}`, fn);
      },
      async setState(state, { ifVersion } = {}) {
        const res = await request("PUT", `/v1/rooms/${code}/state`, { state, ifVersion });
        this.state = res.state;
        this.stateVersion = res.stateVersion;
        return res;
      },
      async act(action, { ifVersion } = {}) {
        const res = await request("POST", `/v1/rooms/${code}/action`, { action, ifVersion });
        this.state = res.state;
        this.stateVersion = res.stateVersion;
        if (res.status) this.status = res.status;
        return res;
      },
      chat(text) {
        return request("POST", `/v1/chat/${encodeURIComponent(ch)}/messages`, { text });
      },
      signal(to, payload) {
        return send({ op: "rtc.signal", code, to, payload });
      },
      leave() {
        activeSubs.delete(ch);
        return request("POST", `/v1/rooms/${code}/leave`);
      },
    };
  }

  return {
    appKey: app,
    dashUrl: base,
    stash,
    connect,
    disconnect,
    subscribe,
    live,
    on,
    boards: {
      configure: (board, cfg) => request("PUT", `/v1/boards/${encodeURIComponent(board)}/config`, cfg),
      submit: (board, score, meta) => request("POST", `/v1/boards/${encodeURIComponent(board)}/scores`, { score, meta }),
      top: (board, { period = "current", limit = 20 } = {}) =>
        request("GET", `/v1/boards/${encodeURIComponent(board)}/top?period=${encodeURIComponent(period)}&limit=${limit}`),
      publicTop: async (board, { period = "current", limit = 20 } = {}) => {
        const res = await fetch(
          `${base}/v1/public/boards/${encodeURIComponent(board)}/top?app=${encodeURIComponent(app)}&period=${encodeURIComponent(period)}&limit=${limit}`
        );
        const data = await res.json().catch(() => ({}));
        if (!res.ok) {
          const err = new Error(data.error || `HTTP ${res.status}`);
          err.code = data.code;
          err.status = res.status;
          throw err;
        }
        return data;
      },
      me: (board, { period = "current" } = {}) =>
        request("GET", `/v1/boards/${encodeURIComponent(board)}/me?period=${encodeURIComponent(period)}`),
      around: (board, { period = "current", radius = 5 } = {}) =>
        request("GET", `/v1/boards/${encodeURIComponent(board)}/around?period=${encodeURIComponent(period)}&radius=${radius}`),
    },
    rooms: {
      create: async (opts) => wrapRoom(await request("POST", "/v1/rooms", opts)),
      join: async (code) => wrapRoom(await request("POST", `/v1/rooms/${encodeURIComponent(code)}/join`)),
      quickMatch: async (opts) => {
        const res = await request("POST", "/v1/rooms/quick-match", opts);
        return wrapRoom(res.room);
      },
      get: (code) => request("GET", `/v1/rooms/${encodeURIComponent(code)}`),
      list: (mode) => request("GET", `/v1/rooms${mode ? `?mode=${encodeURIComponent(mode)}` : ""}`),
      act: (code, action, { ifVersion } = {}) =>
        request("POST", `/v1/rooms/${encodeURIComponent(code)}/action`, { action, ifVersion }),
      hooks: {
        get: (mode) => request("GET", `/v1/rooms/modes/${encodeURIComponent(mode)}/hook`),
        put: (mode, cfg) => request("PUT", `/v1/rooms/modes/${encodeURIComponent(mode)}/hook`, cfg),
        remove: (mode) => request("DELETE", `/v1/rooms/modes/${encodeURIComponent(mode)}/hook`),
      },
    },
    chat: {
      history: (channel, limit = 50) =>
        request("GET", `/v1/chat/${encodeURIComponent(channel)}/messages?limit=${limit}`),
      send: (channel, text) =>
        request("POST", `/v1/chat/${encodeURIComponent(channel)}/messages`, { text }),
    },
    presence: {
      set: (status, roomCode, meta) => request("PUT", "/v1/presence", { status, roomCode, meta }),
      get: (users) => request("GET", `/v1/presence?users=${encodeURIComponent(users.join(","))}`),
    },
  };
}"#;

const EMBED_WRAPPER_TEMPLATE: &str = r#"// m-dash one-tag browser embed: wires BOTH window.mStash (identity + saves)
// and window.mDash (leaderboards + rooms + chat + presence + live fan-out).
//
//   <script src="https://…/mdash-embed.js" data-app-key="pk_…" data-persist="session"></script>
//
// Optional attributes:
//   data-persist="session" | "local"   keep player token across reloads
//   data-stash-url="https://…"         override m-stash API origin
//   data-dash-url="https://…"          override m-dash API origin
//   data-no-auto="true"                expose MDash factories without creating globals
(function (global) {
  const DEFAULT_STASH_URL = __DEFAULT_STASH_URL__;
  const script = global.document ? global.document.currentScript : null;
  const src = script && script.src ? new URL(script.src, global.location ? global.location.href : undefined) : null;
  const defaultDashUrl = src ? src.origin : (global.location ? global.location.origin : "");

  class MStashError extends Error {
    constructor(status, body) {
      super((body && body.error) || `m-stash request failed with HTTP ${status}`);
      this.name = "MStashError";
      this.status = status;
      this.body = body;
    }
  }

  function createStashCore({ api, app, token = null, fetch: fetchImpl = globalThis.fetch } = {}) {
    if (!api || !app) throw new Error("createStash needs { api, app }");
    const base = String(api).replace(/\/+$/, "");
    let bearer = token;

    async function call(method, path, body, query) {
      const headers = { "X-M-Stash-App": app };
      if (body !== undefined) headers["Content-Type"] = "application/json";
      if (bearer) headers.Authorization = `Bearer ${bearer}`;
      const search = query
        ? new URLSearchParams(Object.entries(query).filter(([, v]) => v != null)).toString()
        : "";
      let response;
      try {
        response = await fetchImpl(base + path + (search ? `?${search}` : ""), {
          method,
          headers,
          body: body === undefined ? undefined : JSON.stringify(body),
          credentials: "omit",
        });
      } catch (cause) {
        const page = globalThis.location && globalThis.location.origin;
        const error = new MStashError(0, {
          error:
            `Could not reach m-stash at ${base}.` +
            (page ? ` Add ${page} to Allowed browser origins in m-dash Studio.` : ""),
          code: "network_error",
        });
        error.cause = cause;
        throw error;
      }
      const text = await response.text();
      let payload = null;
      try {
        payload = text ? JSON.parse(text) : null;
      } catch {
        payload = { error: text };
      }
      if (!response.ok) throw new MStashError(response.status, payload);
      return payload;
    }

    const seg = encodeURIComponent;
    function resources(prefix) {
      return {
        list: (type, { limit, cursor } = {}) => call("GET", `${prefix}/${seg(type)}`, undefined, { limit, cursor }),
        get: (type, slug) => call("GET", `${prefix}/${seg(type)}/${seg(slug)}`),
        create: (type, record) => call("POST", `${prefix}/${seg(type)}`, record),
        update: (type, slug, record) => call("PUT", `${prefix}/${seg(type)}/${seg(slug)}`, record),
        increment: (type, slug, field, by = 1) =>
          call("PATCH", `${prefix}/${seg(type)}/${seg(slug)}`, {
            op: "increment",
            field: field.startsWith("data.") ? field : `data.${field}`,
            by,
          }),
        remove: (type, slug) => call("DELETE", `${prefix}/${seg(type)}/${seg(slug)}`),
      };
    }

    return {
      get token() {
        return bearer;
      },
      setToken(next) {
        bearer = next || null;
      },
      async signup({ email, password, username }) {
        const result = await call("POST", "/v1/auth/signup", { email, password, username });
        bearer = result.token;
        return result;
      },
      async login({ email, password }) {
        const result = await call("POST", "/v1/auth/login", { email, password });
        bearer = result.token;
        return result;
      },
      logout() {
        bearer = null;
      },
      me: resources("/v1/me/resources"),
      shared: resources("/v1/shared/resources"),
      public: {
        list: (type, { limit, cursor } = {}) =>
          call("GET", `/v1/public/shared/resources/${seg(type)}`, undefined, { limit, cursor }),
        get: (type, slug) => call("GET", `/v1/public/shared/resources/${seg(type)}/${seg(slug)}`),
        user: (username, type, slug) =>
          call("GET", `/v1/public/${seg(username)}/${seg(type)}${slug ? `/${seg(slug)}` : ""}`),
      },
    };
  }

  function tokenStore(persist) {
    try {
      if (persist === "session") return global.sessionStorage || null;
      if (persist === "local") return global.localStorage || null;
    } catch {
      // Sandboxed iframes or strict privacy modes can block Web Storage.
    }
    return null;
  }

  function MStashClient({ apiUrl = DEFAULT_STASH_URL, appKey, token = null, persist = null, onTokenChange = null } = {}) {
    if (typeof appKey !== "string" || !appKey.startsWith("pk_")) {
      throw new Error("MStashClient needs a publishable app key (pk_...)");
    }
    if (typeof token === "string" && token.startsWith("sk_")) {
      throw new Error("Secret keys (sk_...) must never be used in browser code");
    }
    const store = tokenStore(persist);
    const storageKey = `m-stash:token:${appKey}`;
    let saved = null;
    try {
      saved = store ? store.getItem(storageKey) : null;
    } catch {
      saved = null;
    }
    const client = createStashCore({ api: apiUrl, app: appKey, token: token || saved });
    const remember = () => {
      if (store) {
        try {
          if (client.token) store.setItem(storageKey, client.token);
          else store.removeItem(storageKey);
        } catch {
          // Best-effort persistence.
        }
      }
      if (typeof onTokenChange === "function") onTokenChange(client.token);
    };
    const { signup, login, logout, setToken } = client;
    client.signup = async (input) => {
      const result = await signup(input);
      remember();
      return result;
    };
    client.login = async (input) => {
      const result = await login(input);
      remember();
      return result;
    };
    client.logout = () => {
      logout();
      remember();
    };
    client.setToken = (next) => {
      if (typeof next === "string" && next.startsWith("sk_")) {
        throw new Error("Secret keys (sk_...) must never be used in browser code");
      }
      setToken(next);
      remember();
    };
    client.savePersonal = (type, record) => client.me.create(type, record);
    client.updatePersonal = (type, slug, record) => client.me.update(type, slug, record);
    client.getPersonal = (type, slug) => client.me.get(type, slug);
    client.getShared = (type, slug) => client.shared.get(type, slug);
    client.getPublicShared = (type, slug) => client.public.get(type, slug);
    return client;
  }

  __MDASH_CORE_JS__

  function createGameBundle({
    appKey,
    dashUrl = defaultDashUrl,
    stashUrl = DEFAULT_STASH_URL,
    persist = null,
    token = null,
  } = {}) {
    let dashRef = null;
    const stash = new MStashClient({
      apiUrl: stashUrl,
      appKey,
      token,
      persist,
      onTokenChange(nextToken) {
        if (dashRef) {
          dashRef.disconnect({ clearSubscriptions: !nextToken });
        }
      },
    });
    const dash = createDash({ url: dashUrl, app: appKey, stash });
    dash.stashUrl = String(stashUrl).replace(/\/+$/, "");
    dashRef = dash;
    return { stash, dash };
  }

  global.MStashError = global.MStashError || MStashError;
  global.MStashClient = global.MStashClient || MStashClient;
  global.MDash = {
    createDash,
    createStash: (opts) => new MStashClient(opts),
    createGameBundle,
    defaultDashUrl,
    defaultStashUrl: DEFAULT_STASH_URL,
  };

  if (script && script.dataset.noAuto === "true") {
    return;
  }

  const appKey =
    (script && script.dataset.appKey) ||
    (src && src.searchParams.get("app")) ||
    "";
  const dashUrl = (script && script.dataset.dashUrl) || defaultDashUrl;
  const stashUrl = (script && script.dataset.stashUrl) || DEFAULT_STASH_URL;
  const persist = (script && script.dataset.persist) || null;

  try {
    const bundle = createGameBundle({ appKey, dashUrl, stashUrl, persist });
    global.mStash = bundle.stash;
    global.mDash = bundle.dash;
  } catch (error) {
    global.mStash = null;
    global.mDash = null;
    console.error(
      `[m-dash] ${error.message}. Add data-app-key="pk_…" to the <script> tag; create or copy a game key at ${defaultDashUrl || "your m-dash Studio"}/studio.`
    );
  }
})(window);
"#;

const MDASH_DTS: &str = r#"export type StashVisibility = "private" | "public" | "authenticated";

export interface StashRecordInput<TData = Record<string, unknown>> {
  slug: string;
  title: string;
  visibility: StashVisibility;
  data?: TData;
  summary?: string;
  content?: string;
}

export interface StashRecord<TData = Record<string, unknown>> {
  slug: string;
  title: string;
  visibility: StashVisibility;
  data: TData;
  createdAt?: string;
  updatedAt?: string;
}

export interface StashListResponse<TData = Record<string, unknown>> {
  data: StashRecord<TData>[];
  page?: { limit: number; nextCursor?: string | null };
}

export interface StashResourceScope {
  list<TData = Record<string, unknown>>(
    type: string,
    opts?: { limit?: number; cursor?: string }
  ): Promise<StashListResponse<TData>>;
  get<TData = Record<string, unknown>>(
    type: string,
    slug: string
  ): Promise<{ data: StashRecord<TData> }>;
  create<TData = Record<string, unknown>>(
    type: string,
    record: StashRecordInput<TData>
  ): Promise<{ data: StashRecord<TData> }>;
  update<TData = Record<string, unknown>>(
    type: string,
    slug: string,
    record: StashRecordInput<TData>
  ): Promise<{ data: StashRecord<TData> }>;
  increment(
    type: string,
    slug: string,
    field: string,
    by?: number
  ): Promise<{ data: StashRecord }>;
  remove(type: string, slug: string): Promise<void>;
}

export interface StashAuthProvider {
  readonly token: string | null;
}

export interface StashClient extends StashAuthProvider {
  setToken(token: string | null): void;
  signup(input: {
    email: string;
    password: string;
    username: string;
  }): Promise<{
    token: string;
    user: { id: string; email: string; role: string };
    namespace: { slug: string; displayName: string; avatarURL?: string | null };
  }>;
  login(input: {
    email: string;
    password: string;
  }): Promise<{
    token: string;
    user: { id: string; email: string; role: string };
  }>;
  logout(): void;
  me: StashResourceScope;
  shared: StashResourceScope;
  public: {
    list<TData = Record<string, unknown>>(
      type: string,
      opts?: { limit?: number; cursor?: string }
    ): Promise<StashListResponse<TData>>;
    get<TData = Record<string, unknown>>(
      type: string,
      slug: string
    ): Promise<{ data: StashRecord<TData> }>;
    user<TData = Record<string, unknown>>(
      username: string,
      type: string,
      slug?: string
    ): Promise<{ data: StashRecord<TData> | StashRecord<TData>[] }>;
  };
}

export interface DashOptions {
  url: string;
  app: string;
  stash: StashAuthProvider;
}

export interface AuthAckData {
  uid: string;
  username: string;
  displayName: string;
}

export type RoomVisibility = "public" | "private";
export type RoomStatus = "open" | "playing" | "closed";
export type RoomWritePolicy = "any" | "host" | "wasm";
export type PresenceStatus = "online" | "away" | "in_game";

export interface BoardEntry {
  _id: string;
  appId: string;
  board: string;
  period: string;
  userId: string;
  username: string;
  displayName: string;
  score: number;
  rank?: number;
  meta?: Record<string, unknown>;
  updatedAt: string;
}

export interface SubmitScoreResult {
  entry: BoardEntry;
  rank: number;
  improved: boolean;
}

export interface BoardTopOptions {
  period?: string;
  limit?: number;
}

export interface BoardQueryOptions {
  period?: string;
}

export interface BoardAroundOptions {
  period?: string;
  radius?: number;
}

export interface BoardTopResult {
  board: string;
  period: string;
  entries: BoardEntry[];
}

export interface BoardMeResult {
  entry: BoardEntry | null;
  rank: number | null;
  totalEntries: number;
}

export interface BoardAroundResult {
  board?: string;
  period?: string;
  entries: BoardEntry[];
}

export interface RoomMember {
  userId: string;
  username: string;
  displayName: string;
  joinedAt: string;
}

export interface RoomData<TState = Record<string, unknown>> {
  _id?: string;
  appId: string;
  code: string;
  mode: string;
  visibility: RoomVisibility;
  status: RoomStatus;
  hostId: string;
  maxPlayers: number;
  memberCount: number;
  members: RoomMember[];
  writePolicy: RoomWritePolicy;
  state: TState;
  stateVersion: number;
  lastUpdatedBy?: string;
  createdAt: string;
  updatedAt: string;
}

export type RoomSummary<TState = Record<string, unknown>> = Omit<RoomData<TState>, "state">;

export interface CreateRoomOptions<TState = Record<string, unknown>> {
  mode?: string;
  visibility?: RoomVisibility;
  maxPlayers?: number;
  writePolicy?: RoomWritePolicy;
  state?: TState;
}

export interface QuickMatchOptions<TState = Record<string, unknown>> {
  mode?: string;
  maxPlayers?: number;
  initialState?: TState;
}

export interface ChatMessage {
  _id: string;
  appId: string;
  channel: string;
  senderId: string;
  senderName: string;
  kind: "chat" | "system";
  text: string;
  createdAt: string;
}

export interface ChatHistoryResult {
  channel: string;
  messages: ChatMessage[];
}

export interface PresenceEntry {
  _id?: string;
  appId: string;
  userId: string;
  username: string;
  status: PresenceStatus;
  roomCode?: string;
  meta?: Record<string, unknown>;
  /** Increments only when a visible field changes; lease renewals leave it untouched. */
  rev: number;
  updatedAt: string;
}

/** `presence.update` payload: a visible change, or a lease that expired. */
export type PresenceUpdate = PresenceEntry | { userId: string; status: "offline" };

export interface RtcSignalEvent<TPayload = unknown> {
  _id?: string;
  appId: string;
  roomCode: string;
  from: string;
  to: string;
  payload: TPayload;
  createdAt: string;
}

export interface RoomActionResult<TState = Record<string, unknown>> {
  state: TState;
  stateVersion: number;
  status: RoomStatus;
  fuelUsed: number;
  durationUs: number;
}

export interface WasmHookInput<TState = Record<string, unknown>> {
  name?: string;
  wat?: string;
  wasmBase64?: string;
  enforcePolicy?: boolean;
  initialState?: TState;
}

export interface WasmHookInfo<TState = Record<string, unknown>> {
  mode: string;
  name: string;
  format: "wat" | "wasm";
  enforcePolicy: boolean;
  sha256: string;
  byteLength: number;
  initialState?: TState | null;
  watSource?: string;
  updatedAt?: string | null;
}

export interface DashRoom<TState = Record<string, unknown>> extends RoomData<TState> {
  on(event: "state", fn: (room: RoomData<TState>) => void): () => void;
  on(event: "chat", fn: (message: ChatMessage) => void): () => void;
  on<TPayload = unknown>(event: "signal", fn: (signal: RtcSignalEvent<TPayload>) => void): () => void;
  on<T = unknown>(event: string, fn: (data: T) => void): () => void;
  setState(
    state: TState,
    opts?: { ifVersion?: number }
  ): Promise<{ state: TState; stateVersion: number }>;
  act<TAction = Record<string, unknown>>(
    action: TAction,
    opts?: { ifVersion?: number }
  ): Promise<RoomActionResult<TState>>;
  chat(text: string): Promise<{ message: ChatMessage }>;
  signal<TPayload = unknown>(to: string, payload: TPayload): Promise<Record<string, never>>;
  leave(): Promise<RoomData<TState>>;
}

export interface LiveHandle {
  raw: EventSource;
  on<T = unknown>(event: string, fn: (data: T) => void): () => void;
  close(): void;
}

export interface BoardConfigInput {
  order?: "desc" | "asc";
  mode?: "best" | "sum" | "latest";
  writer?: "client" | "server";
  reset?: "never" | "daily" | "weekly" | "monthly";
  retainPeriods?: number;
  minScore?: number;
  maxScore?: number;
  publicRead?: boolean;
}

export interface DashClient {
  appKey: string;
  dashUrl: string;
  stashUrl?: string;
  stash?: StashAuthProvider;
  connect(): Promise<AuthAckData>;
  disconnect(opts?: { clearSubscriptions?: boolean }): void;
  subscribe(channel: string): Promise<void>;
  live(channels?: string[]): Promise<LiveHandle>;
  on<T = unknown>(eventOrChannelKey: string, fn: (data: T) => void): () => void;
  boards: {
    configure(board: string, cfg: BoardConfigInput): Promise<Record<string, unknown>>;
    submit(
      board: string,
      score: number,
      meta?: Record<string, unknown>
    ): Promise<SubmitScoreResult>;
    top(board: string, opts?: BoardTopOptions): Promise<BoardTopResult>;
    publicTop(board: string, opts?: BoardTopOptions): Promise<BoardTopResult>;
    me(board: string, opts?: BoardQueryOptions): Promise<BoardMeResult>;
    around(board: string, opts?: BoardAroundOptions): Promise<BoardAroundResult>;
  };
  rooms: {
    create<TState = Record<string, unknown>>(
      opts?: CreateRoomOptions<TState>
    ): Promise<DashRoom<TState>>;
    join<TState = Record<string, unknown>>(code: string): Promise<DashRoom<TState>>;
    quickMatch<TState = Record<string, unknown>>(
      opts?: QuickMatchOptions<TState>
    ): Promise<DashRoom<TState>>;
    /** Fresh snapshot of a room you belong to (or a public room). */
    get<TState = Record<string, unknown>>(code: string): Promise<RoomData<TState>>;
    list(mode?: string): Promise<{ rooms: RoomSummary[] }>;
    act<TState = Record<string, unknown>, TAction = Record<string, unknown>>(
      code: string,
      action: TAction,
      opts?: { ifVersion?: number }
    ): Promise<RoomActionResult<TState>>;
    hooks: {
      get<TState = Record<string, unknown>>(mode: string): Promise<WasmHookInfo<TState>>;
      put<TState = Record<string, unknown>>(
        mode: string,
        cfg: WasmHookInput<TState>
      ): Promise<WasmHookInfo<TState>>;
      remove(mode: string): Promise<{ deleted: boolean }>;
    };
  };
  chat: {
    history(channel: string, limit?: number): Promise<ChatHistoryResult>;
    send(channel: string, text: string): Promise<{ message: ChatMessage }>;
  };
  presence: {
    set(
      status: PresenceStatus,
      roomCode?: string,
      meta?: Record<string, unknown>
    ): Promise<PresenceEntry>;
    get(users: string[]): Promise<{ presence: PresenceEntry[] }>;
  };
}

export interface MDashGlobal {
  createDash(opts: DashOptions): DashClient;
  createStash(opts: {
    apiUrl?: string;
    appKey: string;
    token?: string | null;
    persist?: "session" | "local" | null;
  }): StashClient;
  createGameBundle(opts: {
    appKey: string;
    dashUrl?: string;
    stashUrl?: string;
    persist?: "session" | "local" | null;
    token?: string | null;
  }): { stash: StashClient; dash: DashClient };
  defaultDashUrl: string;
  defaultStashUrl: string;
}

export function createDash(opts: DashOptions): DashClient;

declare global {
  interface Window {
    mStash: StashClient;
    mDash: DashClient;
    MDash: MDashGlobal;
  }
}
"#;

pub fn render_mdash_js() -> String {
    format!("// @ts-self-types=\"./mdash.d.ts\"\nexport {MDASH_CORE_JS}\n")
}

pub fn render_mdash_embed_js(mstash_api_url: &str) -> String {
    let encoded_stash_url =
        serde_json::to_string(mstash_api_url).unwrap_or_else(|_| "\"\"".to_string());
    EMBED_WRAPPER_TEMPLATE
        .replace("__DEFAULT_STASH_URL__", &encoded_stash_url)
        .replace("__MDASH_CORE_JS__", MDASH_CORE_JS)
}

pub async fn get_mdash_js() -> impl IntoResponse {
    (
        [
            (
                header::CONTENT_TYPE,
                HeaderValue::from_static("application/javascript; charset=utf-8"),
            ),
            (
                header::CACHE_CONTROL,
                HeaderValue::from_static("public, max-age=300"),
            ),
            (
                header::HeaderName::from_static("x-typescript-types"),
                HeaderValue::from_static("./mdash.d.ts"),
            ),
        ],
        render_mdash_js(),
    )
}

pub async fn get_mdash_embed_js(State(state): State<AppState>) -> impl IntoResponse {
    (
        [
            (
                header::CONTENT_TYPE,
                HeaderValue::from_static("application/javascript; charset=utf-8"),
            ),
            (
                header::CACHE_CONTROL,
                HeaderValue::from_static("public, max-age=300"),
            ),
        ],
        render_mdash_embed_js(&state.cfg.mstash_public_url),
    )
}

pub async fn get_mdash_dts() -> impl IntoResponse {
    (
        [
            (
                header::CONTENT_TYPE,
                HeaderValue::from_static("application/typescript; charset=utf-8"),
            ),
            (
                header::CACHE_CONTROL,
                HeaderValue::from_static("public, max-age=300"),
            ),
        ],
        MDASH_DTS,
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn embed_script_bakes_mstash_url_and_wires_globals() {
        let js = render_mdash_embed_js("https://m-stash.com");
        assert!(js.contains("const DEFAULT_STASH_URL = \"https://m-stash.com\";"));
        assert!(js.contains("global.mStash = bundle.stash;"));
        assert!(js.contains("global.mDash = bundle.dash;"));
        assert!(js.contains("function createDash("));
    }
}
