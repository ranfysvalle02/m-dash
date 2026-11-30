use axum::{http::header, response::IntoResponse};

const MDASH_JS: &str = r#"// @ts-self-types="./mdash.d.ts"
export function createDash({ url, app, stash }) {
  const base = url.replace(/\/+$/, "");
  let ws = null;
  let wsReady = null;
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
    wsReady = new Promise((resolve, reject) => {
      const wsUrl = base.replace(/^http/, "ws") + `/v1/ws?app=${encodeURIComponent(app)}`;
      ws = new WebSocket(wsUrl);
      ws.onopen = () => {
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
        ws.send(JSON.stringify({ id, op: "auth", app, token: stash?.token || "" }));
      };
      ws.onmessage = (ev) => {
        const msg = JSON.parse(ev.data);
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
      ws.onerror = () => {
        wsReady = null;
      };
      ws.onclose = () => {
        ws = null;
        wsReady = null;
        rejectAllPending(new Error("WebSocket closed"));
        setTimeout(() => { if (activeSubs.size > 0) connect().catch(() => {}); }, 1000);
      };
    });
    return wsReady;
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
    connect,
    subscribe,
    on,
    boards: {
      submit: (board, score, meta) => request("POST", `/v1/boards/${board}/scores`, { score, meta }),
      top: (board, { period = "current", limit = 20 } = {}) =>
        request("GET", `/v1/boards/${board}/top?period=${encodeURIComponent(period)}&limit=${limit}`),
      me: (board, { period = "current" } = {}) =>
        request("GET", `/v1/boards/${board}/me?period=${encodeURIComponent(period)}`),
      around: (board, { period = "current", radius = 5 } = {}) =>
        request("GET", `/v1/boards/${board}/around?period=${encodeURIComponent(period)}&radius=${radius}`),
    },
    rooms: {
      create: async (opts) => wrapRoom(await request("POST", "/v1/rooms", opts)),
      join: async (code) => wrapRoom(await request("POST", `/v1/rooms/${code}/join`)),
      quickMatch: async (opts) => {
        const res = await request("POST", "/v1/rooms/quick-match", opts);
        return wrapRoom(res.room);
      },
      list: (mode) => request("GET", `/v1/rooms${mode ? `?mode=${encodeURIComponent(mode)}` : ""}`),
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
}
"#;

const MDASH_DTS: &str = r#"export interface DashOptions {
  url: string;
  app: string;
  stash: { token: string | null };
}
export function createDash(opts: DashOptions): any;
"#;

pub async fn get_mdash_js() -> impl IntoResponse {
    (
        [
            (header::CONTENT_TYPE, "application/javascript; charset=utf-8"),
            (
                header::HeaderName::from_static("x-typescript-types"),
                "./mdash.d.ts",
            ),
        ],
        MDASH_JS,
    )
}

pub async fn get_mdash_dts() -> impl IntoResponse {
    (
        [(
            header::CONTENT_TYPE,
            "application/typescript; charset=utf-8",
        )],
        MDASH_DTS,
    )
}
