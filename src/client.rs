use axum::{
    extract::State,
    http::{HeaderValue, header},
    response::IntoResponse,
};

use crate::config::AppState;

const MDASH_CORE_JS: &str = r##"function createDash({ url, app, stash }) {
  if (!url || !app) throw new Error("createDash needs { url, app }");
  const base = String(url).replace(/\/+$/, "");
  // Generated avatars: a code like "pixels:3f9a1c2b" (style + 32-bit seed),
  // drawn here as an inline SVG. Nothing is fetched, so avatars work under
  // strict CSPs (img-src data:) and can never act as tracking pixels.
  const AVATAR_STYLES = ["pixels", "rings", "orbit", "bauhaus"];
  const AVATAR_CODE = /^(pixels|rings|orbit|bauhaus):[0-9a-f]{8}$/;
  const AVATAR_COLORS = ["#ff4fd8", "#22d3ee", "#00ed64", "#ffb547", "#8b5cf6", "#ff5d6c", "#3b82f6", "#a3e635"];
  const AVATAR_INK = "#10131c";
  // FNV-1a over UTF-8; the server derives the same default.
  function fnv1a(text) {
    let h = 0x811c9dc5;
    for (const b of new TextEncoder().encode(String(text ?? ""))) {
      h ^= b;
      h = Math.imul(h, 0x01000193) >>> 0;
    }
    return h;
  }
  const hex8 = (n) => (n >>> 0).toString(16).padStart(8, "0");
  const isAvatar = (code) => typeof code === "string" && AVATAR_CODE.test(code);
  function avatarFor(uid) {
    const h = fnv1a(uid);
    return `${AVATAR_STYLES[h % AVATAR_STYLES.length]}:${hex8(h)}`;
  }
  function randomAvatar(style) {
    const [a, b] = globalThis.crypto.getRandomValues(new Uint32Array(2));
    const pick = AVATAR_STYLES.includes(style) ? style : AVATAR_STYLES[a % AVATAR_STYLES.length];
    return `${pick}:${hex8(b)}`;
  }
  // mulberry32: a tiny deterministic PRNG, so one seed always draws one picture.
  function seeded(seed) {
    let t = seed >>> 0;
    return () => {
      t = (t + 0x6d2b79f5) >>> 0;
      let x = Math.imul(t ^ (t >>> 15), t | 1);
      x ^= x + Math.imul(x ^ (x >>> 7), x | 61);
      return ((x ^ (x >>> 14)) >>> 0) / 4294967296;
    };
  }
  const n1 = (v) => Number(v.toFixed(1));
  const AVATAR_ART = {
    // A GitHub-style identicon: a mirrored 5×5 grid in one color, with accents.
    pixels(r, [fg, accent]) {
      const cells = [];
      for (let y = 0; y < 5; y++) {
        for (let x = 0; x < 3; x++) {
          if (r() < 0.5) continue;
          const color = r() < 0.18 ? accent : fg;
          for (const cx of new Set([x, 4 - x])) {
            cells.push(`<rect x="${12 + cx * 8}" y="${12 + y * 8}" width="8.4" height="8.4" fill="${color}"/>`);
          }
        }
      }
      if (!cells.length) cells.push(`<rect x="28" y="28" width="8.4" height="8.4" fill="${fg}"/>`);
      return `<rect width="64" height="64" fill="${AVATAR_INK}"/>${cells.join("")}`;
    },
    // Off-center concentric circles.
    rings(r, colors) {
      const cx = n1(22 + r() * 20);
      const cy = n1(22 + r() * 20);
      const rings = [46, 34, 22, 11].map((radius, i) =>
        `<circle cx="${cx}" cy="${cy}" r="${n1(radius - r() * 4)}" fill="${colors[i + 1]}"/>`);
      return `<rect width="64" height="64" fill="${colors[0]}"/>${rings.join("")}`;
    },
    // A planet with a tilted ring and a moon or two.
    orbit(r, [planet, ring, moon]) {
      const tilt = n1(-40 + r() * 80);
      const size = n1(12 + r() * 6);
      const moons = Array.from({ length: 1 + Math.floor(r() * 2) }, () => {
        const a = r() * Math.PI * 2;
        const d = 22 + r() * 5;
        return `<circle cx="${n1(32 + Math.cos(a) * d)}" cy="${n1(32 + Math.sin(a) * d)}" r="${n1(2.5 + r() * 2.5)}" fill="${moon}"/>`;
      });
      return `<rect width="64" height="64" fill="${AVATAR_INK}"/>` +
        `<circle cx="32" cy="32" r="${size}" fill="${planet}"/>` +
        `<ellipse cx="32" cy="32" rx="${n1(size + 9)}" ry="${n1(size / 3)}" fill="none" stroke="${ring}" stroke-width="3" transform="rotate(${tilt} 32 32)"/>` +
        moons.join("");
    },
    // Overlapping Bauhaus shapes: a turned square, a disc, and a bar.
    bauhaus(r, [bg, disc, square, bar]) {
      const spin = (max) => n1(-max + r() * max * 2);
      return `<rect width="64" height="64" fill="${bg}"/>` +
        `<rect x="${n1(8 + r() * 14)}" y="${n1(8 + r() * 14)}" width="30" height="30" fill="${square}" transform="rotate(${spin(45)} 32 32)"/>` +
        `<circle cx="${n1(22 + r() * 20)}" cy="${n1(22 + r() * 20)}" r="${n1(11 + r() * 6)}" fill="${disc}"/>` +
        `<rect x="2" y="${n1(28 + r() * 8)}" width="60" height="6" fill="${bar}" transform="rotate(${spin(60)} 32 32)"/>`;
    },
  };
  function avatarSvg(code) {
    const [style, seed] = (isAvatar(code) ? code : "pixels:00000000").split(":");
    const r = seeded(parseInt(seed, 16));
    const colors = AVATAR_COLORS
      .map((color) => [r(), color])
      .sort((a, b) => a[0] - b[0])
      .map(([, color]) => color);
    return `<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 64 64">` +
      `<clipPath id="c"><circle cx="32" cy="32" r="32"/></clipPath>` +
      `<g clip-path="url(#c)">${AVATAR_ART[style](r, colors)}</g></svg>`;
  }
  function avatarUrl(code, size = 64) {
    const px = Math.max(16, Math.min(512, Math.round(Number(size) || 64)));
    const svg = avatarSvg(code).replace("<svg ", `<svg width="${px}" height="${px}" `);
    return `data:image/svg+xml;charset=utf-8,${encodeURIComponent(svg)}`;
  }
  let ws = null;
  let wsReady = null;
  let manualClose = false;
  let reqId = 0;
  let selfUid = null;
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
            if (info && info.uid) selfUid = info.uid;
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
    if (clearSubscriptions) {
      activeSubs.clear();
      selfUid = null;
    }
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
      "chat.message", "board.score", "presence.update", "profile.updated", "rtc.signal"]) {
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

  async function ensureSelfUid() {
    if (selfUid) return selfUid;
    try {
      const info = await connect();
      if (info && info.uid) {
        selfUid = info.uid;
        return selfUid;
      }
    } catch {
      // Fallback to HTTP profile lookup if WS handshake isn't available yet.
    }
    await myProfile();
    return selfUid;
  }

  // ---- Invite links: ?room=CODE in the page URL ---------------------------
  const ROOM_CODE = /^[A-Za-z0-9]{4,8}$/;
  function inviteUrlFor(code, { keepPlayer }) {
    if (!globalThis.location) return "";
    const url = new URL(globalThis.location.href);
    url.searchParams.set("room", code);
    if (!keepPlayer) url.searchParams.delete("mdash_player");
    return url.toString();
  }
  function invitedCode() {
    if (!globalThis.location) return null;
    const code = new URLSearchParams(globalThis.location.search).get("room");
    return code && ROOM_CODE.test(code) ? code.toUpperCase() : null;
  }
  function clearInvite() {
    if (!globalThis.location || !globalThis.history) return;
    const url = new URL(globalThis.location.href);
    if (!url.searchParams.has("room")) return;
    url.searchParams.delete("room");
    globalThis.history.replaceState(null, "", url);
  }

  // ---- Players: one-line guest accounts ------------------------------------
  function randomTag() {
    const bytes = globalThis.crypto.getRandomValues(new Uint8Array(8));
    return Array.from(bytes, (b) => "abcdefghijklmnopqrstuvwxyz0123456789"[b % 36]).join("");
  }
  async function myProfile() {
    const card = (await request("GET", "/v1/profiles/me")).profile;
    if (card && card.userId) selfUid = card.userId;
    return card;
  }
  const auth = {
    get signedIn() {
      return Boolean(stash?.token);
    },
    /** The signed-in player's card. Rejects with status 401 when signed out or expired. */
    me: myProfile,
    /** Resumes this tab's player, or signs up a fresh guest. Returns their profile card. */
    async guest({ displayName } = {}) {
      if (!stash || typeof stash.signup !== "function") {
        throw new Error("mDash.auth.guest() needs the m-stash client (use the one-tag embed)");
      }
      if (stash.token) {
        try {
          return await myProfile();
        } catch (err) {
          if (err.status !== 401) throw err;
          stash.logout?.();
        }
      }
      for (let attempt = 0; ; attempt++) {
        const tag = randomTag();
        try {
          await stash.signup({
            email: `guest-${tag}@guest.m-dash.dev`,
            password: `${globalThis.crypto.randomUUID()}-${tag}`,
            username: `guest-${tag}`,
          });
          break;
        } catch (err) {
          if (err.status !== 409 || attempt >= 2) throw err;
        }
      }
      const card = await myProfile();
      if (!displayName) return card;
      return (await request("PATCH", "/v1/profiles/me", { displayName })).profile;
    },
    signOut() {
      selfUid = null;
      stash?.logout?.();
    },
  };

  // ---- UI helpers: safe, zero-CSS DOM nodes --------------------------------
  function avatarNode(player, size = 24) {
    const img = globalThis.document.createElement("img");
    img.alt = "";
    img.width = img.height = size;
    img.src = avatarUrl(isAvatar(player?.avatar) ? player.avatar : avatarFor(player?.userId ?? player?.uid), size * 2);
    img.style.borderRadius = "50%";
    img.style.verticalAlign = "middle";
    img.style.flex = "none";
    return img;
  }
  function playerTag(player, { size = 24, suffix = "" } = {}) {
    const span = globalThis.document.createElement("span");
    span.style.display = "inline-flex";
    span.style.alignItems = "center";
    span.style.gap = "7px";
    span.style.minWidth = "0";
    const name = player?.displayName || player?.username || "…";
    span.append(avatarNode(player, size), `${name}${suffix}`);
    return span;
  }

  // Seats in a rules room: the stored chairs with leavers emptied, then newcomers
  // (in join order) in the first empty chair, up to seatCap. Mirrors seats_expr in
  // the server's rules engine, so room.seats is what the next move will see.
  function seatsOf(r) {
    const ids = (Array.isArray(r.members) ? r.members : []).map((m) => m.userId);
    if (r.writePolicy !== "rules") return ids;
    const cap = Number(r.seatCap) || 64;
    const seats = (Array.isArray(r.rulesSeats) ? r.rulesSeats : []).map((u) => (ids.includes(u) ? u : null));
    for (const u of ids) {
      if (seats.includes(u)) continue;
      const hole = seats.indexOf(null);
      if (hole >= 0) seats[hole] = u;
      else if (seats.length < cap) seats.push(u);
    }
    return seats;
  }

  function wrapRoom(roomData) {
    const code = roomData.code;
    const ch = `room:${code}`;
    const subReady = subscribe(ch).catch(() => {});
    let hostHandler = null;
    let draining = null;
    let pulseTimer = null;
    let syncing = 0;
    let pendingDispatches = 0;
    const PULSE_MS = 5000;
    let lastHostId = roomData.hostId || null;

    // Every source of a host change (pulse, sync, a fetched snapshot) funnels
    // through here, so "host.changed" fires exactly once per change.
    function noteHost(hostId) {
      if (!hostId || hostId === lastHostId) return;
      const previousHostId = lastHostId;
      lastHostId = hostId;
      emit(`${ch}:host.changed`, { hostId, previousHostId });
    }

    function memberAt(uid) {
      const members = Array.isArray(room.members) ? room.members : [];
      const seat = members.findIndex((m) => m.userId === uid);
      return { seat, member: seat >= 0 ? members[seat] : null, members };
    }

    async function runHandler(action, callerId, intentId = null) {
      const { seat, member, members } = memberAt(callerId);
      const reject = (msg, errCode = "rule_rejected") => {
        const e = new Error(msg || "Rejected");
        e.code = errCode;
        throw e;
      };
      return await hostHandler(action, {
        room,
        state: room.state,
        callerId,
        caller: member,
        callerSeat: seat,
        members,
        intentId,
        reject,
      });
    }

    // Claims and runs waiting actions one at a time while this tab is the host.
    function drainIntents() {
      if (draining || !hostHandler) return draining;
      draining = (async () => {
        try {
          await ensureSelfUid().catch(() => null);
          while (hostHandler && selfUid && room.hostId === selfUid) {
            const { intent } = await request("POST", `/v1/rooms/${code}/intents/next`);
            if (!intent) break;
            let outcome;
            try {
              const result = await runHandler(intent.action, intent.from, intent.id);
              outcome = { ok: true, result: result ?? null };
            } catch (err) {
              outcome = { ok: false, error: err?.message || "Action rejected", code: err?.code || "rule_rejected" };
            }
            await request("POST", `/v1/rooms/${code}/intents/${encodeURIComponent(intent.id)}/done`, outcome).catch(() => {});
          }
        } catch {
          // Lost the host role or the connection; the next pulse or nudge retries.
        } finally {
          draining = null;
        }
      })();
      return draining;
    }

    function wantsPulse() {
      return Boolean(hostHandler) || ((syncing > 0) && room.writePolicy === "host");
    }

    // Host: heartbeat. Next-in-line member or anyone waiting on the host: takeover check.
    async function pulseOnce() {
      const uid = selfUid || (await ensureSelfUid().catch(() => null));
      if (!uid) return;
      const members = Array.isArray(room.members) ? room.members : [];
      const nextInLine = members.find((m) => m.userId !== room.hostId);
      const isHost = room.hostId === uid;
      if (!isHost && nextInLine?.userId !== uid && pendingDispatches === 0) return;
      // Over the socket, the server keeps beating for this tab while the browser
      // answers pings, so a host in a background tab (throttled timers) stays host.
      let res;
      try {
        res = await send({ op: "room.pulse", code });
      } catch (err) {
        if (err && err.code) throw err;
        res = await request("POST", `/v1/rooms/${code}/pulse`);
      }
      if (res.hostId) {
        room.hostId = res.hostId;
        noteHost(res.hostId);
      }
      if (res.isHost && res.pending > 0) drainIntents();
    }

    function startPulse() {
      if (pulseTimer || !wantsPulse()) return;
      pulseOnce().catch(() => {});
      pulseTimer = setInterval(() => pulseOnce().catch(() => {}), PULSE_MS);
    }

    function maybeStopPulse() {
      if (pulseTimer && !wantsPulse()) {
        clearInterval(pulseTimer);
        pulseTimer = null;
      }
    }

    function applyDoc(doc) {
      if (!doc || (doc.code && doc.code !== code)) return false;
      if (typeof doc.stateVersion === "number" && doc.stateVersion < (room.stateVersion || 0)) {
        return false;
      }
      Object.assign(room, doc);
      noteHost(room.hostId);
      return true;
    }

    const room = {
      ...roomData,
      get myUid() {
        return selfUid;
      },
      /** One userId per seat. In rules rooms seats never shift: a leaver's seat is null until a newcomer takes it. */
      get seats() {
        return seatsOf(this);
      },
      /** Your seat index (what rules see as $$seat), or -1 when you're only watching. */
      get mySeat() {
        return selfUid ? seatsOf(this).indexOf(selfUid) : -1;
      },
      isHost() {
        return Boolean(selfUid && this.hostId === selfUid);
      },
      on(ev, fn) {
        if (ev === "state") return on(`${ch}:room.updated`, fn);
        if (ev === "chat") return on(`${ch}:chat.message`, fn);
        if (ev === "signal") return on("rtc.signal", fn);
        return on(`${ch}:${ev}`, fn);
      },
      /** Subscribes, fetches a fresh snapshot, ignores stale versions, and refetches on resync. */
      sync(onChange) {
        let stopped = false;
        const notify = (doc) => {
          if (stopped) return;
          if (applyDoc(doc) && typeof onChange === "function") onChange(room);
        };
        const offState = room.on("state", notify);
        const offClosed = room.on("room.closed", notify);
        const offHost = room.on("host.changed", () => {
          if (!stopped && typeof onChange === "function") onChange(room);
        });
        syncing++;
        startPulse();
        const refresh = () => {
          if (stopped) return Promise.resolve(room);
          return request("GET", `/v1/rooms/${encodeURIComponent(code)}`).then(notify).then(() => room).catch(() => room);
        };
        const offResync = on("resync", refresh);
        // Background tabs miss frames; catch up whenever the page is shown again.
        const onVisible = () => {
          if (globalThis.document && globalThis.document.visibilityState === "visible") refresh();
        };
        globalThis.document?.addEventListener?.("visibilitychange", onVisible);
        const ready = (async () => {
          await subReady;
          await ensureSelfUid().catch(() => null);
          const snap = await request("GET", `/v1/rooms/${encodeURIComponent(code)}`);
          notify(snap);
          return room;
        })();
        const stop = () => {
          if (stopped) return;
          stopped = true;
          offState();
          offClosed();
          offHost();
          offResync();
          syncing--;
          maybeStopPulse();
          globalThis.document?.removeEventListener?.("visibilitychange", onVisible);
        };
        stop.ready = ready;
        stop.refresh = refresh;
        return stop;
      },
      async setState(state, { ifVersion } = {}) {
        const res = await request("PUT", `/v1/rooms/${code}/state`, { state, ifVersion });
        this.state = res.state;
        this.stateVersion = res.stateVersion;
        return res;
      },
      /** Optimistic CAS update with automatic merge-and-retry on version_conflict. */
      async update(change, { maxAttempts = 5 } = {}) {
        for (let attempt = 0; attempt < maxAttempts; attempt++) {
          const baseState = typeof structuredClone === "function"
            ? structuredClone(this.state || {})
            : JSON.parse(JSON.stringify(this.state || {}));
          const next = await change(baseState);
          try {
            const res = await this.setState(next, { ifVersion: this.stateVersion });
            return { ...res, state: this.state, stateVersion: this.stateVersion };
          } catch (err) {
            if (err.code !== "version_conflict" || attempt + 1 >= maxAttempts) throw err;
            if (err.data) {
              this.state = err.data.state;
              this.stateVersion = err.data.stateVersion;
            }
          }
        }
      },
      /** Runs one or more atomic server-blind vault operations (deck, reveal, seal, roll, patch). */
      vault: {
        async run(steps, { ifVersion } = {}) {
          const body = Array.isArray(steps) ? { steps, ifVersion } : { ...steps, ifVersion: steps.ifVersion ?? ifVersion };
          const res = await request("POST", `/v1/rooms/${code}/vault`, body);
          room.state = res.state;
          if (res.myVault !== undefined) room.myVault = res.myVault;
          room.stateVersion = res.stateVersion;
          if (res.status) room.status = res.status;
          return res;
        },
      },
      deck: {
        shuffle: (deck, cards, opts) => room.vault.run([{ op: "shuffle", deck, cards }], opts),
        deal: (deck, { to = "*", count = 1, key = "cards", append = false, ifVersion } = {}) =>
          room.vault.run([{ op: "deal", deck, to, count, key, append }], { ifVersion }),
        draw: (deck, { count = 1, to = "drawn", append = false, ifVersion } = {}) =>
          room.vault.run([{ op: "draw", deck, count, to, append }], { ifVersion }),
        drawHidden: (deck, { key = "hidden", count = 1, ifVersion } = {}) =>
          room.vault.run([{ op: "drawHidden", deck, key, count }], { ifVersion }),
        reveal: (key, { to = key, append = false, ifVersion } = {}) =>
          room.vault.run([{ op: "reveal", key, to, append }], { ifVersion }),
      },
      seal: (key, value, opts) => room.vault.run([{ op: "seal", key, value }], opts),
      revealSealed: (key, { to = `revealed.${key}`, ifVersion } = {}) =>
        room.vault.run([{ op: "revealSealed", key, to }], { ifVersion }),
      roll: ({ sides = 6, count = 1, to = "lastRoll", ifVersion } = {}) =>
        room.vault.run([{ op: "roll", sides, count, to }], { ifVersion }),
      patch: (set, { status, ifVersion } = {}) =>
        room.vault.run([{ op: "patch", set, status }], { ifVersion }),
      /**
       * Registers the host's game logic. Actions from room.dispatch are stored on
       * the server and handed to whoever hosts, in arrival order, so they survive
       * reconnects and host takeovers. Every player should register the same
       * handler: if the host vanishes, the next one picks up where it left off.
       */
      host(handler) {
        hostHandler = handler;
        ensureSelfUid().catch(() => null);
        const offNudge = room.on("mdash.intent", () => drainIntents());
        const offState = room.on("state", (doc) => {
          if (doc && doc.hostId && doc.hostId === selfUid) drainIntents();
        });
        startPulse();
        drainIntents();
        return () => {
          if (hostHandler === handler) hostHandler = null;
          offNudge();
          offState();
          maybeStopPulse();
        };
      },
      /**
       * Sends an action to the host and resolves with what the host's handler
       * returned (or rejects with its error). Runs locally when you are the host.
       */
      async dispatch(action, { timeoutMs = 30000 } = {}) {
        await subReady;
        const uid = await ensureSelfUid();
        if (uid && room.hostId === uid && hostHandler) {
          return await runHandler(action, uid);
        }
        const { id } = await request("POST", `/v1/rooms/${code}/intents`, { action, timeoutMs });
        return await new Promise((resolve, reject) => {
          let settled = false;
          let polls = 0;
          const finish = (fn, value) => {
            if (settled) return;
            settled = true;
            clearInterval(timer);
            off();
            pendingDispatches--;
            fn(value);
          };
          const check = async () => {
            try {
              const res = await request("GET", `/v1/rooms/${code}/intents/${encodeURIComponent(id)}`);
              if (res.status === "done") {
                if (res.ok) finish(resolve, res.result ?? undefined);
                else {
                  const e = new Error(res.error || "Action rejected");
                  e.code = res.code || "rule_rejected";
                  finish(reject, e);
                }
              } else if (res.status === "expired") {
                const e = new Error("The host did not respond in time");
                e.code = "host_timeout";
                finish(reject, e);
              }
            } catch (err) {
              if (err.status === 401 || err.status === 403 || err.status === 404) finish(reject, err);
            }
          };
          pendingDispatches++;
          const off = room.on("mdash.intent_done", (ev) => {
            if (ev && ev.data && ev.data.id === id) check();
          });
          // Fallback polling; every few polls also check whether the host went silent.
          const timer = setInterval(() => {
            polls++;
            check();
            if (polls % 3 === 0) pulseOnce().catch(() => {});
          }, 2000);
          setTimeout(() => check(), timeoutMs + 500);
        });
      },
      /** Host only: removes a player from the room. */
      kick(userId) {
        return request("POST", `/v1/rooms/${code}/kick`, { userId });
      },
      /**
       * Sends a move to the server-side rules (or WASM referee):
       * room.act("hit"), room.act("move", { cell: 4 }), or room.act({ type: "move", cell: 4 }).
       * Rejected moves throw with the rule's message (err.code === "rule_rejected").
       */
      async act(action, params, opts) {
        let ifVersion;
        if (typeof action === "string") {
          action = { ...(params || {}), type: action };
          ifVersion = opts?.ifVersion;
        } else {
          ifVersion = params?.ifVersion;
        }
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
      // Unpersisted relay to everyone in the room (cursors, emotes); listen with room.on(event, fn).
      broadcast(event, data) {
        return send({ op: "room.broadcast", code, event, data });
      },
      /** This room's invite link: the current page with ?room=CODE. */
      inviteUrl() {
        return inviteUrlFor(code, { keepPlayer: false });
      },
      /** Puts ?room=CODE in the address bar, so the page URL is the invite link. */
      pinInvite() {
        const url = inviteUrlFor(code, { keepPlayer: true });
        if (url) globalThis.history?.replaceState(null, "", url);
        return room.inviteUrl();
      },
      leave() {
        activeSubs.delete(ch);
        hostHandler = null;
        syncing = 0;
        maybeStopPulse();
        if (ws) send({ op: "room.unhost", code }).catch(() => {});
        if (invitedCode() === code) clearInvite();
        return request("POST", `/v1/rooms/${code}/leave`);
      },
    };
    return room;
  }

  const api = {
    appKey: app,
    dashUrl: base,
    stash,
    connect,
    disconnect,
    subscribe,
    live,
    on,
    auth,
    /**
     * Calls a server function deployed in Studio → ⚡ Functions and resolves with
     * what it returned. A function's own error code (e.code = "…") becomes err.code.
     */
    fn: async (name, args) => {
      try {
        const res = await request("POST", `/v1/fn/${encodeURIComponent(name)}`, { args: args === undefined ? null : args });
        return res.result;
      } catch (err) {
        if (err.code === "fn_error" && err.data && err.data.code) {
          err.kind = "fn_error";
          err.code = err.data.code;
        }
        throw err;
      }
    },
    /** Server-proxied generative AI (no key in the page). Bots and dealers belong in rules or room.host. */
    ai: {
      ask: (prompt, opts = {}) => request("POST", "/v1/ai/ask", { ...opts, prompt }),
    },
    ui: {
      avatar: avatarNode,
      playerTag,
    },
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
      /** The ?room=CODE invite in this page's URL, or null. */
      invitedCode,
      /** Joins the room in this page's ?room=CODE invite, or resolves null when there is none. */
      joinInvite: async () => {
        const code = invitedCode();
        return code ? wrapRoom(await request("POST", `/v1/rooms/${encodeURIComponent(code)}/join`)) : null;
      },
      clearInvite,
      list: (mode) => request("GET", `/v1/rooms${mode ? `?mode=${encodeURIComponent(mode)}` : ""}`),
      act: (code, action, { ifVersion } = {}) =>
        request("POST", `/v1/rooms/${encodeURIComponent(code)}/action`, { action, ifVersion }),
      /** Rules that run inside MongoDB, per room mode. put/remove need a game admin token. */
      rules: {
        get: (mode) => request("GET", `/v1/rooms/modes/${encodeURIComponent(mode)}/rules`),
        put: (mode, rules) => request("PUT", `/v1/rooms/modes/${encodeURIComponent(mode)}/rules`, { rules }),
        remove: (mode) => request("DELETE", `/v1/rooms/modes/${encodeURIComponent(mode)}/rules`),
      },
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
    profile: {
      me: async () => (await request("GET", "/v1/profiles/me")).profile,
      update: async (patch) => (await request("PATCH", "/v1/profiles/me", patch)).profile,
      get: async ({ ids = [], usernames = [] } = {}) => {
        const q = new URLSearchParams();
        if (ids.length) q.set("ids", ids.join(","));
        if (usernames.length) q.set("usernames", usernames.join(","));
        return (await request("GET", `/v1/profiles?${q}`)).profiles;
      },
      watch: async (fn) => {
        const off = on("profiles:profile.updated", fn);
        await subscribe("profiles");
        return off;
      },
    },
    avatars: {
      styles: [...AVATAR_STYLES],
      isValid: isAvatar,
      url: avatarUrl,
      svg: avatarSvg,
      random: randomAvatar,
      defaultFor: avatarFor,
      /** The avatar a player shows: their chosen one, else their default. */
      of: (player) => (isAvatar(player?.avatar) ? player.avatar : avatarFor(player?.userId ?? player?.uid)),
    },
  };
  api.ui.profileButton = (opts) => profileButton(opts);
  api.ui.invite = (room) => inviteBar(room);
  api.ui.lobby = (container, opts) => createLobby(container, opts);
  return api;

  // ---- Drop-in UI: lobby, profile editor, invite bar ------------------------
  // Plain DOM with a small injected stylesheet (works under hosted-game CSPs).
  // Every player-supplied string is inserted as text, never HTML. Theme with
  // CSS variables: --mdash-accent, --mdash-bg, --mdash-panel, --mdash-text.
  function el(tag, props = {}, ...children) {
    const node = globalThis.document.createElement(tag);
    for (const [key, value] of Object.entries(props)) {
      if (value == null || value === false) continue;
      if (key === "class") node.className = value;
      else if (key.startsWith("on")) node.addEventListener(key.slice(2), value);
      else if (key in node && key !== "list") node[key] = value;
      else node.setAttribute(key, value === true ? "" : value);
    }
    node.append(...children.flat().filter((c) => c != null && c !== false));
    return node;
  }

  function injectStyles() {
    const doc = globalThis.document;
    if (doc.getElementById("mdash-ui-style")) return;
    doc.head.append(el("style", { id: "mdash-ui-style", textContent: `
.mdash-ui{--a:var(--mdash-accent,#00ed64);--b:var(--mdash-accent-2,#22d3ee);--p:var(--mdash-panel,rgba(255,255,255,.045));--l:var(--mdash-line,rgba(255,255,255,.1));--t:var(--mdash-text,#eef1f7);--m:var(--mdash-muted,#8b93a7);color:var(--t);font:inherit;display:grid;gap:14px}
.mdash-ui *{box-sizing:border-box}
.mdash-card{background:var(--p);border:1px solid var(--l);border-radius:18px;padding:20px;display:grid;gap:12px}
.mdash-ui h2{margin:0;font-size:22px;letter-spacing:-.02em}
.mdash-ui button,.mdash-dialog button{font:inherit;cursor:pointer;border-radius:12px;border:1px solid var(--l,rgba(255,255,255,.1));background:transparent;color:inherit;padding:11px 15px}
.mdash-ui button:disabled{opacity:.45;cursor:default}
.mdash-ui .mdash-primary,.mdash-dialog .mdash-primary{border:0;font-weight:700;color:#06120b;background:linear-gradient(135deg,var(--a,#00ed64),var(--b,#22d3ee))}
.mdash-ui input,.mdash-dialog input{font:inherit;width:100%;padding:11px 13px;border-radius:12px;border:1px solid var(--l,rgba(255,255,255,.1));background:rgba(0,0,0,.3);color:inherit}
.mdash-row{display:flex;gap:10px;flex-wrap:wrap;align-items:center}
.mdash-grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(150px,1fr));gap:10px}
.mdash-join{display:flex;gap:8px}.mdash-join input{text-transform:uppercase;letter-spacing:.2em}
.mdash-status{min-height:22px;color:var(--m);font-size:14px}.mdash-status[data-tone=bad]{color:#ff6b8b}.mdash-status[data-tone=good]{color:var(--a)}
.mdash-chip{position:relative;display:inline-flex;align-items:center;gap:8px;padding:4px 12px 4px 4px!important;border-radius:999px!important;font-size:13px;background:var(--p,rgba(255,255,255,.05))}
.mdash-lv{font-size:11px;font-weight:700;padding:1px 7px;border-radius:999px;color:#06120b;background:linear-gradient(135deg,var(--a,#00ed64),var(--b,#22d3ee))}
.mdash-xp-pop{position:absolute;left:50%;top:-6px;transform:translate(-50%,0);font-size:12px;font-weight:800;color:var(--a,#00ed64);pointer-events:none;animation:mdash-xp 1.8s ease-out forwards;white-space:nowrap}
@keyframes mdash-xp{0%{opacity:0;transform:translate(-50%,4px)}15%{opacity:1}100%{opacity:0;transform:translate(-50%,-22px)}}
.mdash-xp-toast{position:fixed;right:16px;bottom:16px;z-index:2147483000;padding:10px 16px;border-radius:999px;font:800 14px/1.2 system-ui,sans-serif;color:#06120b;background:linear-gradient(135deg,var(--mdash-accent,#00ed64),var(--mdash-accent-2,#22d3ee));box-shadow:0 8px 30px rgba(0,0,0,.4);pointer-events:none;animation:mdash-toast 2.6s ease-out forwards}
@keyframes mdash-toast{0%{opacity:0;transform:translateY(12px)}10%,80%{opacity:1;transform:none}100%{opacity:0;transform:translateY(-6px)}}
.mdash-link{border:0!important;padding:0!important;background:none!important;color:var(--m)!important;text-decoration:underline;font-size:13px}
.mdash-invite{display:grid;gap:8px;padding:12px;border:1px dashed var(--l,rgba(255,255,255,.15));border-radius:14px;font-size:13px}
.mdash-invite .mdash-row{flex-wrap:nowrap}.mdash-invite input{font-size:13px}
.mdash-dialog{position:fixed;inset:0;z-index:2147483000;display:grid;place-items:center;padding:16px;background:rgba(0,0,0,.6);color:#eef1f7;font:15px/1.5 system-ui,sans-serif}
.mdash-dialog>div{width:min(420px,100%);background:#10141c;border:1px solid rgba(255,255,255,.12);border-radius:18px;padding:20px;display:grid;gap:12px}
.mdash-avatars{display:grid;grid-template-columns:repeat(4,1fr);gap:8px}
.mdash-avatars button{padding:4px;border-radius:50%;line-height:0}.mdash-avatars button[aria-pressed=true]{box-shadow:0 0 0 2px var(--b,#22d3ee)}
.mdash-avatars img{width:100%;height:auto}
.mdash-ui [hidden],.mdash-dialog [hidden]{display:none!important}` }));
  }

  /** A button showing the signed-in player; clicking it edits name and avatar. */
  function profileButton({ onChange } = {}) {
    injectStyles();
    const button = el("button", { type: "button", class: "mdash-chip", hidden: true, "aria-label": "Edit your profile" });
    let card = null;
    let following = false;
    const draw = () => {
      const level = card && card.level ? el("span", { class: "mdash-lv", title: `${card.xp || 0} XP` }, `Lv ${card.level}`) : null;
      button.replaceChildren(...(card ? [avatarNode(card, 22), card.displayName || card.username, level].filter(Boolean) : []));
      button.hidden = !card;
    };
    // XP that a game's server function awards shows up live, with a "+N XP" pop.
    const follow = () => {
      if (following || !card) return;
      following = true;
      api.profile.watch((next) => {
        if (!card || next.userId !== card.userId) return;
        const gained = (next.xp || 0) - (card.xp || 0);
        const leveled = (next.level || 1) > (card.level || 1);
        card = { ...card, ...next };
        draw();
        if (gained > 0) {
          // On the chip when it's on screen (the lobby), else a corner toast (mid-game).
          const onChip = button.isConnected && button.getClientRects().length > 0;
          const pop = el("span", { class: onChip ? "mdash-xp-pop" : "mdash-xp-toast", role: "status" },
            leveled ? `+${gained} XP · Level ${next.level}!` : `+${gained} XP`);
          (onChip ? button : globalThis.document.body).append(pop);
          setTimeout(() => pop.remove(), onChip ? 1800 : 2600);
        }
      }).catch(() => { following = false; });
    };
    button.refresh = async () => {
      try {
        card = await myProfile();
      } catch {
        card = null;
      }
      draw();
      follow();
      return card;
    };
    button.addEventListener("click", () => {
      if (!card) return;
      let picked = card.avatar;
      const name = el("input", { maxLength: 24, value: card.displayName || "", "aria-label": "Display name" });
      const grid = el("div", { class: "mdash-avatars", role: "radiogroup", "aria-label": "Avatar" });
      const note = el("div", { class: "mdash-status" });
      const shuffle = () => {
        const options = [picked, ...Array.from({ length: 7 }, (_, i) => randomAvatar(AVATAR_STYLES[i % AVATAR_STYLES.length]))];
        grid.replaceChildren(...options.map((code) => {
          const pick = el("button", { type: "button", "aria-pressed": String(code === picked) }, avatarNode({ avatar: code }, 48));
          pick.addEventListener("click", () => {
            picked = code;
            grid.querySelectorAll("button").forEach((b) => b.setAttribute("aria-pressed", String(b === pick)));
          });
          return pick;
        }));
      };
      const close = () => dialog.remove();
      const save = el("button", { type: "button", class: "mdash-primary" }, "Save");
      save.addEventListener("click", async () => {
        save.disabled = true;
        try {
          card = (await request("PATCH", "/v1/profiles/me", { displayName: name.value, avatar: picked })).profile;
          draw();
          close();
          onChange?.(card);
        } catch (err) {
          note.dataset.tone = "bad";
          note.textContent = err.message;
          save.disabled = false;
        }
      });
      const dialog = el("div", { class: "mdash-dialog", role: "dialog", "aria-label": "Your player card", onclick: (e) => e.target === dialog && close() },
        el("div", {},
          el("strong", {}, "Your player card"),
          name,
          el("div", { class: "mdash-row", style: "justify-content:space-between" },
            el("span", { style: "opacity:.7;font-size:13px" }, "Pick an avatar"),
            el("button", { type: "button", onclick: shuffle }, "Shuffle")),
          grid,
          note,
          el("div", { class: "mdash-row" }, save, el("button", { type: "button", onclick: close }, "Cancel"))));
      shuffle();
      globalThis.document.body.append(dialog);
      name.focus();
    });
    return button;
  }

  /** "Invite friends" panel with the room's link and a Copy button. */
  function inviteBar(room) {
    injectStyles();
    const link = el("input", { readOnly: true, value: room.inviteUrl(), "aria-label": "Invite link" });
    const copy = el("button", { type: "button" }, "Copy");
    copy.addEventListener("click", async () => {
      try {
        await globalThis.navigator.clipboard.writeText(link.value);
        copy.textContent = "Copied!";
        setTimeout(() => (copy.textContent = "Copy"), 1500);
      } catch {
        link.select();
      }
    });
    const code = el("strong", { style: "letter-spacing:.15em" }, room.code);
    return el("div", { class: "mdash-ui mdash-invite" }, el("span", {}, "Invite friends to room ", code, ":"), el("div", { class: "mdash-row" }, link, copy));
  }

  /**
   * A complete lobby: guest sign-in (or email), profile button, quick match,
   * private rooms, join by code, solo play, and invite links. Calls
   * onEnter(room) when a room is ready; return a cleanup function from it.
   */
  function createLobby(container, opts = {}) {
    injectStyles();
    const {
      title = "",
      mode = "default",
      maxPlayers = 2,
      writePolicy,
      initialState,
      rules,
      solo = false,
      quickMatch = true,
      privateRooms = true,
      emailSignIn = true,
      onEnter,
      onLeave,
      onSignOut,
    } = opts;
    let room = null;
    let cleanup = null;
    let busy = false;

    const status = el("div", { class: "mdash-status", role: "status" });
    const say = (text, tone = "") => {
      status.textContent = text;
      status.dataset.tone = tone;
    };
    const chip = profileButton();
    const header = el("div", { class: "mdash-row", style: "justify-content:space-between" }, title ? el("h2", {}, title) : el("span"), chip);

    const email = el("input", { type: "email", placeholder: "Email", autocomplete: "email", required: true });
    const password = el("input", { type: "password", placeholder: "Password", autocomplete: "current-password", required: true });
    const authCard = el("div", { class: "mdash-card", hidden: true },
      el("button", { type: "button", class: "mdash-primary", onclick: () => signIn(() => auth.guest()) }, "Play as guest"),
      emailSignIn
        ? el("details", {},
            el("summary", { style: "cursor:pointer;opacity:.75;font-size:14px" }, "Or sign in with an account"),
            el("form", { style: "display:grid;gap:10px;margin-top:10px", onsubmit: (e) => {
              e.preventDefault();
              signIn(async () => {
                await stash.login({ email: email.value.trim(), password: password.value });
                return myProfile();
              });
            } }, email, password, el("button", { type: "submit" }, "Sign in")))
        : null);

    const code = el("input", { maxLength: 8, placeholder: "CODE", autocomplete: "off", "aria-label": "Room code" });
    const roomCard = el("div", { class: "mdash-card", hidden: true },
      el("div", { class: "mdash-grid" },
        solo ? el("button", { type: "button", class: "mdash-primary", onclick: () => enter(() => api.rooms.create({ mode, visibility: "private", maxPlayers: 1, writePolicy, rules, state: initialState })) }, "Play solo") : null,
        quickMatch ? el("button", { type: "button", class: solo ? "" : "mdash-primary", onclick: () => enter(() => api.rooms.quickMatch({ mode, maxPlayers, writePolicy, rules, initialState })) }, "⚡ Quick match") : null,
        privateRooms ? el("button", { type: "button", onclick: () => enter(() => api.rooms.create({ mode, visibility: "private", maxPlayers, writePolicy, rules, state: initialState })) }, "＋ Private room") : null),
      privateRooms
        ? el("form", { class: "mdash-join", onsubmit: (e) => {
            e.preventDefault();
            const value = code.value.trim().toUpperCase();
            if (value) enter(() => api.rooms.join(value));
          } }, code, el("button", { type: "submit" }, "Join"))
        : null,
      el("button", { type: "button", class: "mdash-link", onclick: () => signOut() }, "Sign out"));

    const root = el("div", { class: "mdash-ui" }, header, authCard, roomCard, status);
    container.replaceChildren(root);

    function view(name) {
      container.hidden = name === "game";
      authCard.hidden = name !== "auth";
      roomCard.hidden = name !== "rooms";
    }

    function fail(err) {
      if (err && err.status === 401) return signOut("Your session expired. Sign in again.");
      say(err?.message || String(err), "bad");
    }

    async function signIn(how) {
      if (busy) return;
      busy = true;
      say("Signing in…");
      try {
        await how();
        await chip.refresh();
        say("");
        await afterSignIn();
      } catch (err) {
        fail(err);
      } finally {
        busy = false;
      }
    }

    async function afterSignIn() {
      if (api.rooms.invitedCode()) return enter(() => api.rooms.joinInvite());
      view("rooms");
    }

    async function enter(open) {
      if (busy && room) return;
      busy = true;
      say("Connecting…");
      try {
        const next = await open();
        await teardown();
        room = next;
        if (room.visibility === "private" && room.maxPlayers > 1) room.pinInvite();
        else clearInvite();
        say("");
        view("game");
        const result = await onEnter?.(room, lobby);
        cleanup = typeof result === "function" ? result : null;
      } catch (err) {
        if (err && err.status === 401) return fail(err);
        clearInvite();
        view("rooms");
        say(err && err.status === 404 ? "That room doesn't exist or has already finished." : err?.message || String(err), "bad");
      } finally {
        busy = false;
      }
    }

    async function teardown() {
      const old = room;
      room = null;
      try {
        cleanup?.();
      } catch {
        // A game's cleanup must never strand the player in a dead room.
      }
      cleanup = null;
      if (old) {
        onLeave?.(old);
        await old.leave().catch(() => {});
      }
    }

    async function signOut(message = "") {
      await teardown();
      auth.signOut();
      chip.hidden = true;
      view("auth");
      say(message);
      onSignOut?.();
    }

    const lobby = {
      element: root,
      get room() {
        return room;
      },
      /** Leaves the current room and shows the lobby again. */
      async leave(message = "") {
        await teardown();
        clearInvite();
        view("rooms");
        say(message);
      },
      /** Leaves the current room and opens a new one like it (play again). */
      async again() {
        const last = room;
        if (!last) return view("rooms");
        if (last.visibility === "private") {
          return enter(() => api.rooms.create({ mode, visibility: "private", maxPlayers: last.maxPlayers, writePolicy, rules, state: initialState }));
        }
        return enter(() => api.rooms.quickMatch({ mode, maxPlayers, writePolicy, rules, initialState }));
      },
      say,
      signOut,
      profileButton: chip,
    };

    // Resume a session, or skip the sign-in screen in Studio's two-player preview.
    if (stash?.token || api.player) signIn(() => auth.guest());
    else view("auth");
    return lobby;
  }
}"##;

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

  function MStashClient({ apiUrl = DEFAULT_STASH_URL, appKey, token = null, persist = null, scope = null, onTokenChange = null } = {}) {
    if (typeof appKey !== "string" || !appKey.startsWith("pk_")) {
      throw new Error("MStashClient needs a publishable app key (pk_...)");
    }
    if (typeof token === "string" && token.startsWith("sk_")) {
      throw new Error("Secret keys (sk_...) must never be used in browser code");
    }
    const store = tokenStore(persist);
    // A scope (?mdash_player=2) gives side-by-side test panes their own player.
    const storageKey = scope ? `m-stash:token:${appKey}:${scope}` : `m-stash:token:${appKey}`;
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
    scope = null,
    token = null,
  } = {}) {
    let dashRef = null;
    const stash = new MStashClient({
      apiUrl: stashUrl,
      appKey,
      token,
      persist,
      scope,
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
  let scope = null;
  try {
    const requested = new URLSearchParams(global.location ? global.location.search : "").get("mdash_player");
    scope = requested && /^[a-z0-9-]{1,16}$/i.test(requested) ? `p-${requested.toLowerCase()}` : null;
  } catch {
    scope = null;
  }

  try {
    const bundle = createGameBundle({ appKey, dashUrl, stashUrl, persist, scope });
    bundle.dash.player = scope;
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
  avatar: AvatarId;
}

export type AvatarStyle = "pixels" | "rings" | "orbit" | "bauhaus";

/** A generated avatar: style plus an 8-hex-digit seed, e.g. "pixels:3f9a1c2b". Draw it with `mDash.avatars.url`. */
export type AvatarId = `${AvatarStyle}:${string}`;

/** A player's card in this game. `username` is their m-stash handle and never changes. */
export interface PlayerProfile {
  _id?: string;
  appId: string;
  userId: string;
  username: string;
  displayName: string;
  avatar: AvatarId;
  bio?: string;
  /** XP a server function gave this player (`players.addXp`); players can't set it. */
  xp?: number;
  /** 1 + floor(sqrt(xp / 50)): level 2 at 50 XP, 3 at 200, 4 at 450. */
  level?: number;
  createdAt?: string;
  updatedAt?: string;
}

/** Fields to change. `null` resets: displayName to the username, avatar to the default, bio to none. */
export interface ProfileUpdate {
  /** 1–24 characters with at least one letter or digit; staff-like names are refused. */
  displayName?: string | null;
  avatar?: AvatarId | null;
  /** Up to 140 characters. */
  bio?: string | null;
}

export type RoomVisibility = "public" | "private";
export type RoomStatus = "open" | "playing" | "closed";
export type RoomWritePolicy = "any" | "host" | "wasm" | "rules";
/** Built-in rulebooks any game can use with `rules: "…"` (no deploy needed). */
export type BuiltinRules = "tic-tac-toe" | "sealed-rps" | "blackjack" | "dice-race";
export type PresenceStatus = "online" | "away" | "in_game";

export interface BoardEntry {
  _id: string;
  appId: string;
  board: string;
  period: string;
  userId: string;
  username: string;
  displayName: string;
  avatar: AvatarId;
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
  avatar: AvatarId;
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
  /** For `writePolicy: "rules"`: the built-in rulebook id, or "deployed" (the mode's rules). */
  rules?: BuiltinRules | "deployed" | string;
  /** Rules rooms: seats as of the last move. Read `room.seats` instead, which also accounts for joins and leaves since. */
  rulesSeats?: (string | null)[];
  /** Rules rooms: how many seats the table has. */
  seatCap?: number;
  state: TState;
  /** Caller's own dealt cards / sealed picks from Blind Vault (never visible to other players or host). */
  myVault?: Record<string, unknown>;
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
  /** Run this room's rules inside MongoDB. Rules deployed to the mode always win. */
  rules?: BuiltinRules | string;
  state?: TState;
}

export interface QuickMatchOptions<TState = Record<string, unknown>> {
  mode?: string;
  maxPlayers?: number;
  writePolicy?: "any" | "host";
  /** Only matches rooms under the same rules. Rules deployed to the mode always win. */
  rules?: BuiltinRules | string;
  initialState?: TState;
}

export interface ChatMessage {
  _id: string;
  appId: string;
  channel: string;
  senderId: string;
  /** The sender's username. */
  senderName: string;
  /** Display name and avatar at the time the message was sent. */
  senderDisplayName: string;
  senderAvatar: AvatarId;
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
  displayName: string;
  avatar: AvatarId;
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
  /** Rules rooms: the action that ran. */
  action?: string;
  /** WASM rooms only. */
  fuelUsed?: number;
  durationUs?: number;
}

export interface RuleParamInfo {
  type: "int" | "number" | "string" | "bool";
  min?: number;
  max?: number;
  oneOf?: unknown[];
  optional?: boolean;
}

export interface RulesInfo {
  mode?: string;
  name: string;
  description: string;
  seats: number | null;
  actions: Record<string, { params: Record<string, RuleParamInfo> }>;
  /** Admins only. */
  source?: Record<string, unknown>;
  sha256?: string;
  updatedAt?: string;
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

export interface VaultRollResult {
  dice: number[];
  total: number;
  sides: number;
  by: string;
}

export type VaultStep =
  | { op: "shuffle"; deck: string; cards?: unknown[] }
  | { op: "deal"; deck: string; to: string; count?: number; key?: string; append?: boolean }
  | { op: "draw"; deck: string; to: string; count?: number; append?: boolean }
  | { op: "drawHidden"; deck: string; key: string; count?: number }
  | { op: "reveal"; key: string; to: string; append?: boolean }
  | { op: "seal"; key: string; value: unknown }
  | { op: "revealSealed"; key: string; to: string }
  | { op: "roll"; sides?: number; count?: number; to?: string }
  | { op: "patch"; set?: Record<string, unknown>; status?: RoomStatus };

export interface VaultResult<TState = Record<string, unknown>> {
  state: TState;
  myVault?: Record<string, unknown>;
  stateVersion: number;
  status: RoomStatus;
  drawn?: Record<string, unknown[]>;
  rolls?: Record<string, VaultRollResult>;
}

export interface HostIntentContext<TState = Record<string, unknown>> {
  room: DashRoom<TState>;
  state: TState;
  callerId: string;
  caller: RoomMember | null;
  callerSeat: number;
  members: RoomMember[];
  /** Server id of a dispatched action (null when the host acted locally); use it to dedupe after a takeover. */
  intentId: string | null;
  /** Refuse the action; the sender's dispatch rejects with this message and code. */
  reject(message?: string, code?: string): never;
}

export interface HostChangedEvent {
  hostId: string;
  /** Who hosted before: they left, or went silent and were replaced. */
  previousHostId: string | null;
}

export interface LobbyOptions<TState = Record<string, unknown>> {
  title?: string;
  mode?: string;
  maxPlayers?: number;
  writePolicy?: "any" | "host";
  initialState?: TState;
  /** Authoritative rules that run inside MongoDB, e.g. "tic-tac-toe". */
  rules?: BuiltinRules | string;
  /** Show "Play solo" (a private one-seat room). */
  solo?: boolean;
  quickMatch?: boolean;
  privateRooms?: boolean;
  emailSignIn?: boolean;
  /** Called with a ready room (the lobby hides itself). Return a cleanup function. */
  onEnter?(room: DashRoom<TState>, lobby: Lobby<TState>): void | (() => void) | Promise<void | (() => void)>;
  onLeave?(room: DashRoom<TState>): void;
  onSignOut?(): void;
}

export interface Lobby<TState = Record<string, unknown>> {
  element: HTMLElement;
  readonly room: DashRoom<TState> | null;
  /** Leaves the room and shows the lobby again. */
  leave(message?: string): Promise<void>;
  /** Leaves and opens a fresh room of the same kind (play again). */
  again(): Promise<void>;
  say(text: string, tone?: "" | "good" | "bad"): void;
  signOut(message?: string): Promise<void>;
  profileButton: HTMLButtonElement;
}

export interface RoomSyncHandle<TState = Record<string, unknown>> {
  (): void;
  ready: Promise<DashRoom<TState>>;
  /** Refetches the room now (also runs automatically on resync and when the tab is shown again). */
  refresh(): Promise<DashRoom<TState>>;
}

export interface AiAskOptions {
  /** The game's own instructions, appended after m-dash's platform rules. */
  system?: string;
  /** Ask for JSON back (implied by `schema`); the parsed value arrives as `json`. */
  json?: boolean;
  /** Response schema, e.g. { type: "object", properties: { question: { type: "string" } } }. */
  schema?: Record<string, unknown>;
  /** 0–1.5, default 0.9. */
  temperature?: number;
  /** 16–2048 output tokens, default 512. */
  maxTokens?: number;
}

export interface AiAskResult<TJson = unknown> {
  text: string;
  json?: TJson;
  usage: { today: number; cap: number };
}

export interface DashRoom<TState = Record<string, unknown>> extends RoomData<TState> {
  readonly myUid: string | null;
  /** One userId per seat. In rules rooms seats never shift: a leaver's seat is null until a newcomer takes it. */
  readonly seats: (string | null)[];
  /** Your seat index (what rules see as `$$seat`), or -1 when you're only watching. */
  readonly mySeat: number;
  isHost(): boolean;
  on(event: "state", fn: (room: RoomData<TState>) => void): () => void;
  on(event: "chat", fn: (message: ChatMessage) => void): () => void;
  on<TPayload = unknown>(event: "signal", fn: (signal: RtcSignalEvent<TPayload>) => void): () => void;
  on<T = unknown>(event: string, fn: (data: T) => void): () => void;
  /** Subscribes, snapshots, ignores stale versions, and handles `resync` automatically. */
  sync(onChange?: (room: DashRoom<TState>) => void): RoomSyncHandle<TState>;
  setState(
    state: TState,
    opts?: { ifVersion?: number }
  ): Promise<{ state: TState; stateVersion: number }>;
  /** Optimistic CAS state update with automatic merge-and-retry on `version_conflict`. */
  update(
    change: (state: TState) => TState | Promise<TState>,
    opts?: { maxAttempts?: number }
  ): Promise<{ state: TState; stateVersion: number }>;
  /** Server-blind vault operations (decks, hidden cards, sealed picks, fair dice, patches). */
  vault: {
    run(
      steps: VaultStep[] | { steps: VaultStep[]; ifVersion?: number },
      opts?: { ifVersion?: number }
    ): Promise<VaultResult<TState>>;
  };
  deck: {
    shuffle(deck: string, cards?: unknown[], opts?: { ifVersion?: number }): Promise<VaultResult<TState>>;
    deal(
      deck: string,
      opts?: { to?: string; count?: number; key?: string; append?: boolean; ifVersion?: number }
    ): Promise<VaultResult<TState>>;
    draw(
      deck: string,
      opts?: { count?: number; to?: string; append?: boolean; ifVersion?: number }
    ): Promise<VaultResult<TState>>;
    drawHidden(
      deck: string,
      opts?: { key?: string; count?: number; ifVersion?: number }
    ): Promise<VaultResult<TState>>;
    reveal(
      key: string,
      opts?: { to?: string; append?: boolean; ifVersion?: number }
    ): Promise<VaultResult<TState>>;
  };
  seal(key: string, value: unknown, opts?: { ifVersion?: number }): Promise<VaultResult<TState>>;
  revealSealed(
    key: string,
    opts?: { to?: string; ifVersion?: number }
  ): Promise<VaultResult<TState>>;
  roll(opts?: {
    sides?: number;
    count?: number;
    to?: string;
    ifVersion?: number;
  }): Promise<VaultResult<TState>>;
  patch(
    set: Record<string, unknown>,
    opts?: { status?: RoomStatus; ifVersion?: number }
  ): Promise<VaultResult<TState>>;
  /**
   * Listen-server authority. Every player registers the same handler; whoever hosts runs it.
   * Actions are queued on the server, so they survive reconnects, and if the host goes
   * silent another member takes over automatically and continues the queue.
   */
  host<TAction = Record<string, unknown>, TResult = unknown>(
    handler: (action: TAction, ctx: HostIntentContext<TState>) => TResult | Promise<TResult>
  ): () => void;
  /** This room's invite link (the current page with ?room=CODE). */
  inviteUrl(): string;
  /** Puts ?room=CODE in the address bar and returns the invite link. */
  pinInvite(): string;
  /** Host only: removes a player from the room. */
  kick(userId: string): Promise<RoomData<TState>>;
  /** Fires when the host changes, including automatic takeovers. */
  on(event: "host.changed", fn: (ev: HostChangedEvent) => void): () => void;
  /** Sends an action to the host and resolves with the handler's return value (runs locally if you host). */
  dispatch<TAction = Record<string, unknown>, TResult = unknown>(
    action: TAction,
    opts?: { timeoutMs?: number }
  ): Promise<TResult>;
  /** A move for the server-side rules: room.act("move", { cell: 4 }). Rejections throw with the rule's message. */
  act(type: string, params?: Record<string, unknown>, opts?: { ifVersion?: number }): Promise<RoomActionResult<TState>>;
  act<TAction = Record<string, unknown>>(
    action: TAction,
    opts?: { ifVersion?: number }
  ): Promise<RoomActionResult<TState>>;
  chat(text: string): Promise<{ message: ChatMessage }>;
  signal<TPayload = unknown>(to: string, payload: TPayload): Promise<Record<string, never>>;
  /** Relays `data` to every member (not stored; 20/s per player). Receive with `room.on(event, fn)`. */
  broadcast<TData = unknown>(event: string, data: TData): Promise<Record<string, never>>;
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
  /** The ?mdash_player=N scope of this page (side-by-side test panes), or null. */
  player?: string | null;
  auth: {
    readonly signedIn: boolean;
    /** The signed-in player's card; rejects with status 401 when signed out. */
    me(): Promise<PlayerProfile>;
    /** Resumes this tab's player or signs up a fresh guest. One line, no forms. */
    guest(opts?: { displayName?: string }): Promise<PlayerProfile>;
    signOut(): void;
  };
  /**
   * Calls a server function (Studio → ⚡ Functions) and resolves with its return value.
   * Rejects with err.code set to the function's own code (e.code = "…"), or
   * "fn_error", "fn_timeout", "fn_limit", "fn_not_found", "fn_quota", "fn_busy", or
   * "fn_event_only" (the function exports `on` and runs by itself on game events).
   */
  fn<TResult = unknown, TArgs = unknown>(name: string, args?: TArgs): Promise<TResult>;
  /** Server-proxied generative AI for language features (trivia, judges, NPCs). Bots and dealers belong in rules (`room.act`) or `room.host`. */
  ai: {
    ask<TJson = unknown>(prompt: string, opts?: AiAskOptions): Promise<AiAskResult<TJson>>;
  };
  /** Safe DOM helpers: names go in as text, avatars are local SVGs. */
  ui: {
    avatar(player: { avatar?: string; userId?: string } | null | undefined, size?: number): HTMLImageElement;
    playerTag(
      player: { avatar?: string; userId?: string; displayName?: string; username?: string } | null | undefined,
      opts?: { size?: number; suffix?: string }
    ): HTMLSpanElement;
    /** A complete lobby rendered into `container`: sign-in, profile, quick match, private rooms, invites. */
    lobby<TState = Record<string, unknown>>(container: HTMLElement, opts?: LobbyOptions<TState>): Lobby<TState>;
    /** The signed-in player's avatar + name; click to edit. Call `.refresh()` after sign-in. */
    profileButton(opts?: { onChange?(profile: PlayerProfile): void }): HTMLButtonElement & { refresh(): Promise<PlayerProfile | null> };
    /** An invite panel with the room's link and a Copy button. */
    invite(room: DashRoom): HTMLDivElement;
  };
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
    /** The ?room=CODE invite in this page's URL, or null. */
    invitedCode(): string | null;
    /** Joins this page's ?room=CODE invite, or resolves null when there is none. */
    joinInvite<TState = Record<string, unknown>>(): Promise<DashRoom<TState> | null>;
    /** Removes ?room=CODE from the address bar. */
    clearInvite(): void;
    list(mode?: string): Promise<{ rooms: RoomSummary[] }>;
    act<TState = Record<string, unknown>, TAction = Record<string, unknown>>(
      code: string,
      action: TAction,
      opts?: { ifVersion?: number }
    ): Promise<RoomActionResult<TState>>;
    /** Rules that run inside MongoDB, per room mode (put/remove: game admins). */
    rules: {
      get(mode: string): Promise<RulesInfo>;
      put(mode: string, rules: Record<string, unknown>): Promise<RulesInfo>;
      remove(mode: string): Promise<{ deleted: boolean }>;
    };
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
  profile: {
    /** Your card in this game (created the first time m-dash sees you). */
    me(): Promise<PlayerProfile>;
    /** Changes your card. Open rooms, presence, and leaderboard rows update live. Limited to 6 per minute. */
    update(patch: ProfileUpdate): Promise<PlayerProfile>;
    /** Other players' cards, by user id and/or username (50 at most). */
    get(query: { ids?: string[]; usernames?: string[] }): Promise<PlayerProfile[]>;
    /** Calls `fn` whenever any player in this game changes their card. Returns an unsubscribe function. */
    watch(fn: (profile: PlayerProfile) => void): Promise<() => void>;
  };
  avatars: {
    styles: AvatarStyle[];
    isValid(code: unknown): code is AvatarId;
    /** An SVG data URL for <img src>; works under strict CSPs. `size` is in CSS pixels (16–512). */
    url(code: string, size?: number): string;
    /** The SVG markup itself, for inline use. */
    svg(code: string): string;
    /** A fresh random avatar, optionally of one style: the "shuffle" button. */
    random(style?: AvatarStyle): AvatarId;
    /** The avatar a player has until they pick one (same choice as the server). */
    defaultFor(userId: string): AvatarId;
    /** The avatar to show for a member, entry, or profile: its `avatar`, else the default for its user id. */
    of(player: { avatar?: string; userId?: string; uid?: string } | null | undefined): AvatarId;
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
        // The embed validates the same avatar styles the server accepts.
        let styles = crate::avatars::STYLES.join("|");
        assert!(js.contains(&format!("/^({styles}):[0-9a-f]{{8}}$/")));
    }
}
