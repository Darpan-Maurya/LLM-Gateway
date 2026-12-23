/*
 * Where requests go.
 *
 * The server sleeps when nobody visits and needs up to a minute to wake. Until then the
 * same rules run here in the page. Once it is up it makes a private gateway for this
 * visitor, and everything moves over. Both sides describe a request with the same record,
 * so the rest of the page never has to know which one it is looking at.
 */
import { Gateway } from "./engine.js";

export const HOSTED = "https://llm-gateway-se2e.onrender.com";
const REST_AFTER = 4 * 60_000; // nobody has touched the page for this long
const GIVE_UP_AFTER = 4 * 60_000; // the server has had this long to wake

/** `?api=http://localhost:8000` points the page at a gateway on this computer, nowhere else. */
function address() {
  const wanted = new URLSearchParams(location.search).get("api");
  try {
    const { hostname, origin } = new URL(wanted);
    if (["localhost", "127.0.0.1"].includes(hostname)) return origin;
  } catch {
    // Not an address, so the hosted one it is.
  }
  return HOSTED;
}

const pause = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

export class Service {
  /** "waking" and "resting" run in the page, "live" on the server, "asleep" is given up on. */
  status = "waking";
  base = null;
  #server = address();
  #home = null; // the path of our gateway on the server
  #modes = {};
  #records = new Map();
  #session = 0;
  #touched = Date.now();
  #roundTrip = 200;

  /** `onRecord` gets each request once, as an object that keeps filling up. */
  constructor(policy, { onRecord, onState, onStatus }) {
    Object.assign(this, { policy, onRecord, onState, onStatus });
    this.#startLocal();
    for (const event of ["pointerdown", "keydown", "scroll"]) {
      addEventListener(event, () => this.#touch(), { passive: true });
    }
    setInterval(() => this.#rest(), 5_000);
    this.connect();
  }

  get live() {
    return this.status === "live";
  }

  // ---- In the page --------------------------------------------------------------
  #startLocal() {
    this.local = new Gateway(this.policy);
    for (const [provider, mode] of Object.entries(this.#modes)) this.local.switch(provider, mode);
    this.sampling = setInterval(() => this.onState(this.local.state(), 0), 100);
  }

  #stopLocal() {
    clearInterval(this.sampling);
    this.local?.close();
    this.local = null;
  }

  // ---- On the server --------------------------------------------------------------
  /** Wakes the server and moves over to a gateway of our own. */
  async connect() {
    const session = ++this.#session;
    const began = Date.now();
    let patience = 3_000;
    this.#become("waking");
    while (session === this.#session) {
      try {
        const { version, state: first } = (await this.#return()) ?? (await this.#settle());
        const state = await this.#catchUp(first);
        if (session !== this.#session) return;
        this.base = this.#server + this.#home;
        this.#stopLocal();
        this.onState(state, 0);
        this.#become("live");
        return void this.#follow(session, version);
      } catch {
        if (session !== this.#session) return;
        if (Date.now() - began > GIVE_UP_AFTER) return this.#become("asleep");
        await pause(patience);
        patience = Math.min(20_000, patience * 1.5);
      }
    }
  }

  /** The gateway we had before, if the server still keeps it. */
  async #return() {
    if (!this.#home) return null;
    try {
      return await this.#ask(`${this.#home}/events`, {}, 90_000);
    } catch (error) {
      if (error.status !== 404) throw error;
      this.#home = null;
      return null;
    }
  }

  /** A new gateway, in which the providers are in the state the visitor left them in. */
  async #settle() {
    await this.#ask("/sandbox", {}, 90_000);
    const { id, state } = await this.#ask("/sandbox", { method: "POST", body: { providers: this.#modes } });
    this.#home = `/sandbox/${id}`;
    const began = performance.now();
    await this.#ask("/sandbox");
    this.#roundTrip = performance.now() - began;
    return { version: 0, state };
  }

  /** Passes on what the visitor switched in the page while the server was not ready. */
  async #catchUp(state) {
    const missed = () => Object.entries(this.#modes).find(([provider, mode]) => state.providers[provider] !== mode);
    for (let order = missed(); order; order = missed()) ({ state } = await this.#order(...order));
    return state;
  }

  #order(provider, mode) {
    return this.#ask(`${this.#home}/providers/${provider}`, { method: "PUT", body: { mode } });
  }

  /** Reads the feed until the visitor leaves or the server forgets us. */
  async #follow(session, version) {
    let failures = 0;
    while (session === this.#session) {
      try {
        const feed = await this.#ask(`${this.#home}/events?after=${version}&wait=25`, {}, 40_000);
        if (session !== this.#session) return;
        failures = 0;
        version = feed.version;
        for (const record of feed.requests) this.#take(record);
        this.onState(feed.state, this.#roundTrip);
      } catch (error) {
        if (session !== this.#session) return;
        if (error.status === 404 || ++failures > 3) return this.#fallBack();
        await pause(1_000);
      }
    }
  }

  #take(news) {
    const known = this.#records.get(news.trace_id);
    if (known) return void Object.assign(known, news);
    const record = { answer: null, error: null, ...news };
    this.#records.set(news.trace_id, record);
    if (this.#records.size > 300) this.#records.delete(this.#records.keys().next().value);
    this.onRecord(record);
  }

  /** Back to the page's own engine, and another try at the server. */
  #fallBack() {
    this.base = null;
    if (!this.local) this.#startLocal();
    this.connect();
  }

  async #ask(path, { method = "GET", body } = {}, timeout = 15_000) {
    const response = await fetch(this.#server + path, {
      method,
      headers: body && { "Content-Type": "application/json" },
      body: body && JSON.stringify(body),
      signal: AbortSignal.timeout(timeout),
    });
    if (!response.ok) throw Object.assign(new Error(`${response.status}`), { status: response.status });
    return response.json();
  }

  #become(status) {
    this.status = status;
    this.onStatus(status);
  }

  // ---- Letting the server sleep ---------------------------------------------------
  #touch() {
    this.#touched = Date.now();
    if (this.status === "resting") this.connect();
  }

  #rest() {
    if (this.live && Date.now() - this.#touched > REST_AFTER) {
      this.#session++;
      this.base = null;
      this.#startLocal();
      this.#become("resting");
    }
  }

  // ---- What the page can do --------------------------------------------------------
  switch(provider, mode) {
    this.#modes[provider] = mode;
    this.local?.switch(provider, mode);
    if (this.live) this.#order(provider, mode).then(({ state }) => this.onState(state, 0), () => {});
  }

  /** Sends one request. It shows up through `onRecord`, carrying the `id` given here. */
  async send(request) {
    if (this.local) return this.local.send(request, this.onRecord);
    const { key, tier, text, id } = request;
    try {
      const response = await fetch(`${this.base}/v1/chat/completions`, {
        method: "POST",
        headers: { "Content-Type": "application/json", Authorization: `Bearer ${key}`, "X-Request-ID": id },
        body: JSON.stringify({ model: tier, messages: [{ role: "user", content: text }] }),
        signal: AbortSignal.timeout(30_000),
      });
      const trace = response.headers.get("X-Trace-ID");
      const reply = await response.json();
      if (!trace) throw new Error("answered by the server, but not by our gateway");
      this.#take({
        ...(this.#records.get(trace) ?? { request_id: id, trace_id: trace, done: false, spans: [] }),
        answer: reply.choices?.[0].message.content ?? null,
        error: reply.error && {
          code: reply.error.code,
          message: reply.error.message,
          retryAfter: Number(response.headers.get("Retry-After")) || null,
        },
      });
    } catch {
      // Expired or used up: make do with the page's engine until there is a new one.
      this.#home = null;
      if (!this.local) this.#fallBack();
      return this.local.send(request, this.onRecord);
    }
  }
}
