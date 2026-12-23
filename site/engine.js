/*
 * The gateway's rules in JavaScript, so that the page works while the server sleeps.
 *
 * A port of app/limits.py, app/budgets.py, app/priority.py, app/resilience.py and the
 * stand-in providers of app/sandbox.py. It emits the same spans as the server, and
 * tests/parity replays the same scenarios through both to keep the two equal.
 */

const REALTIME_RESERVE = 0.2;
const DEFAULT_OUTPUT_TOKENS = 1024;

const length = (text) => [...text].length; // Python counts characters, not UTF-16 units.
const round = (value, digits) => Number(value.toFixed(digits));

export const realClock = {
  now: () => performance.now(),
  wall: () => Date.now(),
  sleep: (ms) => new Promise((resolve) => setTimeout(resolve, ms)),
};

/** Jumps from timer to timer, so that a minute of traffic takes no time at all. */
export class VirtualClock {
  #time = 1_000_000;
  #timers = [];
  #order = 0;
  now = () => this.#time;
  wall = () => Date.now();
  sleep = (ms) => new Promise((resolve) => this.#timers.push({ at: this.#time + ms, order: this.#order++, resolve }));

  async run(end) {
    for (;;) {
      await everythingElse();
      this.#timers.sort((a, b) => a.at - b.at || a.order - b.order);
      if (!this.#timers.length || this.#timers[0].at > end) {
        this.#time = end;
        return;
      }
      const { at, resolve } = this.#timers.shift();
      this.#time = at;
      resolve();
    }
  }
}

const everythingElse = () =>
  new Promise((resolve) => {
    const { port1, port2 } = new MessageChannel();
    port1.onmessage = () => {
      port1.close();
      resolve();
    };
    port2.postMessage(null);
  });

/** A request the gateway turned down, or could not get answered. */
class Refusal extends Error {
  constructor(status, code, message, outcome = "request_error", retryAfter = null) {
    super(message);
    Object.assign(this, { status, code, outcome, retryAfter });
  }
}

class ProviderFailure extends Error {
  constructor(provider, type) {
    super(`${provider}: ${type}`);
    Object.assign(this, { provider, type });
  }
}

/** Token buckets for requests and tokens, debited together or not at all. */
class Limiter {
  #buckets = new Map();
  constructor(clock) {
    this.clock = clock;
  }

  #read(team) {
    const share = team.priority === "realtime" ? 1 : 1 - REALTIME_RESERVE;
    const limit = team.rate_limit;
    const now = this.clock.now() / 1000;
    const requestCapacity = Math.max(1, (limit.requests_per_minute + limit.burst_requests) * share);
    const tokenCapacity = Math.max(1, limit.tokens_per_minute * share);
    const requestRate = limit.requests_per_minute / 60;
    const tokenRate = limit.tokens_per_minute / 60;
    const [requests, tokens, last] = this.#buckets.get(team.id) ?? [requestCapacity, tokenCapacity, now];
    const passed = Math.max(0, now - last);
    return {
      now,
      requestRate,
      tokenRate,
      requestCapacity,
      tokenCapacity,
      requests: Math.min(requestCapacity, requests + passed * requestRate),
      tokens: Math.min(tokenCapacity, tokens + passed * tokenRate),
    };
  }

  check(team, cost) {
    const { now, requests, tokens, requestRate, tokenRate } = this.#read(team);
    const requestWait = requests < 1 ? (1 - requests) / requestRate : 0;
    const tokenWait = tokens < cost ? (cost - tokens) / tokenRate : 0;
    if (requestWait || tokenWait) {
      this.#buckets.set(team.id, [requests, tokens, now]);
      return { allowed: false, retryAfter: Math.max(1, Math.trunc(Math.max(requestWait, tokenWait) + 0.999)) };
    }
    this.#buckets.set(team.id, [requests - 1, tokens - cost, now]);
    return { allowed: true };
  }

  status(team) {
    const { requests, tokens, requestCapacity, tokenCapacity } = this.#read(team);
    return { requests: round(requests, 2), tokens: round(tokens, 2), requestCapacity, tokenCapacity };
  }
}

/** Reserves the worst case before a call and settles the real cost after it. */
class Budgets {
  #spent = new Map();
  constructor(clock) {
    this.clock = clock;
  }

  #keys(team) {
    const today = new Date(this.clock.wall()).toISOString();
    return [`${team.id}:${today.slice(0, 10)}`, `${team.id}:${today.slice(0, 7)}`];
  }

  reserve(team, amount) {
    const [day, month] = this.#keys(team);
    const daily = this.#spent.get(day) ?? 0;
    const monthly = this.#spent.get(month) ?? 0;
    if (daily + amount > team.budget.daily_usd) return { blocked: "daily" };
    if (monthly + amount > team.budget.monthly_usd) return { blocked: "monthly" };
    this.#spent.set(day, daily + amount);
    this.#spent.set(month, monthly + amount);
    return { keys: [day, month], amount };
  }

  settle(reservation, actual) {
    for (const key of reservation.keys) {
      this.#spent.set(key, Math.max(0, (this.#spent.get(key) ?? 0) + actual - reservation.amount));
    }
  }

  spent(team) {
    return this.#spent.get(this.#keys(team)[0]) ?? 0;
  }
}

/** A few upstream slots. When they are taken, realtime work goes ahead of batch work. */
class Scheduler {
  #waiting = [];
  #running = 0;
  #sequence = 0;
  constructor(clock, workers) {
    Object.assign(this, { clock, workers });
  }

  submit(priority, work) {
    return new Promise((resolve, reject) => {
      this.#waiting.push({ rank: priority === "realtime" ? 0 : 10, sequence: this.#sequence++, work, resolve, reject });
      // Everything that arrives together is ranked together.
      this.clock.sleep(0).then(() => this.#next());
    });
  }

  #next() {
    while (this.#running < this.workers && this.#waiting.length) {
      this.#waiting.sort((a, b) => a.rank - b.rank || a.sequence - b.sequence);
      const { work, resolve, reject } = this.#waiting.shift();
      this.#running++;
      work().then(resolve, reject).finally(() => {
        this.#running--;
        this.clock.sleep(0).then(() => this.#next());
      });
    }
  }
}

/** Cuts a route off after repeated failures, then lets one request test it. */
class Circuit {
  state = "closed";
  openedAt = null;
  #failures = [];
  #probing = false;
  constructor(clock, settings) {
    Object.assign(this, { clock, settings });
  }

  #seconds() {
    return this.clock.now() / 1000;
  }
  #prune() {
    const now = this.#seconds();
    while (this.#failures.length && now - this.#failures[0] > this.settings.circuit_window_seconds) this.#failures.shift();
  }

  /** Whether a request may use this route, and the new state if asking changed it. */
  allow() {
    if (this.state === "closed") return { allowed: true };
    if (this.state === "open") {
      if (this.#seconds() - this.openedAt < this.settings.circuit_cooldown_seconds) return { allowed: false };
      this.state = "half_open";
      this.#probing = true;
      return { allowed: true, changed: "half_open" };
    }
    if (this.#probing) return { allowed: false };
    this.#probing = true;
    return { allowed: true };
  }

  success() {
    if (this.state === "closed") return this.#prune();
    this.state = "closed";
    this.openedAt = null;
    this.#probing = false;
    this.#failures = [];
    return "closed";
  }

  failure() {
    this.#probing = false;
    if (this.state !== "half_open") {
      this.#failures.push(this.#seconds());
      this.#prune();
      if (this.#failures.length < this.settings.circuit_failure_threshold) return undefined;
    }
    const changed = this.state !== "open";
    this.state = "open";
    this.openedAt = this.#seconds();
    return changed ? "open" : undefined;
  }

  get recentFailures() {
    this.#prune();
    return this.#failures.length;
  }
  get retryIn() {
    if (this.state !== "open") return 0;
    return Math.max(0, this.settings.circuit_cooldown_seconds - (this.#seconds() - this.openedAt));
  }
}

/** Answers like a provider would after a short wait, or fails when told to. */
class StandIn {
  mode = "up";
  #calls = 0;
  constructor(clock, name, answerSeconds, failureSeconds) {
    Object.assign(this, { clock, name, answerSeconds, failureSeconds });
  }

  switch(mode) {
    this.mode = mode;
    this.#calls = 0;
  }

  async complete(messages, model) {
    this.#calls++;
    const failing = this.mode === "down" || (this.mode === "flaky" && this.#calls % 2 === 1);
    await this.clock.sleep((failing ? this.failureSeconds : this.answerSeconds) * 1000);
    if (failing) throw new ProviderFailure(this.name, "upstream_http_error");
    const prompt = messages.findLast((message) => message.role === "user")?.content ?? "";
    const received = messages.length === 1 ? "one message, from you" : `${messages.length} messages, the last one from you`;
    const text = `Stand-in for ${model}: no model was called. It received ${received}: “${[...prompt].slice(0, 200).join("")}”`;
    const sent = messages.reduce((sum, message) => sum + length(message.content), 0);
    return {
      text,
      inputTokens: Math.max(1, Math.floor(sent / 4)),
      outputTokens: Math.max(1, Math.floor(length(text) / 4)),
    };
  }
}

/** Spans in the shape the server's event feed uses. */
class Trace {
  spans = [];
  constructor(clock) {
    this.clock = clock;
    this.origin = clock.now();
    this.startedAt = clock.wall();
  }

  /** Until a span is closed its duration is null, as in the server's feed. */
  open(name, attributes = {}) {
    const span = { name, start_ms: round(this.clock.now() - this.origin, 3), ms: null, error: false, attributes, events: [] };
    this.spans.push(span);
    return span;
  }
  close(span, attributes = {}, error = false) {
    span.ms = round(this.clock.now() - this.origin - span.start_ms, 3);
    span.error = error;
    Object.assign(span.attributes, attributes);
  }
  event(span, name, attributes) {
    span.events.push({ name, at_ms: round(this.clock.now() - this.origin, 3), attributes });
  }
}

const hex = (bytes) => Array.from(crypto.getRandomValues(new Uint8Array(bytes)), (b) => b.toString(16).padStart(2, "0")).join("");

export class Gateway {
  #health = new Map();
  #circuits = new Map();
  #open = true;

  constructor(policy, clock = realClock) {
    Object.assign(this, { policy, clock });
    this.limiter = new Limiter(clock);
    this.budgets = new Budgets(clock);
    this.scheduler = new Scheduler(clock, policy.runtime.upstream_concurrency);
    this.providers = Object.fromEntries(
      Object.entries(policy.answer_seconds).map(([name, seconds]) => [name, new StandIn(clock, name, seconds, policy.failure_seconds)]),
    );
    this.#watch();
  }

  // ---- Health checks: every route, now and every 30 seconds ------------------
  async #watch() {
    while (this.#open) {
      for (const { provider, model } of this.#routes()) this.#record(provider, model, this.providers[provider].mode !== "down");
      await this.clock.sleep(this.policy.runtime.health_check_interval_seconds * 1000);
    }
  }
  close() {
    this.#open = false;
  }

  #routes() {
    const all = Object.values(this.policy.routes).flat();
    return all.filter((route, index) => all.findIndex((other) => other.provider === route.provider && other.model === route.model) === index);
  }

  #record(provider, model, success) {
    const health = this.#healthOf(provider, model);
    health.failures = success ? 0 : health.failures + 1;
    health.status = success ? "healthy" : health.failures >= this.policy.runtime.health_failure_threshold ? "down" : "degraded";
  }
  #healthOf(provider, model) {
    const key = `${provider}/${model}`;
    if (!this.#health.has(key)) this.#health.set(key, { status: "unknown", failures: 0 });
    return this.#health.get(key);
  }
  #circuitOf(provider, model) {
    const key = `${provider}/${model}`;
    if (!this.#circuits.has(key)) this.#circuits.set(key, new Circuit(this.clock, this.policy.runtime));
    return this.#circuits.get(key);
  }

  // ---- What the page can do --------------------------------------------------
  switch(provider, mode) {
    this.providers[provider].switch(mode);
  }

  state() {
    return {
      providers: Object.fromEntries(Object.values(this.providers).map(({ name, mode }) => [name, mode])),
      routes: this.#routes().map(({ provider, model }) => {
        const circuit = this.#circuitOf(provider, model);
        return {
          provider,
          model,
          circuit: circuit.state,
          health: this.#healthOf(provider, model).status,
          recent_failures: circuit.recentFailures,
          retry_in_seconds: round(circuit.retryIn, 2),
        };
      }),
      teams: Object.fromEntries(
        this.policy.teams.map((team) => {
          const { requests, tokens } = this.limiter.status(team);
          return [team.id, { requests_left: requests, tokens_left: tokens, spent_usd: this.budgets.spent(team), budget_usd: team.budget.daily_usd }];
        }),
      ),
    };
  }

  /**
   * Runs one request and resolves with its record, whatever became of it.
   * `watch` gets the same record straight away, and can follow it as it fills up.
   */
  async send({ key, tier, text, id = null }, watch = () => {}) {
    const trace = new Trace(this.clock);
    const root = trace.open("gateway.request", { "llm.request.model": tier });
    const request = {
      request_id: id,
      trace_id: hex(16),
      started_at_ms: trace.startedAt,
      done: false,
      spans: trace.spans,
      answer: null,
      error: null,
    };
    watch(request);
    try {
      const team = this.#authenticate(trace, key);
      Object.assign(root.attributes, { "gateway.team_id": team.id, "gateway.priority": team.priority });
      const messages = this.#prepare(team, tier, text);
      const reservation = this.#admit(trace, team, tier, messages);
      let served;
      try {
        served = await this.#route(trace, team, tier, messages);
      } catch (failure) {
        this.budgets.settle(reservation, 0);
        if (!(failure instanceof ProviderFailure)) throw failure;
        throw new Refusal(503, "provider_unavailable", "The selected LLM provider could not serve this request", "provider_error");
      }
      const { route, completion, fallback } = served;
      const cost = this.#cost(route.model, completion.inputTokens, completion.outputTokens);
      const facts = {
        "gateway.provider": route.provider,
        "llm.response.model": route.model,
        "gateway.fallback_used": fallback,
        "gen_ai.usage.input_tokens": completion.inputTokens,
        "gen_ai.usage.output_tokens": completion.outputTokens,
        "gateway.cost_usd": cost,
      };
      const settling = trace.open("gateway.response_processing", { ...facts });
      this.budgets.settle(reservation, cost);
      trace.close(settling);
      trace.close(trace.open("gateway.response_delivery", { ...facts }));
      Object.assign(root.attributes, facts, { "http.response.status_code": 200 });
      request.answer = completion.text;
    } catch (refusal) {
      if (!(refusal instanceof Refusal)) throw refusal;
      const facts = { "gateway.outcome": refusal.outcome, "gateway.error_type": refusal.code };
      trace.close(trace.open("gateway.response_delivery", { ...facts }));
      Object.assign(root.attributes, facts, { "http.response.status_code": refusal.status });
      request.error = { code: refusal.code, message: refusal.message, retryAfter: refusal.retryAfter };
    }
    trace.close(root, {}, request.error !== null);
    root.attributes["gateway.latency_ms"] = root.ms;
    request.done = true;
    return request;
  }

  // ---- The stations, in order ------------------------------------------------
  #authenticate(trace, key) {
    const span = trace.open("gateway.authenticate");
    const team = this.policy.teams.find((candidate) => candidate.api_key === key);
    trace.close(span, {}, !team);
    if (!team) throw new Refusal(401, "invalid_api_key", "Invalid team API key", "authentication_error");
    return team;
  }

  #prepare(team, tier, text) {
    if (!team.allowed_models.includes(tier)) {
      throw new Refusal(403, "model_not_allowed", `Model '${tier}' is not enabled for team '${team.id}'`);
    }
    return enrich(team, text);
  }

  #admit(trace, team, tier, messages) {
    const inputTokens = Math.max(1, Math.floor((length(messages.map((message) => message.content).join("\n")) + 3) / 4));
    const limiting = trace.open("gateway.rate_limit", { "gateway.token_estimate": inputTokens + DEFAULT_OUTPUT_TOKENS });
    const decision = this.limiter.check(team, inputTokens + DEFAULT_OUTPUT_TOKENS);
    trace.close(limiting, { "gateway.rate_limit.allowed": decision.allowed });
    if (!decision.allowed) {
      throw new Refusal(429, "rate_limit_exceeded", "Team rate limit exceeded", "rate_limited", decision.retryAfter);
    }

    const estimate = this.#cost(this.policy.routes[tier][0].model, inputTokens, DEFAULT_OUTPUT_TOKENS);
    const budgeting = trace.open("gateway.budget_check", { "gateway.estimated_cost_usd": estimate });
    const reservation = this.budgets.reserve(team, estimate);
    trace.close(budgeting, { "gateway.budget.allowed": !reservation.blocked });
    if (reservation.blocked) {
      throw new Refusal(402, "budget_exceeded", `Team ${reservation.blocked} budget cap has been reached`, "budget_exceeded");
    }
    return reservation;
  }

  #cost(model, inputTokens, outputTokens) {
    const price = this.policy.prices[model] ?? { input: 0, output: 0 };
    return (inputTokens * price.input + outputTokens * price.output) / 1_000_000;
  }

  /** Tries the tier's routes in order: skip what is cut off, retry what might recover. */
  async #route(trace, team, tier, messages) {
    const { retry_attempts, retry_base_delay_seconds } = this.policy.runtime;
    const routes = this.policy.routes[tier];
    const selection = trace.open("gateway.provider_selection");
    const changed = (route, state) => {
      if (state) {
        trace.event(selection, "gateway.circuit_transition", {
          "gateway.provider": route.provider,
          "llm.response.model": route.model,
          "gateway.circuit_state": state,
        });
      }
    };
    let last = null;
    for (const [index, route] of routes.entries()) {
      if (index > 0) {
        trace.event(selection, "gateway.fallback", {
          "gateway.fallback.from": routes[index - 1].provider,
          "gateway.fallback.to": route.provider,
          "gateway.fallback.reason": last.type,
        });
      }
      const circuit = this.#circuitOf(route.provider, route.model);
      const entry = circuit.allow();
      changed(route, entry.changed);
      if (!entry.allowed) {
        last = new ProviderFailure(route.provider, "circuit_open");
        continue;
      }
      const routable = ["unknown", "healthy"].includes(this.#healthOf(route.provider, route.model).status);
      if (!routable && circuit.state !== "half_open") {
        last = new ProviderFailure(route.provider, "provider_down");
        continue;
      }
      for (let attempt = 0; attempt < retry_attempts; attempt++) {
        const call = trace.open("gateway.llm_api_call", {
          "gateway.provider": route.provider,
          "llm.response.model": route.model,
          "gateway.retry_attempt": attempt + 1,
        });
        const queued = this.clock.now();
        try {
          const completion = await this.scheduler.submit(team.priority, () => {
            call.attributes["gateway.queue_wait_ms"] = round(this.clock.now() - queued, 3);
            return this.providers[route.provider].complete(messages, route.model);
          });
          trace.close(call);
          call.attributes["gateway.latency_ms"] = call.ms;
          this.#record(route.provider, route.model, true);
          changed(route, circuit.success());
          trace.close(selection, { "gateway.provider": route.provider, "llm.response.model": route.model });
          return { route, completion, fallback: index > 0 };
        } catch (failure) {
          if (!(failure instanceof ProviderFailure)) throw failure;
          trace.close(call, { "gateway.error_type": failure.type }, true);
          call.attributes["gateway.latency_ms"] = call.ms;
          this.#record(route.provider, route.model, false);
          changed(route, circuit.failure());
          last = failure;
          if (attempt < retry_attempts - 1) {
            await this.clock.sleep(retry_base_delay_seconds * 1000 * 2 ** attempt);
            const again = circuit.allow();
            changed(route, again.changed);
            if (!again.allowed) break;
          }
        }
      }
    }
    trace.close(selection, {}, true);
    throw last;
  }
}

/** The messages a provider receives: the team's own instructions, then the request. */
export function enrich(team, text) {
  const { system_prompt, disclaimer, blocked_terms = [] } = team.enrichment ?? {};
  if (blocked_terms.some((term) => text.toLowerCase().includes(term.toLowerCase()))) {
    throw new Refusal(400, "content_filtered", "Request blocked by the team's content policy", "content_filtered");
  }
  return [
    ...(system_prompt ? [{ role: "system", content: system_prompt }] : []),
    ...(disclaimer ? [{ role: "system", content: `Compliance instruction: ${disclaimer}` }] : []),
    { role: "user", content: text },
  ];
}

/**
 * The facts of a request in one flat object, read from its trace.
 * Works for both engines, and for requests that are still under way.
 */
export function summarise(record) {
  const find = (name) => record.spans.find((span) => span.name === name);
  const facts = find("gateway.request").attributes;
  const status = record.done ? facts["http.response.status_code"] : null;
  const limit = find("gateway.rate_limit");
  const budget = find("gateway.budget_check");
  return {
    status,
    code: facts["gateway.error_type"] ?? null,
    team: facts["gateway.team_id"] ?? null,
    tier: facts["llm.request.model"],
    provider: status === 200 ? facts["gateway.provider"] : null,
    model: status === 200 ? facts["llm.response.model"] : null,
    fallback: facts["gateway.fallback_used"] === true,
    withinLimit: limit?.attributes["gateway.rate_limit.allowed"],
    withinBudget: budget?.attributes["gateway.budget.allowed"],
    tokensHeld: limit?.attributes["gateway.token_estimate"] ?? 0,
    reserved: budget?.attributes["gateway.estimated_cost_usd"] ?? 0,
    cost: facts["gateway.cost_usd"] ?? 0,
    inputTokens: facts["gen_ai.usage.input_tokens"] ?? 0,
    outputTokens: facts["gen_ai.usage.output_tokens"] ?? 0,
    ms: find("gateway.request").ms,
    // What happened at the router, in order. Events first, because a call that starts
    // in the same instant as an event is the consequence of it.
    steps: [
      ...(find("gateway.provider_selection")?.events ?? []).map(({ name, at_ms, attributes }) =>
        name === "gateway.fallback"
          ? {
              kind: "fallback",
              at: at_ms,
              from: attributes["gateway.fallback.from"],
              to: attributes["gateway.fallback.to"],
              reason: attributes["gateway.fallback.reason"],
            }
          : {
              kind: "circuit",
              at: at_ms,
              provider: attributes["gateway.provider"],
              model: attributes["llm.response.model"],
              state: attributes["gateway.circuit_state"],
            },
      ),
      ...record.spans
        .filter((span) => span.name === "gateway.llm_api_call")
        .map((span) => ({
          kind: "call",
          at: span.start_ms,
          provider: span.attributes["gateway.provider"],
          model: span.attributes["llm.response.model"],
          attempt: span.attributes["gateway.retry_attempt"],
          waited: span.attributes["gateway.queue_wait_ms"] ?? null, // null: still in the queue
          ok: span.ms === null ? null : !span.error,
          ms: span.ms,
        })),
    ].sort((a, b) => a.at - b.at),
  };
}
