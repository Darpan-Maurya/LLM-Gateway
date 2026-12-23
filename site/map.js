/*
 * The map: draws the lines and moves a train for every request.
 *
 * A train never guesses. It reads the trace of its request, and waits wherever the trace
 * has not got any further yet. The whole map runs LEAD milliseconds behind the gateway,
 * the time a train needs to reach the end of the queue. That keeps requests in their real
 * order, and makes a signal turn red before the next train avoids that line.
 */
import { summarise } from "./engine.js";

export const LEAD = 1500;
const WIDE = matchMedia("(min-width: 1240px)"); // the stylesheet switches at the same width
const RETURN = 900;
const FASTEST = 1.8; // pixels per millisecond
const LOST_AFTER = 45_000;
const BEYOND = 2000; // far enough to be off the page
const STATIONS = ["key", "policy", "limit", "budget", "queue", "router"];
const TEAMS = ["chat-app", "reports"];
const PROVIDERS = ["openai", "anthropic", "ollama"];
const REFUSED_AT = {
  invalid_api_key: "key",
  model_not_allowed: "policy",
  content_filtered: "policy",
  route_not_found: "policy",
  rate_limit_exceeded: "limit",
  budget_exceeded: "budget",
};

const SVG = "http://www.w3.org/2000/svg";
function draw(name, attributes = {}, ...children) {
  const element = document.createElementNS(SVG, name);
  for (const [key, value] of Object.entries(attributes)) element.setAttribute(key, value);
  element.append(...children);
  return element;
}

// ---- Geometry ---------------------------------------------------------------------

/** A polyline as an SVG path with rounded corners. */
function rounded(points, radius) {
  const toward = (from, to, reach) => {
    const length = Math.hypot(to[0] - from[0], to[1] - from[1]);
    const share = Math.min(reach, length / 2) / length;
    return [from[0] + (to[0] - from[0]) * share, from[1] + (to[1] - from[1]) * share].map((n) => n.toFixed(1));
  };
  let path = `M${points[0]}`;
  for (let i = 1; i < points.length - 1; i++) {
    path += `L${toward(points[i], points[i - 1], radius)}Q${points[i]} ${toward(points[i], points[i + 1], radius)}`;
  }
  return `${path}L${points.at(-1)}`;
}

/** Something a train can run on. Distances are in pixels from its start. */
class Track {
  constructor(points, radius = 22) {
    this.d = rounded(points, radius);
    const path = draw("path", { d: this.d });
    this.length = path.getTotalLength();
    const steps = Math.max(2, Math.ceil(this.length / 4));
    this.step = this.length / steps;
    this.points = Array.from({ length: steps + 1 }, (_, i) => path.getPointAtLength(i * this.step));
  }

  at(distance) {
    const position = Math.max(0, Math.min(this.length, distance)) / this.step;
    const index = Math.min(this.points.length - 2, Math.floor(position));
    const [a, b] = [this.points[index], this.points[index + 1]];
    const share = position - index;
    return {
      x: a.x + (b.x - a.x) * share,
      y: a.y + (b.y - a.y) * share,
      angle: (Math.atan2(b.y - a.y, b.x - a.x) * 180) / Math.PI,
    };
  }

  /** How far along the track the point nearest to (x, y) is. */
  distanceTo([x, y]) {
    const distances = this.points.map((point) => Math.hypot(point.x - x, point.y - y));
    return distances.indexOf(Math.min(...distances)) * this.step;
  }
}

/** From left to right, for wide windows. */
function acrossThePage(width) {
  const line = 190;
  const end = width - 232;
  const router = end - 252;
  const first = 204;
  const gap = (router - first) / 5;
  const x = Object.fromEntries(STATIONS.map((name, i) => [name, first + i * gap]));
  const half = Math.min(52, gap * 0.4);
  const before = [x.queue - half - 13, line];
  const after = [x.queue + half + 13, line];
  const loop = (side) => [before, [x.queue - half, line + 13 * side], [x.queue + half, line + 13 * side], after];
  const rows = { openai: line - 126, anthropic: line, ollama: line + 176 };
  const answers = 64;
  const bank = router + 206;
  return {
    height: 408,
    stations: Object.fromEntries(STATIONS.map((name) => [name, [x[name], line]])),
    origins: { "chat-app": [34, line - 44], reports: [34, line + 44] },
    termini: Object.fromEntries(PROVIDERS.map((name) => [name, [end, rows[name]]])),
    exits: { "chat-app": [x.queue + half, line - 13], reports: [x.queue + half, line + 13] },
    platform: { x: x.queue - half + 4, y: line - 4, width: half * 2 - 8, height: 8 },
    ways: {
      "chat-app": [[34, line - 44], [86, line - 44], [130, line], ...loop(-1), [router, line]],
      reports: [[34, line + 44], [86, line + 44], [130, line], ...loop(1), [router, line]],
    },
    outs: {
      openai: [[router, line], [router + 28, line], [router + 154, rows.openai], [end, rows.openai]],
      anthropic: [[router, line], [end, line]],
      ollama: [[router, line], [router + 28, line], [router + 204, rows.ollama], [end, rows.ollama]],
    },
    backs: {
      "chat-app": [[router, line], [router, answers], [34, answers], [34, line - 44]],
      reports: [[router, line], [router, answers], [34, answers], [34, line + 44]],
    },
    siding: ([x0, y0]) => (x0 === router ? [[x0, y0], [x0, y0 + 58]] : [[x0, y0], [x0 + 26, y0 + 26], [x0 + 26, y0 + 52]]),
    // The internet runs around the two providers that are reached over it. Ollama is on this side.
    river: [
      [width + BEYOND, -62],
      [bank + 46, -62],
      [bank, -16],
      [bank, line + 41],
      [bank + 46, line + 87],
      [width + BEYOND, line + 87],
    ],
    riverName: [end + 24, -57],
    answersAt: [52, answers],
    signals: { openai: [100, -20], anthropic: [100, -19], ollama: [100, -20] },
  };
}

/** From top to bottom, for narrow ones. */
function downThePage(width) {
  const line = 52;
  const first = 164;
  const gap = 76;
  const y = Object.fromEntries(STATIONS.map((name, i) => [name, first + i * gap]));
  const router = y.router;
  const half = 26;
  const loop = (side) => [
    [line, y.queue - half - 12],
    [line + 12 * side, y.queue - half],
    [line + 12 * side, y.queue + half],
    [line, y.queue + half + 12],
  ];
  const lanes = { ollama: line + 54, openai: line + 24, anthropic: line };
  const rows = { ollama: router + 92, openai: router + 260, anthropic: router + 386 };
  const water = router + 186;
  return {
    height: rows.anthropic + 80,
    stations: Object.fromEntries(STATIONS.map((name) => [name, [line, y[name]]])),
    origins: { "chat-app": [line, 28], reports: [line + 48, 74] },
    termini: Object.fromEntries(PROVIDERS.map((name) => [name, [lanes[name], rows[name]]])),
    exits: { "chat-app": [line - 12, y.queue + half], reports: [line + 12, y.queue + half] },
    platform: { x: line - 4, y: y.queue - half + 4, width: 8, height: half * 2 - 8 },
    ways: {
      "chat-app": [[line, 28], ...loop(-1), [line, router]],
      reports: [[line + 48, 74], [line + 48, 84], [line, 132], ...loop(1), [line, router]],
    },
    outs: {
      openai: [[line, router], [line, router + 18], [lanes.openai, router + 42], [lanes.openai, rows.openai]],
      anthropic: [[line, router], [line, rows.anthropic]],
      ollama: [[line, router], [line, router + 18], [lanes.ollama, router + 72], [lanes.ollama, rows.ollama]],
    },
    backs: {
      "chat-app": [[line, router], [16, router - 36], [16, 64], [line, 28]],
      reports: [[line, router], [16, router - 36], [16, 110], [52, 74], [line + 48, 74]],
    },
    siding: ([x0, y0]) => [[x0, y0], [x0 + 22, y0 + 22], [x0 + 42, y0 + 22]],
    river: [
      [-BEYOND, water + 8],
      [line + 92, water + 8],
      [line + 108, water - 8],
      [width + BEYOND, water - 8],
    ],
    riverName: [line + 126, water - 3],
    answersAt: null,
    signals: { ollama: [70, 0], openai: [226, 0], anthropic: [346, 0] },
  };
}

// ---- What the signals say -----------------------------------------------------------

const shortName = (model) => model.replace(/-(latest|\d{8})$/, "");

/**
 * A route as the gateway sees it: whether requests may use it, and why not. One failure is
 * enough to send everybody else another way, while the request that met it keeps trying.
 */
export function signalOf({ circuit, health, recent_failures: failures, retry_in_seconds: wait }, seconds) {
  const left = Math.ceil(wait - seconds);
  if (circuit === "open") return { signal: "cut", text: left > 0 ? `cut off ${left} s` : "test is due" };
  if (circuit === "half_open") return { signal: "testing", text: "testing" };
  const avoided = !["healthy", "unknown"].includes(health);
  return { signal: avoided ? "cut" : "open", text: failures ? `${failures} failure${failures > 1 ? "s" : ""}` : avoided ? "unhealthy" : "open" };
}

// ---- The map -------------------------------------------------------------------------

export class MapView extends EventTarget {
  #trains = new Set();
  #waiting = { "chat-app": [], reports: [] };
  #refused = {};
  #history = [];
  #tier = "fast";

  constructor(root, policy, { still = false } = {}) {
    super();
    Object.assign(this, { root, policy, still, svg: root.querySelector("svg") });
    this.#prepare();
    new ResizeObserver(() => this.#layOut()).observe(root);
    this.#layOut();
    this.now = performance.now();
    let last = this.now;
    let painted = 0;
    const frame = (time) => {
      this.now = time;
      this.elapsed = Math.min(60, time - last);
      last = time;
      for (const train of this.#trains) {
        try {
          this.#advance(train);
        } catch (error) {
          this.#remove(train); // one train that is lost must not stop all the others
          console.error(error);
        }
      }
      if (time - painted > 90) {
        painted = time;
        this.#paint();
      }
      requestAnimationFrame(frame);
    };
    requestAnimationFrame(frame);
  }

  /** Fills in what depends on the policy: models, gauges and the order of providers. */
  #prepare() {
    for (const provider of PROVIDERS) {
      const list = this.root.querySelector(`[data-provider=${provider}] .models`);
      const models = new Set(
        Object.values(this.policy.routes)
          .flat()
          .filter((route) => route.provider === provider)
          .map((route) => route.model),
      );
      for (const model of models) {
        const item = document.createElement("li");
        item.dataset.model = model;
        item.title = model;
        item.innerHTML = "<i></i><span></span><em></em>";
        item.children[1].textContent = shortName(model);
        list.append(item);
      }
    }
    for (const gauges of this.root.querySelectorAll(".gauges")) {
      for (const [index, team] of TEAMS.entries()) {
        const gauge = document.createElement("span");
        gauge.className = "gauge";
        gauge.dataset.team = team;
        gauge.innerHTML = `<i class="car${index ? " hollow" : ""}"></i><span class="bar"><i></i></span><b></b>`;
        gauges.append(gauge);
      }
    }
  }

  // ---- Drawing ------------------------------------------------------------------------
  #layOut() {
    const width = this.root.clientWidth;
    if (width === this.width) return;
    const before = this.tracks;
    this.width = width;
    const wide = WIDE.matches;
    const plan = wide ? acrossThePage(width) : downThePage(width);
    this.plan = plan;
    this.root.classList.toggle("across", wide);
    this.root.classList.toggle("down", !wide);
    this.root.style.height = `${plan.height}px`;
    this.root.style.setProperty("--gap", `${plan.stations.policy[0] - plan.stations.key[0]}px`);

    this.tracks = {};
    for (const team of TEAMS) {
      this.tracks[`way:${team}`] = new Track(plan.ways[team]);
      this.tracks[`back:${team}`] = new Track(plan.backs[team], 26);
    }
    for (const provider of PROVIDERS) this.tracks[`out:${provider}`] = new Track(plan.outs[provider], 30);
    for (const station of STATIONS) {
      if (station !== "queue") this.tracks[`siding:${station}`] = new Track(plan.siding(plan.stations[station]), 14);
    }
    this.stops = Object.fromEntries(
      TEAMS.map((team) => {
        const way = this.tracks[`way:${team}`];
        const at = (station) => way.distanceTo(plan.stations[station]);
        return [team, { ...Object.fromEntries(STATIONS.map((name) => [name, at(name)])), queue: way.distanceTo(plan.exits[team]), router: way.length }];
      }),
    );
    // Trains that are under way stay where they were, in proportion.
    for (const train of this.#trains) train.distance *= this.tracks[train.track].length / before[train.track].length;

    this.#drawLines(plan);
    this.#place(plan);
    this.setTier(this.#tier);
    if (this.#history.length) this.#paint();
  }

  #drawLines(plan) {
    const river = rounded(plan.river, 46);
    const lines = draw("g");
    lines.append(
      draw("path", { d: river, class: "river" }),
      draw("text", { x: plan.riverName[0], y: plan.riverName[1], class: "river-name" }, "the internet"),
      draw("path", { d: this.tracks["back:reports"].d, class: "returning" }),
    );
    if (!plan.answersAt) lines.append(draw("path", { d: this.tracks["back:chat-app"].d, class: "returning" }));
    const back = this.tracks["back:reports"];
    for (const share of [0.32, 0.56, 0.8]) {
      const { x, y, angle } = back.at(back.length * share);
      lines.append(draw("path", { d: "M-4 -5L3 0L-4 5", class: "arrow", transform: `translate(${x} ${y}) rotate(${angle})` }));
    }

    for (const station of STATIONS.filter((name) => name !== "queue")) {
      const siding = this.tracks[`siding:${station}`];
      const { x, y, angle } = siding.at(siding.length);
      lines.append(
        draw("path", { d: siding.d, class: "siding" }),
        draw("path", { d: "M0 -8V8", class: "buffer", transform: `translate(${x} ${y}) rotate(${angle})` }),
      );
    }

    this.lines = {};
    for (const provider of [...PROVIDERS].reverse()) {
      const track = this.tracks[`out:${provider}`];
      this.lines[provider] = draw("path", { d: track.d, class: `line ${provider}` });
      lines.append(this.lines[provider]);
    }
    for (const team of TEAMS) lines.append(draw("path", { d: this.tracks[`way:${team}`].d, class: "line gateway" }));

    const { x, y, width, height } = plan.platform;
    lines.append(draw("rect", { x, y, width, height, rx: 4, class: "platform" }));
    for (const [cx, cy] of Object.values(plan.origins)) lines.append(draw("circle", { cx, cy, r: 9, class: "node" }));
    for (const station of ["key", "policy", "limit", "budget"]) {
      const [cx, cy] = plan.stations[station];
      lines.append(draw("circle", { cx, cy, r: 10.5, class: "node" }));
    }

    this.signals = {};
    this.orders = {}; // the number at the end of each line: whose turn it is to be tried
    for (const provider of PROVIDERS) {
      const [cx, cy] = plan.termini[provider];
      this.orders[provider] = draw("text", { x: cx, y: cy + 5.5, class: "order" });
      const [distance, reach] = plan.signals[provider];
      const post = this.tracks[`out:${provider}`].at(distance);
      const side = ((post.angle + 90) * Math.PI) / 180;
      this.signals[provider] = draw(
        "g",
        { class: "signal", "data-signal": "open", transform: `translate(${post.x + Math.cos(side) * reach} ${post.y + Math.sin(side) * reach})` },
        draw("circle", { r: 9.5 }),
        draw("path", { d: "M-4.5 0H4.5", class: "bar" }),
      );
      lines.append(draw("circle", { cx, cy, r: 13, class: `terminus ${provider}` }), this.orders[provider], this.signals[provider]);
    }

    const [rx, ry] = plan.stations.router;
    this.needle = draw("path", { d: "M-7 0H7M3 -4.5L8 0L3 4.5", class: "needle" });
    this.#point("openai");
    lines.append(draw("circle", { cx: rx, cy: ry, r: 19, class: "node" }), draw("g", { transform: `translate(${rx} ${ry})` }, this.needle));

    this.yard ??= draw("g", { class: "yard" });
    this.svg.replaceChildren(lines, this.yard);
    this.svg.setAttribute("viewBox", `0 0 ${this.width} ${plan.height}`);
  }

  /** Puts the labels and buttons next to what they belong to. */
  #place(plan) {
    const put = (element, [x, y]) => {
      element.style.setProperty("--x", `${x}px`);
      element.style.setProperty("--y", `${y}px`);
    };
    for (const stop of this.root.querySelectorAll(".stop")) put(stop, plan.stations[stop.dataset.stop]);
    for (const origin of this.root.querySelectorAll(".origin")) put(origin, plan.origins[origin.dataset.team]);
    for (const provider of this.root.querySelectorAll(".provider")) put(provider, plan.termini[provider.dataset.provider]);
    if (plan.answersAt) put(this.root.querySelector(".returns"), plan.answersAt);
  }

  #point(provider) {
    this.needle.style.transform = `rotate(${this.tracks[`out:${provider}`].at(44).angle}deg)`;
  }

  /** Shows in which order a tier tries the providers. */
  setTier(tier) {
    this.#tier = tier;
    const order = this.policy.routes[tier].map((route) => route.provider);
    for (const provider of PROVIDERS) {
      const place = order.indexOf(provider);
      this.orders[provider].textContent = place < 0 ? "" : place + 1;
      this.lines[provider].classList.toggle("unused", place < 0);
    }
  }

  // ---- The state of the gateway ----------------------------------------------------------
  /** A snapshot of the gateway, taken `lag` milliseconds ago. */
  push(state, lag = 0) {
    const at = performance.now() - lag;
    this.#history.push({ at, state });
    while (this.#history.length > 1 && this.#history[1].at < at - LEAD - 500) this.#history.shift();
  }

  /** The gateway as it was `ago` milliseconds before now, and how old that snapshot was. */
  stateAt(ago) {
    const wanted = this.now - ago;
    let found = this.#history[0];
    for (const entry of this.#history) if (entry.at <= wanted) found = entry;
    return found && { state: found.state, seconds: Math.max(0, wanted - found.at) / 1000 };
  }

  #delay(station) {
    if (this.still) return 0;
    const stops = this.stops["chat-app"];
    return (LEAD * stops[station]) / stops.queue;
  }

  #paint() {
    const routing = this.stateAt(this.#delay("queue"));
    if (!routing) return;
    for (const provider of PROVIDERS) {
      const signals = routing.state.routes
        .filter((route) => route.provider === provider)
        .map((route) => {
          const item = this.root.querySelector(`[data-model="${route.model}"]`);
          const { signal, text } = signalOf(route, routing.seconds);
          item.dataset.signal = signal;
          write(item.children[2], text);
          return signal;
        });
      const worst = ["cut", "testing", "open"].find((signal) => signals.includes(signal));
      this.signals[provider].dataset.signal = worst;
      this.lines[provider].classList.toggle("closed", worst === "cut");
    }
    for (const gauges of this.root.querySelectorAll(".gauges")) {
      const requests = gauges.dataset.gauge === "requests";
      const { state, seconds } = this.stateAt(this.#delay(requests ? "limit" : "budget"));
      for (const gauge of gauges.children) {
        const level = requests
          ? requestsLeft(this.policy, state, gauge.dataset.team, seconds)
          : budgetLeft(state, gauge.dataset.team);
        gauge.children[1].firstChild.style.transform = `scaleX(${level.share.toFixed(3)})`;
        gauge.dataset.low = level.share < 0.2;
        write(gauge.children[2], level.text);
        gauge.title = level.title;
      }
    }
  }

  // ---- Trains ----------------------------------------------------------------------------
  /** A request sets off. Its record can be handed over later, by the same id. */
  depart({ id, team, record = null }) {
    if (this.still) return;
    const train = { id, team, record, track: `way:${team}`, distance: 0, side: 0, departs: performance.now() };
    train.element = draw("g", { class: `train ${team}` }, draw("rect", { x: -12, y: -6.5, width: 24, height: 13, rx: 6.5 }));
    train.journey = this.#journey(train);
    this.#trains.add(train);
    this.yard.append(train.element);
  }

  /** The trace of a request has begun. */
  attach(record) {
    if (this.still) return void this.#settleQuietly(record);
    let team;
    for (const train of this.#trains) {
      if (!train.id || train.id !== record.request_id) continue;
      if (!train.record) return void (train.record = record);
      // The server went away with this request, so the page sent it once more.
      team = train.team;
      this.#remove(train);
    }
    // Sent again, or from somewhere else, such as the visitor's terminal.
    team ??= record.spans.length ? summarise(record).team : null;
    this.depart({ id: record.request_id, team: TEAMS.includes(team) ? team : "chat-app", record });
  }

  async #settleQuietly(record) {
    while (!record.done || !record.spans.length) await new Promise((resolve) => setTimeout(resolve, 80));
    const facts = summarise(record);
    for (const step of facts.steps) this.#tell("step", { step, facts, record });
    if (facts.status !== 200) this.#count(REFUSED_AT[facts.code] ?? "router");
    this.#tell("arrived", { record, facts });
  }

  #tell(type, detail) {
    this.dispatchEvent(new CustomEvent(type, { detail }));
  }

  #advance(train) {
    const lost = this.now - train.departs > LOST_AFTER;
    if (lost || train.journey.next().done) return this.#remove(train);
    const { x, y, angle } = this.tracks[train.track].at(train.distance);
    // Trains keep to their own side of a line that has traffic both ways.
    const side = ((angle + 90) * Math.PI) / 180;
    const dx = Math.cos(side) * train.side;
    const dy = Math.sin(side) * train.side;
    train.element.setAttribute("transform", `translate(${(x + dx).toFixed(1)} ${(y + dy).toFixed(1)}) rotate(${angle.toFixed(1)})`);
  }

  #remove(train) {
    this.#trains.delete(train);
    train.element.remove();
    const line = this.#waiting[train.team];
    if (line.includes(train)) line.splice(line.indexOf(train), 1);
  }

  /** Runs along the current track and arrives at `goal()` at the given time. */
  *#ride(train, goal, arrival) {
    for (;;) {
      const left = goal() - train.distance;
      const time = arrival - this.now;
      const speed = Math.min(FASTEST, time > 0 ? Math.abs(left) / time : Infinity);
      const step = speed * this.elapsed;
      if (step >= Math.abs(left)) {
        train.distance = goal();
        return;
      }
      train.distance += Math.sign(left) * step;
      yield;
    }
  }

  *#until(time) {
    while (this.now < time) yield;
  }

  /** One request: through the checks, to a provider or several, and back with the answer. */
  *#journey(train) {
    const { team, departs } = train;
    const stops = () => this.stops[team];
    const start = departs + LEAD; // when the first moment of the trace is shown at the router
    const facts = () => (train.record?.spans.length ? summarise(train.record) : null);

    for (const station of ["key", "policy", "limit", "budget"]) {
      yield* this.#ride(train, () => stops()[station], departs + (LEAD * stops()[station]) / stops().queue);
      let verdict;
      while ((verdict = passes(station, facts())) === undefined) yield;
      if (!verdict) return yield* this.#turnAway(train, station, facts());
    }

    const line = this.#waiting[team];
    line.push(train);
    yield* this.#ride(train, () => this.#placeInLine(train), start);

    for (let index = 0; ; ) {
      const step = facts().steps[index];
      if (!step) {
        if (train.record.done) break;
        yield;
        continue;
      }
      if (step.kind !== "call") {
        index++;
        if (step.kind === "fallback") this.#point(step.to);
        this.#tell("step", { step, facts: facts(), record: train.record });
        continue;
      }

      // Wait for a free slot. Whoever is first in line moves up.
      const call = () => facts().steps[index];
      const leaves = () => (call().waited === null ? Infinity : start + call().at + call().waited);
      while (this.now < leaves()) {
        if (line.includes(train)) this.#moveUp(train);
        yield;
      }
      const left = leaves();
      const takes = call().ms === null ? this.policy.answer_seconds[step.provider] * 1000 : call().ms - call().waited;
      const out = `out:${step.provider}`;
      this.#point(step.provider);
      if (line.includes(train)) {
        line.splice(line.indexOf(train), 1);
        const toRouter = stops().router - train.distance;
        yield* this.#ride(train, () => stops().router, left + (0.45 * takes * toRouter) / (toRouter + this.tracks[out].length));
      }

      // Out to the provider and back. A call that fails is turned around before it gets there.
      train.track = out;
      train.distance = 0;
      train.side = 6;
      const turn = () => this.tracks[out].length * (call().ok === false ? 0.74 : 1);
      yield* this.#ride(train, turn, left + 0.45 * takes);
      while (call().ms === null) yield;
      const { ok, ms, at } = call();
      const ends = start + at + ms;
      yield* this.#until(ends - 0.45 * takes);
      train.side = -6;
      if (ok) train.element.setAttribute("class", `train answer ${step.provider}`);
      else this.#flash(train);
      this.#tell("step", { step: call(), facts: facts(), record: train.record });
      yield* this.#ride(train, () => 0, ends);
      train.side = 0;
      index++;
      if (ok) {
        while (!train.record.done) yield;
        // What the success changed, such as a line that is open again.
        for (const step of facts().steps.slice(index)) this.#tell("step", { step, facts: facts(), record: train.record });
        train.track = `back:${team}`;
        train.distance = 0;
        yield* this.#ride(train, () => this.tracks[train.track].length, ends + RETURN);
        return this.#tell("arrived", { record: train.record, facts: facts() });
      }
      train.track = `way:${team}`;
      train.distance = stops().router;
    }
    yield* this.#turnAway(train, "router", facts());
  }

  /** Off the line, to the siding of the station that said no. */
  *#turnAway(train, station, facts) {
    train.track = `siding:${station}`;
    train.distance = 0;
    train.element.classList.add("refused");
    yield* this.#ride(train, () => this.tracks[train.track].length - 13, this.now + 260);
    this.#count(station);
    this.#tell("arrived", { record: train.record, facts });
    yield* this.#until(this.now + 650);
    train.element.classList.add("leaving");
    yield* this.#until(this.now + 250);
  }

  #count(station) {
    this.#refused[station] = (this.#refused[station] ?? 0) + 1;
    const label = this.root.querySelector(`[data-stop=${station}] [data-count]`);
    label.textContent = `×${this.#refused[station]}`;
    label.parentElement.classList.remove("hit");
    void label.offsetWidth; // restarts the animation
    label.parentElement.classList.add("hit");
  }

  #placeInLine(train) {
    const line = this.#waiting[train.team];
    const room = this.stops[train.team].queue - this.stops[train.team].budget;
    const gap = Math.min(27, (room * 0.8) / Math.max(1, line.length));
    return this.stops[train.team].queue - line.indexOf(train) * gap;
  }

  #moveUp(train) {
    const left = this.#placeInLine(train) - train.distance;
    const step = 0.35 * this.elapsed;
    train.distance += Math.abs(left) <= step ? left : Math.sign(left) * step;
  }

  /** Marks the spot where a provider gave up. */
  #flash(train) {
    const { x, y } = this.tracks[train.track].at(train.distance);
    const mark = draw("g", { class: "failure", transform: `translate(${x} ${y})` }, draw("text", { dy: -14 }, "failed"));
    this.yard.append(mark);
    setTimeout(() => mark.remove(), 900);
  }
}

/** Whether a request got past a station: true, false, or undefined while nobody knows. */
function passes(station, facts) {
  if (!facts) return undefined;
  if (facts.status && facts.status !== 200 && REFUSED_AT[facts.code] === station) return false;
  if (facts.status) return true;
  if (station === "key") return facts.team || facts.withinLimit !== undefined ? true : undefined;
  if (station === "policy") return facts.withinLimit !== undefined ? true : undefined;
  if (station === "limit") return facts.withinLimit || undefined;
  return facts.withinBudget || undefined;
}

function write(element, text) {
  if (element.textContent !== text) element.textContent = text;
}

// ---- Gauges, also used further down the page ------------------------------------------------

const teamOf = (policy, id) => policy.teams.find((team) => team.id === id);

/** Bucket sizes of a team. Batch teams are admitted to 80% of theirs. */
export function capacityOf(policy, id) {
  const { priority, rate_limit: limit } = teamOf(policy, id);
  const share = priority === "realtime" ? 1 : 0.8;
  return { requests: (limit.requests_per_minute + limit.burst_requests) * share, tokens: limit.tokens_per_minute * share };
}

export function requestsLeft(policy, state, id, seconds) {
  const size = capacityOf(policy, id).requests;
  const left = Math.min(size, state.teams[id].requests_left + (seconds * teamOf(policy, id).rate_limit.requests_per_minute) / 60);
  const whole = Math.floor(left + 0.001);
  return { share: left / size, text: `${whole}`, title: `${teamOf(policy, id).name}: ${whole} of ${size} requests left` };
}

export function budgetLeft(state, id) {
  const { spent_usd: spent, budget_usd: budget } = state.teams[id];
  const left = Math.max(0, budget - spent);
  return { share: left / budget, text: `$${left.toFixed(3)}`, title: `$${left.toFixed(4)} of $${budget.toFixed(2)} left today` };
}
