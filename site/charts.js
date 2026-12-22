/*
 * The drawings on the station walls. The recorded outage is measured data; the queue and
 * the budget are worked out here by the gateway's own rules, on a clock that does not wait.
 */
import { Gateway, summarise, VirtualClock } from "./engine.js";

const NAMES = { openai: "OpenAI", anthropic: "Anthropic", ollama: "Ollama" };
export const nameOf = (provider) => NAMES[provider] ?? provider;

export function duration(ms) {
  if (ms >= 1000) return `${(ms / 1000).toFixed(2)} s`;
  if (ms >= 10 || ms === 0) return `${Math.round(ms)} ms`;
  return `${ms.toFixed(ms < 0.1 ? 2 : 1)} ms`;
}

export function dollars(amount) {
  if (!amount) return "$0";
  const digits = Math.max(2, 1 - Math.floor(Math.log10(amount)));
  return `$${amount.toFixed(Math.min(7, digits))}`;
}

const SVG = "http://www.w3.org/2000/svg";
function draw(name, attributes = {}, ...children) {
  const element = document.createElementNS(SVG, name);
  for (const [key, value] of Object.entries(attributes)) element.setAttribute(key, value);
  element.append(...children);
  return element;
}

/** Draws now, and again whenever the space for it changes. */
function drawInto(container, paint) {
  let width = 0;
  new ResizeObserver(([entry]) => {
    const available = Math.floor(entry.contentRect.width);
    if (available && available !== width) paint((width = available));
  }).observe(container);
}

// ---- A trace ---------------------------------------------------------------------------

const SPANS = {
  "gateway.authenticate": "Check the key",
  "gateway.rate_limit": "Check the rate limit",
  "gateway.budget_check": "Hold the budget",
  "gateway.provider_selection": "Find a provider",
  "gateway.response_processing": "Settle the cost",
  "gateway.response_delivery": "Hand over the answer",
};

/** Every step of a request, drawn to scale. */
export function traceView(record) {
  const root = record.spans.find((span) => span.name === "gateway.request");
  const total = Math.max(root.ms ?? 0, 0.001);
  const share = (ms) => `${((100 * ms) / total).toFixed(2)}%`;
  const list = document.createElement("div");
  list.className = "spans";
  for (const span of record.spans) {
    if (span === root) continue;
    const call = span.name === "gateway.llm_api_call";
    const { "gateway.provider": provider, "gateway.retry_attempt": attempt, "gateway.queue_wait_ms": waited = 0 } = span.attributes;
    const label = document.createElement("span");
    label.textContent = call ? `Call ${nameOf(provider)}${attempt > 1 ? `, try ${attempt}` : ""}` : (SPANS[span.name] ?? span.name);
    label.title = span.name;
    const rail = document.createElement("span");
    rail.className = "rail";
    const bar = (start, ms, name) => {
      const mark = document.createElement("i");
      mark.className = name;
      mark.style.left = share(Math.min(start, total * 0.995));
      mark.style.width = share(ms);
      rail.append(mark);
    };
    if (call && waited > 5) bar(span.start_ms, waited, "wait");
    bar(span.start_ms + (call ? waited : 0), (span.ms ?? 0) - (call ? waited : 0), call ? (span.error ? "failed" : provider) : "");
    const time = document.createElement("span");
    time.textContent = `${span.ms < 0.05 ? "<0.1 ms" : duration(span.ms)}${call && span.error ? ", failed" : ""}`;
    if (call && span.error) time.className = "failed-text";
    list.append(label, rail, time);
  }
  return list;
}

// ---- The recorded outage -----------------------------------------------------------------

export function outageChart(container, table, data) {
  const rows = data.rows.map(([at, ms, provider, tier]) => ({ at, ms, provider: data.providers[provider], tier: data.tiers[tier] }));
  container.innerHTML = `
    <p class="legend"><span><i class="dot openai"></i>answered by OpenAI</span><span><i class="dot anthropic"></i>answered by Anthropic</span></p>
    <div class="plot"><svg class="chart" role="img" aria-label="How long each caller waited, over 64 seconds. Two waited about 0.32 seconds when OpenAI went down. All others waited under 0.05 seconds."></svg></div>`;
  const plot = container.querySelector(".plot");
  const svg = plot.firstChild;
  const height = 300;
  const edge = { left: 58, right: 12, top: 34, bottom: 46 };

  drawInto(container, (width) => {
    const x = (seconds) => edge.left + (seconds / 64) * (width - edge.left - edge.right);
    const y = (ms) => height - edge.bottom - (ms / 340) * (height - edge.top - edge.bottom);
    const narrow = width < 560;
    svg.setAttribute("viewBox", `0 0 ${width} ${height}`);
    svg.setAttribute("height", height);
    svg.replaceChildren(
      draw("rect", { x: x(data.down_at), y: edge.top, width: x(data.up_at) - x(data.down_at), height: height - edge.top - edge.bottom, class: "down-band" }),
      draw("text", { x: 0, y: 16, class: "quiet-text" }, "How long the caller waited"),
      ...[0, 100, 200, 300].flatMap((ms) => [
        draw("line", { x1: edge.left, x2: width - edge.right, y1: y(ms), y2: y(ms), class: ms ? "grid" : "axis" }),
        draw("text", { x: edge.left - 10, y: y(ms) + 5, "text-anchor": "end", class: "quiet-text" }, ms ? `${ms} ms` : "0"),
      ]),
      ...(narrow ? [0, 20, 40, 60] : [0, 10, 20, 30, 40, 50, 60]).map((second) =>
        draw("text", { x: x(second), y: height - 20, "text-anchor": "middle", class: "quiet-text" }, second === 60 ? "60 s" : `${second}`),
      ),
      draw("text", { x: x((data.down_at + data.up_at) / 2), y: y(150), "text-anchor": "middle", class: "strong" }, narrow ? "OpenAI down" : "OpenAI is down"),
      ...rows.map((row) => draw("circle", { cx: x(row.at).toFixed(1), cy: y(row.ms).toFixed(1), r: row.ms > 100 ? 5 : 2.6, fill: `var(--${row.provider})` })),
      draw("text", { x: x(12.1) + 14, y: y(317) + 5, class: "strong" }, narrow ? "two waited" : "two waited while it was retried"),
    );
    const cross = draw("circle", { r: 8, fill: "none", stroke: "var(--ink)", "stroke-width": 2, visibility: "hidden" });
    svg.append(cross);
    hover(plot, rows, (row) => [x(row.at), y(row.ms)], cross, (row) => `After ${row.at.toFixed(1)} s, ${row.tier} tier<br>${nameOf(row.provider)} answered in ${duration(row.ms)}`);
  });

  const phases = [
    ["Before", 0, data.down_at],
    ["OpenAI down", data.down_at, data.up_at],
    ["Afterwards", data.up_at, Infinity],
  ].map(([label, from, to]) => {
    const part = rows.filter((row) => row.at >= from && row.at < to);
    const waits = part.map((row) => row.ms).sort((a, b) => a - b);
    const by = (provider) => part.filter((row) => row.provider === provider).length;
    return [label, part.length, by("openai"), by("anthropic"), duration(waits[Math.floor(waits.length / 2)]), duration(waits.at(-1))];
  });
  const head = ["", "Requests", "OpenAI", "Anthropic", "Median wait", "Longest wait"];
  table.innerHTML = `<table class="facts numbers"><thead><tr>${head.map((text, i) => `<th scope="col"${i ? ' class="number"' : ""}>${text}</th>`).join("")}</tr></thead>
    <tbody>${phases.map(([label, ...values]) => `<tr><th scope="row">${label}</th>${values.map((value) => `<td class="number">${value}</td>`).join("")}</tr>`).join("")}</tbody></table>`;
}

/** Shows the data point nearest to the pointer. */
function hover(plot, rows, place, cross, describe) {
  plot.querySelector(".tooltip")?.remove();
  const tip = document.createElement("div");
  tip.className = "tooltip";
  tip.hidden = true;
  plot.append(tip);
  plot.onpointermove = (event) => {
    const box = plot.getBoundingClientRect();
    const [px, py] = [event.clientX - box.left, event.clientY - box.top];
    let best = null;
    for (const row of rows) {
      const [x, y] = place(row);
      const distance = Math.hypot(x - px, y - py);
      if (distance < 36 && (!best || distance < best.distance)) best = { row, x, y, distance };
    }
    tip.hidden = !best;
    cross.setAttribute("visibility", best ? "visible" : "hidden");
    if (!best) return;
    cross.setAttribute("cx", best.x);
    cross.setAttribute("cy", best.y);
    tip.innerHTML = describe(best.row);
    tip.style.left = `${Math.min(best.x + 14, box.width - tip.offsetWidth)}px`;
    tip.style.top = `${best.y > 90 ? best.y - tip.offsetHeight - 14 : best.y + 16}px`;
  };
  plot.onpointerleave = () => {
    tip.hidden = true;
    cross.setAttribute("visibility", "hidden");
  };
}

// ---- Worked out by the rules ----------------------------------------------------------------

/** Plays a few sends through a gateway of its own and returns what became of them. */
async function rehearse(policy, sends, seconds) {
  const clock = new VirtualClock();
  const start = clock.now();
  const gateway = new Gateway(policy, clock);
  const requests = [];
  for (const { at = 0, times = 1, ...request } of sends) {
    clock.sleep(at).then(() => {
      for (let i = 0; i < times; i++) requests.push(gateway.send({ text: "Where is my order?", ...request }).then((record) => ({ at, ...summarise(record) })));
    });
  }
  await clock.run(start + seconds * 1000);
  gateway.close();
  return Promise.all(requests);
}

export async function queueChart(container, policy) {
  const [person, batch] = policy.teams.map((team) => team.api_key);
  const arrives = 250;
  const jobs = { key: batch, tier: "fast", times: 10 };
  const people = { key: person, tier: "fast", times: 3, at: arrives };
  const waitOf = (requests) => requests.slice(10).map((request) => request.steps[0].waited);
  const [requests, inTurn] = await Promise.all([
    rehearse(policy, [jobs, people], 12),
    rehearse(policy, [jobs, { ...people, key: batch }], 12), // the same three, without priority
  ]);
  const slots = Array(policy.runtime.upstream_concurrency).fill(0);
  let counts = { reports: 0, "chat-app": 0 };
  const calls = requests
    .map((request) => {
      const { waited, ms } = request.steps[0];
      return { team: request.team, start: request.at + waited, end: request.at + ms };
    })
    .sort((a, b) => a.start - b.start || (a.team === "chat-app" ? -1 : 1))
    .map((call) => {
      const slot = slots.findIndex((free) => free <= call.start + 0.5);
      slots[slot] = call.end;
      return { ...call, slot, name: call.team === "chat-app" ? `person ${++counts["chat-app"]}` : `batch ${++counts.reports}` };
    });
  const longest = Math.max(...calls.map((call) => call.end));
  const [waited, wouldHave] = [waitOf(requests), waitOf(inTurn)].map((waits) => (Math.max(...waits) / 1000).toFixed(1));

  container.innerHTML = `
    <svg class="chart" role="img" aria-label="Four slots over time. The three requests from people start as soon as the first slots are free, ahead of six batch calls that came earlier."></svg>
    <p>The people waited ${waited} s at most. In order of arrival it would have been ${wouldHave} s.</p>`;
  const svg = container.firstElementChild;
  const [row, top, left] = [40, 34, 50];
  const height = top + row * slots.length + 30;
  drawInto(container, (width) => {
    const x = (ms) => left + (ms / longest) * (width - left - 2);
    svg.setAttribute("viewBox", `0 0 ${width} ${height}`);
    svg.setAttribute("height", height);
    svg.replaceChildren(
      ...slots.map((_, slot) => draw("text", { x: 0, y: top + row * slot + 24, class: "quiet-text" }, `Slot ${slot + 1}`)),
      ...[0, 1, 2, 3, 4].filter((second) => second * 1000 <= longest).flatMap((second) => [
        draw("line", { x1: x(second * 1000), x2: x(second * 1000), y1: top - 4, y2: top + row * slots.length, class: "grid" }),
        draw("text", { x: x(second * 1000), y: height - 6, class: "quiet-text", "text-anchor": second ? "middle" : "start" }, `${second} s`),
      ]),
      ...calls.flatMap(({ team, slot, start, end, name }) => {
        const mine = team === "chat-app";
        return [
          draw("rect", {
            x: x(start) + 2, y: top + row * slot + 4, width: x(end) - x(start) - 4, height: row - 8, rx: 9,
            fill: mine ? "var(--ink)" : "#fff", stroke: "var(--ink)", "stroke-width": 2,
          }),
          draw("text", { x: (x(start) + x(end)) / 2, y: top + row * slot + 25, "text-anchor": "middle", style: mine ? "fill:#fff;font-weight:650" : "" }, width > 420 ? name : name.replace("person", "p.").replace("batch ", "")),
        ];
      }),
      draw("line", { x1: x(arrives), x2: x(arrives), y1: 20, y2: top + row * slots.length, stroke: "var(--ink)", "stroke-width": 2, "stroke-dasharray": "2 4" }),
      draw("text", { x: x(arrives) - 4, y: 14, class: "strong" }, "three people arrive"),
    );
  });
}

export async function budgetChart(container, policy) {
  const team = policy.teams[0];
  const requests = await rehearse(policy, [{ key: team.api_key, tier: "premium", times: 10 }], 12);
  const cap = team.budget.daily_usd;
  const held = requests[0].reserved;
  const passed = requests.filter((request) => request.status === 200);
  const spent = passed.reduce((sum, request) => sum + request.cost, 0);
  container.innerHTML = `
    <svg class="chart" role="img" aria-label="Ten calls each hold ${dollars(held)}. ${passed.length} fit under the cap of $0.10, ${10 - passed.length} are refused. ${dollars(spent)} is charged in the end."></svg>
    <p>${passed.length} calls fit and are answered. The other ${10 - passed.length} get a 402 before anything is spent on them. Once the answers are in, most of the money is free again.</p>`;
  const svg = container.firstElementChild;
  drawInto(container, (width) => {
    const x = (amount) => (amount / (held * 10)) * (width - 4) + 2;
    const block = (index, y, size, style) => draw("rect", { x: x(held * index) + 1.5, y, width: size - 3, height: 44, rx: 4, ...style });
    const height = 214;
    const narrow = width < 420;
    let charged = 0;
    svg.setAttribute("viewBox", `0 0 ${width} ${height}`);
    svg.setAttribute("height", height);
    svg.replaceChildren(
      draw("text", { x: 2, y: 38, class: "strong" }, `${narrow ? "Held" : "Held at the start"}: ${dollars(held)} each`),
      ...requests.map((request, index) =>
        block(index, 50, x(held) - 2, request.status === 200 ? { fill: "var(--ink)" } : { fill: "#fff", stroke: "var(--stop)", "stroke-width": 2, "stroke-dasharray": "5 4" }),
      ),
      ...requests.map((request, index) =>
        draw("text", { x: x(held * (index + 0.5)), y: 77, "text-anchor": "middle", style: request.status === 200 ? "fill:#fff" : "fill:var(--stop-text);font-weight:650" }, request.status === 200 ? `${index + 1}` : narrow ? "×" : "402"),
      ),
      draw("text", { x: 2, y: 138, class: "strong" }, `${narrow ? "Charged" : "Charged in the end"}: ${dollars(spent)} for all ${passed.length}`),
      ...passed.map((request) => {
        const from = x(charged);
        charged += request.cost;
        return draw("rect", { x: from + 0.75, y: 150, width: Math.max(1.5, x(charged) - from - 1.5), height: 44, fill: "var(--ink)" });
      }),
      draw("line", { x1: x(cap), x2: x(cap), y1: 24, y2: 202, stroke: "var(--stop)", "stroke-width": 3 }),
      draw("text", { x: x(cap) - 6, y: 16, "text-anchor": "end", style: "fill:var(--stop-text);font-weight:650" }, "daily cap $0.10"),
    );
  });
}
