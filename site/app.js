/* Connects the map, the log and the station walls to whichever gateway is serving the page. */
import { budgetChart, dollars, duration, nameOf, outageChart, queueChart, traceView } from "./charts.js";
import { enrich, summarise } from "./engine.js";
import { HOSTED, Service } from "./live.js";
import { capacityOf, MapView, requestsLeft } from "./map.js";

const $ = (id) => document.getElementById(id);
const load = (path) => fetch(path).then((response) => response.json());
const [policy, payloads, outage] = await Promise.all(["policy.json", "data/payloads.json", "data/outage.json"].map(load));

const still = matchMedia("(prefers-reduced-motion: reduce)").matches;
const teams = Object.fromEntries(policy.teams.map((team) => [team.id, team]));
const cooldown = policy.runtime.circuit_cooldown_seconds;

const RESULTS = {
  200: "answered",
  400: "banned phrase",
  401: "unknown key",
  402: "over budget",
  403: "not allowed",
  429: "too many",
  503: "no provider left",
};

// ---- Sending ---------------------------------------------------------------------------

const map = new MapView($("map"), policy, { still });
const service = new Service(policy, {
  onRecord: (record) => map.attach(record),
  onState: (state, lag) => map.push(state, lag),
  onStatus: showStatus,
});

let sent = 0;
const mine = new Map(); // requests the visitor asked for, and the group they were sent in

/** The numbers on the lines follow what the visitor sends, and then their choice in the form. */
let returning;
function showTier(tier) {
  clearTimeout(returning);
  map.setTier(tier);
  returning = setTimeout(() => map.setTier(new FormData($("send")).get("tier")), 9000);
}

/** Sends one request and puts its train on the map. */
function send({ team, tier = "fast", text = "Where is my order?", key = teams[team].api_key }, group = null) {
  const id = `page-${++sent}-${Math.random().toString(36).slice(2, 8)}`;
  if (group) {
    mine.set(id, group);
    showTier(tier);
  }
  map.depart({ id, team });
  service.send({ id, key, tier, text });
}

function sendMany(count, request, group, apart = 45) {
  for (let i = 0; i < count; i++) setTimeout(() => send(request, group), i * apart);
}

const ATTEMPTS = {
  key: () => send({ team: "chat-app", key: "a-guess" }, { kind: "one" }),
  policy: () => send({ team: "chat-app", text: "When does Project Falcon launch?" }, { kind: "one" }),
  limit: () => sendMany(24, { team: "reports" }, { kind: "limit", sent: 24, refused: 0, passed: 0 }),
  budget: () => sendMany(10, { team: "chat-app", tier: "premium" }, { kind: "budget", sent: 10, refused: 0, passed: 0 }),
  queue: () => {
    const group = { kind: "queue" };
    sendMany(10, { team: "reports" }, group);
    setTimeout(() => sendMany(3, { team: "chat-app" }, group), 700);
  },
};
for (const button of document.querySelectorAll("[data-try]")) {
  button.addEventListener("click", () => ATTEMPTS[button.dataset.try]());
}

const form = $("send");
map.setTier(new FormData(form).get("tier")); // browsers remember what was chosen last time
form.addEventListener("submit", (event) => {
  event.preventDefault();
  const { team, tier } = Object.fromEntries(new FormData(form));
  $("answer").textContent = "";
  send({ team, tier, text: $("text").value.trim() || "Where is my order?" }, { kind: "typed" });
});
form.addEventListener("change", ({ target }) => {
  if (target.name === "tier") map.setTier(target.value);
});
$("one").addEventListener("click", () => send({ team: "chat-app" }, { kind: "one" }));

// ---- Providers -----------------------------------------------------------------------------

function turn(provider, mode) {
  service.switch(provider, mode);
  document.querySelector(`input[name=${provider}][value=${mode}]`).checked = true;
  if (provider === "openai") {
    const down = mode === "down";
    $("outage").textContent = down ? "Bring OpenAI back" : "Take OpenAI down";
    $("outage").classList.toggle("alarm", down);
  }
  const name = nameOf(provider);
  say(
    {
      up: `${name} works again. The gateway finds out by itself, once its next test gets through.`,
      flaky: `${name} now fails every other call. Retries should hide most of that.`,
      down: `${name} is down. The gateway does not know yet: the next request has to find out.`,
    }[mode],
    2,
  );
}
for (const input of document.querySelectorAll(".provider input")) {
  input.addEventListener("change", () => turn(input.name, input.value));
}
$("outage").addEventListener("click", () => {
  const down = document.querySelector("input[name=openai]:checked").value === "down";
  turn("openai", down ? "up" : "down");
  if (!down) setTimeout(() => send({ team: "chat-app" }, { kind: "one" }), 250);
});

// ---- Other people's traffic --------------------------------------------------------------------

const traffic = $("traffic");
traffic.checked = !still;
let onScreen = true;
new IntersectionObserver(([entry]) => (onScreen = entry.isIntersecting)).observe($("map"));
let beat = 0;
setInterval(() => {
  if (!traffic.checked || document.hidden || !onScreen) return;
  beat++;
  if (beat % 4 === 0) send({ team: "reports" });
  else send({ team: "chat-app", tier: beat % 9 === 0 ? "premium" : "fast" });
}, 1700);
send({ team: "chat-app" });

// ---- What just happened ----------------------------------------------------------------------------

let said;
let heldUntil = 0;
let heldWeight = 0;
let writing;
/** Announces something, unless something more important is still being read. */
function say(text, weight) {
  const now = performance.now();
  if (text === said || (now < heldUntil && weight < heldWeight)) return;
  said = text;
  heldUntil = now + 1400 * weight;
  heldWeight = weight;
  clearTimeout(writing);
  writing = setTimeout(() => ($("announcement").textContent = text), 120);
}

let testing = false;
map.addEventListener("step", ({ detail: { step, facts, record } }) => {
  const name = nameOf(step.provider);
  if (step.kind === "circuit") {
    if (step.state === "half_open") say(`The ${cooldown} seconds are over. This one request tests the line to ${name}.`, 3);
    if (step.state === "closed") say(`The test got through, so the line to ${name} is open again.`, 3);
    if (step.state === "open") {
      say(
        testing
          ? `The test failed. ${name} stays cut off for another ${cooldown} seconds.`
          : `Three failures. ${name} is cut off for ${cooldown} seconds, and requests go straight to the next provider.`,
        3,
      );
    }
    testing = step.state === "half_open";
  } else if (step.kind === "call" && step.ok === false && !testing) {
    const retried = facts.steps.some((other) => other.kind === "call" && other.provider === step.provider && other.attempt > step.attempt);
    if (retried || !record.done) say(`${name} failed. The gateway pauses for a moment and tries again.`, 2);
  }
});

map.addEventListener("arrived", ({ detail: { record, facts } }) => {
  const group = mine.get(record.request_id);
  mine.delete(record.request_id);
  log(record, facts);
  if (group?.kind === "typed") $("answer").textContent = record.answer ?? record.error?.message ?? "";
  if (group && "refused" in group) {
    if (facts.status === 200) group.passed++;
    else group.refused++;
  }
  const outcome = describe(facts, record, group);
  if (outcome) say(...outcome);
  if (group?.kind === "limit") {
    for (const result of document.querySelectorAll("[data-result=limit]")) {
      result.textContent = `${group.refused} turned away, ${group.passed} answered so far`;
      if (group.refused + group.passed === group.sent) result.textContent = `${group.refused} turned away, ${group.passed} answered`;
    }
  }
  if (facts.status === 200) stampTicket(record, facts, Boolean(group));
});

function describe(facts, record, group) {
  const wait = record.error?.retryAfter;
  switch (facts.status) {
    case 400:
      return ["The message contains a phrase this team has banned. It was stopped before any provider saw it.", 2];
    case 401:
      return ["That key belongs to no team, so the request got no further than the first station.", 2];
    case 402:
      return group?.kind === "budget"
        ? [`${group.refused} of ${group.sent} were refused. Each call holds the most it could cost, and the rest of today’s budget did not cover them all.`, 3]
        : ["Today’s budget does not cover the most this call could cost, so it was refused before it cost anything.", 2];
    case 403:
      return ["Nightly reports may not use the premium tier, so the policy said no.", 2];
    case 429:
      return group?.kind === "limit"
        ? [`${group.refused} of ${group.sent} were turned away. Nightly reports gets 20 requests a minute, and batch teams only 80% of that.`, 3]
        : [`This team has used up its requests for now. The caller is told to try again in ${wait ?? "a few"} s.`, 2];
    case 503:
      return ["Every provider on this route failed, so the caller gets a 503. Nothing is charged.", 3];
    default:
      if (group?.kind === "queue") return ["Four calls run at a time. The three from people went ahead of the reports that were waiting.", 2];
      if (facts.fallback) {
        const first = facts.steps.find((step) => step.kind === "fallback");
        const tried = facts.steps.some((step) => step.kind === "call" && !step.ok);
        if (group && !["one", "typed"].includes(group.kind)) {
          if (group.told) return null; // once is enough for a whole group
          group.told = true;
          return [`${nameOf(facts.provider)} answers instead of ${nameOf(first.from)}, and nobody sees an error.`, 2];
        }
        return tried
          ? [`${nameOf(facts.provider)} answered instead of ${nameOf(first.from)}. The caller waited ${duration(facts.ms)} and never saw an error.`, group ? 3 : 2]
          : [`${nameOf(first.from)} is cut off, so ${nameOf(facts.provider)} answers right away.`, 1];
      }
      return group && group.kind !== "limit" && group.kind !== "budget"
        ? [`${nameOf(facts.provider)} answered after ${duration(facts.ms)}, for ${dollars(facts.cost)}.`, 1]
        : null;
  }
}

// ---- The log -----------------------------------------------------------------------------------------

const rows = $("log");

function log(record, facts) {
  rows.querySelector(".empty")?.remove();
  const row = document.createElement("tr");
  row.className = "entry new";
  const cell = (content, name = "") => {
    const td = document.createElement("td");
    td.className = name;
    td.append(content);
    row.append(td);
    return td;
  };
  const open = document.createElement("button");
  open.type = "button";
  open.setAttribute("aria-expanded", "false");
  open.textContent = teams[facts.team]?.name ?? "Unknown key";
  cell(open);
  cell(facts.tier);
  const words = (text) => {
    const span = document.createElement("span"); // left out where there is little room
    span.className = "words";
    span.textContent = text;
    return span;
  };
  const result = document.createElement("span");
  result.className = `status${facts.status === 200 ? "" : " refused"}`;
  result.append(`${facts.status}`, words(` ${RESULTS[facts.status] ?? ""}`));
  cell(result);
  if (facts.provider) {
    const dot = document.createElement("i");
    dot.className = `dot ${facts.provider}`;
    cell(dot).append(nameOf(facts.provider), words(facts.fallback ? ", rerouted" : ""));
  } else cell("–");
  cell(duration(facts.ms), "number");
  cell(facts.cost ? dollars(facts.cost) : "–", "number");
  cell(new Date(record.started_at_ms).toLocaleTimeString([], { hourCycle: "h23", hour: "2-digit", minute: "2-digit", second: "2-digit" }), "number");

  row.addEventListener("click", () => {
    const shown = open.getAttribute("aria-expanded") === "true";
    open.setAttribute("aria-expanded", String(!shown));
    if (shown) return void row.nextElementSibling.remove();
    const detail = document.createElement("tr");
    detail.className = "detail";
    const td = document.createElement("td");
    td.colSpan = 7;
    td.append(traceView(record), about(record));
    detail.append(td);
    row.after(detail);
  });
  rows.prepend(row);

  // The oldest go, except for those that are being looked at.
  const entries = [...rows.querySelectorAll(".entry")];
  for (const old of entries.slice(8).reverse()) {
    if (rows.querySelectorAll(".entry").length <= 8) break;
    if (old.querySelector("[aria-expanded=false]")) old.remove();
  }
}

function about(record) {
  const text = document.createElement("p");
  const { error, answer, trace_id: trace } = record;
  const retry = error?.retryAfter ? ` Retry after ${error.retryAfter} s.` : "";
  text.textContent = error ? `${error.message}.${retry}` : (answer ?? "");
  text.append(document.createElement("br"), `Trace ${trace}`);
  return text;
}

// ---- The ticket ------------------------------------------------------------------------------------------

const ticket = document.querySelector(".ticket");
let ticketIsMine = false;

function stampTicket(record, facts, own) {
  if (ticketIsMine && !own) return;
  ticketIsMine ||= own;
  const { enrichment } = teams[facts.team];
  const added = [enrichment.system_prompt, enrichment.disclaimer].filter(Boolean).length;
  const calls = facts.steps.filter((step) => step.kind === "call");
  const route = [];
  for (const step of facts.steps) {
    if (step.kind === "fallback" && !calls.some((call) => call.provider === step.from)) route.push(`not ${nameOf(step.from)}`);
    if (step.kind === "call" && step.attempt === 1) {
      const tries = calls.filter((call) => call.provider === step.provider).length;
      route.push(`${nameOf(step.provider)}${tries > 1 ? ` ×${tries}` : ""}`);
    }
  }
  const values = {
    key: teams[facts.team].name,
    policy: added ? `1 became ${added + 1}` : "1, unchanged",
    limit: facts.tokensHeld.toLocaleString("en"),
    budget: dollars(facts.reserved),
    queue: duration(calls[0].waited),
    router: route.length > 1 ? route.join(", ") : "first choice",
    providers: `${nameOf(facts.provider)}, ${duration(facts.ms)}`,
    control: dollars(facts.cost),
  };
  for (const [stamp, value] of Object.entries(values)) ticket.querySelector(`[data-stamp=${stamp}] dd`).textContent = value;
  const title = ticketIsMine ? "Your last request" : "The latest request";
  ticket.querySelector("b").textContent = title;
  $("ticket-id").textContent = `Trace ${record.trace_id.slice(0, 12)}…`;
  $("trace").replaceChildren(traceView(record), about(record));
}

const stamps = [...ticket.querySelectorAll("[data-stamp]")].map((row) => [row, $(row.dataset.stamp)]);
function punch() {
  const reached = innerHeight * 0.5;
  for (const [row, station] of stamps) row.classList.toggle("stamped", station.getBoundingClientRect().top < reached);
}
addEventListener("scroll", punch, { passive: true });
punch();
new ResizeObserver(([entry]) => $("ride").style.setProperty("--last", `${entry.target.offsetHeight}px`)).observe($("terminus"));

// ---- Where it runs -------------------------------------------------------------------------------------------

function showStatus(status) {
  const [label, short, text] = {
    waking: [
      "In your browser, server waking up",
      "Waking up",
      "The server sleeps when nobody visits and needs up to a minute to wake. Until then the same rules run here in your browser. The map moves over by itself.",
    ],
    live: [
      "Live on your own gateway",
      "Live",
      "The server has made a private gateway for you. The map shows what happens in it, including requests you send from your own terminal.",
    ],
    resting: ["In your browser", "In your browser", "You were away for a while, so the server may sleep. The same rules run in your browser until you are back."],
    asleep: ["In your browser", "In your browser", "The server did not wake up this time. The same rules run here in your browser, so everything on this page still works."],
  }[status];
  $("engine").dataset.status = status;
  $("engine").firstElementChild.dataset.short = short;
  $("engine-label").textContent = label;
  $("engine-text").textContent = text;
  if (status === "live") say("The server is awake. From here on, your requests go through a real gateway that was made for you.", 2);
  queueMicrotask(showAddress);
}

function showAddress() {
  const base = service.base ?? `${HOSTED}/sandbox/your-gateway`;
  $("curl").textContent = `curl ${base}/v1/chat/completions \\
  -H "Authorization: Bearer ${policy.teams[0].api_key}" \\
  -H "Content-Type: application/json" \\
  -d '{"model": "fast", "messages": [{"role": "user", "content": "Hello from my terminal"}]}'`;
  $("copy").disabled = !service.base;
  $("curl-text").textContent = service.base
    ? "This address is a private gateway that the server made for you. Requests you send to it from anywhere show up as trains."
    : "When the server is awake, this page has a private gateway for you. Requests you send to it from anywhere show up as trains.";
  if (service.base) $("docs").href = `${service.base}/docs`;
}
$("copy").addEventListener("click", async () => {
  await navigator.clipboard.writeText($("curl").textContent);
  $("copied").textContent = "Copied";
  setTimeout(() => ($("copied").textContent = ""), 2500);
});

// ---- On the walls: who may do what ------------------------------------------------------------------------------

{
  const { teams: both } = policy;
  const rules = ({ enrichment }) => {
    const added = [enrichment.system_prompt, enrichment.disclaimer].filter(Boolean).length;
    return added ? `${added} instructions added, “${enrichment.blocked_terms.join("”, “")}” banned` : "none";
  };
  const facts = [
    ["Key", (team) => team.api_key],
    ["Goes first when busy", (team) => (team.priority === "realtime" ? "yes, realtime" : "no, batch")],
    ["Model tiers", (team) => team.allowed_models.join(", ")],
    ["Requests a minute", ({ rate_limit: limit }) => `${limit.requests_per_minute}${limit.burst_requests ? `, and ${limit.burst_requests} extra in a rush` : ""}`],
    ["Tokens a minute", (team) => team.rate_limit.tokens_per_minute.toLocaleString("en")],
    ["Budget a day", (team) => `$${team.budget.daily_usd.toFixed(2)}`],
    ["House rules", rules],
  ];
  const line = (name, head, texts) => {
    const row = document.createElement("tr");
    for (const [index, text] of [name, ...texts].entries()) {
      const cell = document.createElement(index === 0 || head ? "th" : "td");
      if (index === 0 || head) cell.scope = head ? "col" : "row";
      cell.textContent = text;
      row.append(cell);
    }
    return row;
  };
  const head = document.createElement("thead");
  head.append(line("", true, both.map((team) => team.name)));
  const body = document.createElement("tbody");
  for (const [name, value] of facts) body.append(line(name, false, both.map(value)));
  $("teams").append(head, body);
}

// ---- What leaves the gateway

function showMessages() {
  const item = (name, role, text) => {
    const li = document.createElement("li");
    li.className = name;
    const who = document.createElement("b");
    who.textContent = role;
    li.append(who, text);
    return li;
  };
  try {
    const messages = enrich(teams["chat-app"], $("policy-text").value);
    $("messages").replaceChildren(...messages.map(({ role, content }) => item(role === "system" ? "added" : "", role, content)));
  } catch (refusal) {
    $("messages").replaceChildren(item("blocked", `Nothing. The app gets a ${refusal.status} instead.`, `${refusal.message}.`));
  }
}
$("policy-text").addEventListener("input", showMessages);
$("banned").addEventListener("click", () => {
  $("policy-text").value = "When does Project Falcon launch?";
  showMessages();
});
showMessages();

// ---- The buckets, filled as they are right now

{
  const tanks = [];
  for (const team of policy.teams) {
    const size = capacityOf(policy, team.id);
    const pair = document.createElement("div");
    pair.className = "bucket-pair";
    pair.innerHTML = `<p></p><div>${["requests", "tokens"].map((kind) => `<div class="bucket"><span class="tank"><i></i></span><b></b><span>of ${size[kind].toLocaleString("en")} ${kind}</span></div>`).join("")}</div>`;
    pair.firstChild.textContent = team.name;
    $("buckets").append(pair);
    for (const [index, kind] of ["requests", "tokens"].entries()) tanks.push({ team, kind, size: size[kind], element: pair.lastChild.children[index] });
  }
  setInterval(() => {
    const now = map.stateAt(0);
    if (!now) return;
    for (const { team, kind, size, element } of tanks) {
      const left =
        kind === "requests"
          ? requestsLeft(policy, now.state, team.id, now.seconds).share * size
          : Math.min(size, now.state.teams[team.id].tokens_left + (now.seconds * team.rate_limit.tokens_per_minute) / 60);
      element.querySelector("i").style.transform = `scaleY(${(left / size).toFixed(3)})`;
      const text = Math.floor(left + 0.001).toLocaleString("en");
      const label = element.querySelector("b");
      if (label.textContent !== text) label.textContent = text;
    }
  }, 150);
}

// ---- Charts

queueChart($("queue-chart"), policy);
budgetChart($("budget-chart"), policy);
outageChart($("outage-chart"), $("outage-table"), outage);

// ---- One request in three formats

{
  const NOTES = {
    openai: [[], "The tier has become a model name. The rest is what the app sent, plus the house rules."],
    anthropic: [["system", "max_tokens"], "Instructions have a field of their own, and a token limit is required."],
    ollama: [["options"], "The temperature moves into options. There is no key, because Ollama runs on your own machine."],
  };
  const FIRST = ["model", "system", "messages"]; // the same order everywhere, to make them easy to compare
  const place = ([key]) => (FIRST.includes(key) ? FIRST.indexOf(key) : FIRST.length);
  for (const { provider, path, body } of payloads.providers) {
    const [special, why] = NOTES[provider];
    const card = document.createElement("div");
    card.className = `payload ${provider}`;
    card.innerHTML = '<h5></h5><p></p><pre class="code"><code></code></pre><p class="why"></p>';
    const [title, where, block, note] = card.children;
    title.textContent = nameOf(provider);
    where.textContent = `POST ${path}`;
    note.textContent = why;
    const line = (indent, text, marked = false) => {
      const span = document.createElement("span");
      span.style.setProperty("--in", indent);
      span.className = marked ? "special" : "";
      span.textContent = text;
      block.firstChild.append(span);
    };
    const inline = (value) =>
      value && typeof value === "object" ? `{ ${Object.entries(value).map(([key, item]) => `"${key}": ${inline(item)}`).join(", ")} }` : JSON.stringify(value);
    line(0, "{");
    for (const [key, value] of Object.entries(body).sort((a, b) => place(a) - place(b))) {
      if (Array.isArray(value)) {
        line(2, `"${key}": [`);
        for (const item of value) line(4, `${inline(item)},`);
        line(2, "],");
      } else line(2, `"${key}": ${inline(value)},`, special.includes(key));
    }
    line(0, "}");
    $("payloads").append(card);
  }
}

// ---- Dashboards

{
  const DASHBOARDS = {
    performance: [922, "Tokens per provider, answered requests and response times.", "Just before 00:09 OpenAI stops answering. Its tokens fall to zero, Anthropic takes over within seconds, and the number of answered requests carries on."],
    operations: [1241, "Provider errors, fallbacks and circuit breakers.", "While OpenAI is down, both of its circuit breakers are open and up to 24 requests a second are rerouted. Afterwards everything returns to zero."],
    business: [1241, "Spending, budgets and requests per team.", "The outage is visible in the bill as well: the replacement models cost more, so spending more than doubles until OpenAI is back."],
  };
  const tabs = [...document.querySelectorAll("[role=tab]")];
  const show = (tab) => {
    for (const other of tabs) {
      other.setAttribute("aria-selected", String(other === tab));
      other.tabIndex = other === tab ? 0 : -1;
    }
    const name = tab.id.replace("tab-", "");
    const [height, alt, caption] = DASHBOARDS[name];
    const panel = $("dashboard");
    const image = panel.querySelector("img");
    Object.assign(image, { height, alt, src: `img/grafana-${name}.webp` });
    panel.querySelector("a").href = image.src;
    panel.querySelector("figcaption").textContent = caption;
    panel.setAttribute("aria-labelledby", tab.id);
  };
  for (const [index, tab] of tabs.entries()) {
    tab.addEventListener("click", () => show(tab));
    tab.addEventListener("keydown", ({ key }) => {
      const step = { ArrowRight: 1, ArrowLeft: -1 }[key];
      if (!step) return;
      const next = tabs[(index + step + tabs.length) % tabs.length];
      next.focus();
      show(next);
    });
  }
  show(tabs[0]);
}
