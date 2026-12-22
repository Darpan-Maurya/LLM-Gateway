// Plays the scenarios through the page's engine in virtual time and prints the traces.
import { readFileSync } from "node:fs";
import { Gateway, VirtualClock } from "../../site/engine.js";

const read = (path) => JSON.parse(readFileSync(new URL(path, import.meta.url), "utf8"));

const results = [];
for (const { name, steps } of read("scenarios.json")) {
  const clock = new VirtualClock();
  const start = clock.now();
  const gateway = new Gateway(read("../../site/policy.json"), clock);
  const requests = [];
  for (const { at, send, times = 1, switch: change } of steps) {
    clock.sleep(at * 1000).then(() => {
      if (change) gateway.switch(...change);
      else for (let i = 0; i < times; i++) requests.push(gateway.send(send));
    });
  }
  await clock.run(start + steps.at(-1).at * 1000 + 20_000);
  gateway.close();
  results.push({ name, requests: await Promise.all(requests), state: gateway.state() });
}
console.log(JSON.stringify(results));
