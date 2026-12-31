import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import test from "node:test";
import vm from "node:vm";

const source = readFileSync(new URL("../src/ui/viewer.js", import.meta.url), "utf8");
function page() {
  const context = vm.createContext({
    strategyErrorCounts: new Map(), logStrategyId: "", logLines: [],
    logRequestToken: 0, LOG_LINE_LIMIT: 2000,
    els: { strategiesPanel: { open: true } },
    renderStrategyPanel() {}, renderLog() {}, syncUrlParams() {},
    loadLogHistory: async () => {}, logLineVisible: () => false,
  });
  for (const [start, end] of [
    ["const FILL_RACE_KINDS =", "const strategyControlDrafts ="],
    ["async function selectLogStrategy(", "async function loadLogHistory("],
    ["function applyStrategyLog(", "function renderLog("],
  ]) {
    vm.runInContext(source.slice(source.indexOf(start), source.indexOf(end)), context);
  }
  return context;
}
const send = (context, strategy_id, levels) => context.applyStrategyLog({
  strategy_id, lines: levels.map(level => ({ level })),
});
const count = (context, id) => context.strategyErrorCounts.get(id) || 0;

test("errors accumulate per strategy and only count error lines", () => {
  const context = page();
  send(context, "a", ["error", "warn", "info", "error"]);
  send(context, "b", ["error"]);
  send(context, "a", ["error"]);
  context.applyStrategyLog({ strategy_id: "a" });
  assert.equal(count(context, "a"), 3);
  assert.equal(count(context, "b"), 1);
  assert.equal(count(page(), "a"), 0, "another page has independent counts");
});

test("opening clears only that strategy; closing resumes counting", async () => {
  const context = page();
  send(context, "a", ["error"]);
  send(context, "b", ["error"]);
  await context.selectLogStrategy("a");
  assert.equal(count(context, "a"), 0);
  assert.equal(count(context, "b"), 1);
  send(context, "a", ["error", "error"]);
  assert.equal(count(context, "a"), 0);
  assert.equal(context.logLines.length, 2, "open log still receives lines");
  await context.selectLogStrategy("b");
  assert.equal(count(context, "b"), 0);
  send(context, "a", ["error"]);
  assert.equal(count(context, "a"), 1);
  await context.selectLogStrategy("b");
  send(context, "b", ["error"]);
  assert.equal(count(context, "b"), 1);
});

test("collapsed strategy panel still counts errors", () => {
  const context = page();
  context.els.strategiesPanel.open = false;
  send(context, "a", ["error"]);
  assert.equal(count(context, "a"), 1);
});

test("fill races and post-only crosses are not counted, other rejects are", () => {
  const counted = (kind, reject_reason) => {
    const context = page();
    context.applyStrategyLog({
      strategy_id: "a", lines: [{ level: "error", kind, reject_reason }],
    });
    return count(context, "a");
  };
  for (const [kind, reason] of [
    ["cancel_reject", "order_already_filled"],
    ["modify_reject", "replaced_order_gone"],
    ["reject", "post_only_would_cross"],
    ["modify_reject", "post_only_would_cross"],
  ]) assert.equal(counted(kind, reason), 0, `${kind} ${reason}`);
  for (const [kind, reason] of [
    ["reject", "rate_limited"],
    ["reject", "order_already_filled"],
    ["cancel_reject", "venue_error"],
    ["error", undefined],
  ]) assert.equal(counted(kind, reason), 1, `${kind} ${reason}`);
});
