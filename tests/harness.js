// Minimal Node-RED function-node harness: runs the source files from src/functions with mocked
// msg / node / context / flow / global, a virtual clock and a seeded random generator.
const fs = require('fs');
const path = require('path');

function makeStore() {
  const m = new Map();
  return { get: (k) => m.get(k), set: (k, v) => { m.set(k, v); }, _m: m };
}

function makeEnv(seed = 42, startMs = Date.UTC(2026, 11, 15, 8, 0, 0)) {
  const clock = { t: startMs };
  class FakeDate extends Date {
    constructor(...a) { if (a.length === 0) super(clock.t); else super(...a); }
    static now() { return clock.t; }
  }
  let x = seed >>> 0;
  const rand = () => { x = (x * 1664525 + 1013904223) >>> 0; return x / 4294967296; };
  const FakeMath = Object.create(Math);
  FakeMath.random = rand;
  return { clock, FakeDate, FakeMath, global: makeStore(), warnings: [], contexts: {} };
}

function loadFn(env, name) {
  const src = fs.readFileSync(path.join(__dirname, '..', 'src', 'functions', name + '.js'), 'utf8');
  const fn = new Function('msg', 'node', 'context', 'flow', 'global', 'Date', 'Math', src);
  const context = env.contexts[name] || (env.contexts[name] = makeStore());
  const node = { warn: (m) => env.warnings.push(name + ': ' + m), error: (m) => env.warnings.push(name + ' ERROR: ' + m) };
  return (msg) => fn(msg, node, context, makeStore(), env.global, env.FakeDate, env.FakeMath);
}

module.exports = { makeEnv, loadFn };
