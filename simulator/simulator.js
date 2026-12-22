#!/usr/bin/env node
/**
 * Standalone sensor simulator (alternative to Flow 1 inside Node-RED).
 *
 *   node simulator/simulator.js                                  synthetic process model, 8 devices, 1 Hz
 *   node simulator/simulator.js --fault sterilizer@30            inject a fault after 30 s (sterilizer | pressure | overload | fastfill)
 *   node simulator/simulator.js --replay data/sample_replay.csv  replay a dataset (add --speed 5 and/or --loop)
 *
 * It reuses src/functions/simulator.js, so the data is identical to Flow 1. It also listens to pks/status/+ so the
 * virtual actuators influence the process (closed loop). Run EITHER this script OR Flow 1, not both.
 */
const fs = require('fs');
const path = require('path');
const mqtt = require('mqtt');

const argv = process.argv.slice(2);
const opt = (name, def) => { const i = argv.indexOf('--' + name); return i >= 0 ? argv[i + 1] : def; };
const all = (name) => argv.reduce((a, v, i) => (v === '--' + name ? a.concat(argv[i + 1]) : a), []);
const url = opt('url', process.env.MQTT_URL || 'mqtt://127.0.0.1:1883');
const intervalMs = Number(opt('interval', 1000));
const replayFile = opt('replay', null);
const speed = Number(opt('speed', 1));
const loop = argv.includes('--loop');

const client = mqtt.connect(url);
client.on('error', (e) => console.error('MQTT error:', e.message));

const publish = (topic, obj, qos = 1) => client.publish(topic, typeof obj === 'string' ? obj : JSON.stringify(obj), { qos, retain: false });

client.on('connect', () => {
  console.log('Connected to ' + url);
  replayFile ? startReplay() : startSynthetic();
});

// ------------------------------------------------------------------ synthetic mode (same code as Flow 1)
function startSynthetic() {
  const code = fs.readFileSync(path.join(__dirname, '..', 'src', 'functions', 'simulator.js'), 'utf8');
  const fn = new Function('msg', 'node', 'context', 'flow', 'global', code);
  const store = () => { const m = new Map(); return { get: (k) => m.get(k), set: (k, v) => { m.set(k, v); } }; };
  const ctx = store(), flow = store(), glob = store();
  const node = { warn: console.warn, error: console.error };

  client.subscribe('pks/status/+', { qos: 1 });            // actuator feedback
  client.on('message', (topic, payload) => {
    if (!topic.startsWith('pks/status/')) return;
    try {
      const s = JSON.parse(String(payload));
      const act = glob.get('act') || {};
      act[s.actuator_id] = { state: s.state, setpoint: s.setpoint };
      glob.set('act', act);
    } catch (e) { /* ignore */ }
  });

  const DURATION = { sterilizer: 30000, pressure: 30000, overload: 15000, fastfill: 60000 };
  for (const spec of all('fault')) {
    const [name, at] = spec.split('@');
    if (!DURATION[name]) { console.error('Unknown fault: ' + name); continue; }
    setTimeout(() => {
      const f = glob.get('faults') || {}; f[name] = Date.now() + DURATION[name]; glob.set('faults', f);
      console.log('>> fault injected: ' + name);
    }, Number(at || 0) * 1000);
  }

  let n = 0;
  setInterval(() => {
    const result = fn({}, node, ctx, flow, glob);
    for (const m of result[0]) publish(m.topic, m.payload, m.qos);
    if (++n % 10 === 0) console.log(n + ' ticks, ' + (n * result[0].length) + ' messages published');
  }, intervalMs);
}

// ------------------------------------------------------------------ replay mode (dataset: t,device_id,location,sensor_type,value,unit)
function startReplay() {
  const lines = fs.readFileSync(replayFile, 'utf8').trim().split(/\r?\n/);
  const head = lines.shift().split(',');
  const rows = lines.map(l => { const c = l.split(','); const o = {}; head.forEach((h, i) => { o[h] = c[i]; }); return o; });
  const byT = new Map();
  for (const r of rows) { const t = Number(r.t); if (!byT.has(t)) byT.set(t, []); byT.get(t).push(r); }
  const times = [...byT.keys()].sort((a, b) => a - b);
  console.log('Replaying ' + rows.length + ' rows (' + times.length + ' time steps) at speed x' + speed + (loop ? ' (looping)' : ''));
  const run = () => {
    const t0 = Date.now();
    times.forEach((t) => setTimeout(() => {
      for (const r of byT.get(t)) {
        publish('pks/' + r.location + '/' + r.device_id + '/' + r.sensor_type, {
          device_id: r.device_id, location: r.location, sensor_type: r.sensor_type,
          value: Number(r.value), unit: r.unit, timestamp: new Date().toISOString()
        });
      }
    }, (t * 1000) / speed));
    const end = ((times[times.length - 1] + 1) * 1000) / speed;
    setTimeout(() => { if (loop) { console.log('-- replay finished, restarting'); run(); } else { console.log('-- replay finished'); client.end(); } }, end);
  };
  run();
}
