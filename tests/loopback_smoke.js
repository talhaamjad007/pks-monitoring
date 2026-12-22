// End-to-end smoke test WITHOUT Kafka and InfluxDB.
// It starts an in-process MQTT broker (aedes) and the real Node-RED with a "loopback" copy of flows.json in which
//   - the Kafka producers hand their records straight to the consumer function (no Kafka needed),
//   - InfluxDB writes are republished on MQTT topics test/influx/<measurement> so that they can be inspected.
// It then injects an overheating fault and checks the whole chain: sensors -> ingest -> "Kafka" -> point -> rules
// -> MQTT command -> actuator -> retained status, plus the dashboard endpoint.  Run: npm run smoke
const fs = require('fs'), path = require('path'), os = require('os'), http = require('http');
const { spawn } = require('child_process');
const net = require('net');
const mqtt = require('mqtt');

const ROOT = path.join(__dirname, '..');
const PORT = 1891;
const flows = JSON.parse(fs.readFileSync(path.join(ROOT, 'flows.json'), 'utf8'));
const byId = Object.fromEntries(flows.map(n => [n.id, n]));

// ---- build the loopback flow
const consumerWires = byId['k_cons'].wires[0];
const out = [];
for (const n of flows) {
  if (n.type === 'kafkajs-consumer') continue;
  if (n.type === 'kafkajs-producer' && n.id === 'k_raw') {
    out.push({ id: n.id, type: 'function', z: n.z, name: 'LOOPBACK Kafka sensor-raw', outputs: 1, timeout: 0, noerr: 0, initialize: '', finalize: '', libs: [], x: n.x, y: n.y,
      func: "return { payload: { key: msg.key, value: msg.payload, offset: '0' }, partition: 0, topic: msg.topic };", wires: [consumerWires] });
  } else if (n.type === 'kafkajs-producer') {
    out.push({ id: n.id, type: 'function', z: n.z, name: 'LOOPBACK Kafka ' + n.name, outputs: 1, timeout: 0, noerr: 0, initialize: '', finalize: '', libs: [], x: n.x, y: n.y,
      func: "return { topic: 'test/dlq', payload: msg.payload, qos: 0 };", wires: [['lb_pub']] });
  } else if (n.type === 'influxdb out') {
    out.push({ id: n.id, type: 'function', z: n.z, name: 'LOOPBACK ' + n.measurement, outputs: 1, timeout: 0, noerr: 0, initialize: '', finalize: '', libs: [], x: n.x, y: n.y,
      func: "return { topic: 'test/influx/" + n.measurement + "', payload: JSON.stringify({ rp: '" + n.retentionPolicy + "', precision: msg.precision, point: msg.payload }), qos: 0 };", wires: [['lb_pub']] });
  } else if (n.type === 'influxdb in') {
    out.push({ id: n.id, type: 'function', z: n.z, name: 'LOOPBACK influx query', outputs: 1, timeout: 0, noerr: 0, initialize: '', finalize: '', libs: [], x: n.x, y: n.y,
      func: "return { payload: [] };", wires: n.wires });
  } else out.push(n);
}
out.push({ id: 'lb_pub', type: 'mqtt out', z: 't3', name: 'LOOPBACK publish', topic: '', qos: '', retain: '', respTopic: '', contentType: '', userProps: '', correl: '', expiry: '', broker: 'cfg_mqtt', x: 900, y: 300, wires: [] });
out.push({ id: 'lb_fault', type: 'inject', z: 't1', name: 'TEST: overheating at 14 s', props: [{ p: 'payload' }], repeat: '', crontab: '', once: true, onceDelay: '14', topic: '', payload: 'sterilizer', payloadType: 'str', x: 140, y: 600, wires: [['f_fault']] });

const tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'pks-smoke-'));
fs.writeFileSync(path.join(tmp, 'flows.json'), JSON.stringify(out, null, 1));
fs.copyFileSync(path.join(ROOT, 'package.json'), path.join(tmp, 'package.json'));
fs.copyFileSync(path.join(ROOT, 'settings.js'), path.join(tmp, 'settings.js'));
fs.symlinkSync(path.join(ROOT, 'node_modules'), path.join(tmp, 'node_modules'), 'dir');

// ---- broker + Node-RED
const aedes = require('aedes')();
const server = net.createServer(aedes.handle);
const seen = { sensor: 0, cmds: [], status: [], influx: {}, alerts: [], devices: new Set() };
const logs = [];
let red;

function get(p) {
  return new Promise((res) => http.get({ host: '127.0.0.1', port: PORT, path: p }, (r) => { let b = ''; r.on('data', d => b += d); r.on('end', () => res({ code: r.statusCode, body: b })); }).on('error', e => res({ code: 0, body: String(e) })));
}
const sleep = (ms) => new Promise(r => setTimeout(r, ms));

server.listen(1883, '127.0.0.1', async () => {
  red = spawn(path.join(ROOT, 'node_modules', '.bin', 'node-red'), ['--userDir', tmp, '--settings', path.join(tmp, 'settings.js')], { env: Object.assign({}, process.env, { PORT: String(PORT) }) });
  red.stdout.on('data', d => logs.push(String(d))); red.stderr.on('data', d => logs.push(String(d)));

  await sleep(4000);
  const c = mqtt.connect('mqtt://127.0.0.1:1883');
  c.on('connect', () => c.subscribe('#', { qos: 1 }));
  c.on('message', (topic, payload, pkt) => {
    const t = String(topic), p = String(payload);
    if (/^pks\/[^/]+\/[^/]+\/[^/]+$/.test(t) && !t.startsWith('pks/cmd/') && !t.startsWith('pks/status/')) { seen.sensor++; seen.devices.add(t.split('/')[2]); }
    else if (t.startsWith('pks/cmd/')) seen.cmds.push({ t, p: JSON.parse(p) });
    else if (t.startsWith('pks/status/')) seen.status.push({ t, p: JSON.parse(p), retain: pkt.retain });
    else if (t.startsWith('test/influx/')) {
      const m = t.split('/')[2]; seen.influx[m] = (seen.influx[m] || 0) + 1;
      if (m === 'alert_event') seen.alerts.push(JSON.parse(p).point[1]);
      if (m === 'sensor_reading' && !seen.sample) seen.sample = JSON.parse(p);
    }
  });
  await sleep(36000);

  const dash = await get('/pks/overview');
  const dashSetup = await get('/pks/_setup');
  // retained status must be delivered to a brand-new subscriber
  const late = []; const c2 = mqtt.connect('mqtt://127.0.0.1:1883');
  await new Promise(r => c2.on('connect', r));
  c2.subscribe('pks/status/+'); c2.on('message', (t, p, k) => late.push({ t: String(t), retain: k.retain, p: JSON.parse(String(p)) }));
  await sleep(1500);

  const failures = [];
  const check = (cond, msg) => { console.log((cond ? '  ok   ' : '  FAIL ') + msg); if (!cond) failures.push(msg); };
  const log = logs.join('');
  console.log('Node-RED smoke test (loopback, no Kafka / InfluxDB)');
  check(!/Missing node types|Error loading flows|\[error\]/.test(log), 'Node-RED started the flows with no [error] and no missing node types');
  check(/Started flows/.test(log), 'flows deployed ("Started flows")');
  check(seen.devices.size === 8, 'all 8 devices published to MQTT (' + [...seen.devices].sort().join(', ') + ')');
  check(seen.sensor >= 8 * 25, 'sensor messages on MQTT: ' + seen.sensor + ' (expected about 8 per second)');
  check((seen.influx.sensor_reading || 0) >= 8 * 20, 'points handed to InfluxDB (sensor_reading): ' + (seen.influx.sensor_reading || 0));
  if (seen.sample) {
    const p = seen.sample.point;
    check(seen.sample.rp === 'raw_7d' && seen.sample.precision === 'ms' && typeof p[0].time === 'number' && p[1].device_id && p[1].sensor_type, 'point format: RP raw_7d, ms event time, tags ' + Object.keys(p[1]).join(','));
  }
  const closed = seen.cmds.find(x => x.t === 'pks/cmd/steam-valve-01' && x.p.state === 'CLOSED' && x.p.source === 'auto');
  check(!!closed, 'automatic command published on pks/cmd/steam-valve-01 (' + (closed ? JSON.stringify(closed.p) : 'none') + ')');
  check(seen.alerts.some(a => a.rule === 'R1_TEMP_HIGH' && a.state === 'RAISED'), 'alert_event R1_TEMP_HIGH RAISED written (' + (seen.influx.alert_event || 0) + ' alert points)');
  check((seen.influx.actuator_event || 0) >= 3, 'actuator_event points written: ' + (seen.influx.actuator_event || 0));
  const st = late.find(x => x.t === 'pks/status/steam-valve-01');
  check(!!st && st.retain === true && st.p.state === 'CLOSED', 'retained status delivered to a late subscriber (' + (st ? st.p.state : 'none') + ')');
  check(dash.code === 200, 'dashboard page /pks/overview answers HTTP ' + dash.code);
  // the dashboard delivers its page / group / widget configuration to the browser over socket.io ("ui-config")
  const { io } = require('socket.io-client');
  const cfg = await new Promise((resolve) => {
    const sock = io('http://127.0.0.1:' + PORT, { path: '/pks/socket.io', query: { clientId: 'smoke-test' } });
    sock.on('connect_error', (e) => console.log('       socket.io connect_error: ' + e.message));
    const t = setTimeout(() => { sock.close(); resolve(null); }, 6000);
    sock.on('ui-config', (id, conf) => { clearTimeout(t); sock.close(); resolve(conf); });
  });
  if (!cfg) check(false, 'dashboard did not send its ui-config over socket.io');
  else {
    const wid = {};
    for (const w of Object.values(cfg.widgets)) wid[w.type] = (wid[w.type] || 0) + 1;
    check(Object.keys(cfg.pages).length === 1 && Object.keys(cfg.groups).length === 7, 'dashboard has ' + Object.keys(cfg.pages).length + ' page and ' + Object.keys(cfg.groups).length + ' groups');
    check(wid['ui-gauge'] === 8 && wid['ui-chart'] === 4 && wid['ui-table'] === 3 && wid['ui-switch'] === 5 && wid['ui-button'] === 4 && wid['ui-slider'] === 1 && wid['ui-text'] === 5,
      'widgets registered: ' + JSON.stringify(wid));
  }
  if (failures.length) console.log('\nNode-RED log (head):\n' + log.split('\n').slice(0, 25).join('\n'));
  console.log('\n' + (failures.length ? failures.length + ' check(s) failed' : 'all checks passed'));
  c.end(true); c2.end(true); red.kill('SIGTERM'); await sleep(800); aedes.close(); server.close();
  fs.rmSync(tmp, { recursive: true, force: true });
  process.exit(failures.length ? 1 : 0);
});
