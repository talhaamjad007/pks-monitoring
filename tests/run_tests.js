// Unit and closed-loop tests for the Node-RED function sources. Run: npm test
const assert = require('assert');
const { makeEnv, loadFn } = require('./harness');

let passed = 0, failed = 0;
function test(name, fn) {
  try { fn(); passed++; console.log('  ok   ' + name); }
  catch (e) { failed++; console.log('  FAIL ' + name + '\n       ' + (e && e.message)); }
}
const reading = (over) => Object.assign({
  device_id: 'temp-01', location: 'sterilizer-1', sensor_type: 'temperature', value: 128, unit: 'C',
  timestamp: '2026-12-15T08:00:00.000Z'
}, over);
const mqttMsg = (topic, obj) => ({ topic, payload: typeof obj === 'string' ? obj : JSON.stringify(obj) });

console.log('Flow 2: ingest_validate');
{
  const env = makeEnv(); const f = loadFn(env, 'ingest_validate');
  const good = { device_id: 'temp-01', location: 'sterilizer-1', sensor_type: 'temperature', value: 128.4, unit: 'C', timestamp: '2026-12-15T08:00:00.000Z' };
  test('valid message goes to sensor-raw with device_id as key', () => {
    const [ok, bad] = f(mqttMsg('pks/sterilizer-1/temp-01/temperature', good));
    assert.ok(ok && !bad); assert.strictEqual(ok.topic, 'sensor-raw'); assert.strictEqual(ok.key, 'temp-01');
    const p = JSON.parse(ok.payload);
    assert.strictEqual(p.value, 128.4); assert.ok(p.ingested_at);
  });
  test('valid message updates presence (lastSeen)', () => {
    assert.ok(env.global.get('lastSeen')['temp-01']);
  });
  test('invalid JSON goes to the dead-letter topic', () => {
    const [ok, bad] = f(mqttMsg('pks/sterilizer-1/temp-01/temperature', '{oops'));
    assert.ok(!ok && bad); assert.strictEqual(bad.topic, 'sensor-dlq');
    assert.strictEqual(JSON.parse(bad.payload).reason, 'invalid JSON');
  });
  test('device_id that does not match the topic is rejected', () => {
    const [ok, bad] = f(mqttMsg('pks/sterilizer-1/temp-09/temperature', good));
    assert.ok(!ok && bad);
  });
  test('value outside physical bounds is rejected', () => {
    const [ok, bad] = f(mqttMsg('pks/sterilizer-1/temp-01/temperature', Object.assign({}, good, { value: 9999 })));
    assert.ok(!ok && bad);
  });
  test('missing unit / bad timestamp / non-numeric value are rejected', () => {
    for (const o of [{ unit: '' }, { timestamp: 'yesterday' }, { value: '12' }]) {
      const [ok, bad] = f(mqttMsg('pks/sterilizer-1/temp-01/temperature', Object.assign({}, good, o)));
      assert.ok(!ok && bad, JSON.stringify(o));
    }
  });
  test('wrong topic depth is rejected', () => {
    const [ok, bad] = f(mqttMsg('pks/cmd/x', good)); assert.ok(!ok && bad);
  });
}

console.log('Flow 3: kafka_to_influx');
{
  const env = makeEnv(); const f = loadFn(env, 'kafka_to_influx');
  test('point uses the sensor timestamp (ms) as time, tags and one field', () => {
    const rec = { value: JSON.stringify(reading({ value: 130.5 })), offset: '7' };
    const [point, live] = f({ payload: rec, partition: 1 });
    assert.strictEqual(point.precision, 'ms');
    assert.strictEqual(point.payload[0].value, 130.5);
    assert.strictEqual(point.payload[0].time, Date.parse('2026-12-15T08:00:00.000Z'));
    assert.deepStrictEqual(Object.keys(point.payload[1]).sort(), ['device_id', 'location', 'sensor_type', 'unit']);
    assert.strictEqual(live.kafka.partition, 1);
  });
  test('unparsable record is skipped with a warning', () => {
    assert.strictEqual(f({ payload: { value: 'nope', offset: '9' } }), null);
    assert.ok(env.warnings.length >= 1);
  });
}

console.log('Flow 4: rules');
{
  const mk = (mode) => { const env = makeEnv(); if (mode) env.global.set('mode', mode); return { env, f: loadFn(env, 'rules') }; };
  const nowIso = (env) => new env.FakeDate().toISOString();
  test('temperature > 135 raises R1: alert (Influx + dashboard) and CLOSE valve command in AUTO', () => {
    const { env, f } = mk();
    const [inf, ui, cmd] = f({ payload: reading({ value: 136.2, timestamp: nowIso(env) }) });
    assert.strictEqual(ui.length, 1); assert.strictEqual(ui[0].payload.rule, 'R1_TEMP_HIGH'); assert.strictEqual(ui[0].payload.state, 'RAISED');
    assert.strictEqual(inf.length, 1); assert.strictEqual(inf[0].payload[1].severity, 'critical');
    assert.strictEqual(cmd.length, 1); assert.strictEqual(cmd[0].topic, 'pks/cmd/steam-valve-01');
    const c = JSON.parse(cmd[0].payload); assert.strictEqual(c.state, 'CLOSED'); assert.strictEqual(c.source, 'auto'); assert.strictEqual(c.qos, undefined);
    assert.strictEqual(cmd[0].qos, 1);
  });
  test('no automatic command in MANUAL mode, but the alert is still recorded', () => {
    const { env, f } = mk('manual');
    const [inf, ui, cmd] = f({ payload: reading({ value: 140, timestamp: nowIso(env) }) });
    assert.strictEqual(ui.length, 1); assert.strictEqual(cmd.length, 0);
  });
  test('no automatic command on stale (back-filled) data', () => {
    const { env, f } = mk();
    const [inf, ui, cmd] = f({ payload: reading({ value: 140, timestamp: '2026-12-15T07:00:00.000Z' }) });
    assert.strictEqual(ui.length, 1); assert.strictEqual(cmd.length, 0);
  });
  test('hysteresis: stays raised at 134, clears at 133, no duplicate events', () => {
    const { env, f } = mk();
    const t = () => nowIso(env);
    f({ payload: reading({ value: 136, timestamp: t() }) });
    let r = f({ payload: reading({ value: 134, timestamp: t() }) }); assert.strictEqual(r[1].length, 0);
    r = f({ payload: reading({ value: 137, timestamp: t() }) });      assert.strictEqual(r[1].length, 0);
    r = f({ payload: reading({ value: 133, timestamp: t() }) });      assert.strictEqual(r[1].length, 1); assert.strictEqual(r[1][0].payload.state, 'CLEARED');
  });
  test('pressure outside 2.5 to 3.0 bar raises R2 (high) and R3 (low)', () => {
    const { env, f } = mk();
    let r = f({ payload: reading({ device_id: 'press-01', sensor_type: 'pressure', unit: 'bar', value: 3.2, timestamp: nowIso(env) }) });
    assert.strictEqual(r[1][0].payload.rule, 'R2_PRESS_HIGH');
    r = f({ payload: reading({ device_id: 'press-02', sensor_type: 'pressure', unit: 'bar', value: 2.3, timestamp: nowIso(env) }) });
    assert.strictEqual(r[1][0].payload.rule, 'R3_PRESS_LOW'); assert.strictEqual(r[2].length, 0);
  });
  test('level > 90 starts the pump once; pump stops only when both tanks are below 85', () => {
    const { env, f } = mk();
    const lv = (id, v) => ({ payload: reading({ device_id: id, sensor_type: 'level', unit: '%', value: v, timestamp: nowIso(env) }) });
    let r = f(lv('lvl-01', 91)); assert.strictEqual(r[2].length, 1); assert.strictEqual(JSON.parse(r[2][0].payload).state, 'ON');
    env.global.set('act', { 'cpo-pump-01': { state: 'ON' } });
    r = f(lv('lvl-02', 92)); assert.strictEqual(r[2].length, 0);               // already ON
    r = f(lv('lvl-01', 84)); assert.strictEqual(r[2].length, 0);               // tank 2 still high
    r = f(lv('lvl-02', 84)); assert.strictEqual(r[2].length, 1); assert.strictEqual(JSON.parse(r[2][0].payload).state, 'OFF');
  });
  test('conveyor overload raises R6 without any actuator command', () => {
    const { env, f } = mk();
    const r = f({ payload: reading({ device_id: 'wgt-01', sensor_type: 'weight', unit: 'kg', value: 3200, timestamp: nowIso(env) }) });
    assert.strictEqual(r[1][0].payload.rule, 'R6_WEIGHT_OVER'); assert.strictEqual(r[2].length, 0);
  });
}

console.log('Flow 4: presence');
{
  const env = makeEnv(); const f = loadFn(env, 'presence');
  const ingest = loadFn(env, 'ingest_validate');
  const send = (id, loc, type, unit, v) => ingest(mqttMsg(`pks/${loc}/${id}/${type}`, { device_id: id, location: loc, sensor_type: type, value: v, unit, timestamp: new env.FakeDate().toISOString() }));
  test('device with fresh data is ONLINE; unseen devices show NO DATA', () => {
    send('temp-01', 'sterilizer-1', 'temperature', 'C', 128);
    const [table] = f({});
    assert.strictEqual(table.payload.find(r => r.Device === 'temp-01').Status, 'ONLINE');
    assert.strictEqual(table.payload.find(r => r.Device === 'wgt-02').Status, 'NO DATA');
  });
  test('11 s without data raises an offline alert once; data again clears it', () => {
    env.clock.t += 11000;
    let r = f({}); assert.strictEqual(r[2].length, 1); assert.strictEqual(r[2][0].payload.state, 'RAISED');
    assert.strictEqual(r[0].payload.find(x => x.Device === 'temp-01').Status, 'OFFLINE');
    r = f({}); assert.strictEqual(r[2].length, 0);
    send('temp-01', 'sterilizer-1', 'temperature', 'C', 128);
    r = f({}); assert.strictEqual(r[2].length, 1); assert.strictEqual(r[2][0].payload.state, 'CLEARED');
  });
}

console.log('Flow 5: actuator state machine');
{
  const env = makeEnv(); const f = loadFn(env, 'actuator');
  const cmd = (id, o) => f({ topic: 'pks/cmd/' + id, payload: JSON.stringify(o) });
  test('valve CLOSED forces setpoint 0 and publishes a retained status', () => {
    const [st, ev] = cmd('steam-valve-01', { state: 'CLOSED', source: 'auto', reason: 'R1_TEMP_HIGH' });
    assert.strictEqual(st.topic, 'pks/status/steam-valve-01'); assert.strictEqual(st.retain, true); assert.strictEqual(st.qos, 1);
    const p = JSON.parse(st.payload); assert.strictEqual(p.state, 'CLOSED'); assert.strictEqual(p.setpoint, 0);
    assert.strictEqual(ev.payload[1].source, 'auto'); assert.strictEqual(env.global.get('act')['steam-valve-01'].state, 'CLOSED');
  });
  test('setpoint only: > 0 opens the valve, 0 closes it', () => {
    let p = JSON.parse(cmd('steam-valve-01', { setpoint: 60 })[0].payload); assert.strictEqual(p.state, 'OPEN'); assert.strictEqual(p.setpoint, 60);
    p = JSON.parse(cmd('steam-valve-01', { setpoint: 0 })[0].payload); assert.strictEqual(p.state, 'CLOSED');
  });
  test('OPEN without setpoint after CLOSED means fully open', () => {
    const p = JSON.parse(cmd('steam-valve-01', { state: 'OPEN' })[0].payload); assert.strictEqual(p.setpoint, 100);
  });
  test('pump ON/OFF, no setpoint in the status', () => {
    const p = JSON.parse(cmd('cpo-pump-01', { state: 'ON', source: 'manual' })[0].payload);
    assert.strictEqual(p.state, 'ON'); assert.strictEqual(p.setpoint, undefined);
  });
  test('invalid state, invalid setpoint, unknown actuator and bad JSON are rejected', () => {
    assert.strictEqual(cmd('cpo-pump-01', { state: 'OPEN' }), null);
    assert.strictEqual(cmd('steam-valve-01', { setpoint: 150 }), null);
    assert.strictEqual(cmd('boiler-9', { state: 'ON' }), null);
    assert.strictEqual(f({ topic: 'pks/cmd/cpo-pump-01', payload: 'xx' }), null);
  });
}

console.log('Flow 6: manual gate and mode');
{
  const env = makeEnv(); const gate = loadFn(env, 'manual_gate'); const mode = loadFn(env, 'set_mode');
  test('manual commands are ignored in AUTO mode', () => {
    const [c, ui] = gate({ topic: 'cpo-pump-01:state', payload: 'ON' });
    assert.strictEqual(c, null); assert.ok(/AUTO/.test(ui.payload));
  });
  test('MANUAL mode turns dashboard actions into MQTT commands (QoS 1)', () => {
    mode({ payload: 'manual' });
    let [c] = gate({ topic: 'cpo-pump-01:state', payload: 'ON' });
    assert.strictEqual(c.topic, 'pks/cmd/cpo-pump-01'); assert.strictEqual(c.qos, 1); assert.strictEqual(JSON.parse(c.payload).state, 'ON');
    [c] = gate({ topic: 'steam-valve-01:setpoint', payload: 40 });
    assert.strictEqual(JSON.parse(c.payload).setpoint, 40);
  });
}

console.log('Flow 1: simulator');
{
  test('8 messages per tick with the documented topic and payload format', () => {
    const env = makeEnv(); const f = loadFn(env, 'simulator');
    const [out] = f({});
    assert.strictEqual(out.length, 8);
    for (const m of out) {
      assert.ok(/^pks\/[a-z0-9-]+\/[a-z0-9-]+\/(temperature|pressure|weight|level)$/.test(m.topic), m.topic);
      const p = JSON.parse(m.payload);
      for (const k of ['device_id', 'value', 'unit', 'timestamp']) assert.ok(p[k] !== undefined, k);
      assert.strictEqual(m.qos, 1);
    }
  });
  test('values stay in the normal range during 10 minutes without faults', () => {
    const env = makeEnv(); const f = loadFn(env, 'simulator');
    for (let i = 0; i < 600; i++) {
      env.clock.t += 1000;
      for (const m of f({})[0]) {
        const p = JSON.parse(m.payload);
        if (p.sensor_type === 'temperature') assert.ok(p.value > 120 && p.value < 135, 'temp ' + p.value);
        if (p.sensor_type === 'pressure') assert.ok(p.value > 2.5 && p.value < 3.0, 'press ' + p.value);
        if (p.sensor_type === 'weight') assert.ok(p.value >= 0 && p.value <= 3000, 'wgt ' + p.value);
      }
    }
  });
  test('a failed device stays silent', () => {
    const env = makeEnv(); const f = loadFn(env, 'simulator');
    env.global.set('failed', { 'temp-02': true });
    const [out] = f({});
    assert.strictEqual(out.length, 7); assert.ok(!out.some(m => m.topic.includes('temp-02')));
  });
}

console.log('Closed loop: fault -> rule -> MQTT command -> actuator -> process -> alert cleared (virtual clock)');
function closedLoop(faultName, ruleId, seed) {
  const env = makeEnv(seed);
  const sim = loadFn(env, 'simulator'), ingest = loadFn(env, 'ingest_validate'), toInflux = loadFn(env, 'kafka_to_influx');
  const rules = loadFn(env, 'rules'), actuator = loadFn(env, 'actuator'), fault = loadFn(env, 'fault_inject');
  const r = { peakTemp: 0, peakPress: 0, alerts: [], influx: 0, valveClosedAt: null, clearedAt: null, faultAt: null, env };
  const kafka = [];                                      // stands in for the Kafka topic sensor-raw
  const tick = () => {
    env.clock.t += 1000;
    for (const m of sim({})[0]) { const [ok] = ingest(m); if (ok) kafka.push(ok); }   // Flow 1 -> MQTT -> Flow 2 -> Kafka
    while (kafka.length) {                               // Flow 3 consumer
      const rec = kafka.shift();
      const [, live] = toInflux({ payload: { value: rec.payload, offset: '0' }, partition: 0 });
      r.influx++;
      const p = live.payload;
      if (p.device_id === 'temp-01') r.peakTemp = Math.max(r.peakTemp, p.value);
      if (p.device_id === 'press-01') r.peakPress = Math.max(r.peakPress, p.value);
      const [, ui, cmds] = rules(live);                  // Flow 4
      for (const a of ui) {
        r.alerts.push(a.payload);
        if (a.payload.rule === ruleId && a.payload.state === 'CLEARED' && !r.clearedAt) r.clearedAt = env.clock.t;
      }
      for (const c of cmds) { actuator({ topic: c.topic, payload: c.payload }); if (!r.valveClosedAt) r.valveClosedAt = env.clock.t; }   // Flow 5
    }
  };
  actuator({ topic: 'pks/cmd/steam-valve-01', payload: JSON.stringify({ state: 'OPEN', setpoint: 100, source: 'init' }) });
  actuator({ topic: 'pks/cmd/cpo-pump-01', payload: JSON.stringify({ state: 'OFF', source: 'init' }) });
  for (let i = 0; i < 20; i++) tick();
  fault({ payload: faultName }); r.faultAt = env.clock.t;
  for (let i = 0; i < 120; i++) tick();
  return r;
}
for (const sc of [
  { fault: 'sterilizer', rule: 'R1_TEMP_HIGH', label: 'overheating (R1)', seed: 7 },
  { fault: 'pressure', rule: 'R2_PRESS_HIGH', label: 'pressure surge (R2)', seed: 11 }
]) {
  const r = closedLoop(sc.fault, sc.rule, sc.seed);
  test(sc.label + ': detected, valve closed automatically within 30 s', () => {
    assert.ok(r.alerts.some(a => a.rule === sc.rule && a.state === 'RAISED'), 'no ' + sc.rule + ' alert');
    assert.ok(r.valveClosedAt && (r.valveClosedAt - r.faultAt) < 30000, 'valve not closed in time');
    assert.strictEqual(r.env.global.get('act')['steam-valve-01'].source, 'auto');
  });
  test(sc.label + ': the excursion is limited and the alert clears', () => {
    assert.ok(r.peakTemp < 145 && r.peakPress < 3.3, 'peak ' + r.peakTemp + ' C / ' + r.peakPress + ' bar');
    assert.ok(r.clearedAt, sc.rule + ' never cleared');
  });
  test(sc.label + ': every reading reached the InfluxDB step (8 per second, nothing lost)', () => {
    assert.strictEqual(r.influx, 8 * 140);
  });
  console.log('       peak ' + r.peakTemp + ' C / ' + r.peakPress + ' bar; valve closed ' + Math.round((r.valveClosedAt - r.faultAt) / 1000) +
    ' s after the fault; alert cleared ' + (r.clearedAt ? Math.round((r.clearedAt - r.faultAt) / 1000) + ' s' : 'never') + ' after the fault');
}

console.log('\n' + passed + ' passed, ' + failed + ' failed');
process.exit(failed ? 1 : 0);
