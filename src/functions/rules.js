// FLOW 4 - Threshold rules, alert events and automatic control.
// Input : one sensor reading (from Kafka). Outputs: [alert points for InfluxDB, alert events for the dashboard, MQTT commands]
// Alerts are state based (RAISED / CLEARED, with hysteresis) so one fault creates two events, not one per reading.
const RULES = [
  { id: 'R1_TEMP_HIGH',   type: 'temperature', raise: v => v > 135,  clear: v => v <= 133,  severity: 'critical', threshold: 135,
    text: 'Sterilizer temperature above 135 C',
    act: { actuator: 'steam-valve-01', state: 'CLOSED', setpoint: 0 } },
  { id: 'R2_PRESS_HIGH',  type: 'pressure',    raise: v => v > 3.0,  clear: v => v <= 2.95, severity: 'critical', threshold: 3.0,
    text: 'Sterilizer pressure above 3.0 bar',
    act: { actuator: 'steam-valve-01', state: 'CLOSED', setpoint: 0 } },
  { id: 'R3_PRESS_LOW',   type: 'pressure',    raise: v => v < 2.5,  clear: v => v >= 2.55, severity: 'warning',  threshold: 2.5,
    text: 'Sterilizer pressure below 2.5 bar' },
  { id: 'R4_LEVEL_HIGH',  type: 'level',       raise: v => v > 90,   clear: v => v <= 85,   severity: 'warning',  threshold: 90,
    text: 'CPO tank level above 90 %',
    act: { actuator: 'cpo-pump-01', state: 'ON' }, actClear: { actuator: 'cpo-pump-01', state: 'OFF' } },
  { id: 'R5_LEVEL_LOW',   type: 'level',       raise: v => v < 40,   clear: v => v >= 45,   severity: 'warning',  threshold: 40,
    text: 'CPO tank level below 40 %',
    act: { actuator: 'cpo-pump-01', state: 'OFF' } },
  { id: 'R6_WEIGHT_OVER', type: 'weight',      raise: v => v > 3000, clear: v => v <= 2900, severity: 'warning',  threshold: 3000,
    text: 'Conveyor load above 3000 kg' }
];

const r = msg.payload;
if (!r || typeof r.value !== 'number') return null;

const mode = global.get('mode') || 'auto';
const state = global.get('ruleState') || {};
const act = global.get('act') || {};
const ts = Date.parse(r.timestamp) || Date.now();
const fresh = (Date.now() - ts) < 15000;        // never actuate on stale (back-filled) data

const alertsInflux = [], alertsUi = [], cmds = [];
const queued = {};

const activeCount = (ruleId) => Object.keys(state).filter(k => k.endsWith('|' + ruleId)).length;
const queueCommand = (a, ruleId) => {
  const cur = act[a.actuator];
  const sig = a.actuator + ':' + a.state;
  if ((cur && cur.state === a.state) || queued[sig]) return;     // already in that state
  queued[sig] = true;
  const body = { state: a.state, source: 'auto', reason: ruleId, timestamp: new Date().toISOString() };
  if (a.setpoint !== undefined) body.setpoint = a.setpoint;
  cmds.push({ topic: 'pks/cmd/' + a.actuator, qos: 1, retain: false, payload: JSON.stringify(body) });
};
const emit = (rule, st) => {
  alertsInflux.push({
    payload: [
      { value: r.value, threshold: rule.threshold, message: rule.text, time: ts },
      { rule: rule.id, severity: rule.severity, state: st, device_id: r.device_id, location: r.location, sensor_type: r.sensor_type }
    ],
    precision: 'ms'
  });
  alertsUi.push({ payload: {
    ts: ts, rule: rule.id, severity: rule.severity, state: st, device_id: r.device_id,
    location: r.location, sensor_type: r.sensor_type, value: r.value, threshold: rule.threshold, message: rule.text
  } });
};

for (const rule of RULES) {
  if (rule.type !== r.sensor_type) continue;
  const key = r.device_id + '|' + rule.id;
  const raised = !!state[key];
  if (!raised && rule.raise(r.value)) {
    state[key] = true;
    emit(rule, 'RAISED');
    if (rule.act && mode === 'auto' && fresh) queueCommand(rule.act, rule.id);
  } else if (raised && rule.clear(r.value)) {
    delete state[key];
    emit(rule, 'CLEARED');
    if (rule.actClear && mode === 'auto' && fresh && activeCount(rule.id) === 0) queueCommand(rule.actClear, rule.id);
  }
}
global.set('ruleState', state);
return [alertsInflux, alertsUi, cmds];
