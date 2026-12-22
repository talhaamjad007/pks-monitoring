// FLOW 5 - Virtual actuators. Input: MQTT command on pks/cmd/<actuator_id>.
// Command JSON: { "state": "OPEN|CLOSED|ON|OFF", "setpoint": 0-100 (valve only), "source": "manual|auto", "reason": "..." }
// Outputs: [retained status message (MQTT), actuator event (InfluxDB)]
const ACT = {
  'steam-valve-01': { type: 'valve', states: ['OPEN', 'CLOSED'] },
  'cpo-pump-01':    { type: 'pump',  states: ['ON', 'OFF'] }
};
const id = String(msg.topic).split('/')[2];
const def = ACT[id];
if (!def) { node.warn('Command for unknown actuator: ' + id); return null; }

let c;
try { c = JSON.parse(String(msg.payload)); } catch (e) { node.warn('Invalid command JSON for ' + id); return null; }
if (!c || typeof c !== 'object') { node.warn('Invalid command for ' + id); return null; }

const act = global.get('act') || {};
const cur = act[id] || (def.type === 'valve' ? { state: 'OPEN', setpoint: 100 } : { state: 'OFF' });
let state = c.state !== undefined ? String(c.state).toUpperCase() : cur.state;
let setpoint = c.setpoint !== undefined ? Number(c.setpoint) : cur.setpoint;

if (def.type === 'valve') {
  if (c.setpoint !== undefined && c.state === undefined) state = setpoint > 0 ? 'OPEN' : 'CLOSED';
  if (!def.states.includes(state)) { node.warn('Invalid state for ' + id + ': ' + c.state); return null; }
  if (!isFinite(setpoint) || setpoint < 0 || setpoint > 100) { node.warn('Invalid setpoint for ' + id); return null; }
  if (state === 'CLOSED') setpoint = 0;
  if (state === 'OPEN' && setpoint === 0) setpoint = 100;
} else {
  if (!def.states.includes(state)) { node.warn('Invalid state for ' + id + ': ' + c.state); return null; }
  setpoint = undefined;
}

const source = c.source || 'manual';
const reason = c.reason || '';
const now = Date.now();
act[id] = { state: state, setpoint: setpoint, source: source, reason: reason, since: now };
global.set('act', act);

const status = { actuator_id: id, state: state, source: source, reason: reason, timestamp: new Date(now).toISOString() };
if (setpoint !== undefined) status.setpoint = setpoint;

const fields = { state: state, reason: reason, time: now };
if (setpoint !== undefined) fields.setpoint = setpoint;

return [
  { topic: 'pks/status/' + id, qos: 1, retain: true, payload: JSON.stringify(status) },
  { payload: [fields, { actuator_id: id, source: source }], precision: 'ms' }
];
