// FLOW 1 - Edge simulator. Runs every second (inject) and returns one MQTT message per device.
// Process model: each value is a mean-reverting random walk. The steam valve and the CPO pump
// (virtual actuators, state kept in global context) change the process, so the control loop is closed.

const DEVICES = [
  { id: 'temp-01',  loc: 'sterilizer-1', type: 'temperature', unit: 'C'   },
  { id: 'temp-02',  loc: 'sterilizer-2', type: 'temperature', unit: 'C'   },
  { id: 'press-01', loc: 'sterilizer-1', type: 'pressure',    unit: 'bar' },
  { id: 'press-02', loc: 'sterilizer-2', type: 'pressure',    unit: 'bar' },
  { id: 'wgt-01',   loc: 'conveyor-1',   type: 'weight',      unit: 'kg'  },
  { id: 'wgt-02',   loc: 'conveyor-2',   type: 'weight',      unit: 'kg'  },
  { id: 'lvl-01',   loc: 'cpo-tank-1',   type: 'level',       unit: '%'   },
  { id: 'lvl-02',   loc: 'cpo-tank-2',   type: 'level',       unit: '%'   }
];

const now = Date.now();
const gauss = () => {
  let u = 0, v = 0;
  while (u === 0) u = Math.random();
  while (v === 0) v = Math.random();
  return Math.sqrt(-2 * Math.log(u)) * Math.cos(2 * Math.PI * v);
};
const round = (x, d) => Math.round(x * Math.pow(10, d)) / Math.pow(10, d);
const clamp = (x, lo, hi) => Math.min(hi, Math.max(lo, x));

// internal process state (kept between ticks in node context)
let s = context.get('sim');
if (!s) {
  s = {
    'temp-01': 128, 'temp-02': 127, 'press-01': 2.75, 'press-02': 2.72,
    'wgt-01': 1500, 'wgt-02': 1900, 'lvl-01': 55, 'lvl-02': 62,
    wgtTarget: { 'wgt-01': 1500, 'wgt-02': 1900 }, wgtNext: { 'wgt-01': 0, 'wgt-02': 0 }
  };
}

// shared state written by the actuator flow and by the dashboard buttons
const act = global.get('act') || {};
const faults = global.get('faults') || {};
const failed = global.get('failed') || {};
const valve = act['steam-valve-01'];
const valveClosed = !!valve && (valve.state === 'CLOSED' || Number(valve.setpoint) <= 10);
const pumpOn = !!(act['cpo-pump-01'] && act['cpo-pump-01'].state === 'ON');
const overheat = (faults.sterilizer || 0) > now;   // steam overheating on sterilizer-1 (temperature rises)
const surge = (faults.pressure || 0) > now;        // pressure surge on sterilizer-1 (pressure rises)
const overload = (faults.overload || 0) > now;     // conveyor-1 overload
const fastFill = (faults.fastfill || 0) > now;     // CPO tank 1 fills quickly

const out = [];
for (const d of DEVICES) {
  let value;
  if (d.type === 'temperature') {
    let target = valveClosed ? 123 : 128;
    if (overheat && d.loc === 'sterilizer-1' && !valveClosed) target = 143;
    s[d.id] += 0.08 * (target - s[d.id]) + gauss() * 0.25;
    value = round(s[d.id], 1);
  } else if (d.type === 'pressure') {
    let target = valveClosed ? 2.6 : 2.75;
    if (surge && d.loc === 'sterilizer-1' && !valveClosed) target = 3.4;
    s[d.id] += 0.08 * (target - s[d.id]) + gauss() * 0.012;
    value = round(s[d.id], 3);
  } else if (d.type === 'weight') {
    if (now >= s.wgtNext[d.id]) {                       // a new batch of fruit bunches every ~20 s
      s.wgtTarget[d.id] = 900 + Math.random() * 1900;
      s.wgtNext[d.id] = now + 20000;
    }
    const target = (overload && d.id === 'wgt-01') ? 3300 : s.wgtTarget[d.id];
    s[d.id] += 0.3 * (target - s[d.id]) + gauss() * 25;
    value = Math.round(clamp(s[d.id], 0, 4000));
  } else {
    const inflow = (d.id === 'lvl-01' ? 0.18 : 0.15) * ((fastFill && d.id === 'lvl-01') ? 6 : 1);
    s[d.id] = clamp(s[d.id] + inflow - (pumpOn ? 0.7 : 0) + gauss() * 0.04, 0, 100);
    value = round(s[d.id], 1);
  }
  if (failed[d.id]) continue;                            // simulated device failure: stays silent
  out.push({
    topic: 'pks/' + d.loc + '/' + d.id + '/' + d.type,
    qos: 1,
    retain: false,
    payload: JSON.stringify({
      device_id: d.id, location: d.loc, sensor_type: d.type,
      value: value, unit: d.unit, timestamp: new Date(now).toISOString()
    })
  });
}
context.set('sim', s);
return [out];
