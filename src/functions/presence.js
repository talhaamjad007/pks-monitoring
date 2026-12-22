// FLOW 4 - Device presence (online / offline). Runs every 2 s.
// A device is OFFLINE when no valid MQTT message arrived for more than 10 s.
// Outputs: [status table, alert points for InfluxDB, alert events for the dashboard]
const DEVICES = [
  { id: 'temp-01',  type: 'temperature', loc: 'sterilizer-1', unit: 'C'   },
  { id: 'temp-02',  type: 'temperature', loc: 'sterilizer-2', unit: 'C'   },
  { id: 'press-01', type: 'pressure',    loc: 'sterilizer-1', unit: 'bar' },
  { id: 'press-02', type: 'pressure',    loc: 'sterilizer-2', unit: 'bar' },
  { id: 'wgt-01',   type: 'weight',      loc: 'conveyor-1',   unit: 'kg'  },
  { id: 'wgt-02',   type: 'weight',      loc: 'conveyor-2',   unit: 'kg'  },
  { id: 'lvl-01',   type: 'level',       loc: 'cpo-tank-1',   unit: '%'   },
  { id: 'lvl-02',   type: 'level',       loc: 'cpo-tank-2',   unit: '%'   }
];
const STALE_MS = 10000;
const seen = global.get('lastSeen') || {};
const prev = global.get('presenceState') || {};
const now = Date.now();
const rows = [], inf = [], ui = [];

for (const d of DEVICES) {
  const s = seen[d.id];
  const age = s ? now - s.ts : null;
  const online = !!s && age <= STALE_MS;
  rows.push({
    Device: d.id, Sensor: d.type, Location: d.loc,
    'Last value': s ? s.value : '-', Unit: d.unit,
    Status: s ? (online ? 'ONLINE' : 'OFFLINE') : 'NO DATA',
    'Last seen (s ago)': s ? Math.round(age / 1000) : '-'
  });
  if (!s) continue;
  if (prev[d.id] !== undefined && prev[d.id] !== online) {
    const st = online ? 'CLEARED' : 'RAISED';
    const text = online ? ('Device ' + d.id + ' is back online') : ('Device ' + d.id + ' stopped sending data (no data for more than 10 s)');
    const ageS = Math.round(age / 1000);
    inf.push({
      payload: [
        { value: ageS, threshold: STALE_MS / 1000, message: text, time: now },
        { rule: 'R7_DEVICE_OFFLINE', severity: 'warning', state: st, device_id: d.id, location: d.loc, sensor_type: d.type }
      ],
      precision: 'ms'
    });
    ui.push({ payload: {
      ts: now, rule: 'R7_DEVICE_OFFLINE', severity: 'warning', state: st, device_id: d.id,
      location: d.loc, sensor_type: d.type, value: ageS, threshold: STALE_MS / 1000, message: text
    } });
  }
  prev[d.id] = online;
}
global.set('presenceState', prev);
return [{ payload: rows }, inf, ui];
