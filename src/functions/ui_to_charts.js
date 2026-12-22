// FLOW 6 - Route a reading to the trend chart of its sensor type (4 outputs). Series name = device_id.
const TYPES = ['temperature', 'pressure', 'weight', 'level'];
const r = msg.payload;
const i = TYPES.indexOf(r && r.sensor_type);
if (i < 0) return null;
const out = new Array(TYPES.length).fill(null);
out[i] = { topic: r.device_id, payload: r.value };
return out;
