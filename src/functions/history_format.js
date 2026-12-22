// FLOW 6 - Format the InfluxDB query result (1-minute aggregates) for the dashboard table.
const rows = Array.isArray(msg.payload) ? msg.payload : [];
const r2 = (x) => (typeof x === 'number' ? Math.round(x * 100) / 100 : x);
msg.payload = rows.map(r => ({
  Minute: (r.time && r.time.toISOString ? r.time.toISOString() : String(r.time)).slice(11, 19) + ' UTC',
  Device: r.device_id,
  Sensor: r.sensor_type,
  Mean: r2(r.mean_value),
  Min: r2(r.min_value),
  Max: r2(r.max_value),
  Samples: r.n,
  Unit: r.unit
}));
return msg;
