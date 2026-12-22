// FLOW 3 - Turn a Kafka record into an InfluxDB point.
// The sensor's own timestamp is used as the point time, so late (replayed) records land at the
// right place on the time axis and a re-delivered record overwrites itself (idempotent write).
// Output 1: InfluxDB point.  Output 2: reading for rules and dashboard.
const rec = msg.payload || {};
let r;
try { r = JSON.parse(rec.value); } catch (e) {
  node.warn('Skipping unparsable Kafka record at offset ' + rec.offset);
  return null;
}
const time = Date.parse(r.timestamp);
if (isNaN(time) || typeof r.value !== 'number') {
  node.warn('Skipping malformed Kafka record at offset ' + rec.offset);
  return null;
}
const point = {
  payload: [
    { value: r.value, time: time },
    { device_id: r.device_id, location: r.location, sensor_type: r.sensor_type, unit: r.unit }
  ],
  precision: 'ms'
};
const live = { payload: r, kafka: { partition: msg.partition, offset: rec.offset } };
return [point, live];
