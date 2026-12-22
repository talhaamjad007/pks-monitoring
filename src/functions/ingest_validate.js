// FLOW 2 - Validate every MQTT message before it enters Kafka.
// Output 1: valid message -> Kafka topic "sensor-raw", partition key = device_id
// Output 2: rejected message -> Kafka topic "sensor-dlq" (dead-letter queue) with the reason
const BOUNDS = { temperature: [-50, 400], pressure: [0, 20], weight: [0, 10000], level: [0, 100] };
const parts = String(msg.topic).split('/');

const reject = (reason) => [null, {
  topic: 'sensor-dlq',
  key: parts[2] || 'unknown',
  payload: JSON.stringify({
    reason: reason,
    mqtt_topic: msg.topic,
    raw: String(msg.payload).slice(0, 500),
    rejected_at: new Date().toISOString()
  })
}];

if (parts.length !== 4 || parts[0] !== 'pks') return reject('unexpected topic structure');
const loc = parts[1], dev = parts[2], type = parts[3];

let d;
try { d = JSON.parse(String(msg.payload)); } catch (e) { return reject('invalid JSON'); }
if (!d || typeof d !== 'object' || Array.isArray(d)) return reject('payload is not a JSON object');
if (d.device_id !== dev) return reject('device_id does not match topic');
if (typeof d.value !== 'number' || !isFinite(d.value)) return reject('value is not a finite number');
if (typeof d.unit !== 'string' || d.unit === '') return reject('missing unit');
const ts = Date.parse(d.timestamp);
if (isNaN(ts)) return reject('invalid timestamp');
const b = BOUNDS[type];
if (!b) return reject('unknown sensor type');
if (d.value < b[0] || d.value > b[1]) return reject('value outside physical bounds');

// device presence is tracked on the MQTT side, so a stopped Kafka consumer is not mistaken for a dead device
const lastSeen = global.get('lastSeen') || {};
lastSeen[dev] = { ts: Date.now(), value: d.value, unit: d.unit, type: type, location: loc };
global.set('lastSeen', lastSeen);

return [{
  topic: 'sensor-raw',
  key: dev,
  payload: JSON.stringify({
    device_id: dev, location: loc, sensor_type: type, value: d.value, unit: d.unit,
    timestamp: new Date(ts).toISOString(), ingested_at: new Date().toISOString()
  })
}, null];
