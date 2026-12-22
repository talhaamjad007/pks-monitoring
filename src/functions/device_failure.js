// FLOW 1 - Simulate a device failure. msg.topic = device_id, msg.payload = true (fail) or false (recover).
const failed = global.get('failed') || {};
failed[String(msg.topic)] = (msg.payload === true);
global.set('failed', failed);
return { payload: 'Device ' + msg.topic + (msg.payload === true ? ' FAILED (no data)' : ' recovered') };
