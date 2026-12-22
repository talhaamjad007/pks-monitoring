// FLOW 6 - Keep the 15 most recent alert events and publish them as a table.
const ev = msg.payload;
let list = global.get('alertList') || [];
list.unshift({
  Time: new Date(ev.ts).toTimeString().slice(0, 8),
  Severity: String(ev.severity).toUpperCase(),
  State: ev.state,
  Rule: ev.rule,
  Device: ev.device_id,
  Value: Math.round(Number(ev.value) * 100) / 100,
  Message: ev.message
});
list = list.slice(0, 15);
global.set('alertList', list);
return { payload: list };
