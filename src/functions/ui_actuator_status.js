// FLOW 6 - Show the retained actuator status messages (pks/status/<id>). Outputs: [valve text, pump text]
let s;
try { s = JSON.parse(String(msg.payload)); } catch (e) { return null; }
if (!s || !s.actuator_id) return null;
const detail = ' | set by ' + s.source + (s.reason ? ' (' + s.reason + ')' : '');
if (s.actuator_id === 'steam-valve-01') return [{ payload: s.state + ' ' + s.setpoint + ' %' + detail }, null];
if (s.actuator_id === 'cpo-pump-01') return [null, { payload: s.state + detail }];
return null;
