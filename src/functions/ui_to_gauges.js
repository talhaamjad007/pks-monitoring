// FLOW 6 - Route a reading to the gauge of its device (8 outputs, one per device).
const IDS = ['temp-01', 'temp-02', 'press-01', 'press-02', 'wgt-01', 'wgt-02', 'lvl-01', 'lvl-02'];
const r = msg.payload;
const i = IDS.indexOf(r && r.device_id);
if (i < 0) return null;
const out = new Array(IDS.length).fill(null);
out[i] = { payload: r.value, topic: r.device_id };
return out;
