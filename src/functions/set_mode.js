// FLOW 6 - Control mode switch: "auto" lets the rules drive the actuators, "manual" lets the operator do it.
const m = msg.payload === 'manual' ? 'manual' : 'auto';
global.set('mode', m);
return { payload: 'Control mode: ' + m.toUpperCase() };
