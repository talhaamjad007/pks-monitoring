// FLOW 1 - Fault injection buttons on the dashboard. msg.payload = fault name.
const DURATION = { sterilizer: 30000, pressure: 30000, overload: 15000, fastfill: 60000 };
const LABEL = {
  sterilizer: 'Sterilizer-1 overheating (30 s)',
  pressure: 'Sterilizer-1 pressure surge (30 s)',
  overload: 'Conveyor-1 overload (15 s)',
  fastfill: 'CPO tank-1 fast fill (60 s)'
};
const name = String(msg.payload);
if (!DURATION[name]) return null;
const faults = global.get('faults') || {};
faults[name] = Date.now() + DURATION[name];
global.set('faults', faults);
return { payload: 'Injected: ' + LABEL[name] };
