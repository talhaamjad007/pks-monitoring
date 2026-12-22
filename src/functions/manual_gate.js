// FLOW 6 - Manual control gate. Dashboard widgets set msg.topic to "<actuator_id>:<field>" (field = state | setpoint).
// Manual commands are only accepted in MANUAL mode. Outputs: [MQTT command, text for the dashboard]
const mode = global.get('mode') || 'auto';
const parts = String(msg.topic).split(':');
const actuator = parts[0], field = parts[1];
if (mode !== 'manual') {
  return [null, { payload: 'Ignored: control mode is AUTO. Switch to MANUAL first.' }];
}
const cmd = { source: 'manual', reason: 'operator ' + field };
if (field === 'state') cmd.state = msg.payload;
else if (field === 'setpoint') cmd.setpoint = Number(msg.payload);
else return [null, { payload: 'Ignored: unknown control ' + msg.topic }];
return [
  { topic: 'pks/cmd/' + actuator, qos: 1, retain: false, payload: JSON.stringify(cmd) },
  { payload: 'Sent: ' + actuator + ' ' + field + ' = ' + msg.payload }
];
