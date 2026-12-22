#!/usr/bin/env python3
"""Builds flows.json from the readable function sources in src/functions/.

Run:  python3 tools/build_flows.py
The generated flows.json is committed, so this step is only needed after editing src/functions/*.js.
"""
import json
import os

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
FUNC_DIR = os.path.join(ROOT, "src", "functions")

nodes = []


def code(name):
    with open(os.path.join(FUNC_DIR, name + ".js"), encoding="utf-8") as f:
        return f.read().rstrip() + "\n"


def add(n):
    nodes.append(n)
    return n["id"]


# ---------------------------------------------------------------- configuration nodes
CFG_MQTT, CFG_KAFKA, CFG_INFLUX = "cfg_mqtt", "cfg_kafka", "cfg_influx"
UI_BASE, UI_THEME, UI_PAGE = "ui_base", "ui_theme", "ui_page"

add({"id": CFG_MQTT, "type": "mqtt-broker", "name": "Mosquitto (localhost:1883)", "broker": "127.0.0.1", "port": "1883",
     "clientid": "", "autoConnect": True, "usetls": False, "protocolVersion": "4", "keepalive": "60",
     "cleansession": True, "autoUnsubscribe": True,
     "birthTopic": "", "birthQos": "0", "birthRetain": "false", "birthPayload": "", "birthMsg": {},
     "closeTopic": "", "closeQos": "0", "closeRetain": "false", "closePayload": "", "closeMsg": {},
     "willTopic": "", "willQos": "0", "willRetain": "false", "willPayload": "", "willMsg": {},
     "userProps": "", "sessionExpiry": ""})
add({"id": CFG_KAFKA, "type": "kafkajs-client", "name": "Kafka (localhost:9092)", "brokers": "127.0.0.1:9092",
     "clientid": "pks-node-red", "connectiontimeout": 3000, "requesttimeout": 25000, "advancedretry": False,
     "maxretrytime": 30000, "initialretrytime": 300, "factor": 0.2, "multiplier": 2, "retries": 5, "auth": "none",
     "tlsselfsign": False, "tlscacert": "", "tlsclientcert": "", "tlsprivatekey": "", "tlspassphrase": "",
     "saslssl": True, "saslmechanism": "plain", "loglevel": "error"})
add({"id": CFG_INFLUX, "type": "influxdb", "hostname": "127.0.0.1", "port": "8086", "protocol": "http",
     "database": "pks", "name": "InfluxDB 1.x (database pks)", "usetls": False, "influxdbVersion": "1.x",
     "url": "http://localhost:8086", "timeout": "10", "rejectUnauthorized": True})
add({"id": UI_BASE, "type": "ui-base", "name": "PKS Dashboard", "path": "/pks", "appIcon": "",
     "includeClientData": True, "acceptsClientConfig": ["ui-notification", "ui-control"],
     "showPathInSidebar": True, "headerContent": "page", "navigationStyle": "default", "titleBarStyle": "default",
     "showReconnectNotification": True, "notificationDisplayTime": 1, "showDisconnectNotification": True,
     "allowInstall": False})
add({"id": UI_THEME, "type": "ui-theme", "name": "PKS Theme",
     "colors": {"surface": "#fcfcfd", "primary": "#0d74ce", "bgPage": "#f3f4f7", "groupBg": "#ffffff",
                "groupOutline": "#d9d9e0"},
     "sizes": {"density": "default", "pagePadding": "12px", "groupGap": "12px", "groupBorderRadius": "4px",
               "widgetGap": "12px"}})
add({"id": UI_PAGE, "type": "ui-page", "name": "PKS Monitoring", "ui": UI_BASE, "path": "/overview", "icon": "home",
     "layout": "grid", "theme": UI_THEME,
     "breakpoints": [{"name": "Default", "px": "0", "cols": "3"}, {"name": "Tablet", "px": "576", "cols": "6"},
                     {"name": "Small Desktop", "px": "768", "cols": "9"}, {"name": "Desktop", "px": "1024", "cols": "12"}],
     "order": 1, "className": "", "visible": "true", "disabled": "false"})

GROUPS = {
    "g_live":   ("Live values (Kafka to Node-RED)", 12, 1),
    "g_trend":  ("Live trends (last 5 minutes)", 12, 2),
    "g_status": ("Device status (online / offline)", 6, 3),
    "g_alerts": ("Latest alerts", 6, 4),
    "g_ctrl":   ("Virtual actuators: AUTO / MANUAL control", 6, 5),
    "g_sim":    ("Simulator controls (fault injection)", 6, 6),
    "g_hist":   ("History: 1-minute averages stored in InfluxDB", 12, 7),
}
for gid, (gname, width, order) in GROUPS.items():
    add({"id": gid, "type": "ui-group", "name": gname, "page": UI_PAGE, "width": str(width), "height": "1",
         "order": order, "showTitle": True, "className": "", "visible": "true", "disabled": "false",
         "groupType": "default"})

# ---------------------------------------------------------------- tabs
TABS = {
    "t1": ("1 Simulator (edge)", "Flow 1. Simulates 8 devices (4 sensor types x 2). Publishes JSON to MQTT every second."),
    "t2": ("2 Ingest MQTT to Kafka", "Flow 2. Subscribes to pks/+/+/+, validates each message and produces it to Kafka (key = device_id). Bad messages go to the dead-letter topic."),
    "t3": ("3 Kafka to InfluxDB", "Flow 3. Consumer group iot-sink reads sensor-raw and writes points to InfluxDB (event time)."),
    "t4": ("4 Rules and alerts", "Flow 4. Threshold rules with hysteresis, device presence, alert events and automatic commands."),
    "t5": ("5 Virtual actuators", "Flow 5. Steam valve and CPO pump. Commands arrive on pks/cmd/#, status is published retained on pks/status/#."),
    "t6": ("6 Dashboard and manual control", "Flow 6. Dashboard 2.0: gauges, trends, device status, alert list, manual control, InfluxDB history."),
}
for tid, (label, info) in TABS.items():
    add({"id": tid, "type": "tab", "label": label, "disabled": False, "info": info})


# ---------------------------------------------------------------- node helpers
def comment(id_, z, text, x, y, info=""):
    add({"id": id_, "type": "comment", "z": z, "name": text, "info": info, "x": x, "y": y, "wires": []})


def inject(id_, z, name, x, y, wires, payload="", ptype="str", topic="", repeat="", once=False, delay="1"):
    add({"id": id_, "type": "inject", "z": z, "name": name, "props": [{"p": "payload"}, {"p": "topic", "vt": "str"}],
         "repeat": repeat, "crontab": "", "once": once, "onceDelay": delay, "topic": topic, "payload": payload,
         "payloadType": ptype, "x": x, "y": y, "wires": [wires]})


def function(id_, z, name, src, x, y, wires, outputs=1):
    add({"id": id_, "type": "function", "z": z, "name": name, "func": code(src), "outputs": outputs, "timeout": 0,
         "noerr": 0, "initialize": "", "finalize": "", "libs": [], "x": x, "y": y, "wires": wires})


def debug(id_, z, name, x, y, complete="payload"):
    add({"id": id_, "type": "debug", "z": z, "name": name, "active": True, "tosidebar": True, "console": False,
         "tostatus": False, "complete": complete, "targetType": "full" if complete == "true" else "msg",
         "statusVal": "", "statusType": "auto", "x": x, "y": y, "wires": []})


def mqtt_in(id_, z, name, topic, x, y, wires):
    add({"id": id_, "type": "mqtt in", "z": z, "name": name, "topic": topic, "qos": "1", "datatype": "utf8",
         "broker": CFG_MQTT, "nl": False, "rap": True, "rh": 0, "inputs": 0, "x": x, "y": y, "wires": [wires]})


def mqtt_out(id_, z, name, x, y):
    # topic, QoS and retain are taken from each message (msg.topic, msg.qos, msg.retain)
    add({"id": id_, "type": "mqtt out", "z": z, "name": name, "topic": "", "qos": "", "retain": "",
         "respTopic": "", "contentType": "", "userProps": "", "correl": "", "expiry": "", "broker": CFG_MQTT,
         "x": x, "y": y, "wires": []})


def kafka_producer(id_, z, name, x, y):
    # topic and key are taken from msg.topic / msg.key (node fields are left empty on purpose)
    add({"id": id_, "type": "kafkajs-producer", "z": z, "name": name, "client": CFG_KAFKA, "topic": "",
         "advancedoptions": False, "acknowledge": "all", "partition": None, "headeritems": {}, "key": None,
         "responsetimeout": 30000, "transactiontimeout": 60000, "metadatamaxage": 300000,
         "allowautotopiccreation": False, "x": x, "y": y, "wires": []})


def influx_out(id_, z, name, measurement, rp, x, y):
    add({"id": id_, "type": "influxdb out", "z": z, "influxdb": CFG_INFLUX, "name": name, "measurement": measurement,
         "precision": "", "retentionPolicy": rp, "database": "database", "precisionV18FluxV20": "ms",
         "retentionPolicyV18Flux": "", "org": "organisation", "bucket": "bucket", "x": x, "y": y, "wires": []})


def link_out(id_, z, name, targets, x, y):
    add({"id": id_, "type": "link out", "z": z, "name": name, "mode": "link", "links": targets, "x": x, "y": y,
         "wires": []})


def link_in(id_, z, name, sources, x, y, wires):
    add({"id": id_, "type": "link in", "z": z, "name": name, "links": sources, "x": x, "y": y, "wires": [wires]})


def ui_text(id_, group, order, label, x, y, z, width=6, fmt="{{msg.payload}}"):
    add({"id": id_, "type": "ui-text", "z": z, "group": group, "order": order, "width": str(width), "height": "1",
         "name": label, "label": label, "format": fmt, "layout": "row-spread", "style": False, "font": "",
         "fontSize": 16, "color": "#717171", "wrapText": True, "className": "", "value": "payload",
         "valueType": "msg", "x": x, "y": y, "wires": []})


def ui_table(id_, group, order, label, x, y, z, width=6, height=6):
    add({"id": id_, "type": "ui-table", "z": z, "group": group, "name": label, "label": label, "order": order,
         "width": str(width), "height": str(height), "maxrows": 0, "passthru": False, "autocols": True,
         "showSearch": False, "deselect": True, "selectionType": "none", "columns": [], "mobileBreakpoint": "sm",
         "mobileBreakpointType": "defaults", "action": "replace", "className": "", "x": x, "y": y, "wires": [[]]})


def ui_switch(id_, group, order, label, topic, on, off, x, y, z, wires, width=6):
    add({"id": id_, "type": "ui-switch", "z": z, "name": label, "label": label, "group": group, "order": order,
         "width": str(width), "height": "1", "passthru": False, "decouple": False, "topic": topic, "topicType": "str",
         "style": "", "className": "", "layout": "row-spread", "clickableArea": "switch",
         "onvalue": on[0], "onvalueType": on[1], "onicon": "", "oncolor": "",
         "offvalue": off[0], "offvalueType": off[1], "officon": "", "offcolor": "", "x": x, "y": y, "wires": [wires]})


def ui_button(id_, group, order, label, payload, x, y, z, wires, width=6):
    add({"id": id_, "type": "ui-button", "z": z, "group": group, "name": label, "label": label, "order": order,
         "width": str(width), "height": "1", "emulateClick": False, "tooltip": "", "color": "", "bgcolor": "",
         "className": "", "icon": "", "iconPosition": "left", "payload": payload, "payloadType": "str",
         "topic": "topic", "topicType": "msg", "buttonColor": "", "textColor": "", "iconColor": "",
         "enableClick": True, "enablePointerdown": False, "pointerdownPayload": "", "pointerdownPayloadType": "str",
         "enablePointerup": False, "pointerupPayload": "", "pointerupPayloadType": "str",
         "x": x, "y": y, "wires": [wires]})


def ui_slider(id_, group, order, label, topic, x, y, z, wires, width=6):
    add({"id": id_, "type": "ui-slider", "z": z, "group": group, "name": label, "label": label, "tooltip": "",
         "order": order, "width": str(width), "height": "1", "passthru": False, "outs": "end", "topic": topic,
         "topicType": "str", "thumbLabel": True, "showTicks": "always", "min": 0, "max": 100, "step": 10,
         "className": "", "iconPrepend": "", "iconAppend": "", "color": "", "colorTrack": "", "colorThumb": "",
         "showTextField": False, "x": x, "y": y, "wires": [wires]})


def ui_gauge(id_, group, order, title, units, vmin, vmax, segments, x, y, z):
    add({"id": id_, "type": "ui-gauge", "z": z, "name": title, "group": group, "order": order, "value": "payload",
         "valueType": "msg", "width": 3, "height": 3, "gtype": "gauge-half", "gstyle": "needle", "title": title,
         "alwaysShowTitle": False, "floatingTitlePosition": "top-left", "units": units, "icon": "", "prefix": "",
         "suffix": "", "segments": segments, "min": vmin, "max": vmax, "sizeThickness": 16, "sizeGap": 4,
         "sizeKeyThickness": 8, "styleRounded": True, "styleGlow": False, "className": "", "x": x, "y": y,
         "wires": [[]]})


def ui_chart(id_, group, order, label, ymin, ymax, x, y, z):
    add({"id": id_, "type": "ui-chart", "z": z, "group": group, "name": label, "label": label, "order": order,
         "chartType": "line", "category": "topic", "categoryType": "msg", "xAxisLabel": "", "xAxisProperty": "",
         "xAxisPropertyType": "timestamp", "xAxisType": "time", "xAxisFormat": "", "xAxisFormatType": "auto",
         "xmin": "", "xmax": "", "yAxisLabel": "", "yAxisProperty": "payload", "yAxisPropertyType": "msg",
         "ymin": str(ymin), "ymax": str(ymax), "bins": 10, "action": "append", "stackSeries": False,
         "pointShape": "false", "pointRadius": 0, "showLegend": True, "removeOlder": "5", "removeOlderUnit": "60",
         "removeOlderPoints": "400",
         "colors": ["#0095FF", "#FF7F0E", "#2CA02C", "#A347E1", "#D62728", "#FF9896", "#9467BD", "#C5B0D5"],
         "textColor": ["#666666"], "textColorDefault": True, "gridColor": ["#e5e5e5"], "gridColorDefault": True,
         "width": 6, "height": 5, "className": "", "interpolation": "linear", "x": x, "y": y, "wires": [[]]})


# ---------------------------------------------------------------- device catalogue (used by dashboard widgets)
DEVICES = [
    ("temp-01", "Temp 01 - Sterilizer 1", "temperature"), ("temp-02", "Temp 02 - Sterilizer 2", "temperature"),
    ("press-01", "Pressure 01 - Sterilizer 1", "pressure"), ("press-02", "Pressure 02 - Sterilizer 2", "pressure"),
    ("wgt-01", "FFB weight 01 - Conveyor 1", "weight"), ("wgt-02", "FFB weight 02 - Conveyor 2", "weight"),
    ("lvl-01", "CPO level 01 - Tank 1", "level"), ("lvl-02", "CPO level 02 - Tank 2", "level"),
]
GAUGE = {
    "temperature": ("\u00b0C", 100, 150, [{"color": "#f2c037", "from": 100}, {"color": "#5cd65c", "from": 120}, {"color": "#ea5353", "from": 135}]),
    "pressure": ("bar", 2.0, 3.6, [{"color": "#f2c037", "from": 2.0}, {"color": "#5cd65c", "from": 2.5}, {"color": "#ea5353", "from": 3.0}]),
    "weight": ("kg", 0, 3600, [{"color": "#5cd65c", "from": 0}, {"color": "#ea5353", "from": 3000}]),
    "level": ("%", 0, 100, [{"color": "#ea5353", "from": 0}, {"color": "#5cd65c", "from": 40}, {"color": "#f2c037", "from": 90}]),
}
CHARTS = [("temperature", "Temperature (\u00b0C)", 110, 150), ("pressure", "Pressure (bar)", 2.0, 3.6),
          ("weight", "FFB weight (kg)", 0, 3600), ("level", "CPO level (%)", 0, 100)]

# ================================================================ FLOW 1: simulator
z = "t1"
comment("c1", z, "Edge simulator: 8 devices, 1 Hz, MQTT QoS 1", 250, 40,
        "Topic: pks/{location}/{device_id}/{sensor_type}. Payload: device_id, location, sensor_type, value, unit, timestamp.")
inject("i_tick", z, "every 1 s", 130, 100, ["f_sim"], repeat="1", once=True, delay="3")
function("f_sim", z, "Generate sensor readings", "simulator", 360, 100, [["m_pub"]])
mqtt_out("m_pub", z, "Publish to MQTT (QoS 1)", 640, 100)
nodes[-1]  # (wires of a terminal node stay empty)
comment("c1b", z, "Fault injection (dashboard buttons, group 'Simulator controls')", 300, 180)
for i, (fid, label) in enumerate([("sterilizer", "Inject: sterilizer-1 overheating (rule R1)"),
                                  ("pressure", "Inject: sterilizer-1 pressure surge (rule R2)"),
                                  ("overload", "Inject: conveyor-1 overload (rule R6)"),
                                  ("fastfill", "Inject: CPO tank-1 fast fill")]):
    ui_button("b_" + fid, "g_sim", i + 1, label, fid, 150, 230 + i * 45, z, ["f_fault"])
function("f_fault", z, "Set fault timer", "fault_inject", 400, 290, [["t_simstate"]])
ui_text("t_simstate", "g_sim", 10, "Simulator", 640, 290, z)
ui_switch("sw_fail1", "g_sim", 5, "Simulate failure of device temp-02", "temp-02", (True, "bool"), (False, "bool"),
          190, 450, z, ["f_fail"])
ui_switch("sw_fail2", "g_sim", 6, "Simulate failure of device lvl-02", "lvl-02", (True, "bool"), (False, "bool"),
          190, 500, z, ["f_fail"])
function("f_fail", z, "Mark device failed", "device_failure", 430, 470, [["t_simstate"]])

# ================================================================ FLOW 2: ingest MQTT -> Kafka
z = "t2"
comment("c2", z, "MQTT to Kafka. Partition key = device_id (per-device ordering)", 300, 40)
mqtt_in("m_in", z, "Subscribe pks/+/+/+ (QoS 1)", "pks/+/+/+", 190, 100, ["f_val"])
function("f_val", z, "Validate + add key", "ingest_validate", 430, 100, [["k_raw"], ["k_dlq", "d_dlq"]], outputs=2)
kafka_producer("k_raw", z, "Kafka producer: sensor-raw", 700, 80)
kafka_producer("k_dlq", z, "Kafka producer: sensor-dlq", 700, 140)
debug("d_dlq", z, "Rejected messages", 680, 200)

# ================================================================ FLOW 3: Kafka -> InfluxDB
z = "t3"
comment("c3", z, "Consumer group iot-sink. Offsets are committed by Kafka, so a stopped consumer catches up on restart", 400, 40)
add({"id": "k_cons", "type": "kafkajs-consumer", "z": z, "name": "Kafka consumer: sensor-raw (group iot-sink)",
     "client": CFG_KAFKA, "groupid": "iot-sink", "topic": "sensor-raw", "advancedoptions": True,
     "autocommitinterval": 5000, "autocommitthreshold": 100, "sessiontimeout": 30000, "rebalancetimeout": 60000,
     "heartbeatinterval": 3000, "metadatamaxage": 300000, "maxbytesperpartition": 1048576, "minbytes": 1,
     "maxbytes": 10485760, "maxwaittimeinms": 5000, "frombeginning": True, "clearoffsets": False,
     "allowautotopiccreation": False, "x": 220, "y": 100, "wires": [["f_pt"]]})
function("f_pt", z, "Build InfluxDB point (event time)", "kafka_to_influx", 520, 100, [["w_raw"], ["lo_readings"]], outputs=2)
influx_out("w_raw", z, "InfluxDB: sensor_reading (raw_7d)", "sensor_reading", "raw_7d", 820, 80)
link_out("lo_readings", z, "readings", ["li_rules", "li_ui1", "li_ui2"], 760, 150)

# ================================================================ FLOW 4: rules, presence, alerts
z = "t4"
comment("c4", z, "Rules with hysteresis (RAISED / CLEARED). Auto commands only on fresh data and only in AUTO mode", 400, 40)
link_in("li_rules", z, "readings", ["lo_readings"], 120, 100, ["f_rules"])
function("f_rules", z, "Evaluate rules", "rules", 330, 100, [["w_alert"], ["lo_alerts"], ["m_cmd"]], outputs=3)
influx_out("w_alert", z, "InfluxDB: alert_event (events_365d)", "alert_event", "events_365d", 640, 80)
link_out("lo_alerts", z, "alerts", ["li_alerts"], 600, 130)
mqtt_out("m_cmd", z, "Publish command pks/cmd/# (QoS 1)", 640, 180)
comment("c4b", z, "Device presence: no valid MQTT data for 10 s means OFFLINE", 300, 260)
inject("i_pres", z, "every 2 s", 120, 320, ["f_pres"], repeat="2", once=True, delay="5")
function("f_pres", z, "Presence check", "presence", 330, 320, [["lo_presence"], ["w_alert"], ["lo_alerts"]], outputs=3)
link_out("lo_presence", z, "presence", ["li_presence"], 580, 300)

# ================================================================ FLOW 5: virtual actuators
z = "t5"
comment("c5", z, "Virtual actuators: steam-valve-01 (OPEN/CLOSED + setpoint) and cpo-pump-01 (ON/OFF)", 380, 40)
mqtt_in("m_cmd_in", z, "Subscribe pks/cmd/+ (QoS 1)", "pks/cmd/+", 190, 100, ["f_act"])
function("f_act", z, "Actuator state machine", "actuator", 450, 100, [["m_status", "d_status"], ["w_act"]], outputs=2)
mqtt_out("m_status", z, "Publish pks/status/# (retained, QoS 1)", 740, 80)
debug("d_status", z, "Status", 700, 130)
influx_out("w_act", z, "InfluxDB: actuator_event (events_365d)", "actuator_event", "events_365d", 740, 180)
comment("c5b", z, "Initial state at start-up (valve open, pump off)", 250, 260)
inject("i_init_v", z, "init valve", 130, 310, ["f_act"], payload='{"state":"OPEN","setpoint":100,"source":"init","reason":"startup"}',
       topic="pks/cmd/steam-valve-01", once=True, delay="4")
inject("i_init_p", z, "init pump", 130, 360, ["f_act"], payload='{"state":"OFF","source":"init","reason":"startup"}',
       topic="pks/cmd/cpo-pump-01", once=True, delay="4")

# ================================================================ FLOW 6: dashboard + manual control
z = "t6"
comment("c6", z, "Dashboard: gauges, trends, device status, alerts, manual control, history", 300, 40)
# live values
link_in("li_ui1", z, "readings", ["lo_readings"], 100, 100, ["f_gauges"])
function("f_gauges", z, "Route to gauges", "ui_to_gauges", 290, 100,
         [["g_" + d[0]] for d in DEVICES], outputs=8)
for i, (did, title, typ) in enumerate(DEVICES):
    units, vmin, vmax, seg = GAUGE[typ]
    ui_gauge("g_" + did, "g_live", i + 1, title, units, vmin, vmax, seg, 560, 70 + i * 50, z)
link_in("li_ui2", z, "readings", ["lo_readings"], 100, 520, ["f_charts"])
function("f_charts", z, "Route to charts", "ui_to_charts", 290, 520, [["ch_" + c[0]] for c in CHARTS], outputs=4)
for i, (typ, label, ymin, ymax) in enumerate(CHARTS):
    ui_chart("ch_" + typ, "g_trend", i + 1, label, ymin, ymax, 560, 500 + i * 50, z)
# device status and alerts
link_in("li_presence", z, "presence", ["lo_presence"], 100, 760, ["t_status"])
ui_table("t_status", "g_status", 1, "Devices", 330, 760, z, width=6, height=7)
link_in("li_alerts", z, "alerts", ["lo_alerts"], 100, 820, ["f_alist"])
function("f_alist", z, "Keep last 15 alerts", "ui_alert_list", 320, 820, [["t_alerts"]])
ui_table("t_alerts", "g_alerts", 1, "Alerts (newest first)", 560, 820, z, width=6, height=7)
# manual / auto control
comment("c6b", z, "Control: AUTO mode lets the rules drive the actuators; MANUAL mode accepts operator commands over MQTT", 420, 900)
ui_switch("sw_mode", "g_ctrl", 1, "Control mode (on = AUTO, off = MANUAL)", "mode", ("auto", "str"), ("manual", "str"),
          200, 950, z, ["f_mode"])
function("f_mode", z, "Set control mode", "set_mode", 440, 950, [["t_mode"]])
ui_text("t_mode", "g_ctrl", 2, "Mode", 660, 950, z)
ui_switch("sw_valve", "g_ctrl", 3, "Steam valve (on = OPEN)", "steam-valve-01:state", ("OPEN", "str"), ("CLOSED", "str"),
          200, 1000, z, ["f_gate"])
ui_slider("sl_valve", "g_ctrl", 4, "Steam valve setpoint (%)", "steam-valve-01:setpoint", 200, 1050, z, ["f_gate"])
ui_switch("sw_pump", "g_ctrl", 5, "CPO pump (on = ON)", "cpo-pump-01:state", ("ON", "str"), ("OFF", "str"),
          200, 1100, z, ["f_gate"])
function("f_gate", z, "Manual command gate", "manual_gate", 440, 1050, [["m_cmd_ui"], ["t_feedback"]], outputs=2)
mqtt_out("m_cmd_ui", z, "Publish pks/cmd/# (QoS 1)", 700, 1030)
ui_text("t_feedback", "g_ctrl", 6, "Operator action", 680, 1080, z)
mqtt_in("m_status_in", z, "Subscribe pks/status/+ (QoS 1)", "pks/status/+", 190, 1170, ["f_stat"])
function("f_stat", z, "Format actuator status", "ui_actuator_status", 440, 1170, [["t_valve"], ["t_pump"]], outputs=2)
ui_text("t_valve", "g_ctrl", 7, "Steam valve status", 690, 1150, z)
ui_text("t_pump", "g_ctrl", 8, "CPO pump status", 690, 1190, z)
# initial widget states
inject("i_mode", z, "start: AUTO", 120, 1260, ["sw_mode", "f_mode"], payload="auto", once=True, delay="6")
inject("i_valve", z, "start: valve OPEN", 130, 1310, ["sw_valve"], payload="OPEN", once=True, delay="6")
inject("i_slide", z, "start: setpoint 100", 140, 1360, ["sl_valve"], payload="100", ptype="num", once=True, delay="6")
inject("i_pump", z, "start: pump OFF", 130, 1410, ["sw_pump"], payload="OFF", once=True, delay="6")
# history from InfluxDB
comment("c6c", z, "History: query of the downsampled measurement (continuous query cq_sensor_1m)", 350, 1480)
inject("i_hist", z, "every 30 s", 120, 1530, ["q_hist"], repeat="30", once=True, delay="10")
add({"id": "q_hist", "type": "influxdb in", "z": z, "influxdb": CFG_INFLUX, "name": "Query 1-min aggregates",
     "query": 'SELECT * FROM "pks"."agg_90d"."sensor_reading_1m" ORDER BY time DESC LIMIT 16',
     "rawOutput": False, "precision": "", "retentionPolicy": "", "org": "organisation",
     "x": 340, "y": 1530, "wires": [["f_hist"]]})
function("f_hist", z, "Format rows", "history_format", 560, 1530, [["t_hist"]])
ui_table("t_hist", "g_hist", 1, "Downsampled data (mean / min / max per minute)", 800, 1530, z, width=12, height=8)

# ---------------------------------------------------------------- write
out_path = os.path.join(ROOT, "flows.json")
with open(out_path, "w", encoding="utf-8") as f:
    json.dump(nodes, f, indent=2, ensure_ascii=False)
    f.write("\n")

# ---------------------------------------------------------------- self-check: every wire/link/group target must exist
ids = {n["id"] for n in nodes}
assert len(ids) == len(nodes), "duplicate node ids"
problems = []
for n in nodes:
    for out in n.get("wires", []):
        for target in out:
            if target not in ids:
                problems.append((n["id"], "wire", target))
    for key in ("group", "page", "ui", "theme", "client", "influxdb", "broker", "z"):
        if key == "broker" and n.get("type") == "mqtt-broker":
            continue            # here "broker" is the host name, not a node reference
        v = n.get(key)
        if isinstance(v, str) and v and v not in ids and v != "default":
            problems.append((n["id"], key, v))
    for t in n.get("links", []):
        if t not in ids:
            problems.append((n["id"], "link", t))
if problems:
    raise SystemExit("Broken references: %s" % problems)
print("flows.json written: %d nodes" % len(nodes))
