#!/usr/bin/env python3
"""Generates data/sample_replay.csv: a synthetic 4-minute dataset (8 devices, 1 sample per second) with realistic
noise, one conveyor overload (t=60..75 s) and one sterilizer overheating episode (t=120..150 s).
Source of the dataset: self-generated (synthetic), seed 2026. Columns: t,device_id,location,sensor_type,value,unit
"""
import csv
import math
import os
import random

random.seed(2026)
DEVICES = [
    ("temp-01", "sterilizer-1", "temperature", "C"), ("temp-02", "sterilizer-2", "temperature", "C"),
    ("press-01", "sterilizer-1", "pressure", "bar"), ("press-02", "sterilizer-2", "pressure", "bar"),
    ("wgt-01", "conveyor-1", "weight", "kg"), ("wgt-02", "conveyor-2", "weight", "kg"),
    ("lvl-01", "cpo-tank-1", "level", "%"), ("lvl-02", "cpo-tank-2", "level", "%"),
]
state = {"temp-01": 128.0, "temp-02": 127.0, "press-01": 2.75, "press-02": 2.72,
         "wgt-01": 1500.0, "wgt-02": 1900.0, "lvl-01": 55.0, "lvl-02": 62.0}
wgt_target = {"wgt-01": 1500.0, "wgt-02": 1900.0}
out = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "data", "sample_replay.csv")
with open(out, "w", newline="") as f:
    w = csv.writer(f, lineterminator="\n")
    w.writerow(["t", "device_id", "location", "sensor_type", "value", "unit"])
    for t in range(240):
        hot = 120 <= t < 150
        for dev, loc, typ, unit in DEVICES:
            if typ == "temperature":
                target = 141.0 if (hot and dev == "temp-01") else 128.0
                state[dev] += 0.08 * (target - state[dev]) + random.gauss(0, 0.25)
                v = round(state[dev], 1)
            elif typ == "pressure":
                target = 3.2 if (hot and dev == "press-01") else 2.75
                state[dev] += 0.08 * (target - state[dev]) + random.gauss(0, 0.012)
                v = round(state[dev], 3)
            elif typ == "weight":
                if t % 20 == 0:
                    wgt_target[dev] = random.uniform(900, 2800)
                target = 3300.0 if (dev == "wgt-01" and 60 <= t < 75) else wgt_target[dev]
                state[dev] += 0.3 * (target - state[dev]) + random.gauss(0, 25)
                v = int(max(0, min(4000, round(state[dev]))))
            else:
                state[dev] = max(0.0, min(100.0, state[dev] + (0.18 if dev == "lvl-01" else 0.15) + random.gauss(0, 0.04)))
                v = round(state[dev], 1)
            w.writerow([t, dev, loc, typ, v, unit])
print("wrote", out)
