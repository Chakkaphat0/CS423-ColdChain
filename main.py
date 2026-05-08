"""
CS423 Cold Chain Monitoring — FastAPI Backend
ปรับสำหรับ InfluxDB 3 Core
============================================================
รัน:
  python3 -m uvicorn main:app --port 8002
============================================================
"""

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from contextlib import asynccontextmanager
import paho.mqtt.client as mqtt
import threading
import json
import requests
import os
import uuid
from datetime import datetime, timezone
from typing import Optional
from zoneinfo import ZoneInfo

# ─────────────────────────────────────────
#  Configuration
# ─────────────────────────────────────────
MQTT_BROKER   = os.getenv("MQTT_BROKER", "broker.hivemq.com")
MQTT_PORT     = int(os.getenv("MQTT_PORT", "1883"))
TOPIC_DATA    = os.getenv("TOPIC_DATA", "cold_chain/sensor/data")
TOPIC_ALERT   = os.getenv("TOPIC_ALERT", "cold_chain/sensor/alert")

INFLUX_URL      = os.getenv("INFLUX_URL", "http://localhost:8182")
INFLUX_TOKEN    = os.getenv("INFLUX_TOKEN", "apiv3_C5LvxVLXAsavSDJrUvf5JEOFiF-HS8RXcvhqsZ-kdaWvnfgL89vGC584CVpajiO-2PuhvUcyZPDM2LApVlCBCw")
INFLUX_DATABASE = os.getenv("INFLUX_DATABASE", "cold_chain")

TEMP_THRESHOLD = float(os.getenv("TEMP_THRESHOLD", "8.0"))
SAMPLE_INTERVAL_SECONDS = int(os.getenv("SAMPLE_INTERVAL_SECONDS", "5"))
APP_TIMEZONE = ZoneInfo(os.getenv("APP_TIMEZONE", "Asia/Bangkok"))

latest_data: dict = {}
alert_log:   list = []

def utc_now() -> datetime:
    return datetime.now(timezone.utc)

def iso_now() -> str:
    return utc_now().astimezone(APP_TIMEZONE).isoformat()

def local_iso(value: datetime) -> str:
    return value.astimezone(APP_TIMEZONE).isoformat()

def escape_tag(value: str) -> str:
    return str(value).replace("\\", "\\\\").replace(" ", "\\ ").replace(",", "\\,").replace("=", "\\=")

def parse_time(value) -> Optional[datetime]:
    if value is None:
        return None
    if isinstance(value, datetime):
        return value if value.tzinfo else value.replace(tzinfo=timezone.utc)
    text = str(value).replace("Z", "+00:00")
    try:
        parsed = datetime.fromisoformat(text)
        return parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)
    except ValueError:
        return None

def seconds_between(start: Optional[datetime], end: Optional[datetime]) -> int:
    if not start or not end:
        return 0
    return max(0, int((end - start).total_seconds()))

def safe_float(value, fallback: float = 0.0) -> float:
    try:
        return float(value)
    except (TypeError, ValueError):
        return fallback

def safe_int(value, fallback: int = 0) -> int:
    try:
        return int(value)
    except (TypeError, ValueError):
        return fallback

# ─────────────────────────────────────────
#  Write InfluxDB 3 (Line Protocol)
# ─────────────────────────────────────────
def write_temperature(payload: dict):
    try:
        temp      = float(payload["temperature"])
        threshold = float(payload.get("threshold", TEMP_THRESHOLD))
        alert     = 1 if payload.get("alert", False) else 0
        device_id = escape_tag(payload.get("device_id", "unknown"))
        timestamp = int(utc_now().timestamp() * 1_000_000_000)
        line      = f'temperature,device_id={device_id} value={temp},threshold={threshold},alert={alert}i {timestamp}'
        response  = requests.post(
            f"{INFLUX_URL}/api/v3/write_lp",
            params={"db": INFLUX_DATABASE},
            headers={"Authorization": f"Bearer {INFLUX_TOKEN}", "Content-Type": "text/plain"},
            data=line, timeout=5
        )
        if response.status_code in (200, 204):
            print(f"[InfluxDB] Written: {temp}°C ✓")
        else:
            print(f"[InfluxDB] Error: {response.status_code} {response.text}")
    except Exception as e:
        print(f"[InfluxDB] Write failed: {e}")

# ─────────────────────────────────────────
#  Query InfluxDB 3 (SQL)
# ─────────────────────────────────────────
def query_influx(sql: str) -> list:
    try:
        response = requests.get(
            f"{INFLUX_URL}/api/v3/query_sql",
            params={"db": INFLUX_DATABASE, "q": sql},
            headers={"Authorization": f"Bearer {INFLUX_TOKEN}", "Accept": "application/json"},
            timeout=5
        )
        if response.status_code == 200:
            data = response.json()
            if isinstance(data, list):
                return data
            if isinstance(data, dict):
                return data.get("data", data.get("rows", []))
            return []
        print(f"[InfluxDB] Query error: {response.status_code} {response.text}")
        return []
    except Exception as e:
        print(f"[InfluxDB] Query failed: {e}")
        return []

# ─────────────────────────────────────────
#  MQTT
# ─────────────────────────────────────────
def on_connect(client, userdata, flags, rc):
    if rc == 0:
        print(f"[MQTT] Connected to {MQTT_BROKER} ✓")
        client.subscribe(TOPIC_DATA)
        client.subscribe(TOPIC_ALERT)
        print(f"[MQTT] Subscribed: {TOPIC_DATA}")
        print(f"[MQTT] Subscribed: {TOPIC_ALERT}")
    else:
        print(f"[MQTT] Connection failed (rc={rc})")

def on_message(client, userdata, msg):
    global latest_data
    try:
        payload = json.loads(msg.payload.decode())
        print(f"[MQTT] Received [{msg.topic}]: {payload}")
        if msg.topic == TOPIC_DATA:
            latest_data = payload
            latest_data["received_at"] = iso_now()
            write_temperature(payload)
            threshold = safe_float(payload.get("threshold"), TEMP_THRESHOLD)
            if float(payload["temperature"]) > threshold:
                alert_log.append({
                    "temperature": payload["temperature"],
                    "device_id":   payload.get("device_id"),
                    "threshold":   threshold,
                    "timestamp":   iso_now(),
                    "message":     "Temperature exceeded threshold"
                })
                if len(alert_log) > 100:
                    alert_log.pop(0)
    except Exception as e:
        print(f"[MQTT] Error: {e}")

def start_mqtt():
    client = mqtt.Client(client_id=f"fastapi_cold_chain_{uuid.uuid4().hex[:8]}")
    client.on_connect = on_connect
    client.on_message = on_message
    client.connect(MQTT_BROKER, MQTT_PORT, keepalive=60)
    client.loop_forever()

# ─────────────────────────────────────────
#  FastAPI
# ─────────────────────────────────────────
@asynccontextmanager
async def lifespan(app: FastAPI):
    thread = threading.Thread(target=start_mqtt, daemon=True)
    thread.start()
    print("[FastAPI] MQTT thread started")
    yield
    print("[FastAPI] Shutdown complete")

app = FastAPI(title="Cold Chain Monitoring API", version="2.0.0", lifespan=lifespan)
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])

def get_history_rows(hours: int = 24) -> list:
    bounded_hours = max(1, min(int(hours), 168))
    sql = (
        "SELECT time, device_id, value, threshold, alert "
        f"FROM temperature WHERE time >= now() - interval '{bounded_hours} hours' "
        "ORDER BY time ASC"
    )
    return query_influx(sql)

def analyze_temperature(rows: list, threshold: float, hours: int) -> dict:
    points = []
    for row in rows:
        timestamp = parse_time(row.get("time"))
        temp = safe_float(row.get("value"), None)
        if timestamp is None or temp is None:
            continue
        points.append({
            "time": timestamp,
            "device_id": row.get("device_id", "unknown"),
            "temperature": temp,
            "threshold": safe_float(row.get("threshold"), threshold),
            "alert": bool(row.get("alert", temp > threshold)),
        })

    total = len(points)
    values = [point["temperature"] for point in points]
    exceeded = [point for point in points if point["temperature"] > threshold]
    expected = max(1, int(hours * 3600 / SAMPLE_INTERVAL_SECONDS))
    coverage_pct = round(min(total / expected * 100, 100), 1)

    excursions = []
    current = None
    previous_time = None
    total_excursion_seconds = 0

    for point in points:
        is_exceeded = point["temperature"] > threshold
        if is_exceeded and current is None:
            current = {
                "start": point["time"],
                "end": point["time"],
                "device_id": point["device_id"],
                "readings": 0,
                "max_temp": point["temperature"],
                "sum_temp": 0.0,
            }

        if is_exceeded and current is not None:
            current["end"] = point["time"]
            current["readings"] += 1
            current["sum_temp"] += point["temperature"]
            current["max_temp"] = max(current["max_temp"], point["temperature"])

        if not is_exceeded and current is not None:
            close_excursion(excursions, current, previous_time or current["end"])
            current = None

        previous_time = point["time"]

    if current is not None:
        close_excursion(excursions, current, current["end"])

    for item in excursions:
        total_excursion_seconds += item["duration_s"]

    avg_temp = sum(values) / total if total else 0.0
    stability_pct = round((1 - len(exceeded) / total) * 100, 1) if total else 100.0
    longest = max((item["duration_s"] for item in excursions), default=0)

    return {
        "generated_at": iso_now(),
        "period_hours": hours,
        "threshold": threshold,
        "sample_interval_s": SAMPLE_INTERVAL_SECONDS,
        "total_readings": total,
        "expected_readings": expected,
        "coverage_pct": coverage_pct,
        "min_temp": round(min(values), 2) if values else None,
        "max_temp": round(max(values), 2) if values else None,
        "avg_temp": round(avg_temp, 2) if total else None,
        "in_range_count": total - len(exceeded),
        "exceeded_count": len(exceeded),
        "excursion_count": len(excursions),
        "stability_pct": stability_pct,
        "total_excursion_s": total_excursion_seconds,
        "longest_excursion_s": longest,
        "excursions": excursions,
    }

def close_excursion(excursions: list, current: dict, end_time: datetime):
    duration = seconds_between(current["start"], end_time)
    if current["readings"] == 1:
        duration = SAMPLE_INTERVAL_SECONDS
    excursions.append({
        "start": local_iso(current["start"]),
        "end": local_iso(end_time),
        "duration_s": duration,
        "duration_min": round(duration / 60, 2),
        "device_id": current["device_id"],
        "readings": current["readings"],
        "max_temp": round(current["max_temp"], 2),
        "avg_temp": round(current["sum_temp"] / current["readings"], 2),
    })

@app.get("/")
def root():
    return {"status": "Cold Chain API running 🌡️", "influxdb": "v3"}

@app.get("/latest")
def get_latest():
    if not latest_data:
        return {"message": "No data received yet"}
    return latest_data

@app.get("/history")
def get_history(hours: int = 24):
    rows = get_history_rows(hours)
    return {"data": rows, "count": len(rows)}

@app.get("/alerts")
def get_alerts():
    return {"alerts": alert_log, "count": len(alert_log), "threshold": TEMP_THRESHOLD}

@app.get("/stats")
def get_stats(hours: int = 24):
    bounded_hours = max(1, min(int(hours), 168))
    sql  = f"SELECT MIN(value) as min_temp, MAX(value) as max_temp, AVG(value) as avg_temp, COUNT(*) as total_readings FROM temperature WHERE time >= now() - interval '{bounded_hours} hours'"
    rows = query_influx(sql)
    if not rows:
        return {"message": "No data in range"}
    row      = rows[0]
    total    = safe_int(row.get("total_readings"), 0)
    sql2     = f"SELECT COUNT(*) as exceeded FROM temperature WHERE time >= now() - interval '{bounded_hours} hours' AND value > {TEMP_THRESHOLD}"
    rows2    = query_influx(sql2)
    exceeded = safe_int(rows2[0].get("exceeded"), 0) if rows2 else 0
    return {
        "period_hours":   bounded_hours,
        "total_readings": total,
        "min_temp":       round(safe_float(row.get("min_temp")), 2),
        "max_temp":       round(safe_float(row.get("max_temp")), 2),
        "avg_temp":       round(safe_float(row.get("avg_temp")), 2),
        "threshold":      TEMP_THRESHOLD,
        "exceeded_count": exceeded,
        "stability_pct":  round((1 - exceeded / total) * 100, 1) if total else 100.0
    }

@app.get("/report")
def get_report(hours: int = 24, threshold: float = TEMP_THRESHOLD):
    bounded_hours = max(1, min(int(hours), 168))
    bounded_threshold = float(threshold)
    rows = get_history_rows(bounded_hours)
    return analyze_temperature(rows, bounded_threshold, bounded_hours)
