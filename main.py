
from fastapi import FastAPI, HTTPException
from fastapi.responses import HTMLResponse, FileResponse
from pymongo import MongoClient
import redis
from cassandra.cluster import Cluster
import random
import json
from datetime import datetime, timezone

app = FastAPI(title="Industrial Greenhouse Monitoring")

# Database connections
mongo_client = MongoClient("mongodb://host.docker.internal:27017/")
mongo_db = mongo_client["greenhouse_monitoring"]

redis_client = redis.Redis(
    host="host.docker.internal",
    port=6379,
    decode_responses=True
)

scylla_cluster = Cluster(["host.docker.internal"])
scylla_session = scylla_cluster.connect("smart_monitoring")

DEVICE_ID = "greenhouse-01"
CACHE_KEY = "cache:dashboard:analytics"


@app.on_event("startup")
def startup():
    mongo_client.admin.command("ping")
    redis_client.ping()

    if not redis_client.exists("device:state"):
        redis_client.hset("device:state", mapping={
            "temp": "25.0",
            "humidity": "60.0",
            "soil_moisture": "45.0",
            "actuator_status": "NORMAL",
            "updated_at": datetime.now(timezone.utc).isoformat()
        })


@app.on_event("shutdown")
def shutdown():
    mongo_client.close()
    scylla_cluster.shutdown()


def clean_document(doc):
    if doc is None:
        return None
    doc = dict(doc)
    doc.pop("_id", None)
    return doc


@app.get("/api/mongo/config")
def mongo_config():
    return {
        "sensors": [
            clean_document(x)
            for x in mongo_db["sensors"].find()
        ],
        "rules": [
            clean_document(x)
            for x in mongo_db["rules"].find()
        ]
    }


@app.post("/api/mongo/sensors")
def add_sensor(sensor: dict):
    if not sensor.get("code"):
        raise HTTPException(400, "Sensor code is required")

    if mongo_db["sensors"].find_one({"code": sensor["code"]}):
        raise HTTPException(409, "Sensor already exists")

    mongo_db["sensors"].insert_one(sensor)
    return {"message": "Sensor added", "sensor": sensor}


@app.delete("/api/mongo/sensors/{code}")
def delete_sensor(code: str):
    result = mongo_db["sensors"].delete_one({"code": code})

    if result.deleted_count == 0:
        raise HTTPException(404, "Sensor not found")

    return {"message": f"Sensor {code} deleted"}

@app.put("/api/mongo/rules")
def update_rule(data: dict):
    try:
        threshold = float(data["threshold"])
    except (KeyError, TypeError, ValueError):
        raise HTTPException(400, "Valid threshold is required")

    if not 0 <= threshold <= 100:
        raise HTTPException(400, "Threshold must be between 0 and 100")

    result = mongo_db["rules"].update_one(
        {"sensor_code": "soil_moisture"},
        {"$set": {
            "threshold": threshold,
            "operator": "<",
            "status": "enabled"
        }}
    )

    if result.matched_count == 0:
        raise HTTPException(404, "Rule not found")

    # Immediately recalculate actuator state using latest Redis measurement
    state = redis_client.hgetall("device:state")

    if state and "soil_moisture" in state:
        soil = float(state["soil_moisture"])
        actuator = "AUTO_ON" if soil < threshold else "NORMAL"

        redis_client.hset("device:state", mapping={
            "actuator_status": actuator
        })

    # Invalidate analytics cache
    redis_client.delete(CACHE_KEY)

    return {
        "message": "Rule updated",
        "threshold": threshold,
        "actuator_status": actuator if state else "UNKNOWN"
    }



@app.get("/api/redis/state")
def get_state():
    state = redis_client.hgetall("device:state")

    if not state:
        raise HTTPException(404, "Device state not found")

    return state


@app.post("/api/redis/simulate-tick")
def simulate_tick():
    temperature = round(random.uniform(20, 32), 2)
    humidity = round(random.uniform(40, 80), 2)
    soil = round(random.uniform(10, 60), 2)

    rule = mongo_db["rules"].find_one({
        "sensor_code": "soil_moisture"
    })

    if rule is None:
        raise HTTPException(404, "Automation rule not found")

    threshold = float(rule["threshold"])
    alert = rule.get("status") == "enabled" and soil < threshold

    actuator = "AUTO_ON" if alert else "NORMAL"
    now = datetime.now(timezone.utc)

    redis_client.hset("device:state", mapping={
        "temp": str(temperature),
        "humidity": str(humidity),
        "soil_moisture": str(soil),
        "actuator_status": actuator,
        "updated_at": now.isoformat()
    })

    scylla_session.execute("""
        INSERT INTO sensor_history (
            object_id, ts, val1, val2, val3, alert_triggered
        ) VALUES (%s, %s, %s, %s, %s, %s)
    """, (
        DEVICE_ID,
        now.replace(tzinfo=None),
        temperature,
        humidity,
        soil,
        1 if alert else 0
    ))

    if alert:
        mongo_db["alerts"].insert_one({
            "device_id": DEVICE_ID,
            "sensor_code": "soil_moisture",
            "value": soil,
            "threshold": threshold,
            "actuator_status": actuator,
            "created_at": now
        })

    redis_client.delete(CACHE_KEY)

    return {
        "temperature": temperature,
        "humidity": humidity,
        "soil_moisture": soil,
        "alert_triggered": alert,
        "actuator_status": actuator
    }



def build_analytics():
    from datetime import datetime, timedelta

    start_time = datetime.utcnow() - timedelta(hours=12)

    rows = scylla_session.execute("""
        SELECT ts, val1, alert_triggered
        FROM sensor_history
        WHERE object_id = %s AND ts >= %s
    """, (DEVICE_ID, start_time))

    hours = {}

    for row in rows:
        hour = row.ts.replace(minute=0, second=0, microsecond=0)

        if hour not in hours:
            hours[hour] = {"temps": [], "alerts": 0}

        hours[hour]["temps"].append(row.val1)

        if row.alert_triggered:
            hours[hour]["alerts"] += 1

    temp_stats = []
    alert_stats = []

    for hour in sorted(hours):
        temps = hours[hour]["temps"]

        temp_stats.append({
            "hour": hour.isoformat(),
            "min": round(min(temps), 2),
            "avg": round(sum(temps) / len(temps), 2),
            "max": round(max(temps), 2)
        })

        alert_stats.append({
            "hour": hour.isoformat(),
            "count": hours[hour]["alerts"]
        })

    return {
        "temperature_by_hour": temp_stats,
        "alerts_by_hour": alert_stats
    }


@app.get("/api/analytics")
def analytics():
    cached = redis_client.get(CACHE_KEY)

    if cached:
        return {
            "cache_status": "HIT",
            "ttl": redis_client.ttl(CACHE_KEY),
            "analytics": json.loads(cached)
        }

    data = build_analytics()

    redis_client.setex(CACHE_KEY, 60, json.dumps(data))

    return {
        "cache_status": "MISS",
        "ttl": redis_client.ttl(CACHE_KEY),
        "analytics": data
    }


@app.post("/api/cache/clear")
def clear_cache():
    redis_client.delete(CACHE_KEY)
    return {"message": "Cache cleared"}

@app.get("/")
def home():
    return FileResponse("index.html")