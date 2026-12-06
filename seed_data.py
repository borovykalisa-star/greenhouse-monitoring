import random
from datetime import datetime, timedelta

from pymongo import MongoClient
from cassandra.cluster import Cluster


# =========================
# MONGODB
# =========================

mongo_client = MongoClient("mongodb://host.docker.internal:27017/")
mongo_db = mongo_client["greenhouse_monitoring"]

sensors = mongo_db["sensors"]
rules = mongo_db["rules"]

# Clear old seed data
sensors.delete_many({})
rules.delete_many({})

# Sensor definitions
sensor_data = [
    {
        "code": "temp",
        "name": "Temperature",
        "unit": "°C",
        "type": "temperature",
        "specs": {
            "min": 15,
            "max": 35,
            "location": "Greenhouse"
        }
    },
    {
        "code": "humidity",
        "name": "Air Humidity",
        "unit": "%",
        "type": "humidity",
        "specs": {
            "min": 30,
            "max": 90,
            "location": "Greenhouse"
        }
    },
    {
        "code": "soil_moisture",
        "name": "Soil Moisture",
        "unit": "%",
        "type": "soil",
        "specs": {
            "min": 0,
            "max": 100,
            "location": "Plant Beds"
        }
    }
]

sensors.insert_many(sensor_data)

rules.insert_one({
    "name": "Automatic Irrigation",
    "sensor_code": "soil_moisture",
    "operator": "<",
    "threshold": 30,
    "actuator": "water_pump",
    "status": "enabled"
})

print("MongoDB seed data inserted!")


# =========================
# SCYLLADB
# =========================

cluster = Cluster(["host.docker.internal"])
session = cluster.connect()

session.execute("""
    CREATE KEYSPACE IF NOT EXISTS smart_monitoring
    WITH replication = {
        'class': 'NetworkTopologyStrategy',
        'datacenter1': 1
    }
    AND tablets = {'enabled': false}
""")

session.set_keyspace("smart_monitoring")

session.execute("""
    CREATE TABLE IF NOT EXISTS sensor_history (
        object_id text,
        ts timestamp,
        val1 double,
        val2 double,
        val3 double,
        alert_triggered boolean,
        PRIMARY KEY (object_id, ts)
    ) WITH CLUSTERING ORDER BY (ts DESC)
""")

# Remove old records for this device
session.execute("""
    DELETE FROM sensor_history
    WHERE object_id = 'greenhouse-01'
""")

insert_query = session.prepare("""
    INSERT INTO sensor_history (
        object_id, ts, val1, val2, val3, alert_triggered
    ) VALUES (?, ?, ?, ?, ?, ?)
""")

# Generate 720 records (12 hours)
now = datetime.utcnow()
soil_moisture = 45.0

for i in range(720):
    timestamp = now - timedelta(minutes=719 - i)

    temperature = round(random.uniform(20, 32), 2)
    humidity = round(random.uniform(40, 80), 2)

    soil_moisture -= random.uniform(0.01, 0.08)

    if soil_moisture < 15:
        soil_moisture = random.uniform(35, 60)

    soil_moisture = round(soil_moisture, 2)

    alert = soil_moisture < 30

    session.execute(
        insert_query,
        (
            "greenhouse-01",
            timestamp,
            temperature,
            humidity,
            soil_moisture,
            alert
        )
    )

print("ScyllaDB: 720 historical records inserted!")

cluster.shutdown()
mongo_client.close()

print("Seed process completed!")