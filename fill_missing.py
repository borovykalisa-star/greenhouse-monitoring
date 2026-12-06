
from cassandra.cluster import Cluster
from datetime import datetime, timedelta
import random

# Подключение к ScyllaDB через Docker
cluster = Cluster(["host.docker.internal"])
session = cluster.connect("smart_monitoring")

device_id = "greenhouse-01"

# Заполняем недостающие часы:
# 2 декабря 2026 года, с 00:00 до 06:59 UTC
start = datetime(2026, 12, 2, 0, 0)
end = datetime(2026, 12, 2, 7, 0)

current = start
count = 0

try:
    while current < end:
        temperature = round(random.uniform(20, 32), 2)
        humidity = round(random.uniform(40, 80), 2)
        soil = round(random.uniform(10, 60), 2)

        alert = 1 if soil < 30 else 0

        session.execute("""
            INSERT INTO sensor_history
            (object_id, ts, val1, val2, val3, alert_triggered)
            VALUES (%s, %s, %s, %s, %s, %s)
        """, (
            device_id,
            current,
            temperature,
            humidity,
            soil,
            alert
        ))

        current += timedelta(minutes=1)
        count += 1

    print(f"Inserted {count} historical records!")

finally:
    cluster.shutdown()
