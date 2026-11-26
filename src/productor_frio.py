import json
import time
from kafka import KafkaProducer


producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    key_serializer=lambda k: k.encode("utf-8"),
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    acks="all"
)


eventos = [
    {"vehiculo": "CAM-01", "temp_c": -19.4, "lat": 37.3891, "lon": -5.9845, "timestamp_iso": "2026-11-23T19:30:05Z"},
    {"vehiculo": "CAM-02", "temp_c": -18.5, "lat": 37.4021, "lon": -5.9712, "timestamp_iso": "2026-11-23T19:30:05Z"},
    {"vehiculo": "CAM-03", "temp_c": -20.1, "lat": 37.3952, "lon": -5.9789, "timestamp_iso": "2026-11-23T19:30:05Z"},
    {"vehiculo": "CAM-04", "temp_c": -17.8, "lat": 37.3980, "lon": -5.9750, "timestamp_iso": "2026-11-23T19:30:05Z"},
    {"vehiculo": "CAM-01", "temp_c": -17.5, "lat": 37.3891, "lon": -5.9845, "timestamp_iso": "2026-11-23T19:31:05Z"},
    {"vehiculo": "CAM-02", "temp_c": -16.8, "lat": 37.4021, "lon": -5.9712, "timestamp_iso": "2026-11-23T19:31:05Z"},
    {"vehiculo": "CAM-03", "temp_c": -15.9, "lat": 37.3952, "lon": -5.9789, "timestamp_iso": "2026-11-23T19:31:05Z"},
    {"vehiculo": "CAM-04", "temp_c": -14.0, "lat": 37.3980, "lon": -5.9750, "timestamp_iso": "2026-11-23T19:31:05Z"},
    {"vehiculo": "CAM-01", "temp_c": -16.2, "lat": 37.3891, "lon": -5.9845, "timestamp_iso": "2026-11-23T19:32:05Z"},
    {"vehiculo": "CAM-02", "temp_c": -15.1, "lat": 37.4021, "lon": -5.9712, "timestamp_iso": "2026-11-23T19:32:05Z"},
    {"vehiculo": "CAM-03", "temp_c": -14.7, "lat": 37.3952, "lon": -5.9789, "timestamp_iso": "2026-11-23T19:32:05Z"},
    {"vehiculo": "CAM-01", "temp_c": -19.0, "lat": 37.3891, "lon": -5.9845, "timestamp_iso": "2026-11-23T19:33:05Z"},
    {"vehiculo": "CAM-02", "temp_c": -19.7, "lat": 37.4021, "lon": -5.9712, "timestamp_iso": "2026-11-23T19:33:06Z"},
    {"vehiculo": "CAM-03", "temp_c": -20.4, "lat": 37.3952, "lon": -5.9789, "timestamp_iso": "2026-11-23T19:33:07Z"},
    {"vehiculo": "CAM-04", "temp_c": -19.0, "lat": 37.3980, "lon": -5.9750, "timestamp_iso": "2026-11-23T19:33:08Z"},
    {"vehiculo": "CAM-01", "temp_c": -19.7, "lat": 37.3891, "lon": -5.9845, "timestamp_iso": "2026-11-23T19:33:09Z"},
    {"vehiculo": "CAM-02", "temp_c": -20.4, "lat": 37.4021, "lon": -5.9712, "timestamp_iso": "2026-11-23T19:33:10Z"},
    {"vehiculo": "CAM-03", "temp_c": -19.0, "lat": 37.3952, "lon": -5.9789, "timestamp_iso": "2026-11-23T19:33:11Z"},
    {"vehiculo": "CAM-04", "temp_c": -19.7, "lat": 37.3980, "lon": -5.9750, "timestamp_iso": "2026-11-23T19:33:12Z"},
    {"vehiculo": "CAM-01", "temp_c": -20.4, "lat": 37.3891, "lon": -5.9845, "timestamp_iso": "2026-11-23T19:33:13Z"},
    {"vehiculo": "CAM-02", "temp_c": -19.0, "lat": 37.4021, "lon": -5.9712, "timestamp_iso": "2026-11-23T19:33:14Z"},
    {"vehiculo": "CAM-03", "temp_c": -19.7, "lat": 37.3952, "lon": -5.9789, "timestamp_iso": "2026-11-23T19:33:15Z"},
    {"vehiculo": "CAM-04", "temp_c": -20.4, "lat": 37.3980, "lon": -5.9750, "timestamp_iso": "2026-11-23T19:33:16Z"},
    {"vehiculo": "CAM-01", "temp_c": -19.0, "lat": 37.3891, "lon": -5.9845, "timestamp_iso": "2026-11-23T19:33:17Z"},
    {"vehiculo": "CAM-02", "temp_c": -19.7, "lat": 37.4021, "lon": -5.9712, "timestamp_iso": "2026-11-23T19:33:18Z"},
    {"vehiculo": "CAM-03", "temp_c": -20.4, "lat": 37.3952, "lon": -5.9789, "timestamp_iso": "2026-11-23T19:33:19Z"},
    {"vehiculo": "CAM-04", "temp_c": -19.0, "lat": 37.3980, "lon": -5.9750, "timestamp_iso": "2026-11-23T19:33:20Z"},
    {"vehiculo": "CAM-01", "temp_c": -19.7, "lat": 37.3891, "lon": -5.9845, "timestamp_iso": "2026-11-23T19:33:21Z"},
    {"vehiculo": "CAM-02", "temp_c": -20.4, "lat": 37.4021, "lon": -5.9712, "timestamp_iso": "2026-11-23T19:33:22Z"},
    {"vehiculo": "CAM-03", "temp_c": -19.0, "lat": 37.3952, "lon": -5.9789, "timestamp_iso": "2026-11-23T19:33:23Z"},
    {"vehiculo": "CAM-04", "temp_c": -19.7, "lat": 37.3980, "lon": -5.9750, "timestamp_iso": "2026-11-23T19:33:24Z"},
    {"vehiculo": "CAM-01", "temp_c": -20.4, "lat": 37.3891, "lon": -5.9845, "timestamp_iso": "2026-11-23T19:33:25Z"},
    {"vehiculo": "CAM-02", "temp_c": -19.0, "lat": 37.4021, "lon": -5.9712, "timestamp_iso": "2026-11-23T19:33:26Z"},
    {"vehiculo": "CAM-03", "temp_c": -19.7, "lat": 37.3952, "lon": -5.9789, "timestamp_iso": "2026-11-23T19:33:27Z"},
    {"vehiculo": "CAM-04", "temp_c": -20.4, "lat": 37.3980, "lon": -5.9750, "timestamp_iso": "2026-11-23T19:33:28Z"},
    {"vehiculo": "CAM-01", "temp_c": -19.0, "lat": 37.3891, "lon": -5.9845, "timestamp_iso": "2026-11-23T19:33:29Z"},
    {"vehiculo": "CAM-02", "temp_c": -19.7, "lat": 37.4021, "lon": -5.9712, "timestamp_iso": "2026-11-23T19:33:30Z"},
    {"vehiculo": "CAM-03", "temp_c": -20.4, "lat": 37.3952, "lon": -5.9789, "timestamp_iso": "2026-11-23T19:33:31Z"},
    {"vehiculo": "CAM-04", "temp_c": -19.0, "lat": 37.3980, "lon": -5.9750, "timestamp_iso": "2026-11-23T19:33:32Z"},
    {"vehiculo": "CAM-01", "temp_c": -19.7, "lat": 37.3891, "lon": -5.9845, "timestamp_iso": "2026-11-23T19:33:33Z"},
    {"vehiculo": "CAM-02", "temp_c": -20.4, "lat": 37.4021, "lon": -5.9712, "timestamp_iso": "2026-11-23T19:33:34Z"},
    {"vehiculo": "CAM-03", "temp_c": -19.0, "lat": 37.3952, "lon": -5.9789, "timestamp_iso": "2026-11-23T19:33:35Z"},
    {"vehiculo": "CAM-04", "temp_c": -19.7, "lat": 37.3980, "lon": -5.9750, "timestamp_iso": "2026-11-23T19:33:36Z"},
    {"vehiculo": "CAM-01", "temp_c": -20.4, "lat": 37.3891, "lon": -5.9845, "timestamp_iso": "2026-11-23T19:33:37Z"},
    {"vehiculo": "CAM-02", "temp_c": -19.0, "lat": 37.4021, "lon": -5.9712, "timestamp_iso": "2026-11-23T19:33:38Z"},
    {"vehiculo": "CAM-03", "temp_c": -19.7, "lat": 37.3952, "lon": -5.9789, "timestamp_iso": "2026-11-23T19:33:39Z"},
    {"vehiculo": "CAM-04", "temp_c": -20.4, "lat": 37.3980, "lon": -5.9750, "timestamp_iso": "2026-11-23T19:33:40Z"},
    {"vehiculo": "CAM-01", "temp_c": -19.0, "lat": 37.3891, "lon": -5.9845, "timestamp_iso": "2026-11-23T19:33:41Z"},
    {"vehiculo": "CAM-02", "temp_c": -19.7, "lat": 37.4021, "lon": -5.9712, "timestamp_iso": "2026-11-23T19:33:42Z"},
    {"vehiculo": "CAM-03", "temp_c": -20.4, "lat": 37.3952, "lon": -5.9789, "timestamp_iso": "2026-11-23T19:33:43Z"},
    {"vehiculo": "CAM-04", "temp_c": -19.0, "lat": 37.3980, "lon": -5.9750, "timestamp_iso": "2026-11-23T19:33:44Z"},
    {"vehiculo": "CAM-01", "temp_c": -19.7, "lat": 37.3891, "lon": -5.9845, "timestamp_iso": "2026-11-23T19:33:45Z"},
    {"vehiculo": "CAM-02", "temp_c": -20.4, "lat": 37.4021, "lon": -5.9712, "timestamp_iso": "2026-11-23T19:33:46Z"},
    {"vehiculo": "CAM-03", "temp_c": -19.0, "lat": 37.3952, "lon": -5.9789, "timestamp_iso": "2026-11-23T19:33:47Z"},
    {"vehiculo": "CAM-04", "temp_c": -19.7, "lat": 37.3980, "lon": -5.9750, "timestamp_iso": "2026-11-23T19:33:48Z"},
    {"vehiculo": "CAM-01", "temp_c": -20.4, "lat": 37.3891, "lon": -5.9845, "timestamp_iso": "2026-11-23T19:33:49Z"},
    {"vehiculo": "CAM-02", "temp_c": -19.0, "lat": 37.4021, "lon": -5.9712, "timestamp_iso": "2026-11-23T19:33:50Z"},
    {"vehiculo": "CAM-03", "temp_c": -19.7, "lat": 37.3952, "lon": -5.9789, "timestamp_iso": "2026-11-23T19:33:51Z"},
    {"vehiculo": "CAM-04", "temp_c": -20.4, "lat": 37.3980, "lon": -5.9750, "timestamp_iso": "2026-11-23T19:33:52Z"},
    {"vehiculo": "CAM-01", "temp_c": -19.0, "lat": 37.3891, "lon": -5.9845, "timestamp_iso": "2026-11-23T19:33:53Z"},
    {"vehiculo": "CAM-02", "temp_c": -19.7, "lat": 37.4021, "lon": -5.9712, "timestamp_iso": "2026-11-23T19:33:54Z"},
    {"vehiculo": "CAM-03", "temp_c": -20.4, "lat": 37.3952, "lon": -5.9789, "timestamp_iso": "2026-11-23T19:33:55Z"},
    {"vehiculo": "CAM-04", "temp_c": -19.0, "lat": 37.3980, "lon": -5.9750, "timestamp_iso": "2026-11-23T19:33:56Z"},
    {"vehiculo": "CAM-01", "temp_c": -19.7, "lat": 37.3891, "lon": -5.9845, "timestamp_iso": "2026-11-23T19:33:57Z"},
    {"vehiculo": "CAM-02", "temp_c": -20.4, "lat": 37.4021, "lon": -5.9712, "timestamp_iso": "2026-11-23T19:33:58Z"},
    {"vehiculo": "CAM-03", "temp_c": -19.0, "lat": 37.3952, "lon": -5.9789, "timestamp_iso": "2026-11-23T19:33:59Z"}
]

anomalias_detectadas = []

for i, e in enumerate(eventos, start=1):
    futuro = producer.send("telemetria-frio", key=e["vehiculo"], value=e)
    meta = futuro.get(timeout=10)
    print(f"[{i}/{len(eventos)}] Publicado -> Vehículo={e['vehiculo']} | Temp={e['temp_c']}°C | Partición={meta.partition} | Offset={meta.offset}")
    
    if e["temp_c"] > -18.0:
        anomalias_detectadas.append((e["vehiculo"], e["temp_c"], meta.partition, meta.offset))
        
    time.sleep(0.5)


producer.flush()
producer.close()

print(f"\n--- RESUMEN DE ANOMALÍAS EMITIDAS ({len(anomalias_detectadas)}) ---")
for vehiculo, temp, particion, offset in anomalias_detectadas:
    print(f"• Vehículo: {vehiculo} | Temperatura: {temp}°C | Partición: {particion} | Offset: {offset}")