import os
import json
from kafka import KafkaConsumer

consumer = KafkaConsumer(
    "telemetria-frio",
    bootstrap_servers="localhost:9092",
    group_id="grupo-alertas-frio",
    auto_offset_reset="earliest",
    enable_auto_commit=False,
    key_deserializer=lambda k: k.decode("utf-8") if k else None,
    value_deserializer=lambda v: json.loads(v.decode("utf-8"))
)

os.makedirs("evidencias", exist_ok=True)


print("Escuchando telemetría de cadena de frío...")
for mensaje in consumer:
    datos = mensaje.value
    temp = datos["temp_c"]
    
    alerta = " [¡ALERTA ROTURA DE FRÍO!]" if datos["temp_c"] > -18.0 else ""
    print(
        f"Recibido -> Partición={mensaje.partition} | Offset={mensaje.offset} | "
    )
    if len(alerta) >0:
        print(f"Vehículo={mensaje.key} | Temp={datos['temp_c']} °C{alerta}\n{datos}")

        with open("evidencias/alertas_detectadas.log", "a", encoding="utf-8") as f:
            linea = (
                f"Particion={mensaje.partition} | Offset={mensaje.offset} | "
                f"Vehiculo={datos['vehiculo']} | Temp={temp}C | "
                f"Lat={datos['lat']} | Lon={datos['lon']} | "
                f"Timestamp={datos['timestamp_iso']}\n"
            )
            f.write(linea)
            f.flush()

    consumer.commit()
