import json
import os
import time
from datetime import datetime, timezone

import requests
from kafka import KafkaProducer

URL = "https://api.citybik.es/gbfs/2/bicing/station_status.json"
TOPICO = "bicing_saturacion_eduardoPety"
CAMPOS = (
    "station_id",
    "num_bikes_available",
    "num_docks_available",
    "last_reported",
)


def main():
    productor = KafkaProducer(
        bootstrap_servers=os.environ["KAFKA_BOOTSTRAP_HOST"],
        api_version=(4, 3),
        enable_idempotence=False,
        request_timeout_ms=10000,
        max_block_ms=10000,
        key_serializer=lambda clave: clave.encode("utf-8"),
        value_serializer=lambda evento: json.dumps(evento).encode("utf-8"),
    )

    try:
        while True:
            try:
                respuesta = requests.get(URL, timeout=20)
                respuesta.raise_for_status()
            except requests.RequestException as error:
                print(f"Error consultando Citybikes: {error}", flush=True)
                time.sleep(60)
                continue

            estaciones = respuesta.json()["data"]["stations"]
            confirmaciones = []
            for estacion in estaciones:
                evento = {campo: estacion[campo] for campo in CAMPOS}
                confirmaciones.append(
                    productor.send(TOPICO, key=evento["station_id"], value=evento)
                )

            offsets = {}
            for confirmacion in confirmaciones:
                metadata = confirmacion.get(timeout=20)
                offsets[metadata.partition] = metadata.offset

            ahora = datetime.now(timezone.utc).isoformat(timespec="seconds")
            print(f"{ahora} | {TOPICO} | Mensajes confirmados: {len(confirmaciones)}",
                  flush=True)
            for particion, offset in sorted(offsets.items()):
                print(f"  Partición {particion} | Último offset {offset}", flush=True)

            time.sleep(60)
    except KeyboardInterrupt:
        print("\nProductor detenido.")
    finally:
        productor.close(timeout=10)


if __name__ == "__main__":
    main()
