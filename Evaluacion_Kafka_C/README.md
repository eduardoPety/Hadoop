# Evaluación Kafka · Forma C

Estudiante: Eduardo Gómez Meza (`eduardoPety`)

El productor consulta la API Citybikes de Bicing Barcelona cada 60 segundos y
publica una observación por estación en `bicing_saturacion_eduardoPety`, con
`station_id` como clave. Spark Structured Streaming guarda las observaciones
en JSON. El cálculo batch selecciona el mayor `last_reported` por estación y
obtiene los indicadores de saturación.

## Ejecución

En Ubuntu, desde `Evaluacion_Kafka_C`, inicia el productor. Usa la dirección
actual del broker si cambió desde la ejecución de la evaluación.

```bash
KAFKA_BOOTSTRAP_HOST=172.27.1.16:9092 \
  ~/kafka-env/bin/python productor_citybikes.py
```

Desde otra terminal de Ubuntu, copia el programa al contenedor e inicia el
streaming.

```bash
sudo docker cp procesamiento_spark.py spark-master:/tmp/procesamiento_spark.py
sudo docker exec -it \
  -e PYSPARK_DRIVER_PYTHON=python3 -e PYSPARK_PYTHON=python3 \
  spark-master /spark/bin/spark-submit --master 'local[1]' \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.11:2.4.0 \
  /tmp/procesamiento_spark.py stream
```

Después de procesar un lote con eventos, ejecuta el cálculo en otra terminal.

```bash
sudo docker exec -it \
  -e PYSPARK_DRIVER_PYTHON=python3 -e PYSPARK_PYTHON=python3 \
  spark-master /spark/bin/spark-submit --master 'local[1]' \
  /tmp/procesamiento_spark.py indicadores
```

## Resultado

El corte del 3 de diciembre de 2026 a las 22:01:07 UTC analizó 547 estaciones.
De ellas, 20 estaban sin espacios libres y 527 tenían espacios disponibles.
La saturación fue de 3,66 %. El JSON generado por Spark está en
`resultados/indicadores.json`.

[Ver tablero público de Bicing](https://datastudio.google.com/reporting/434d7729-ce11-4caf-b707-5dc451554946/page/8JwEG)
