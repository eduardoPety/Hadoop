import argparse

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import LongType, StringType, StructField, StructType


TOPICO = "bicing_saturacion_eduardoPety"
BASE = "/tmp/bicing_saturacion_eduardoPety"
EVENTOS = BASE + "/eventos"
CHECKPOINT = BASE + "/checkpoint"
SALIDA = BASE + "/indicadores"

ESQUEMA = StructType([
    StructField("station_id", StringType()),
    StructField("num_bikes_available", LongType()),
    StructField("num_docks_available", LongType()),
    StructField("last_reported", LongType()),
])


def ejecutar_stream(spark):
    mensajes = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", "kafka:9092")
        .option("subscribe", TOPICO)
        .option("startingOffsets", "earliest")
        .load()
    )
    eventos = mensajes.select(
        F.from_json(F.col("value").cast("string"), ESQUEMA).alias("evento")
    ).select("evento.*")

    consulta = (
        eventos.writeStream.format("json")
        .outputMode("append")
        .option("path", EVENTOS)
        .option("checkpointLocation", CHECKPOINT)
        .trigger(processingTime="10 seconds")
        .start()
    )

    print("STREAM activo: {} -> {}".format(TOPICO, EVENTOS), flush=True)
    ultimo_lote = None
    try:
        while not consulta.awaitTermination(5):
            progreso = consulta.lastProgress
            if progreso and progreso["batchId"] != ultimo_lote:
                ultimo_lote = progreso["batchId"]
                print(
                    "STREAM | {} | Lote {} | Eventos leídos: {}".format(
                        progreso["timestamp"], ultimo_lote, progreso["numInputRows"]
                    ),
                    flush=True,
                )
    except KeyboardInterrupt:
        consulta.stop()


def calcular_indicadores(spark):
    eventos = spark.read.schema(ESQUEMA).json(EVENTOS)
    validos = eventos.filter(
        F.col("station_id").isNotNull()
        & F.col("last_reported").isNotNull()
        & (F.col("num_docks_available") >= 0)
    )
    orden = Window.partitionBy("station_id").orderBy(
        F.col("last_reported").desc(),
        F.col("num_docks_available").asc(),
        F.col("num_bikes_available").asc(),
    )
    ultimos = validos.withColumn("orden", F.row_number().over(orden)).filter("orden = 1")

    conteos = ultimos.agg(
        F.count("*").alias("total_estaciones"),
        F.count(F.when(F.col("num_docks_available") == 0, 1))
        .alias("estaciones_sin_espacios_libres"),
        F.count(F.when(F.col("num_docks_available") > 0, 1))
        .alias("estaciones_con_espacios_libres"),
    )
    total = F.col("total_estaciones")
    sin_espacios = F.col("estaciones_sin_espacios_libres")
    porcentaje = F.when(
        total > 0, F.round(100.0 * sin_espacios / total, 2)
    )
    resultado = conteos.select(
        F.date_format(F.current_timestamp(), "yyyy-MM-dd'T'HH:mm:ss'Z'")
        .alias("fecha_calculo"),
        "total_estaciones",
        "estaciones_sin_espacios_libres",
        "estaciones_con_espacios_libres",
        porcentaje.alias("porcentaje_estaciones_sin_espacios_libres"),
    ).cache()

    if resultado.first()["total_estaciones"] == 0:
        resultado = resultado.withColumn(
            "porcentaje_estaciones_sin_espacios_libres", F.lit("Sin datos")
        )

    print("BATCH | Indicadores Forma C | Bicing Barcelona", flush=True)
    resultado.show(truncate=False, vertical=True)
    resultado.coalesce(1).write.json(SALIDA)
    print("JSON generado en {}".format(SALIDA), flush=True)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("modo", choices=["stream", "indicadores"])
    args = parser.parse_args()

    spark = SparkSession.builder.appName("Bicing Forma C").getOrCreate()
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    spark.sparkContext.setLogLevel("WARN")
    try:
        if args.modo == "stream":
            ejecutar_stream(spark)
        else:
            calcular_indicadores(spark)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
