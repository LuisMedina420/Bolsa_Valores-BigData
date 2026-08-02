"""Job de Spark — la ruta fría: reproceso por lotes y reconciliación.

Lee el topic COMPLETO desde el offset 0, recalcula el balance de exposición
desde cero y lo compara con el que mantiene el consumer incremental.

¿Por qué calcular dos veces lo mismo? No es redundancia (ADR-010):

  · El consumer es rápido pero frágil. Mantiene el balance sumando deltas. Si
    alguna vez procesó mal un lote, el error queda incorporado para siempre:
    no hay forma de detectarlo mirando solo su resultado.
  · Spark es lento pero autoritativo. Parte del log completo, que es la fuente
    de verdad, y no arrastra ningún estado previo.

La comparación entre ambos es el control de calidad. Si coinciden, la
consistencia está demostrada, no afirmada. Es una lambda architecture en
miniatura: capa de velocidad + capa de lotes.

Uso:
    docker compose run --rm spark
"""

from __future__ import annotations

import os
import sys
from datetime import datetime, timezone

from pymongo import MongoClient
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType, DoubleType, StringType, StructField, StructType,
)

sys.path.insert(0, "/app")
from comun.esquema import limpiar_orden

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "ordenes-bolsa")
MONGO_URI = os.getenv("MONGO_URI", "mongodb://mongo:27017")
MONGO_BD = os.getenv("MONGO_BD", "bolsa")

# Esquema explícito para la salida de la UDF. Spark necesita conocer los tipos
# de antemano: no puede inferirlos de una función Python, y sin esquema la UDF
# devolvería todo como cadena.
ESQUEMA_ORDEN = StructType([
    StructField("id_orden", StringType()),
    StructField("symbol", StringType()),
    StructField("id_inversor", StringType()),
    StructField("tipo", StringType()),
    StructField("cantidad", DoubleType()),
    StructField("precio", DoubleType()),
    StructField("monto", DoubleType()),
    StructField("moneda", StringType()),
    StructField("timestamp", StringType()),
    StructField("origen", StringType()),
    StructField("timestamp_corregido", BooleanType()),
])


def _limpiar_json(texto: str):
    """UDF: aplica LA MISMA `limpiar_orden()` que usa el consumer.

    Esta es la decisión que hace significativa la reconciliación. Reescribir las
    reglas de limpieza en Spark SQL sería bastante más rápido (una UDF de Python
    serializa cada fila entre la JVM y un intérprete Python), pero entonces la
    comparación mediría la diferencia entre mis dos implementaciones en lugar de
    detectar eventos perdidos. Se paga rendimiento a cambio de que el resultado
    signifique algo.

    Es también la razón práctica de haber elegido Python para todo el stack
    (ADR-011): con .NET en el consumer, esta función tendría que existir dos
    veces y coincidir exactamente.
    """
    import json
    try:
        bruto = json.loads(texto)
    except Exception:
        return None
    limpia, _motivo = limpiar_orden(bruto)
    if limpia is None:
        return None
    limpia.pop("ingerido_en", None)   # no forma parte del esquema de salida
    return limpia


def main() -> None:
    print("=" * 70)
    print("JOB DE SPARK — reproceso por lotes del balance de exposición")
    print("=" * 70)

    spark = (
        SparkSession.builder
        .appName("balance-exposicion-lotes")
        # local[*] usa todos los núcleos disponibles como hilos de ejecución.
        # Es un cluster de una sola máquina, y conviene decirlo así: demuestra
        # el MODELO de ejecución distribuida (particiones procesadas en
        # paralelo, agregación por reducción), no una granja de servidores.
        # Pasar a un cluster real es cambiar esta línea por
        # .master("spark://spark-master:7077") — el código no cambia.
        .master(os.getenv("SPARK_MASTER", "local[*]"))
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    # -----------------------------------------------------------------------
    # 1. Leer el topic completo, en modo LOTE (no streaming)
    # -----------------------------------------------------------------------
    # startingOffsets=earliest + endingOffsets=latest: se lee desde el principio
    # del log hasta el final actual, y el job termina. Esa es la diferencia
    # entre la capa de lotes y la de velocidad: aquí no hay estado previo, se
    # recalcula todo desde la fuente de verdad.
    #
    # Spark crea una partición de lectura POR PARTICIÓN DE KAFKA: con 3
    # particiones, tres tareas leen en paralelo. Es literalmente "procesar
    # cerca del dato": cada tarea trabaja con su trozo sin traerlo al driver.
    print(f"\nLeyendo topic '{TOPIC}' completo desde {BOOTSTRAP}...")
    crudo = (
        spark.read
        .format("kafka")
        .option("kafka.bootstrap.servers", BOOTSTRAP)
        .option("subscribe", TOPIC)
        .option("startingOffsets", "earliest")
        .option("endingOffsets", "latest")
        .load()
    )

    total_mensajes = crudo.count()
    print(f"Mensajes leídos del topic: {total_mensajes:,}".replace(",", " "))
    if total_mensajes == 0:
        print("\nEl topic está vacío. Genera órdenes primero desde /generador/.")
        spark.stop()
        return

    # -----------------------------------------------------------------------
    # 2. Limpiar
    # -----------------------------------------------------------------------
    udf_limpiar = F.udf(_limpiar_json, ESQUEMA_ORDEN)

    limpio = (
        crudo
        .select(F.col("value").cast("string").alias("json"))
        .select(udf_limpiar(F.col("json")).alias("o"))
        .filter(F.col("o").isNotNull())
        .select("o.*")
    )

    # -----------------------------------------------------------------------
    # 3. Deduplicar
    # -----------------------------------------------------------------------
    # Equivalente en Spark del índice único de Mongo (ADR-006). Es la razón por
    # la que este job puede reprocesar el topic entero cuantas veces haga falta
    # sin inflar el balance: el reproceso es idempotente.
    #
    # dropDuplicates provoca un shuffle por id_orden — es la operación más cara
    # del job y hay que saber señalarla si preguntan por el rendimiento.
    sin_duplicados = limpio.dropDuplicates(["id_orden"])

    n_limpias = sin_duplicados.count()
    print(f"Órdenes válidas y únicas:  {n_limpias:,}".replace(",", " "))
    print(f"Descartadas o duplicadas:  {total_mensajes - n_limpias:,}".replace(",", " "))

    # -----------------------------------------------------------------------
    # 4. Agregar — el map-reduce propiamente dicho
    # -----------------------------------------------------------------------
    # Esto es MapReduce: el `map` clasifica cada orden por (symbol, tipo) y el
    # `reduce` suma los montos por grupo. Cada ejecutor agrega localmente su
    # partición y solo se transmiten por la red los resultados parciales, no
    # los datos. Con millones de órdenes, mover 40 sumas parciales en vez de
    # 40 millones de filas es toda la diferencia.
    balance = (
        sin_duplicados
        .groupBy("symbol")
        .agg(
            F.sum(F.when(F.col("tipo") == "COMPRA", F.col("monto")).otherwise(0.0)).alias("total_compra"),
            F.sum(F.when(F.col("tipo") == "VENTA", F.col("monto")).otherwise(0.0)).alias("total_venta"),
            F.count("*").alias("n_ordenes"),
        )
        .withColumn("exposicion_neta", F.round(F.col("total_compra") - F.col("total_venta"), 2))
        .withColumn("volumen_total", F.round(F.col("total_compra") + F.col("total_venta"), 2))
        .withColumn("total_compra", F.round(F.col("total_compra"), 2))
        .withColumn("total_venta", F.round(F.col("total_venta"), 2))
        .withColumn(
            "sesgo",
            F.when(F.col("volumen_total") == 0, F.lit(0.0))
             .otherwise(F.round(F.col("exposicion_neta") / F.col("volumen_total"), 4)),
        )
        .orderBy(F.abs(F.col("exposicion_neta")).desc())
    )

    filas = balance.collect()

    print(f"\nBalance calculado para {len(filas)} acciones.")
    print("\nTop 10 por exposición absoluta:")
    print(f"  {'ACCIÓN':<8} {'COMPRAS':>16} {'VENTAS':>16} {'NETA':>16} {'SESGO':>8}")
    for f in filas[:10]:
        print(f"  {f['symbol']:<8} {f['total_compra']:>16,.0f} {f['total_venta']:>16,.0f} "
              f"{f['exposicion_neta']:>16,.0f} {f['sesgo']:>8.3f}".replace(",", " "))

    # -----------------------------------------------------------------------
    # 5. Escribir en Mongo
    # -----------------------------------------------------------------------
    # Se recogen las ~40 filas en el driver y se escriben con pymongo, en lugar
    # de usar el conector mongo-spark.
    #
    # Es deliberado: el resultado son 40 documentos. Un escritor distribuido
    # para 40 filas no aporta paralelismo real y sí añade un jar más que
    # descargar, versionar y depurar. `collect()` sobre un resultado agregado y
    # acotado es correcto; sería un error sobre los datos crudos.
    cliente = MongoClient(MONGO_URI, serverSelectionTimeoutMS=10000)
    bd = cliente[MONGO_BD]
    ahora = datetime.now(timezone.utc)

    bd.balance_batch.delete_many({})
    if filas:
        bd.balance_batch.insert_many([
            {
                "_id": f["symbol"],
                "total_compra": f["total_compra"],
                "total_venta": f["total_venta"],
                "n_ordenes": f["n_ordenes"],
                "exposicion_neta": f["exposicion_neta"],
                "volumen_total": f["volumen_total"],
                "sesgo": f["sesgo"],
                "calculado_en": ahora,
            }
            for f in filas
        ])
    print(f"\nEscritas {len(filas)} acciones en 'balance_batch'.")

    # -----------------------------------------------------------------------
    # 6. RECONCILIACIÓN — el verdadero motivo de este job
    # -----------------------------------------------------------------------
    reconciliar(bd, filas, total_mensajes, n_limpias, ahora)

    spark.stop()


def reconciliar(bd, filas_spark, total_mensajes, n_limpias, ahora) -> None:
    """Compara el balance incremental (consumer) con el de lotes (Spark).

    Una diferencia distinta de cero no es un fallo del job: es un HALLAZGO, y
    señala una de tres cosas concretas.
    """
    print("\n" + "=" * 70)
    print("RECONCILIACIÓN — consumer incremental vs. Spark por lotes")
    print("=" * 70)

    incremental = {d["_id"]: d for d in bd.balance_exposicion.find()}
    por_spark = {f["symbol"]: f for f in filas_spark}

    todos = sorted(set(incremental) | set(por_spark))
    diferencias = []
    max_dif_rel = 0.0

    for symbol in todos:
        inc = incremental.get(symbol)
        spk = por_spark.get(symbol)
        v_inc = inc.get("exposicion_neta", 0) if inc else 0
        v_spk = spk["exposicion_neta"] if spk else 0
        dif = round(v_inc - v_spk, 2)

        # Tolerancia de 0.01: ambos caminos redondean en momentos distintos y
        # una diferencia de céntimos es aritmética de coma flotante, no pérdida
        # de datos. Confundir ambas cosas llevaría a perseguir un fantasma.
        if abs(dif) > 0.01:
            base = max(abs(v_spk), 1)
            max_dif_rel = max(max_dif_rel, abs(dif) / base)
            diferencias.append({
                "symbol": symbol,
                "incremental": v_inc,
                "spark": v_spk,
                "diferencia": dif,
                "solo_en": None if (inc and spk) else ("incremental" if inc else "spark"),
            })

    n_inc = sum(d.get("n_ordenes", 0) for d in incremental.values())
    n_spk = sum(f["n_ordenes"] for f in filas_spark)

    print(f"\n  Acciones en el balance incremental : {len(incremental)}")
    print(f"  Acciones en el balance de Spark    : {len(por_spark)}")
    print(f"  Órdenes contadas por el consumer   : {n_inc:,}".replace(",", " "))
    print(f"  Órdenes contadas por Spark         : {n_spk:,}".replace(",", " "))
    print(f"  Diferencia en el conteo            : {n_inc - n_spk:,}".replace(",", " "))

    if not diferencias:
        print("\n  ✓ COINCIDEN. Las dos rutas de cálculo dan el mismo balance.")
        print("    La consistencia queda demostrada, no supuesta.")
    else:
        print(f"\n  ⚠ {len(diferencias)} acciones con diferencia "
              f"(desviación relativa máxima: {max_dif_rel:.4%}):\n")
        print(f"    {'ACCIÓN':<8} {'INCREMENTAL':>16} {'SPARK':>16} {'DIFERENCIA':>16}")
        for d in sorted(diferencias, key=lambda x: -abs(x["diferencia"]))[:15]:
            print(f"    {d['symbol']:<8} {d['incremental']:>16,.0f} {d['spark']:>16,.0f} "
                  f"{d['diferencia']:>16,.0f}".replace(",", " "))

        print("""
    Cómo interpretar una diferencia (por orden de probabilidad):

    1. El consumer va por detrás. Es lo más común y NO es un error: Spark leyó
       hasta el final del log y el consumer aún está drenando su lag. Se
       comprueba con `kafka-consumer-groups --describe` y se resuelve
       esperando unos segundos y relanzando este job.

    2. El consumer perdió eventos. Sería un fallo real: implicaría que comiteó
       offsets sin escribir en Mongo. El commit manual posterior a la escritura
       (ADR-007) está diseñado justo para que esto no pueda pasar.

    3. Kafka expiró mensajes. La retención es de 24 h: si el topic ya descartó
       mensajes antiguos, Spark los cuenta de menos y el consumer de más. En
       ese caso el número autoritativo es el del CONSUMER, no el de Spark.
       Conviene tener claro este caso: es el único en que la capa de lotes se
       equivoca y la de velocidad acierta.
""")

    bd.reconciliaciones.insert_one({
        "ejecutado_en": ahora,
        "mensajes_en_topic": total_mensajes,
        "ordenes_validas_unicas": n_limpias,
        "acciones_incremental": len(incremental),
        "acciones_spark": len(por_spark),
        "ordenes_incremental": n_inc,
        "ordenes_spark": n_spk,
        "n_diferencias": len(diferencias),
        "diferencias": diferencias[:50],
        "coinciden": not diferencias,
    })
    print("  Resultado guardado en la colección 'reconciliaciones'.")


if __name__ == "__main__":
    main()
