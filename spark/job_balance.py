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
from datetime import datetime, timezone

from pymongo import MongoClient
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "ordenes-bolsa")
MONGO_URI = os.getenv("MONGO_URI", "mongodb://mongo:27017")
MONGO_BD = os.getenv("MONGO_BD", "bolsa")

# ---------------------------------------------------------------------------
# Esquema de lectura: TODO como texto, a propósito.
# ---------------------------------------------------------------------------
# `from_json` con un campo declarado como Double descarta la fila entera si el
# valor no es numérico. Leyendo todo como texto y casteando después, un
# precio="189.42" (que el generador inyecta a propósito) se recupera, y un
# cantidad="" se convierte en null y se filtra de forma controlada. Es el
# equivalente declarativo de la conversión tolerante de `comun/esquema.py`.
ESQUEMA_CRUDO = StructType([
    StructField("id_orden", StringType()),
    StructField("symbol", StringType()),
    StructField("id_inversor", StringType()),
    StructField("tipo", StringType()),
    StructField("cantidad", StringType()),
    StructField("precio", StringType()),
    StructField("monto", StringType()),
    StructField("moneda", StringType()),
    StructField("timestamp", StringType()),
    StructField("origen", StringType()),
])


def limpiar_nativo(df):
    """Aplica las reglas de `comun.esquema.limpiar_orden()` con Spark SQL nativo.

    HISTORIA DE ESTA FUNCIÓN — importante para la defensa:

    La primera versión usaba una UDF de Python que llamaba directamente a
    `limpiar_orden()`, para garantizar que consumer y Spark aplicaran
    literalmente el mismo código (ver ADR-010). Era la decisión correcta sobre
    el papel y falló en la práctica: Spark lanza un proceso Python por tarea
    para ejecutar una UDF, y esos procesos murieron durante el shuffle:

        ERROR PythonUDFRunner: Python worker exited unexpectedly (crashed)
        java.net.SocketException: Connection reset

    Una UDF de Python obliga a serializar cada fila entre la JVM y un intérprete
    Python y a mantener ambos procesos vivos por tarea. Con Spark SQL nativo el
    trabajo ocurre entero dentro de la JVM: ni serialización, ni procesos
    Python, ni esta clase de fallo. Además es varios órdenes de magnitud más
    rápido.

    COSTE ASUMIDO, y hay que decirlo sin adornos: las reglas de limpieza existen
    ahora DOS VECES —aquí y en `comun/esquema.py`— y podrían divergir. La
    reconciliación sigue siendo útil (una divergencia aparecería como
    diferencia, que es justo lo que se quiere detectar), pero ya no compara
    "dos rutas del mismo código" sino "dos implementaciones de las mismas
    reglas". Las reglas se enumeran abajo, una por una, para que la
    correspondencia sea auditable.
    """
    return (
        df
        # Regla 0: JSON ilegible → from_json devuelve null y la fila se cae.
        .select(F.from_json(F.col("json"), ESQUEMA_CRUDO).alias("o"))
        .filter(F.col("o").isNotNull())
        .select(
            # Normalización: trim + upper, igual que limpiar_orden()
            F.trim(F.col("o.id_orden")).alias("id_orden"),
            F.upper(F.trim(F.col("o.symbol"))).alias("symbol"),
            F.upper(F.trim(F.col("o.tipo"))).alias("tipo"),
            # Conversión tolerante: cast devuelve null si no es numérico,
            # en vez de lanzar. Equivale a _a_numero().
            F.col("o.cantidad").cast("double").alias("cantidad"),
            F.col("o.precio").cast("double").alias("precio"),
            F.col("o.monto").cast("double").alias("monto_declarado"),
            F.coalesce(F.col("o.id_inversor"), F.lit("DESCONOCIDO")).alias("id_inversor"),
            F.coalesce(F.col("o.origen"), F.lit("desconocido")).alias("origen"),
            F.col("o.timestamp").alias("timestamp"),
        )
        # Reglas de descarte, en el mismo orden que limpiar_orden():
        .filter(F.col("symbol").isNotNull() & (F.col("symbol") != ""))       # sin_symbol
        .filter(F.col("id_orden").isNotNull() & (F.col("id_orden") != ""))   # sin_id_orden
        .filter(F.col("tipo").isin("COMPRA", "VENTA"))                       # tipo_invalido
        .filter(F.col("cantidad").isNotNull() & (F.col("cantidad") > 0))     # cantidad_invalida
        .filter(F.col("precio").isNotNull() & (F.col("precio") > 0))         # precio_invalido
        # Recálculo del monto: si falta o no cuadra con cantidad × precio, se
        # recalcula. Misma tolerancia de 0.01 que en el consumer.
        .withColumn("calculado", F.round(F.col("cantidad") * F.col("precio"), 2))
        .withColumn(
            "monto",
            F.when(
                F.col("monto_declarado").isNull()
                | (F.abs(F.col("monto_declarado") - F.col("calculado")) > 0.01),
                F.col("calculado"),
            ).otherwise(F.col("monto_declarado")),
        )
        .drop("monto_declarado", "calculado")
    )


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
    # 2. Limpiar — Spark SQL nativo, sin UDF de Python (ver limpiar_nativo)
    # -----------------------------------------------------------------------
    limpio = limpiar_nativo(crudo.select(F.col("value").cast("string").alias("json")))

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
