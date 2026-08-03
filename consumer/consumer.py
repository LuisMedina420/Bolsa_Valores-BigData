"""Consumer de ingesta — la ruta caliente del pipeline.

Lee `ordenes-bolsa`, limpia, deduplica, persiste las órdenes crudas y mantiene
el balance de exposición actualizado de forma incremental.

Es el componente que garantiza que ningún evento se pierda. El job de Spark
(ruta fría) recalcula lo mismo por lotes y sirve para verificar que este no se
equivocó — ver ADR-010.

Decisiones implementadas aquí: ADR-006 (deduplicación) y ADR-007 (commit manual).
"""

from __future__ import annotations

import json
import os
import signal
import sys
import time
from collections import Counter, defaultdict

from confluent_kafka import Consumer, KafkaError, KafkaException
from pymongo import MongoClient, UpdateOne
from pymongo.errors import BulkWriteError

sys.path.insert(0, "/app")
from comun.esquema import MOTIVO_DUPLICADO, MOTIVO_JSON_INVALIDO, MOTIVOS, limpiar_orden

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "ordenes-bolsa")
GRUPO = os.getenv("GRUPO_CONSUMIDOR", "grupo-balance")
MONGO_URI = os.getenv("MONGO_URI", "mongodb://mongo:27017")
MONGO_BD = os.getenv("MONGO_BD", "bolsa")

# Tamaño del micro-lote. Es el parámetro que ajusta el compromiso entre
# latencia y throughput:
#   más grande → menos ida y vuelta a Mongo, pero el dashboard tarda más en
#                reflejar una orden
#   más chico  → el dashboard va casi en vivo, pero se satura Mongo en un pico
# 500 con 1 s de espera máxima: durante la demo el dashboard se mueve en ~1 s y
# un pico de 50 000 se drena en ~100 escrituras a Mongo en vez de 50 000.
TAM_LOTE = int(os.getenv("TAM_LOTE", "500"))
ESPERA_MAX_SEG = float(os.getenv("ESPERA_MAX_SEG", "1.0"))

_seguir = True


def _parar(signum, frame):
    """Apagado ordenado.

    Importante para la demo: al hacer `docker stop bolsa-consumer`, el consumer
    termina el lote en curso y comitea antes de morir, en lugar de dejar
    offsets a medias. Sin esto, la recuperación reprocesaría más de lo necesario
    (que sería correcto igualmente gracias al índice único, pero más sucio de
    explicar).
    """
    global _seguir
    print("\nSeñal de parada recibida; terminando el lote en curso...", flush=True)
    _seguir = False


signal.signal(signal.SIGTERM, _parar)
signal.signal(signal.SIGINT, _parar)


# ---------------------------------------------------------------------------
# Configuración del consumer
# ---------------------------------------------------------------------------

CONFIG = {
    "bootstrap.servers": BOOTSTRAP,
    "group.id": GRUPO,

    # Sin este topic previo, un consumer nuevo empezaría por el final y se
    # perdería todo lo ya publicado. `earliest` es lo que permite la demo de
    # "borra el consumer y míralo reconstruir el balance desde cero".
    "auto.offset.reset": "earliest",

    # --- LA decisión de este archivo (ADR-007) ---
    # Auto-commit desactivado. Con auto-commit, Kafka confirma el offset cada
    # 5 s haya o no terminado el procesamiento: si el consumer muere entre el
    # commit y la escritura en Mongo, esos mensajes se dan por procesados y se
    # pierden para siempre. Aquí el commit va DESPUÉS de que Mongo confirme.
    #
    # Eso da semántica at-least-once: ante un fallo se reprocesa, nunca se
    # pierde. Y el índice único sobre id_orden convierte ese at-least-once en
    # efectivamente-una-vez (ADR-006).
    #
    # El código de clase (PizzeriaApi) usa auto-commit; aquí se hace distinto a
    # propósito y hay que poder explicar por qué.
    "enable.auto.commit": False,

    # 45 s para declarar muerto a un consumer. Suficiente para que un lote
    # grande hacia Mongo no dispare un rebalanceo espurio en mitad del pico.
    "session.timeout.ms": 45000,
    "max.poll.interval.ms": 300000,
    "fetch.min.bytes": 1,
}


# ---------------------------------------------------------------------------
# Estado y métricas
# ---------------------------------------------------------------------------

metricas = Counter()
descartes = Counter()


def conectar_mongo():
    cliente = MongoClient(MONGO_URI, serverSelectionTimeoutMS=10000)
    cliente.admin.command("ping")
    return cliente[MONGO_BD]


# ---------------------------------------------------------------------------
# Procesamiento de un micro-lote
# ---------------------------------------------------------------------------

def procesar_lote(bd, mensajes: list) -> int:
    """Limpia, deduplica y agrega un lote de mensajes. Devuelve las aceptadas.

    Orden de las operaciones, y el orden importa:
      1. limpiar    → descarta lo irrecuperable, contando por categoría
      2. insertar   → el índice único revela cuáles eran duplicados
      3. agregar    → SOLO las que se insertaron de verdad suman al balance
      4. (el commit del offset lo hace quien llama, después de esto)

    El paso 3 depende del 2. Si se agregara antes de insertar, un duplicado
    sumaría al balance y luego fallaría la inserción: el balance quedaría
    inflado de forma permanente y silenciosa. Este orden es lo que hace que
    reprocesar sea seguro.
    """
    limpias = []

    # --- 1. Limpieza ---
    for msg in mensajes:
        try:
            bruto = json.loads(msg.value().decode("utf-8"))
        except (json.JSONDecodeError, UnicodeDecodeError):
            descartes[MOTIVO_JSON_INVALIDO] += 1
            continue

        orden, motivo = limpiar_orden(bruto)
        if orden is None:
            descartes[motivo] += 1
            continue
        limpias.append(orden)

    if not limpias:
        return 0

    # --- 2. Inserción con deduplicación por índice único ---
    # ordered=False: Mongo intenta TODAS las inserciones aunque algunas fallen.
    # Con ordered=True (por defecto) se detendría en el primer duplicado y
    # perdería el resto del lote — un duplicado tiraría 499 órdenes buenas.
    insertadas = limpias
    try:
        bd.ordenes_crudas.insert_many(limpias, ordered=False)
    except BulkWriteError as e:
        # Los errores 11000 son duplicados y son ESPERADOS: el generador los
        # inyecta a propósito y un reproceso tras un reinicio los produce.
        # Cualquier otro código sí es un fallo real.
        indices_fallidos = set()
        for err in e.details.get("writeErrors", []):
            if err.get("code") == 11000:
                descartes[MOTIVO_DUPLICADO] += 1
                indices_fallidos.add(err["index"])
            else:
                print(f"  ERROR de escritura no esperado: {err}", flush=True)
                indices_fallidos.add(err["index"])
        insertadas = [o for i, o in enumerate(limpias) if i not in indices_fallidos]

    if not insertadas:
        return 0

    # --- 3. Agregación del balance ---
    # Se agrupa EN MEMORIA por símbolo antes de tocar Mongo. Un lote de 500
    # órdenes se convierte en ~40 actualizaciones (una por acción) en lugar de
    # 500. A escala de pico, esa diferencia es la que decide si el consumer
    # sigue el ritmo de la ingesta o se queda atrás acumulando lag.
    por_symbol = defaultdict(lambda: {"compra": 0.0, "venta": 0.0, "n": 0})
    for o in insertadas:
        acc = por_symbol[o["symbol"]]
        if o["tipo"] == "COMPRA":
            acc["compra"] += o["monto"]
        else:
            acc["venta"] += o["monto"]
        acc["n"] += 1

    operaciones = []
    for symbol, acc in por_symbol.items():
        operaciones.append(UpdateOne(
            {"_id": symbol},
            # Update con PIPELINE de agregación (Mongo 4.2+), no con $inc suelto.
            # La ventaja: los campos derivados (exposicion_neta, volumen_total,
            # sesgo) se recalculan DENTRO de la misma operación atómica, a
            # partir de los totales ya actualizados.
            #
            # Con $inc por separado habría que leer, calcular y escribir en tres
            # pasos, y dos consumers concurrentes podrían intercalarse y dejar
            # los derivados incoherentes con los totales. Aquí es imposible:
            # Mongo garantiza atomicidad a nivel de documento.
            [
                {"$set": {
                    "total_compra": {"$round": [{"$add": [{"$ifNull": ["$total_compra", 0]}, acc["compra"]]}, 2]},
                    "total_venta":  {"$round": [{"$add": [{"$ifNull": ["$total_venta", 0]}, acc["venta"]]}, 2]},
                    "n_ordenes":    {"$add": [{"$ifNull": ["$n_ordenes", 0]}, acc["n"]]},
                    "actualizado":  "$$NOW",
                }},
                {"$set": {
                    "exposicion_neta": {"$round": [{"$subtract": ["$total_compra", "$total_venta"]}, 2]},
                    "volumen_total":   {"$round": [{"$add": ["$total_compra", "$total_venta"]}, 2]},
                }},
                {"$set": {
                    # sesgo = exposicion_neta / volumen_total, en [-1, +1].
                    # Normaliza por tamaño: sin él, el ranking lo dominarían
                    # siempre las acciones líquidas por volumen, no por
                    # desequilibrio, que es la pregunta de riesgo real.
                    "sesgo": {"$cond": [
                        {"$eq": ["$volumen_total", 0]},
                        0,
                        {"$round": [{"$divide": ["$exposicion_neta", "$volumen_total"]}, 4]},
                    ]},
                }},
            ],
            upsert=True,
        ))

    bd.balance_exposicion.bulk_write(operaciones, ordered=False)
    return len(insertadas)


def guardar_descartes(bd) -> None:
    """Persiste los contadores para que /api/salud los exponga.

    Vive en Mongo y no en memoria del consumer porque la API es otro proceso (y
    hay dos instancias). Un documento único con $inc: barato y atómico.
    """
    if not descartes:
        return
    bd.descartes.update_one(
        {"_id": "global"},
        {"$inc": {m: descartes[m] for m in MOTIVOS if descartes[m]}},
        upsert=True,
    )
    descartes.clear()


# ---------------------------------------------------------------------------
# Bucle principal
# ---------------------------------------------------------------------------

def main() -> None:
    print(f"Consumer arrancando · topic={TOPIC} grupo={GRUPO} lote={TAM_LOTE}", flush=True)

    bd = conectar_mongo()
    print(f"Mongo conectado: {MONGO_URI}", flush=True)

    consumer = Consumer(CONFIG)
    consumer.subscribe([TOPIC])

    buffer: list = []
    ultimo_vaciado = time.time()
    t_inicio = time.time()
    espera_topic = 0

    try:
        while _seguir:
            msg = consumer.poll(0.5)

            if msg is not None:
                if msg.error():
                    codigo = msg.error().code()
                    if codigo == KafkaError._PARTITION_EOF:
                        pass  # fin de partición: normal, no es un fallo
                    elif codigo == KafkaError.UNKNOWN_TOPIC_OR_PART:
                        # El topic aún no existe. Ocurre si el consumer arranca
                        # antes que `crear-topic`. NO es fatal: se espera y se
                        # reintenta, porque el topic va a aparecer en segundos.
                        #
                        # El compose ya ordena el arranque con
                        # `service_completed_successfully`, pero esto cubre el
                        # otro caso: que alguien borre y recree el topic con el
                        # consumer vivo. Reventar ahí sería perder el servicio
                        # por algo perfectamente recuperable.
                        espera_topic += 1
                        if espera_topic % 10 == 1:
                            print(f"  topic '{TOPIC}' aún no disponible; esperando...", flush=True)
                        time.sleep(1)
                    else:
                        raise KafkaException(msg.error())
                else:
                    if espera_topic:
                        print(f"  topic '{TOPIC}' disponible; consumiendo.", flush=True)
                        espera_topic = 0
                    buffer.append(msg)

            # Se vacía por tamaño O por tiempo. Sin el disparo por tiempo, una
            # sola orden enviada a mano durante la demo se quedaría esperando a
            # que llegaran 499 más y el dashboard no reaccionaría.
            vencido = (time.time() - ultimo_vaciado) >= ESPERA_MAX_SEG
            if buffer and (len(buffer) >= TAM_LOTE or vencido):
                aceptadas = procesar_lote(bd, buffer)
                guardar_descartes(bd)

                # --- EL COMMIT VA AQUÍ, y no antes ---
                # Mongo ya confirmó. Si el proceso muriera un instante antes de
                # esta línea, al reiniciar se reprocesaría este lote: las
                # órdenes ya insertadas chocarían con el índice único y no se
                # contarían dos veces. Ningún evento perdido, ninguno duplicado.
                consumer.commit(asynchronous=False)

                metricas["mensajes"] += len(buffer)
                metricas["aceptadas"] += aceptadas
                metricas["lotes"] += 1
                buffer = []
                ultimo_vaciado = time.time()

                if metricas["lotes"] % 20 == 0:
                    transcurrido = time.time() - t_inicio
                    tasa = metricas["mensajes"] / transcurrido if transcurrido else 0
                    print(
                        f"  {metricas['mensajes']:,} mensajes · "
                        f"{metricas['aceptadas']:,} aceptadas · "
                        f"{metricas['mensajes'] - metricas['aceptadas']:,} descartadas · "
                        f"{tasa:,.0f} msg/s",
                        flush=True,
                    )

    except Exception as exc:
        print(f"ERROR fatal en el consumer: {type(exc).__name__}: {exc}", flush=True)
        raise
    finally:
        # Último lote antes de cerrar: nada se queda en el buffer sin comitear.
        if buffer:
            procesar_lote(bd, buffer)
            guardar_descartes(bd)
            consumer.commit(asynchronous=False)
        consumer.close()
        print(
            f"Consumer detenido. Total: {metricas['mensajes']:,} mensajes, "
            f"{metricas['aceptadas']:,} aceptadas.",
            flush=True,
        )


if __name__ == "__main__":
    main()
