"""Productor Kafka.

Aquí viven las dos decisiones que responden a la pregunta de la consigna "¿cómo
garantiza Kafka que no se pierdan eventos?" y a la de "individual vs. lote".
Ver ADR-002 y ADR-004.
"""

from __future__ import annotations

import json
import os
import threading
from typing import Iterable, Optional

from confluent_kafka import KafkaException, Producer

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:29092")
TOPIC = os.getenv("KAFKA_TOPIC", "ordenes-bolsa")


# ---------------------------------------------------------------------------
# Contadores de entrega
# ---------------------------------------------------------------------------
# El callback de entrega es la única prueba real de que un mensaje llegó al
# broker. `producer.produce()` solo encola en memoria: si el proceso muere antes
# del flush, esos mensajes no existieron nunca. Contar confirmaciones y errores
# por separado permite afirmar en la defensa "0 fallos de entrega en 50 000",
# con un número medido en vez de una suposición.

_lock = threading.Lock()
_contadores = {"confirmadas": 0, "fallidas": 0}
_ultimo_error: Optional[str] = None


def _al_entregar(err, msg) -> None:
    global _ultimo_error
    with _lock:
        if err is not None:
            _contadores["fallidas"] += 1
            _ultimo_error = str(err)
        else:
            _contadores["confirmadas"] += 1


def contadores() -> dict:
    with _lock:
        return {**_contadores, "ultimo_error": _ultimo_error}


# ---------------------------------------------------------------------------
# Configuración del productor
# ---------------------------------------------------------------------------

_CONFIG = {
    "bootstrap.servers": BOOTSTRAP,
    "client.id": os.getenv("INSTANCIA", "api"),

    # --- Durabilidad -------------------------------------------------------
    # acks=all: el líder no confirma hasta que todas las réplicas en ISR
    # escribieron el mensaje. Con acks=1 el líder confirma solo, y si muere
    # antes de replicar, ese mensaje se pierde en silencio.
    # Se paga en latencia. Para órdenes bursátiles el intercambio es obvio:
    # perder una orden es peor que tardar unos milisegundos más.
    "acks": "all",

    # Productor idempotente: Kafka asigna un PID + número de secuencia por
    # partición y descarta reenvíos repetidos. Sin esto, un reintento tras un
    # timeout de red duplica el mensaje — y un duplicado infla el balance.
    # Fuerza además max.in.flight<=5 y retries altos.
    "enable.idempotence": True,

    "retries": 10,
    "retry.backoff.ms": 100,
    "delivery.timeout.ms": 120000,

    # --- Rendimiento -------------------------------------------------------
    # linger.ms=5: el productor espera 5 ms antes de enviar, para agrupar
    # mensajes en un mismo batch. ESTA es la razón medible de que el envío por
    # lotes sea mucho más rápido que el individual: un lote de 50 000 órdenes
    # viaja en unos pocos cientos de peticiones al broker en vez de 50 000.
    # Con linger.ms=0 cada mensaje sale solo y el coste de red domina.
    "linger.ms": 5,
    "batch.size": 262144,          # 256 KB por batch
    "compression.type": "lz4",     # menos bytes por la red; CPU es lo que sobra

    # Cola interna dimensionada para el pico de 50 000 sin que produce() falle
    # con BufferError. Aun así el código lo maneja abajo, por si se sube el pico.
    "queue.buffering.max.messages": 200000,
    "queue.buffering.max.kbytes": 1048576,
}

_productor: Optional[Producer] = None


def obtener_productor() -> Producer:
    """Productor único por proceso.

    Un Producer es thread-safe y mantiene sus propias conexiones y su cola
    interna. Crear uno por petición destruiría el batching (cada uno con su cola
    de un solo mensaje) y abriría una conexión TCP nueva cada vez.
    """
    global _productor
    if _productor is None:
        _productor = Producer(_CONFIG)
    return _productor


# ---------------------------------------------------------------------------
# Publicación
# ---------------------------------------------------------------------------

def _encolar(prod: Producer, orden: dict) -> None:
    """Encola una orden. La clave es el symbol (ADR-002).

    La key determina la partición: hash(symbol) % n_particiones. Consecuencia
    directa: todas las órdenes de AAPL caen siempre en la misma partición, y
    dentro de una partición Kafka garantiza el orden. Por eso el balance de una
    acción se puede calcular incrementalmente sin miedo a que las órdenes lleguen
    desordenadas.

    Si la key fuera id_orden (único por mensaje), las órdenes de una misma acción
    se repartirían entre las 3 particiones y se perdería esa garantía.

    `symbol` puede faltar en las órdenes sucias: en ese caso se usa key=None y
    Kafka reparte round-robin. La orden se publica igual y el consumer la
    descartará contándola — que es justo lo que se quiere medir.
    """
    symbol = orden.get("symbol")
    clave = symbol.encode("utf-8") if isinstance(symbol, str) and symbol else None
    valor = json.dumps(orden, ensure_ascii=False).encode("utf-8")

    try:
        prod.produce(TOPIC, key=clave, value=valor, callback=_al_entregar)
    except BufferError:
        # La cola interna está llena: el productor va más rápido que el broker.
        # poll() drena confirmaciones pendientes y libera espacio. Esto es
        # backpressure — la alternativa sería descartar la orden, y descartar
        # órdenes por presión propia es exactamente el fallo que hay que evitar.
        prod.poll(1.0)
        prod.produce(TOPIC, key=clave, value=valor, callback=_al_entregar)


def publicar_una(orden: dict) -> dict:
    """Publica una orden y espera confirmación.

    flush() por mensaje: la vía LENTA, a propósito. Es la ruta del envío
    individual y sirve de línea base contra la que comparar el lote.
    """
    prod = obtener_productor()
    _encolar(prod, orden)
    pendientes = prod.flush(10.0)
    if pendientes > 0:
        raise KafkaException(f"{pendientes} mensajes sin confirmar tras 10 s")
    return {"publicadas": 1, "topic": TOPIC}


def publicar_lote(ordenes: Iterable[dict]) -> dict:
    """Publica muchas órdenes con UN SOLO flush al final.

    Esta es la diferencia de rendimiento entre individual y lote, y es la
    respuesta a la pregunta 1 de la guía de investigación:

      - individual: encolar → flush → esperar confirmación → siguiente.
        Cada orden paga una ida y vuelta completa al broker.
      - lote: encolar las N → un único flush.
        linger.ms y batch.size agrupan miles de órdenes en pocas peticiones y
        el coste de red se amortiza.

    El coste: entre el produce() y el flush() las órdenes viven solo en la
    memoria del proceso. Si la API muere en ese hueco, se pierden. Es un
    intercambio consciente de durabilidad por rendimiento, y hay que poder
    decirlo así en la defensa.
    """
    prod = obtener_productor()

    n = 0
    for orden in ordenes:
        _encolar(prod, orden)
        n += 1
        # poll(0) sin bloquear cada 10 000: dispara los callbacks acumulados para
        # que los contadores no se queden atrasados durante un lote muy grande.
        if n % 10000 == 0:
            prod.poll(0)

    pendientes = prod.flush(120.0)
    return {"publicadas": n, "sin_confirmar": pendientes, "topic": TOPIC}
