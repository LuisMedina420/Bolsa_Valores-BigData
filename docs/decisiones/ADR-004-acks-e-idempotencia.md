# ADR-004 — `acks=all` + productor idempotente

Fecha: 2026-08-01 · Estado: aceptada · Implementa: `api/productor.py`

## Contexto

Pregunta 3 de la guía de investigación: *¿cómo garantiza Kafka que no se pierdan
eventos ante un pico o una caída?* La respuesta no es "Kafka lo hace solo" —
depende de cómo se configure el productor. Con los valores por defecto se pueden
perder mensajes y se pueden duplicar.

## Decisión

```python
"acks": "all",
"enable.idempotence": True,
"retries": 10,
"linger.ms": 5,
"batch.size": 262144,
"compression.type": "lz4",
```

### `acks=all`

El líder de la partición no confirma la escritura hasta que **todas las réplicas
en el conjunto ISR** (*in-sync replicas*) han escrito el mensaje. Con `acks=1`,
el líder confirma en cuanto escribe en su propio log; si muere antes de
replicar, ese mensaje desaparece y el productor cree que llegó. Con `acks=0` ni
siquiera se espera confirmación.

Para órdenes bursátiles la elección es clara: perder una orden falsea el balance
de forma permanente y silenciosa. Unos milisegundos más de latencia son un
precio menor.

### `enable.idempotence=True`

Kafka asigna al productor un PID y numera secuencialmente los mensajes por
partición. Si un reintento reenvía un mensaje ya escrito, el broker lo detecta
por el número de secuencia y lo descarta.

Sin esto, el escenario de pérdida se convierte en escenario de duplicación: el
productor envía, el broker escribe, la confirmación se pierde en la red, el
productor reintenta y el mensaje queda dos veces. Un duplicado infla el balance.

Activarlo fuerza además `max.in.flight.requests<=5` y `acks=all`, lo que
preserva el orden dentro de la partición incluso con reintentos.

## Alternativa descartada: `acks=1`

Es el valor recomendado cuando prima el throughput. Se descartó por el dominio:
una plataforma de trading que pierde órdenes no tiene arreglo posterior, porque
el evento perdido no deja rastro en ningún sitio desde el que reconstruirlo.

El coste real de la decisión es medible y está en `docs/pruebas_carga.md`.

## Alternativa descartada: transacciones de Kafka (exactly-once end-to-end)

Kafka soporta transacciones que abarcan consumo y producción. Se descartó por
dos razones: complican bastante el consumer, y **no cubren la escritura en
MongoDB**, que está fuera de la transacción. El exactly-once real se consigue
aquí por otra vía, más simple y más fácil de defender: at-least-once en Kafka +
índice único en `id_orden` en Mongo (ADR-006 y ADR-007).

## Sobre la replicación en esta demo

`acks=all` con **un solo broker** significa "espera a 1 réplica": la garantía es
real en cuanto a durabilidad en disco, pero **este cluster no sobrevive a la
caída del broker**. Es una limitación del entorno, no del diseño.

La configuración de producción sería:

```
replication.factor  = 3
min.insync.replicas = 2
acks                = all
```

Con eso el cluster tolera la caída de 1 broker sin perder datos ni parar la
escritura. Con `min.insync.replicas=2`, si quedan menos de 2 réplicas vivas el
broker **rechaza la escritura** en lugar de aceptarla sin garantía — falla
ruidosamente en vez de perder datos en silencio, que es lo correcto.

Esta distinción entre lo que está montado y lo que exigiría producción es
material directo para la pregunta 7 (escalabilidad, disponibilidad y coste): la
alta disponibilidad se paga en hardware, ×3 en almacenamiento y en tráfico de
red interno.

## Consecuencias

**A favor**

- Ni pérdida ni duplicación entre la API y el broker, y con contadores en
  `/api/salud` que lo demuestran con números en lugar de afirmarlo.

**En contra (aceptado)**

- Mayor latencia por orden en el envío individual: **44 órdenes/s** frente a
  **3 578/s** por lotes, 81× de diferencia (medido, ver `docs/bitacora.md`). Es
  el coste de `acks=all` + un `flush()` por mensaje, y es el argumento
  cuantitativo a favor del lote.
- La idempotencia solo cubre el tramo productor → broker. Si la API muere
  **antes** del `flush()`, esas órdenes se pierden y ninguna configuración de
  Kafka lo evita. Es el coste explícito del envío por lotes (ADR-005), y es
  importante no venderlo como resuelto cuando no lo está.
