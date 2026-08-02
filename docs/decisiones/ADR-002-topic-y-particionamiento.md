# ADR-002 — Un topic particionado por `symbol`

Fecha: 2026-08-01 · Estado: aceptada
Implementa: `scripts/crear-topic.sh`, `api/productor.py`

## Contexto

Hay que decidir dos cosas a la vez: cuántos topics y cómo repartir los mensajes
entre particiones. Ambas afectan al paralelismo del consumo y a las garantías de
orden, y ninguna se puede cambiar sin coste una vez que hay datos en el log.

## Decisión

**Un solo topic `ordenes-bolsa`, con 3 particiones, y `symbol` como clave del
mensaje.**

La clave determina la partición: `hash(symbol) % 3`. La consecuencia es la que
importa: **todas las órdenes de AAPL caen siempre en la misma partición**, y
Kafka garantiza el orden dentro de una partición. Por eso el consumer puede
mantener el balance de una acción de forma incremental, sumando en el orden en
que llegan, sin riesgo de aplicar una venta antes que la compra que la precede.

3 particiones porque es el límite de paralelismo útil: un grupo de consumidores
no puede tener más miembros activos que particiones. Con 3, el sistema escala a
3 consumers antes de topar; el cuarto se quedaría inactivo. Es también un número
que cabe cómodo en una laptop.

## Alternativa descartada: un topic por acción

Con ~40 acciones serían 40 topics. Se descartó:

- Cada topic tiene coste fijo en el broker (metadatos, ficheros, hilos de
  replicación). 40 topics × N particiones se multiplica rápido.
- Añadir una acción nueva exigiría crear un topic y reconfigurar los consumers.
  Con un topic particionado, una acción nueva simplemente empieza a aparecer.
- El consumo se complica: un consumer suscrito a 40 topics contra uno suscrito a
  uno solo.

El único beneficio real —aislar el tráfico de una acción— no lo necesita este
sistema.

## Alternativa descartada: `id_orden` como clave

Sería el reflejo natural de "cada mensaje es único". Se descartó porque destruye
la garantía que hace posible todo el diseño: con `id_orden` como clave, las
órdenes de AAPL se repartirían uniformemente entre las 3 particiones y llegarían
al consumer en orden arbitrario. El balance incremental dejaría de ser fiable.

## Alternativa descartada: sin clave (round-robin)

Mismo problema que la anterior, con la ventaja de un reparto perfectamente
uniforme. Se descartó por la misma razón: el reparto uniforme no vale la pérdida
de orden por acción.

## Consecuencias

**A favor**

- Orden garantizado por acción, que es la única granularidad de orden que este
  dominio necesita.
- El paralelismo se ajusta cambiando particiones, sin tocar código.

**En contra (aceptado)**

- **Reparto desigual entre particiones.** Como el generador es Pareto (ADR-003),
  la partición que reciba NVDA + AAPL tendrá mucho más tráfico que las otras.
  Es el precio directo de tener orden por clave, y hay que decirlo así: la misma
  propiedad que da el orden causa el desbalance. Mitigación posible: más
  particiones, para que las mega-caps se repartan mejor.
- **El número de particiones solo puede subir, nunca bajar.** Y al subirlo, el
  `hash(symbol) % n` cambia: una acción puede pasar a otra partición y su orden
  histórico deja de estar garantizado a través del corte. Por eso 3 es una
  decisión y no un valor por defecto. Si en la defensa se pide `--alter
  --partitions 6`, esta es exactamente la consecuencia que hay que explicar.
- Con un solo broker el factor de replicación es 1: **este cluster no tolera la
  caída del broker**. Es una limitación de la demo, no del diseño; ver ADR-004.
