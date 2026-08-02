# ADR-006 — Deduplicación por índice único en `id_orden`

Fecha: 2026-08-02 · Estado: aceptada
Implementa: `scripts/init-mongo.js`, `consumer/consumer.py`

## Contexto

Los duplicados llegan por tres vías distintas, y conviene distinguirlas porque
no todas son errores:

1. **Del generador**, a propósito: el 25% de sus imperfecciones son órdenes
   reenviadas con el mismo `id_orden` (ADR-003). Simulan a un cliente que
   reintenta tras un timeout.
2. **Del reproceso**: el consumer usa commit manual (ADR-007), así que un
   reinicio reprocesa el último lote no comiteado. Eso es *diseño*, no fallo.
3. **De la red**: mitigado en el productor con `enable.idempotence` (ADR-004),
   pero solo en el tramo productor → broker.

Un duplicado que llegue al balance lo infla de forma permanente y silenciosa.
No hay forma de detectarlo después mirando solo el resultado.

## Decisión

**Índice único sobre `id_orden` en `ordenes_crudas`**, e inserción con
`insert_many(..., ordered=False)`. Los duplicados los rechaza Mongo con el
código 11000, y el consumer los cuenta como descarte en lugar de tratarlos como
error.

El orden de las operaciones dentro de `procesar_lote()` es la parte crítica:

```
1. limpiar   → descarta lo irrecuperable, contando por categoría
2. insertar  → el índice único revela cuáles eran duplicados
3. agregar   → SOLO las que se insertaron de verdad suman al balance
4. comitear el offset
```

El paso 3 **depende** del 2. Si se agregara antes de insertar, un duplicado
sumaría al balance y luego fallaría la inserción: el balance quedaría inflado
para siempre. Este orden es lo que hace que reprocesar sea seguro, y es lo que
convierte el at-least-once de Kafka en **efectivamente-una-vez**.

### Por qué `ordered=False`

Con `ordered=True` (el valor por defecto), Mongo se detiene en el primer error
y descarta el resto del lote. Un solo duplicado tiraría 499 órdenes buenas. Con
`ordered=False` intenta todas y devuelve la lista de las que fallaron, con su
índice — que es justo lo que hace falta para saber cuáles no deben sumar.

## Alternativa descartada: deduplicación en memoria del consumer

Un `set` de `id_orden` vistos. Más rápido: evita la ida a Mongo.

Se descartó por tres razones, en orden de gravedad:

1. **No sobrevive a un reinicio.** El `set` se pierde y el consumer vuelve a
   aceptar órdenes que ya había procesado. Rompe exactamente el escenario que
   esta decisión existe para cubrir.
2. **No funciona con más de un consumer.** Cada instancia tendría su propio
   `set` y no vería los duplicados de la otra. Como el sistema está pensado para
   escalar a 3 consumers (uno por partición), es una limitación de diseño.
3. **Crece sin límite.** Con millones de órdenes, el `set` acaba comiéndose la
   memoria del proceso.

Un `set` con ventana temporal (últimos N minutos) resolvería el punto 3 pero no
los otros dos.

## Alternativa descartada: Redis como almacén de deduplicación

Resuelve los tres problemas del `set` en memoria: es compartido, persistente y
tiene expiración nativa. Es la solución correcta a gran escala.

Se descartó por coste/beneficio: añade un servicio más al stack, y aquí Mongo ya
tiene que recibir la escritura de todas formas. El índice único no cuesta una
operación extra — reutiliza una que ya existía.

## Consecuencias

**A favor**

- La deduplicación sobrevive a reinicios y funciona con varios consumers, porque
  el estado vive en la base de datos y no en el proceso.
- Reprocesar el topic entero es seguro e idempotente. Eso permite la demo de
  "borra el grupo de consumidores y míralo reconstruir el balance desde cero".
- Los duplicados se cuentan por categoría y se ven en el dashboard.

**En contra (aceptado)**

- El índice único tiene coste de escritura: Mongo lo verifica en cada
  inserción. A cambio de correctitud, es asumible.
- **En una colección sharded, un índice único solo es posible si su prefijo es
  la shard key.** Aquí la shard key es `symbol` y el índice único es sobre
  `id_orden`: Mongo no puede garantizar unicidad global sin consultar todos los
  shards. Por eso en `scripts/init-sharding.js` el índice se crea **sin**
  `unique`. Es una limitación real del sharding y hay que poder nombrarla: la
  deduplicación funciona en el Mongo operativo de un solo nodo; en un despliegue
  sharded real habría que usar `id_orden` como shard key (perdiendo la localidad
  por acción) o deduplicar contra un almacén externo.
- Un duplicado consume una operación de escritura fallida. Irrelevante al 2%.
