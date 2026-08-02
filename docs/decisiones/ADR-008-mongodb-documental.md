# ADR-008 — MongoDB documental en lugar de un relacional

Fecha: 2026-08-02 · Estado: aceptada
Implementa: `scripts/init-mongo.js`, `consumer/consumer.py`

## Contexto

Pregunta 4 de la guía: *¿por qué un modelo documental puede ser más apropiado
que uno relacional aquí?* La respuesta genérica —"NoSQL escala mejor"— no vale
nada: PostgreSQL con particionado escala perfectamente a este volumen. El
argumento tiene que salir de la forma concreta de estos datos y de estas
consultas.

## Decisión

MongoDB, con dos colecciones de forma muy distinta:

**`ordenes_crudas`** — una orden por documento. Alta cardinalidad, solo
escritura, se consulta poco (feed reciente por acción).

**`balance_exposicion`** — **un documento por acción**, ~40 en total. `_id` es
el propio `symbol`.

```json
{
  "_id": "AAPL",
  "total_compra": 184920344.50,
  "total_venta": 171003882.10,
  "n_ordenes": 48211,
  "exposicion_neta": 13916462.40,
  "volumen_total": 355924226.60,
  "sesgo": 0.0391,
  "actualizado": "2026-08-02T18:04:11.201Z"
}
```

## El argumento real: la forma de la consulta

El dashboard pregunta cada 3 segundos: *"dame el balance de las 40 acciones"*.

**Relacional normalizado**: esa pregunta es un `GROUP BY` sobre la tabla de
órdenes.

```sql
SELECT symbol,
       SUM(CASE WHEN tipo='COMPRA' THEN monto ELSE 0 END) AS total_compra,
       SUM(CASE WHEN tipo='VENTA'  THEN monto ELSE 0 END) AS total_venta
FROM ordenes GROUP BY symbol;
```

Con millones de filas, cada refresco recorre la tabla entera. Cada 3 segundos.
La solución relacional sería una vista materializada o una tabla de agregados
mantenida con triggers — es decir, **reinventar exactamente lo que aquí es
`balance_exposicion`**, pero con más maquinaria.

**Documental**: el balance no se calcula al consultar, se mantiene al escribir.
La consulta del dashboard es leer 40 documentos por clave primaria. El coste no
depende de cuántas órdenes haya: da igual un millón que mil millones.

El cambio de fondo es *cuándo* se paga la agregación: en el momento de la
consulta (relacional normalizado) o en el de la escritura (aquí). Con una
consulta cada 3 segundos y escrituras agrupadas en micro-lotes, pagar al
escribir sale mucho más barato.

## Tres razones secundarias

1. **La actualización en el sitio es atómica.** El consumer actualiza el balance
   con un *update pipeline*, y Mongo garantiza atomicidad a nivel de documento.
   Los campos derivados (`exposicion_neta`, `volumen_total`, `sesgo`) se
   recalculan dentro de la misma operación, a partir de los totales ya
   actualizados. Nunca pueden quedar incoherentes con ellos.

2. **Las órdenes crudas no tienen esquema garantizado.** La ingesta es permisiva
   (ADR-005) y el generador ensucia a propósito. Un `INSERT` relacional con
   tipos estrictos fallaría o exigiría columnas `NULL` por todas partes.

3. **No hay joins.** Cada orden es autocontenida (ADR-001) y el balance también.
   El punto más fuerte del modelo relacional —integridad referencial entre
   entidades relacionadas— aquí no se usa, así que su coste no se compensa.

## Alternativa descartada: PostgreSQL

Sería perfectamente viable, y a favor tiene argumentos serios: transacciones
ACID multi-fila, SQL para consultas ad-hoc, y `INSERT ... ON CONFLICT DO UPDATE`
que hace lo mismo que el upsert de Mongo.

Se descartó porque el beneficio principal de un relacional —joins e integridad
referencial— no se aprovecha, y porque el sharding nativo de Mongo permite
demostrar la distribución de datos con una línea (ADR-009), mientras que en
PostgreSQL eso exigiría particionado declarativo o Citus.

Conviene ser honesto en la defensa: **a este volumen, PostgreSQL funcionaría
igual de bien.** La decisión se justifica por la forma de los datos y por lo que
se quiere demostrar, no porque el relacional "no aguante".

## Alternativa descartada: Redis para el balance

40 claves con contadores atómicos: sería lo más rápido de todo. Se descartó
porque los datos serían volátiles salvo configuración extra, no hay consultas de
ordenación ni agregación cómodas, y añadiría un almacén más junto a Mongo, que
haría falta igualmente para las órdenes crudas.

## Consecuencias

**A favor**

- La consulta del dashboard es O(40) sin importar el volumen histórico.
- Agregación atómica sin bloqueos ni condiciones de carrera.
- Tolera datos heterogéneos, que es un requisito real aquí.

**En contra (aceptado)**

- **El balance es un dato derivado que puede desincronizarse** de las órdenes
  crudas si el consumer falla. Un relacional con `GROUP BY` en vivo no puede
  desincronizarse nunca, porque no guarda nada aparte. Esta es la razón
  principal de que exista el job de Spark: recalcula desde el log y verifica
  (ADR-010). El riesgo es real y por eso hay un mecanismo de control.
- Sin transacciones entre colecciones por defecto: la inserción en
  `ordenes_crudas` y la actualización de `balance_exposicion` son dos
  operaciones. Si el proceso muere entre ambas, se reprocesa el lote (ADR-007) y
  la inserción se rechaza por duplicado, pero la agregación se aplicaría igual.
  **Es una ventana real de inconsistencia**, estrecha y detectable por la
  reconciliación. Cerrarla exigiría transacciones multi-documento, que a su vez
  requieren replica set.
- Sin validación de esquema: un bug en el consumer podría escribir un documento
  malformado sin que la base proteste.
