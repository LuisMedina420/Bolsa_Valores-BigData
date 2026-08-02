# Bitácora de decisiones técnicas

Proyecto: Plataforma de Bolsa de Valores en Tiempo Real — Big Data (IF350)
Última actualización: 2026-08-01

Cada decisión sigue el formato ADR: **Contexto → Decisión → Alternativa
descartada y por qué → Consecuencias (incluidas las negativas)**.

Los ADR se escriben al terminar cada bloque de trabajo, no al final del
proyecto. Una razón recordada tres días después sale genérica, y la rúbrica
penaliza explícitamente lo genérico.

---

## Índice

### Decisiones de base

| ADR | Decisión | Alternativa descartada | Estado |
|---|---|---|---|
| [011](decisiones/ADR-011-python-en-todo-el-stack.md) | Python 3.11 en todo el stack | .NET 8 (patrón `PizzeriaApi`) | ✅ |
| [012](decisiones/ADR-012-todo-en-docker-compose.md) | Toda la infraestructura en `docker-compose` | Instalación nativa en Windows; Kubernetes | ✅ |

### Ingesta (Día 1)

| ADR | Decisión | Alternativa descartada | Estado |
|---|---|---|---|
| [001](decisiones/ADR-001-modelo-del-evento.md) | Modelo del evento con `id_orden`, `monto` y `origen` | Esquema mínimo sin campos derivados | ✅ |
| [002](decisiones/ADR-002-topic-y-particionamiento.md) | Un topic, 3 particiones, clave = `symbol` | Un topic por acción; clave = `id_orden` | ✅ |
| [003](decisiones/ADR-003-realismo-del-generador.md) | Generador Pareto + imperfecciones al 2% | Distribución uniforme; datos limpios | ✅ |
| [004](decisiones/ADR-004-acks-e-idempotencia.md) | `acks=all` + productor idempotente | `acks=1`; transacciones de Kafka | ✅ |
| [005](decisiones/ADR-005-validacion-permisiva.md) | Validación permisiva en la ingesta | Rechazo con 422; topic *dead-letter* | ✅ |

### Procesamiento y almacenamiento (Día 2)

| ADR | Decisión | Alternativa descartada | Estado |
|---|---|---|---|
| [006](decisiones/ADR-006-deduplicacion-por-indice-unico.md) | Deduplicación por índice único en `id_orden` | Deduplicación en memoria; Redis | ✅ |
| [007](decisiones/ADR-007-commit-manual-de-offsets.md) | Commit manual de offsets (at-least-once) | Auto-commit (patrón `PizzeriaApi`); at-most-once | ✅ |
| [008](decisiones/ADR-008-mongodb-documental.md) | MongoDB documental | PostgreSQL relacional; Redis | ✅ |
| [009](decisiones/ADR-009-hashed-sharding.md) | Hashed sharding sobre `symbol` | Rangos; `id_orden`; clave compuesta | ✅ |
| [010](decisiones/ADR-010-hibrido-consumer-y-spark.md) | Híbrido consumer + Spark | Solo consumer; solo Structured Streaming | ✅ |

---

## Hilo argumental

Las decisiones no son independientes. Tres cadenas atraviesan el proyecto y
conviene poder recorrerlas en voz alta durante la defensa:

**1. Del generador al sharding**
El generador emite con distribución Pareto (ADR-003) → unas pocas acciones
concentran el volumen → un sharding por rangos sobre `symbol` crearía un *hot
shard* → por eso hashed sharding (ADR-009). Si el generador fuera uniforme, la
decisión de sharding sería la contraria.

**2. De la clave de partición al balance incremental**
La clave es `symbol` (ADR-002) → todas las órdenes de una acción caen en la
misma partición → Kafka garantiza orden dentro de la partición → el consumer
puede mantener el balance con `$inc` sin miedo a desorden (ADR-006). Con
`id_orden` como clave, esta garantía no existiría.

**3. De la ingesta permisiva a la limpieza demostrable**
El generador ensucia el 2% a propósito (ADR-003) → la API no rechaza nada
(ADR-005) → los datos sucios llegan al consumer → la limpieza tiene trabajo real
y produce números por categoría (ADR-006). Quitar cualquier eslabón deja el
criterio de procesamiento sin evidencia.

**4. De la pérdida de eventos al exactly-once**
`acks=all` + productor idempotente cubren el tramo API → broker (ADR-004) → el
commit manual posterior a la escritura cubre broker → Mongo con semántica
at-least-once (ADR-007) → el índice único sobre `id_orden` absorbe los
reprocesos y lo convierte en **efectivamente-una-vez** (ADR-006). Los tres son
una sola respuesta a la pregunta 3 de la guía; ninguno funciona solo.

**5. De la agregación al escribir a la necesidad de verificar**
El balance se mantiene al escribir en vez de calcularse al consultar (ADR-008)
→ eso lo hace rapidísimo de leer, pero también un dato derivado que puede
desincronizarse → por eso existe el job de Spark, que recalcula desde el log y
reconcilia (ADR-010). La ventaja de rendimiento y la necesidad de verificación
son la misma decisión vista desde dos lados.

---

## Números medidos

Ver `docs/pruebas_carga.md`, generado por `scripts/prueba_carga.py`.

| Métrica | Valor | Dónde se usa |
|---|---|---|
| Throughput individual | *(pendiente de medir)* | ADR-004, pregunta 1 |
| Throughput por lotes | *(pendiente de medir)* | ADR-004, pregunta 1 |
| Ventaja del lote | *(pendiente)* | Defensa, pregunta 1 |
| Órdenes descartadas por categoría | *(pendiente, Día 2)* | ADR-006, criterio de procesamiento |
| Distribución de chunks entre shards | *(pendiente, Día 2)* | ADR-009, criterio de escalabilidad |

Una decisión sin número medido vale la mitad: "elegí lotes porque son más
rápidos" es una opinión; "el individual dio X órdenes/s y el lote Y, Z veces
más" es evidencia.
