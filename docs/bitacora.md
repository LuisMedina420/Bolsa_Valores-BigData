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

Medidos el 2026-08-02 en la máquina de desarrollo (Docker Desktop sobre WSL2).
Fuente: `scripts/prueba_carga.py` → `docs/pruebas_carga.md`.

### Throughput de ingesta

| Escenario | Órdenes/s | Ventaja |
|---|---|---|
| Individual (200 órdenes, un `flush()` cada una) | **44** | línea base |
| Lote de 1 000 (un solo `flush()`) | **3 578** | **81×** |
| Lote de 50 000 (pico) | **2 894** | **66×** |

**Lectura para la defensa (pregunta 1)**: la diferencia de 81× no es magia de
Kafka. Es `linger.ms=5` + `batch.size=256KB` agrupando miles de órdenes en pocas
peticiones al broker, más un único `flush()` en lugar de 200. En el modo
individual cada orden paga una ida y vuelta completa con `acks=all`.

**El dato interesante**: el lote de 50 000 es **más lento** (2 894/s) que el de
1 000 (3 578/s). No es un error de medición — es que a ese volumen la cola
interna del productor se llena y `produce()` entra en backpressure, teniendo que
drenar confirmaciones con `poll()` antes de seguir encolando. El sistema deja de
estar limitado por la red y pasa a estarlo por el ritmo al que el broker
confirma. Merece la pena señalarlo antes de que lo pregunten: un pico no escala
linealmente, y saber dónde está el techo es más valioso que fingir que no existe.

### Calidad de los datos (52 200 órdenes procesadas)

| Categoría de descarte | Cantidad | % de descartes |
|---|---|---|
| Duplicados (mismo `id_orden`) | 243 | 36,7% |
| Cantidad ≤ 0 o no numérica | 198 | 29,9% |
| Tipo inválido | 147 | 22,2% |
| Sin símbolo | 39 | 5,9% |
| Precio inválido | 36 | 5,4% |
| **Total descartado** | **663** | **1,27% del flujo** |

La tasa de descarte (1,27%) es coherente con la `TASA_IMPERFECCIONES` del
generador (2%): la diferencia es que **dos de los seis tipos de imperfección se
recuperan en lugar de descartarse** — el timestamp malformado se corrige y se
marca, y el precio como texto se convierte. Ese hueco entre 2% y 1,27% es la
prueba de que la limpieza no se limita a tirar todo lo raro.

### Distribución del generador

| Métrica | Valor |
|---|---|
| Símbolos en el universo | 42 |
| Concentración del top 8 (19% de los símbolos) | **79,2% del volumen** |
| Acción más desequilibrada observada | LCID (sesgo −0,63) |

El 79,2% confirma el Pareto por diseño (ADR-003) y es el argumento cuantitativo
del hashed sharding (ADR-009).

### Reconciliación consumer vs. Spark (2026-08-02)

| Métrica | Valor |
|---|---|
| Mensajes en el topic | 425 231 |
| Órdenes válidas y únicas (Spark) | 419 314 |
| Descartadas o duplicadas | 5 917 (1,39%) |
| Órdenes contadas por el consumer | **419 314** |
| Órdenes contadas por Spark | **419 314** |
| **Diferencia** | **0** |
| Acciones con balance en ambas rutas | 42 / 42 |

**Este es el resultado más fuerte del proyecto.** Demuestra que el consumer no
perdió ni un solo evento en 425 231 mensajes, y no por afirmación: una segunda
ruta de cálculo, partiendo del log completo de Kafka y **sin compartir código
con la primera** (ver la reversión en ADR-010), llegó exactamente al mismo
número.

Es la evidencia que respalda toda la cadena de la pregunta 3 de la guía:
`acks=all` + idempotencia (ADR-004) → commit manual posterior a la escritura
(ADR-007) → índice único que absorbe los reprocesos (ADR-006). Si cualquiera de
los tres fallara, esta diferencia no sería cero.

Top 3 por exposición absoluta en esa corrida: MSFT +266,1 M (sesgo 0,092),
TSLA −174,8 M (−0,143), META +152,3 M (0,111).

### Sharding — reparto medido (2026-08-02)

Cluster: mongos + config server + 2 shards. 50 000 órdenes cargadas a través de
mongos, insertadas a 13 524 docs/s.

| Shard | Chunks | Documentos | Tamaño |
|---|---|---|---|
| shard1rs | 2 (50%) | 23 221 (46,4%) | 7,5 MB |
| shard2rs | 2 (50%) | 26 779 (53,6%) | 8,7 MB |

**Lectura**: el reparto es 46/54 pese a que la entrada está fuertemente sesgada
—8 de 42 símbolos concentran el ~79% del volumen (ADR-003)—. Con sharding por
rangos sobre `symbol`, un intervalo alfabético habría agrupado varias mega-caps
en el mismo shard y ese shard se habría llevado la mayor parte de la escritura.
El desvío de 4 puntos respecto al 50/50 es esperable: solo hay 42 valores
distintos de shard key, así que el hash no tiene suficientes claves para
repartirse perfectamente. Con más símbolos convergería.

**Reparto de las 8 mega-caps** (obtenido del plan de ejecución vía `explain`):

| shard1rs | shard2rs |
|---|---|
| AAPL, TSLA, GOOGL, AMD | NVDA, MSFT, AMZN, META |

4 y 4. Además, **cada consulta por `symbol` se dirige a un solo shard**, no a
los dos: es la localidad que se gana usando `symbol` como shard key y que se
habría perdido con `id_orden` (ADR-009).

**Matiz honesto para la defensa.** Este resultado demuestra que el hash reparte
bien; NO demuestra por sí solo que el rango repartiría mal —eso no se ha
medido—. El argumento correcto a favor del hash no es "el rango habría fallado
en este caso concreto", sino que **el rango hace que el equilibrio dependa del
accidente alfabético** de qué símbolos resultan ser los pesados. Hoy los
líderes están repartidos por el abecedario; si mañana los cuatro más operados
empezaran todos por A, el sharding por rangos los mandaría al mismo shard y el
hash seguiría siendo indiferente. El hash elimina la correlación entre el
nombre y el destino, y por eso es robusto ante cambios en la distribución.

### Pendiente

| Métrica | Estado |
|---|---|
| Pruebas de resiliencia del Día 3 | caída de nodo, escalado, lag del consumer |

Una decisión sin número medido vale la mitad: "elegí lotes porque son más
rápidos" es una opinión; "el individual dio 44 órdenes/s y el lote 3 578, 81
veces más" es evidencia.
