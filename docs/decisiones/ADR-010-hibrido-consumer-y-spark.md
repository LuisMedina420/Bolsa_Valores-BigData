# ADR-010 — Enfoque híbrido: consumer incremental + job de Spark

Fecha: 2026-08-02 · Estado: aceptada
Implementa: `consumer/consumer.py`, `spark/job_balance.py`

## Contexto

Calcular el balance de exposición admite dos enfoques opuestos:

- **Incremental (capa de velocidad)**: un consumer suma deltas según llegan.
  Latencia de segundos. Mantiene estado.
- **Por lotes (capa de lotes)**: recorrer todo el histórico y recalcular desde
  cero. Latencia de minutos. Sin estado previo.

La rúbrica evalúa el procesamiento distribuido de forma explícita, así que Spark
tiene que estar. La pregunta real es qué papel se le da, y "porque lo pedían" no
es una respuesta defendible.

## Decisión

**Los dos, con papeles distintos y una comparación entre ambos.**

| | Consumer | Spark |
|---|---|---|
| Latencia | ~1 segundo | minutos |
| Estado | acumulado, incremental | ninguno, recalcula todo |
| Fuente | mensajes según llegan | el topic completo desde el offset 0 |
| Escribe en | `balance_exposicion` | `balance_batch` |
| Papel | alimenta el dashboard en vivo | verifica y reconcilia |

Es una **lambda architecture en miniatura**: capa de velocidad + capa de lotes.

### Por qué no es redundancia

El consumer es **rápido pero frágil**. Mantiene el balance sumando deltas. Si
alguna vez procesó mal un lote —un bug, una condición de carrera, la ventana de
inconsistencia entre las dos colecciones descrita en ADR-008— el error queda
incorporado al acumulado para siempre. **Mirando solo su resultado es imposible
saber si está bien.**

Spark es **lento pero autoritativo**. Parte del log completo, que es la fuente
de verdad, y no arrastra ningún estado previo.

La comparación entre ambos es el control de calidad. Si coinciden, la
consistencia queda **demostrada**, no afirmada. Ese es el argumento que
convierte a Spark de requisito de la rúbrica en pieza necesaria del diseño.

### Cómo interpretar una diferencia

Una diferencia no es un fallo del job: es un hallazgo. Señala una de tres cosas,
en orden de probabilidad:

1. **El consumer va por detrás.** Lo más común y no es un error: Spark leyó
   hasta el final del log y el consumer aún drena su lag. Se comprueba con
   `kafka-consumer-groups --describe`.
2. **El consumer perdió eventos.** Sería un fallo real: implicaría que comiteó
   offsets sin escribir en Mongo. El commit manual posterior a la escritura
   (ADR-007) está diseñado para que esto no pueda pasar.
3. **Kafka expiró mensajes.** Con retención de 24 h, si el topic ya descartó
   mensajes antiguos, Spark cuenta de menos. **Es el único caso en que la capa
   de lotes se equivoca y la de velocidad acierta**, y conviene tenerlo claro
   antes de que lo pregunten.

### Decisiones internas del job

- **Limpieza con Spark SQL nativo** (ver la reversión documentada abajo).
- **`dropDuplicates(["id_orden"])`**: el equivalente en Spark del índice único.
  Hace el reproceso idempotente. Provoca un shuffle y es la operación más cara
  del job — conviene saber señalarla si preguntan por rendimiento.
- **El resultado se escribe con pymongo desde el driver, no con el conector
  mongo-spark.** Son ~40 documentos: un escritor distribuido para 40 filas no
  aporta paralelismo y sí añade un jar más que versionar y depurar. `collect()`
  sobre un agregado acotado es correcto; sería un error sobre los datos crudos.
- **Los jars del conector Kafka van dentro de la imagen**, no con `--packages`.
  Con `--packages`, el job descarga de Maven en tiempo de ejecución y necesita
  red justo en el momento de la demostración.

## Reversión: de UDF de Python a Spark SQL nativo

Fecha de la reversión: 2026-08-02. Es la decisión más instructiva del proyecto,
porque fue correcta sobre el papel y falló al ejecutarla.

**Decisión original.** El job usaba una UDF de Python que llamaba directamente a
`comun.esquema.limpiar_orden()`, la misma función del consumer. El razonamiento:
si Spark reimplementa las reglas por su cuenta, la reconciliación mide la
diferencia entre mis dos implementaciones en vez de detectar eventos perdidos.
Se aceptaba el coste de rendimiento a cambio de que el resultado significara
algo. Era también la razón práctica de haber elegido Python en todo el stack
(ADR-011).

**Qué pasó al ejecutarlo.** El job murió durante el shuffle:

```
ERROR PythonUDFRunner: Python worker exited unexpectedly (crashed)
java.net.SocketException: Connection reset
Caused by: java.io.EOFException
```

Spark lanza **un proceso Python por tarea** para ejecutar una UDF y serializa
cada fila entre la JVM y ese intérprete. Con `local[*]`, todos los núcleos
levantando workers de Python a la vez, más el buffer del shuffle en el mismo
heap, los procesos Python se quedaron sin memoria y el ejecutor los perdió.

**Decisión nueva.** Las reglas se expresan con funciones nativas de Spark
(`from_json`, `cast`, `filter`, `when`). Todo ocurre dentro de la JVM: ni
serialización, ni procesos Python, ni esta clase de fallo. Además es varios
órdenes de magnitud más rápido.

**Coste asumido, sin adornos.** Las reglas de limpieza existen ahora **dos
veces** —en `comun/esquema.py` y en `spark/job_balance.py`— y podrían divergir.
Mitigaciones: cada filtro nativo lleva al lado el nombre del motivo de descarte
equivalente, en el mismo orden que `limpiar_orden()`, para que la
correspondencia sea auditable de un vistazo; y `comun/` sigue copiado dentro de
la imagen de Spark como referencia.

La reconciliación **sigue siendo útil** pero cambia de significado: ya no
compara "dos rutas del mismo código" sino "dos implementaciones de las mismas
reglas". Es una garantía más débil y conviene presentarla así. A cambio, ahora
también detectaría un error en cualquiera de las dos implementaciones, cosa que
la versión con UDF compartida no podía hacer por construcción.

**Resultado medido tras la reversión** (2026-08-02): sobre 425 231 mensajes del
topic, consumer y Spark contaron **419 314 órdenes cada uno, con diferencia 0**
en las 42 acciones. Que dos implementaciones independientes coincidan
exactamente es, de hecho, una verificación *más* informativa que la que daba la
UDF compartida: valida a la vez la ingesta sin pérdidas y la equivalencia de las
dos implementaciones de las reglas.

**Lo que enseña**: una decisión de diseño que ignora las restricciones del
motor de ejecución no es una buena decisión, por elegante que sea el argumento.

## Alternativa descartada: solo el consumer

Más simple y suficiente para el dashboard. Se descartó porque deja el
procesamiento distribuido de la rúbrica sin cubrir y, sobre todo, porque **deja
al balance sin ningún mecanismo de verificación**: un error incremental sería
indetectable.

## Alternativa descartada: solo Spark (Structured Streaming)

Spark también hace streaming, y un único job podría cubrir ambos papeles con
menos código. Se descartó por dos razones:

1. **Sigue teniendo una sola ruta de cálculo**, así que no hay nada contra qué
   reconciliar. Se pierde justamente el argumento que justifica el diseño.
2. Structured Streaming requiere gestionar *checkpoints* y su recuperación, y
   depurar eso durante una demo en vivo es peor que depurar un bucle de Python.

## Consecuencias

**A favor**

- El dashboard va en vivo y el balance es verificable. Las dos cosas.
- La reconciliación se ve en el dashboard (`/api/reconciliacion`), no solo en la
  consola: una verificación que nadie ve no demuestra nada en una defensa.
- El `groupBy` de Spark es literalmente un map-reduce, y sirve como respuesta a
  la pregunta 5 (procesar "cerca del dato"): cada ejecutor agrega su partición
  localmente y por la red solo viajan sumas parciales.

**En contra (aceptado)**

- **Dos implementaciones que mantener**, tanto de la limpieza (tras la
  reversión) como de la agregación (pipeline de Mongo vs. `groupBy` de Spark).
  Es deuda real y es el precio de tener dos capas.
- **Spark corre en `local[*]`, no en un cluster.** Es un "cluster" de una sola
  máquina: demuestra el modelo de ejecución distribuida —particiones procesadas
  en paralelo, agregación por reducción— no una granja de servidores. Pasar a un
  cluster real es cambiar `.master()` por `spark://spark-master:7077` sin tocar
  el resto del código, pero hoy no está montado y no hay que insinuar que sí.
- La imagen de Spark pesa ~1 GB y tarda en construirse. Hay que tenerla
  construida antes de la defensa.
