# Guion de defensa

Plataforma de Bolsa de Valores en Tiempo Real — Big Data (IF350)

> **Regla de oro de este documento**: cada afirmación va acompañada de un número
> medido o de un archivo concreto. La rúbrica evalúa las decisiones y su
> defensa, no la cantidad de código. Una respuesta con un número propio vale el
> doble que una respuesta correcta pero genérica.

---

## 0. Antes de empezar

**Checklist de 5 minutos antes de entrar:**

```powershell
docker compose up -d              # esperar a que todo esté healthy
docker compose ps                 # crear-topic sale como Exited(0): es correcto
```

- [ ] Generador abierto: http://localhost:8080/generador/
- [ ] Dashboard abierto: http://localhost:8080/panel/
- [ ] Terminal lista en `C:\Users\Marcos\Documents\Big Data Project`
- [ ] `docs/bitacora.md` abierto en otra pestaña (para citar números)
- [ ] **Nunca** hacer `docker compose build --no-cache` ese día

**Resumen del proyecto en 30 segundos** (por si preguntan "¿qué hiciste?"):

> Construí la infraestructura de datos de una plataforma de trading: genera
> órdenes con distribución realista, las ingiere por Kafka, las procesa por dos
> rutas independientes —un consumer en tiempo real y un job de Spark por
> lotes— y las almacena en MongoDB para calcular el balance de exposición por
> acción. Las dos rutas se reconcilian entre sí: sobre 425 231 mensajes ambas
> contaron 419 314 órdenes, con diferencia cero. Eso demuestra que no se pierde
> ningún evento.

---

## 1. Las siete preguntas de investigación

### P1 — Envío individual vs. por lotes: diferencia y por qué importa

**Mis números** (`scripts/prueba_carga.py` → `docs/pruebas_carga.md`):

| Escenario | Órdenes/s | Ventaja |
|---|---|---|
| Individual (un `flush()` por orden) | **44** | línea base |
| Lote de 1 000 (un solo `flush()`) | **3 578** | **81×** |
| Lote de 50 000 | **2 894** | 66× |

**La respuesta**: en el modo individual cada orden paga una ida y vuelta
completa al broker: `produce()` → `flush()` → esperar confirmación con
`acks=all` → siguiente. En el modo por lotes se encolan las N y se hace **un
solo `flush()`** al final; `linger.ms=5` y `batch.size=256KB` agrupan miles de
órdenes en pocas peticiones de red.

La diferencia de 81× no es magia de Kafka: es amortizar el coste de red.

**El coste, que hay que decir sin que lo pregunten**: entre el `produce()` y el
`flush()`, las órdenes viven **solo en la memoria del proceso**. Si la API muere
en ese hueco, se pierden, y ninguna configuración de Kafka lo evita. Es un
intercambio consciente de durabilidad por rendimiento.

**El dato que me diferencia**: el lote de 50 000 es **más lento** que el de
1 000. No es error de medición. A ese volumen la cola interna del productor se
llena, `produce()` lanza `BufferError` y hay que drenar confirmaciones con
`poll()` antes de seguir encolando. El sistema deja de estar limitado por la red
y pasa a estarlo por el ritmo al que el broker confirma. **Medí dónde está el
techo.**

→ `api/productor.py`, ADR-004.

---

### P2 — Topic, partición y offset; efecto del número de particiones

- **Topic**: la categoría de mensajes. Aquí uno solo, `ordenes-bolsa`.
- **Partición**: la unidad de paralelismo y de orden. Tengo **3**.
- **Offset**: la posición de un consumer dentro de una partición. Es lo que
  Kafka guarda por grupo para saber por dónde va cada uno.

**Mi decisión concreta**: la clave del mensaje es `symbol`, no `id_orden`. La
partición se elige con `hash(symbol) % 3`, así que **todas las órdenes de AAPL
caen siempre en la misma partición**. Kafka garantiza el orden dentro de una
partición, y eso es lo que permite al consumer mantener el balance
incrementalmente sin miedo a aplicar una venta antes que su compra.

Con `id_orden` como clave (único por mensaje), las órdenes de una acción se
repartirían entre las tres y se perdería esa garantía.

**Efecto de subir particiones**: más particiones = más consumers en paralelo.
Con 3, el grupo escala a 3 consumers; el cuarto se quedaría inactivo. Puedo
demostrarlo en vivo (`--alter --partitions 6`).

**El coste**: las particiones **solo pueden subir, nunca bajar**. Y al subirlas,
`hash(symbol) % n` cambia: una acción puede pasar a otra partición y su orden
histórico deja de estar garantizado a través del corte. Por eso 3 fue una
decisión y no un valor por defecto.

**Contrapartida que asumo**: como el generador es Pareto, la partición que
reciba NVDA + AAPL tiene más tráfico que las otras. Es el precio directo del
orden por clave — la misma propiedad que da el orden causa el desbalance.

→ `scripts/crear-topic.sh`, `api/productor.py`, ADR-002.

---

### P3 — ¿Cómo garantiza Kafka no perder eventos? Papel de la replicación

Tres mecanismos encadenados. **Ninguno funciona solo**, y ahí está la respuesta
completa:

**1. API → broker: `acks=all` + productor idempotente**
El líder no confirma hasta que todas las réplicas del conjunto ISR escribieron.
Con `acks=1` el líder confirma solo, y si muere antes de replicar, ese mensaje
se pierde en silencio. La idempotencia (PID + número de secuencia por partición)
evita que un reintento tras un timeout duplique el mensaje.

**2. Broker → Mongo: commit manual posterior a la escritura**
Con auto-commit (el valor por defecto, y el que usa el `PizzeriaApi` de clase),
Kafka confirma cada 5 s haya terminado el procesamiento o no. Si el consumer
muere entre el commit y la escritura en Mongo, esos mensajes se dan por
procesados y **se pierden sin dejar rastro**. Yo desactivé el auto-commit y
comiteo después de que Mongo confirme. Eso da **at-least-once**: ante un fallo
se reprocesa, nunca se pierde.

**3. Duplicados del reproceso: índice único sobre `id_orden`**
Lo que se repite no hace daño. At-least-once + deduplicación en el destino =
**efectivamente-una-vez**.

**Mi evidencia, no mi opinión**: sobre 425 231 mensajes del topic, el consumer y
Spark —dos rutas independientes, sin código compartido— contaron **419 314
órdenes cada uno, diferencia 0** en las 42 acciones. Si cualquiera de los tres
mecanismos fallara, esa diferencia no sería cero.

**Sobre la replicación, con honestidad**: mi cluster tiene **un solo broker**, así
que el factor de replicación es 1 y **no sobrevive a la caída del broker**. Es
una limitación del entorno, no del diseño. En producción sería
`replication.factor=3` + `min.insync.replicas=2`: tolera perder 1 broker sin
perder datos, y si quedan menos de 2 réplicas vivas **rechaza la escritura** en
lugar de aceptarla sin garantía — falla ruidosamente en vez de perder en
silencio.

→ ADR-004, ADR-006, ADR-007.

---

### P4 — ¿Por qué un modelo documental y no uno relacional?

**No** porque "NoSQL escala mejor" — PostgreSQL aguantaría este volumen sin
problema. El argumento sale de la forma de la consulta.

El dashboard pregunta cada 3 segundos: *"dame el balance de las 42 acciones"*.

**Relacional normalizado**: eso es un `GROUP BY` sobre la tabla de órdenes. Con
419 314 filas —y creciendo— cada refresco recorre la tabla entera, cada 3
segundos. La solución sería una vista materializada o una tabla de agregados con
triggers: es decir, **reinventar mi colección `balance_exposicion`** con más
maquinaria.

**Documental**: el balance no se calcula al consultar, se mantiene al escribir.
Un documento por acción, `_id` = symbol. La consulta es leer 42 documentos por
clave primaria. **El coste no depende de cuántas órdenes haya**: da igual un
millón que mil millones.

El cambio de fondo es *cuándo* se paga la agregación: al consultar o al
escribir. Con una consulta cada 3 s y escrituras agrupadas en micro-lotes de
500, pagar al escribir sale mucho más barato.

Razones secundarias: la actualización es atómica a nivel de documento (uso un
*update pipeline*, así que los derivados se recalculan dentro de la misma
operación y no pueden quedar incoherentes); las órdenes crudas no tienen esquema
garantizado porque la ingesta es permisiva; y no hay joins que aprovechar.

**Lo que admito**: el balance es un dato **derivado que puede desincronizarse**.
Un `GROUP BY` en vivo no puede, porque no guarda nada aparte. Esa es
precisamente la razón de que exista el job de Spark.

→ ADR-008.

---

### P5 — ¿Qué es procesar "cerca del dato" y su relación con MapReduce?

Significa llevar el cómputo a donde están los datos, en vez de mover los datos a
donde está el cómputo. Mover terabytes por la red es el cuello de botella; mover
unas líneas de código no cuesta nada.

**En mi job de Spark**: leo el topic con `startingOffsets=earliest`. Spark crea
**una partición de lectura por partición de Kafka**, así que tres tareas leen en
paralelo, cada una su trozo. Después:

```python
.groupBy("symbol").agg(F.sum(...), F.count("*"))
```

Eso **es** un MapReduce: el *map* clasifica cada orden por `(symbol, tipo)`, el
*reduce* suma los montos por grupo. Cada ejecutor agrega **localmente** su
partición y por la red solo viajan las sumas parciales. Con millones de órdenes,
mover 42 sumas parciales en lugar de 42 millones de filas es toda la diferencia.

**La relación con el lote**: la capa de lotes puede permitirse ser lenta porque
recalcula todo desde la fuente de verdad y no arrastra estado. Es lo que la hace
autoritativa.

**Lo que admito**: corre en `local[*]`, un "cluster" de una sola máquina.
Demuestra el **modelo** de ejecución distribuida —particiones en paralelo,
agregación por reducción—, no una granja de servidores. Pasar a un cluster real
es cambiar `.master()` por `spark://spark-master:7077`; el código no cambia.

→ `spark/job_balance.py`, ADR-010.

---

### P6 — ¿Cómo se calcula la exposición y por qué es agregación masiva?

```
exposicion_neta = total_compra − total_venta
volumen_total   = total_compra + total_venta
sesgo           = exposicion_neta / volumen_total     →  [−1, +1]
```

- **Exposición neta**: la posición direccional de la plataforma en esa acción.
  Positiva = el conjunto de inversores está largo. Es la métrica de riesgo.
- **Sesgo**: la normaliza por tamaño.

**El sesgo es decisión mía, no la pedía la consigna**, y es lo que conviene
explicar: sin él, el ranking lo dominarían siempre las acciones líquidas **por
volumen y no por desequilibrio**. MSFT tiene la mayor exposición absoluta
(+266,1 M) pero un sesgo de solo 0,092 — está grande pero equilibrada. LCID
tiene un sesgo de **−0,63**: es minúscula, pero está profundamente desbalanceada
hacia la venta. La segunda es la señal de riesgo interesante, y sin el sesgo no
se vería.

**Por qué es un problema de agregación masiva**: cada orden individual no dice
nada. La exposición solo existe como **suma sobre todas las órdenes de una
acción**, y hay que mantenerla al día mientras entran miles por segundo. Es
agregación continua sobre un flujo no acotado — exactamente el problema que
Kafka + un motor de agregación resuelven y que una consulta puntual no.

→ `comun/esquema.py::calcular_metricas`, `consumer/consumer.py`.

---

### P7 — ¿Qué decisiones afectan escalabilidad, disponibilidad y coste?

| Decisión | Escalabilidad | Disponibilidad | Coste |
|---|---|---|---|
| **Particiones de Kafka** (3) | Techo de consumers en paralelo | — | Casi nulo |
| **Réplicas de Kafka** (1 aquí, 3 en prod) | — | Tolera N−1 caídas | **×3 en disco y red** |
| **Instancias de API** (2) | Lineal: más tráfico = más contenedores | Nginx saca la caída del pool | Lineal |
| **Shards de Mongo** (2) | Reparte datos y escritura | — (cada shard necesitaría su propio replica set) | Lineal + complejidad operativa |
| **`acks=all`** | Baja el throughput | **No pierde datos** | Latencia |
| **Agregar al escribir** | Consulta O(42) sea cual sea el volumen | — | Dato derivado que puede desincronizarse |

**El patrón que atraviesa la tabla**: escalabilidad y disponibilidad se compran
por separado y con dinero distinto. Las particiones dan escalabilidad casi
gratis; las réplicas dan disponibilidad y cuestan ×3 en almacenamiento. Mis dos
APIs dan las dos cosas a la vez solo porque son **stateless** — todo el estado
vive en Kafka y Mongo, y por eso perder una instancia no pierde nada.

**Mi ejemplo concreto de escalabilidad**: 8 de 42 símbolos concentran el 79,2%
del volumen. Con sharding por rangos sobre `symbol`, varias mega-caps podrían
caer en el mismo shard. Con **hashed sharding** quedaron 4 y 4, y los documentos
46,4% / 53,6%.

**Matiz importante**: eso demuestra que el hash reparte bien; **no** demuestra
que el rango repartiría mal, porque no lo medí. El argumento sólido es que el
rango hace que el equilibrio **dependa del accidente alfabético** de qué
símbolos son los pesados. Si mañana los cuatro más operados empezaran todos por
A, el rango los agruparía y el hash seguiría siendo indiferente.

→ ADR-002, ADR-004, ADR-009, ADR-012.

---

## 2. Guion de la demostración (8 minutos)

| Min | Qué hago | Qué digo |
|---|---|---|
| 0:00 | `docker compose ps` | "Todo el stack en un compose: Kafka en KRaft sin ZooKeeper, Mongo, dos APIs, Nginx y el consumer." |
| 0:45 | Generador → **1 orden aleatoria** | "Una orden = un produce + un flush. Fíjate en la instancia que responde: Nginx alterna." |
| 1:15 | Tabla del universo | "42 símbolos con distribución Pareto: 8 concentran el 79%. Esto no es decorado — es lo que justifica el hashed sharding." |
| 2:00 | **Lote de 50 000** | "Un solo flush. 81 veces más rápido que el individual. Y ojo: el de 50 000 es más lento que el de 1 000, porque a ese volumen el cuello de botella deja de ser la red." |
| 3:00 | Dashboard | "El balance se actualiza en un segundo. Ordeno por sesgo: LCID tiene −0,63, está desbalanceada aunque sea pequeña." |
| 3:45 | Panel de calidad de datos | "El generador ensucia el 2% a propósito. 663 descartes de 52 200, desglosados por categoría. Dos tipos se **corrigen** en vez de descartarse." |
| 4:30 | **Buscar la acción que pida el docente** | "Búsqueda directa por símbolo, no solo clic en el ranking." |
| 5:15 | `docker stop bolsa-consumer` + generar carga + ver LAG | "Nadie procesa, pero la ingesta ni se entera. Kafka retiene." |
| 6:15 | `docker start bolsa-consumer` | "Retoma desde su último offset comiteado y drena el lag. Ni un evento perdido." |
| 7:00 | `docker compose run --rm spark` (o mostrar el resultado ya calculado) | "Segunda ruta independiente: recalcula desde el log completo. 419 314 órdenes por ambos caminos, diferencia cero." |
| 7:45 | Cierre | "Todas las decisiones están en 12 ADR con su alternativa descartada y su coste." |

**Si el tiempo aprieta**, el orden de sacrificio es: panel de calidad → búsqueda
por símbolo → tabla del universo. **Nunca** se sacrifica la caída del consumer
ni la reconciliación: son los dos momentos que demuestran lo que la rúbrica más
puntúa.

---

## 3. Retos probables y su respuesta

Los tres primeros están **ensayados** en `scripts/demo_resiliencia.ps1`.

| Reto | Respuesta | Tiempo |
|---|---|---|
| "Simula la caída de un nodo" | `docker stop bolsa-api-2` → las peticiones siguen respondiendo, solo cambia la instancia | 45 s |
| "Demuestra que no pierdes eventos" | Escenario 2: matar consumer, generar 20 000, ver el lag subir y drenar | 90 s |
| "Duplica la capacidad" | `docker compose up -d --scale consumer=3` (con 6 particiones antes) | 30 s |
| "Añade una partición" | `--alter --partitions 6` + explicar que es irreversible y que rompe el orden a través del corte | 30 s |
| "¿Y si te duplican el volumen?" | Kafka absorbe; el lag sube y baja. El límite real es el consumer: se escala con más instancias hasta el número de particiones | — |

---

## 4. Preguntas incómodas — respuestas preparadas

**"¿Esto realmente es Big Data? Son 400 000 registros."**
> No por volumen, no. Lo que es de Big Data es la **arquitectura**: el flujo no
> está acotado, la ingesta y el procesamiento están desacoplados por un log
> persistente, el almacenamiento está preparado para distribuirse y el cómputo
> se ejecuta cerca del dato. Los mismos componentes con más nodos aguantan tres
> órdenes de magnitud más sin cambiar el código.

**"¿Usaste IA para esto?"**
> Sí, y la consigna lo permite. Lo que puedo defender es cada decisión: por qué
> el commit es manual y no automático, por qué el sharding es por hash y no por
> rangos, por qué acepto órdenes inválidas en la ingesta. Los 12 ADR están
> escritos con la alternativa descartada y el coste asumido, y todos los números
> los medí yo en esta máquina. [Ofrecer abrir cualquier archivo y explicarlo.]

**"Tu cluster tiene un solo broker. Eso no es tolerante a fallos."**
> Correcto, y está documentado en ADR-004. Con un broker, `acks=all` da
> durabilidad en disco pero no sobrevive a la caída del broker. Es una
> limitación del entorno de demostración. En producción sería
> `replication.factor=3` con `min.insync.replicas=2`, y el coste es ×3 en
> almacenamiento y en tráfico interno.

**"La aplicación no escribe en el cluster sharded."**
> Cierto, y es deliberado. Un cluster sharded tiene cuatro procesos y dos
> replica sets que iniciar en orden; si fallaba la víspera, con esta separación
> el pipeline principal seguía vivo. Apuntar la aplicación al cluster es cambiar
> `MONGO_URI` a `mongodb://mongos:27017`. Está en ADR-009 con el coste.

**"¿Por qué calculas el balance dos veces?"**
> Porque el consumer es rápido pero frágil: acumula deltas, y si alguna vez
> procesó mal un lote, ese error queda incorporado para siempre y **mirando solo
> su resultado es imposible saberlo**. Spark es lento pero autoritativo: parte
> del log completo. La comparación es el control de calidad. Sin la segunda
> ruta, no tendría forma de saber si el balance es correcto.

**"Tu job de Spark tenía una UDF y la quitaste. ¿Por qué?"**
> Porque reventó. La primera versión compartía la función de limpieza con el
> consumer para que la reconciliación comparase el mismo código. Spark lanza un
> proceso Python por tarea para una UDF, y esos procesos murieron por memoria
> durante el shuffle. Lo reescribí con Spark SQL nativo. El coste asumido es que
> las reglas existen ahora dos veces y podrían divergir. La ironía es que la
> verificación quedó **más fuerte**: dos implementaciones independientes que
> coinciden exactamente prueban más que dos ejecuciones del mismo código. Está
> documentado como reversión en ADR-010.

**"¿Qué harías distinto con más tiempo?"**
> Tres cosas, por orden: un topic *dead-letter* para las órdenes inválidas en
> lugar de descartarlas contándolas; réplicas reales de Kafka para tolerar la
> caída del broker; y tests automáticos de `limpiar_orden()`, que ahora mismo
> solo está validado por la reconciliación.

---

## 5. Los números, de memoria

| Qué | Valor |
|---|---|
| Throughput individual | **44** órdenes/s |
| Throughput por lotes | **3 578** órdenes/s (**81×**) |
| Mensajes procesados en el topic | **425 231** |
| Órdenes válidas (consumer **y** Spark) | **419 314** — diferencia **0** |
| Tasa de descarte | **1,27%** (663 de 52 200) |
| Descarte principal | duplicados, 36,7% |
| Símbolos / concentración top 8 | **42** / **79,2%** |
| Reparto entre shards | 46,4% / 53,6%; mega-caps **4 y 4** |
| Particiones del topic | **3** |
| ADR escritos | **12** |
