# Plan de ejecución — Plataforma de Bolsa de Valores en Tiempo Real

Big Data (IF350) · Proyecto Integrador III Parcial · 40 pts
Repositorio: https://github.com/LuisMedina420/Bolsa_Valores-BigData (vacío al 2026-08-01)
Inicio: sábado 2026-08-01 · Entrega/defensa: martes 2026-08-04
Ejecutor: 1 persona

---

## 0. Decisiones que este plan cierra

Estas eran las casillas abiertas en `contexto.md`:

| Decisión | Elección | Por qué (defensa) | Alternativa descartada |
|---|---|---|---|
| Lenguaje | **Python 3.11 en todo** (FastAPI + confluent-kafka + PySpark + pymongo) | Un solo runtime para generador, API, consumer y job Spark. PySpark es el binding nativo de Spark; con .NET habría que usar .NET for Spark (soporte muerto) o mezclar dos lenguajes. Con 3 días, cada lenguaje extra es tiempo de depuración que no tengo. | .NET 8 (patrón `PizzeriaApi` ya conocido) — obliga a un segundo stack solo para Spark. |
| Infraestructura | **Todo en `docker-compose`** | Un `docker compose up` levanta Kafka, MongoDB, Spark, Nginx y las APIs. Crítico para el reto en vivo: "simula la caída de un nodo" se responde con `docker stop bolsa-api-2`, en 3 segundos y frente al docente. | Instalación nativa en Windows — imposible demostrar réplicas/sharding y frágil de reproducir. |
| Alcance | **Ruta completa, con plan de recorte** (§6) | 3 días alcanzan para el pipeline entero; el sharding real es lo primero que se recorta. | — |

Estas decisiones y sus alternativas van íntegras a la bitácora (§5). La rúbrica pide "la alternativa descartada y su razón", no solo la elección.

---

## 1. Estrategia: optimizar por rúbrica

Los 40 puntos no están repartidos parejo:

| Criterio | Pts | Prioridad |
|---|---|---|
| Ingesta con Kafka | 8 | **P0** |
| Procesamiento y almacenamiento | 8 | **P0** |
| Defensa oral e integración | 8 | **P0** — se prepara, no se improvisa |
| App generadora | 4 | P1 |
| Visualización | 4 | P1 |
| Escalabilidad y disponibilidad | 4 | P1 (se gana con Docker + guion de demo) |
| Bitácora de decisiones | 4 | **P0** — el criterio más barato de ganar y el que más gente pierde |

24 de los 40 puntos (Kafka + procesamiento + defensa) dependen de que el pipeline esté vivo y de que yo lo pueda explicar. La bitácora vale lo mismo que el dashboard entero y cuesta una hora.

**Regla operativa**: al final de cada bloque escribo el ADR de lo que acabo de decidir, mientras la razón está fresca. Un ADR escrito la última noche sale genérico, y la rúbrica penaliza explícitamente lo genérico ("números propios del proyecto, no genéricos").

---

## 2. Arquitectura objetivo

Coincide con `docs/arquitectura_General_bolsa_valores.drawio.png`:

```
Navegador (generador web)
   │  POST /api/ordenes  |  POST /api/ordenes/lote
   ▼
Nginx (load balancer, :8080)
   ├──► api-1 (FastAPI, productor Kafka)
   └──► api-2 (FastAPI, productor Kafka)
             │
             ▼
     Kafka: topic `ordenes-bolsa`, 3 particiones, key = symbol
             │
      ┌──────┴───────────────────────────┐
      ▼                                  ▼
 consumer-ingesta (Python)          spark-job (PySpark, batch)
 órdenes crudas + balance           recorre el topic completo y
 incremental                        recalcula el balance
      │                                  │
      └──────────────┬───────────────────┘
                     ▼
      MongoDB (mongos → shard1, shard2)
      · ordenes_crudas       (sharded, key: symbol hashed)
      · balance_exposicion   (1 doc por acción, sin shard)
                     │
                     ▼
       API de consulta  /api/balance · /api/balance/{symbol}
                     │
                     ▼
       Dashboard web (HTML + fetch): ranking + detalle por acción
```

### Por qué el híbrido consumer + Spark

No es redundancia por capricho, y el docente lo va a preguntar:

- El **consumer simple** es la ruta caliente: garantiza que ningún evento se pierda y mantiene el balance actualizado en segundos. Es lo que hace que el dashboard esté vivo durante la demo.
- El **job de Spark** es la ruta fría: recorre todo el histórico del topic en lote y recalcula el balance desde cero. Sirve para (a) demostrar procesamiento distribuido, que la rúbrica evalúa aparte, y (b) **reconciliar**: si el consumer se cayó y perdió algo, Spark lo detecta al comparar su resultado con el incremental.

Ese segundo punto es la respuesta fuerte en la defensa: es una lambda architecture en miniatura —capa de velocidad + capa de lotes— y la justificación no es "porque lo pedían" sino "porque el incremental es rápido pero frágil y el batch es lento pero autoritativo".

---

## 3. Estructura del repositorio

```
Bolsa_Valores-BigData/
├── README.md
├── docker-compose.yml
├── .env.example
├── .gitignore
├── docs/
│   ├── contexto.md
│   ├── plan_ejecucion.md
│   ├── arquitectura.png
│   ├── bitacora.md
│   ├── decisiones/            # ADR-001 … ADR-012
│   ├── pruebas_carga.md       # números propios: throughput, lag, pérdidas
│   └── guion_defensa.md
├── generador/
│   ├── static/index.html      # UI: envío individual y por lotes
│   └── modelo_ordenes.py      # Pareto, horarios, ruido, imperfecciones
├── api/
│   ├── main.py                # FastAPI: ingesta + consulta
│   ├── productor.py
│   ├── esquema.py
│   ├── requirements.txt
│   └── Dockerfile
├── consumer/
│   ├── consumer.py            # limpieza + upsert incremental
│   ├── requirements.txt
│   └── Dockerfile
├── spark/
│   ├── job_balance.py
│   └── Dockerfile
├── dashboard/
│   ├── index.html             # ranking general
│   └── detalle.html           # detalle por acción
├── nginx/nginx.conf
└── scripts/
    ├── init-mongo-shard.sh
    ├── crear-topic.sh
    ├── prueba_carga.py
    └── demo_caida_nodo.sh
```

Convención: **todo en español** (archivos, campos, endpoints, comentarios), consistente con `contexto.md` §5. Los comentarios explican el *por qué*, no el *qué* — son mis notas para la defensa.

---

## 4. Cronograma

Horas efectivas. Total ≈ 23 h en 3 días (9 + 9 + 5).

### Día 1 — sábado 01/08 · Fundamentos e ingesta (≈ 9 h)

**1.1 Infraestructura base (2 h)**

- `git init`, primer push al repo vacío, `.gitignore` (Python + Docker).
- `docker-compose.yml`: Kafka (KRaft, sin ZooKeeper), MongoDB, Nginx, api-1, api-2.
  KRaft porque ZooKeeper está deprecado desde Kafka 3.5 — punto gratis si lo menciono en la defensa.
- Crear el topic `ordenes-bolsa` con **3 particiones**.
- ✅ Checkpoint: `docker compose ps` todo en `healthy`.

**1.2 Modelo del evento (1 h)**

Campos mínimos de la consigna (Fase 1) más los que justifico yo:

```json
{
  "id_orden": "uuid4",
  "symbol": "AAPL",
  "id_inversor": "INV-004821",
  "tipo": "COMPRA",
  "cantidad": 250,
  "precio": 189.42,
  "monto": 47355.00,
  "moneda": "USD",
  "timestamp": "2026-08-01T14:32:11.482Z",
  "origen": "web|lote"
}
```

Decisiones defendibles:

- `monto` se persiste aunque sea derivable de `cantidad × precio`: se guarda el valor **al momento de la orden**; recalcularlo después con otro precio daría un número distinto. Desnormalización deliberada, típica de modelos documentales.
- `id_orden` como UUID permite deduplicar sin coordinación central.
- La *key* de Kafka es `symbol`, no `id_orden`: eso es lo que garantiza orden por acción dentro de una partición.

→ ADR-001 (modelo del evento), ADR-002 (key de particionamiento).

**1.3 Generador con realismo (2.5 h)**

Es lo que la rúbrica evalúa como "variabilidad e imperfecciones controladas". Sin esto el generador vale 1 de 4.

1. **Universo**: ~40 símbolos con `peso` y `precio_base`, líquidos (AAPL, MSFT, NVDA…) e ilíquidos.
2. **Pareto**: ~20% de los símbolos concentran ~80% del volumen, vía muestreo ponderado (`random.choices(weights=…)`). Esto es lo que justifica el *hashed sharding*: con rangos, el shard de las líquidas sería un hot shard.
3. **Perfil horario**: multiplicador de volumen por hora simulada, con pico en apertura y cierre.
4. **Precio en movimiento**: caminata aleatoria `precio *= 1 + N(0, 0.002)`. Barato y hace la demo mucho más creíble que un precio fijo.
5. **Imperfecciones controladas (~2 % de los eventos, con flag)**: duplicados (mismo `id_orden`), campos faltantes o `null`, `cantidad` negativa o cero, `timestamp` mal formado.
   Deliberado: es lo que le da trabajo real al paso de limpieza. Sin datos sucios, la limpieza del consumer es código muerto que no puedo defender.
6. **Dos modos**: `POST /api/ordenes` (individual) y `POST /api/ordenes/lote?n=5000` (masivo).

→ ADR-003 (realismo del generador).

**1.4 API productora + Nginx (2 h)**

- FastAPI con los dos endpoints de ingesta. Validación Pydantic **permisiva**: las órdenes malformadas se aceptan y se publican igual, porque la limpieza es responsabilidad del procesamiento, no de la ingesta. Rechazarlas en la API dejaría al criterio de procesamiento sin nada que limpiar.
- Producer con `acks=all`, `enable.idempotence=true`, `linger.ms=5`, `batch.size` alto para el modo lote.
  `acks=all` es la respuesta directa a la pregunta sobre pérdida de eventos: el líder no confirma hasta que las réplicas ISR escribieron.
- El envío por lotes usa `produce()` en bucle y **un solo** `flush()` al final, no `flush()` por mensaje. Esa diferencia es exactamente la pregunta 1 de la guía de investigación, y voy a tener el número medido para responderla.
- Nginx round-robin sobre api-1 y api-2 (adapto el `nginx.conf` del laboratorio de clase).

→ ADR-004 (acks e idempotencia), ADR-005 (validación permisiva).

**1.5 Medición de throughput (1.5 h)**

Entregable explícito: *"Midan su propio throughput. Documenten el número."*

- `scripts/prueba_carga.py`: dispara N órdenes y mide órdenes/segundo end-to-end.
- Tres escenarios, cada uno con su número anotado: (a) individual, una petición por orden; (b) lote de 1 000; (c) lote de 50 000 (el pico).
- Con `kafka-consumer-groups --describe` observar el **lag** durante el pico: demuestra que Kafka absorbe la ráfaga y el consumer la drena después. Es la evidencia de "manejo de picos sin pérdida".
- Todo a `docs/pruebas_carga.md`.
- ✅ Checkpoint Día 1: **el pico entra íntegro a Kafka** (conteo del topic = enviado). Si no cuadra, no se avanza.

### Día 2 — domingo 02/08 · Procesamiento, almacenamiento, visualización (≈ 9 h)

**2.1 Consumer de ingesta (2.5 h)**

| Caso | Qué hago | Por qué |
|---|---|---|
| JSON inválido | descarto + cuento | no es recuperable |
| `id_orden` duplicado | descarto (índice único) | si el consumer reprocesa tras un reinicio, no infla el balance |
| `cantidad <= 0` | descarto | orden inválida de negocio |
| campo opcional faltante | valor por defecto | no justifica perder el evento |
| `timestamp` inválido | hora de ingesta + `timestamp_corregido: true` | preservo el evento y dejo rastro |

El descarte no es silencioso: cada categoría se cuenta y se expone en `/api/salud`. Poder decir *"de 50 000 órdenes se descartaron 1 043, repartidas así"* vale mucho más que decir "limpio los datos".

Escritura en Mongo:

- `ordenes_crudas`: insert, índice único en `id_orden`.
- `balance_exposicion`: `update_one(..., upsert=True)` con `$inc` sobre `total_compra`, `total_venta`, `n_ordenes`. Usar `$inc` en vez de leer-modificar-escribir hace la agregación segura ante concurrencia.
- Commit de offsets **manual y posterior a la escritura en Mongo** (`enable.auto.commit=false`). Da semántica *at-least-once*, y el índice único sobre `id_orden` la convierte en efectivamente-una-vez. Es la respuesta completa a "cómo garantizas que no se pierdan eventos". El código de clase (`PizzeriaApi`) usa auto-commit; aquí me aparto a propósito y hay que poder explicar por qué.

Fórmula del balance:

```
exposicion_neta = total_compra − total_venta
volumen_total   = total_compra + total_venta
sesgo           = exposicion_neta / volumen_total    # −1 (venta pura) … +1 (compra pura)
```

El `sesgo` normalizado hace comparable una acción de 10 M con una de 50 K. Es una decisión propia, no algo que pidiera la consigna, y es buen material de defensa.

→ ADR-006 (limpieza y deduplicación), ADR-007 (commit manual, at-least-once).

**2.2 MongoDB: modelo y sharding (2 h)**

- Documental: 1 documento por acción en `balance_exposicion`. Justificación para la pregunta 4 de la guía: documento pequeño y estable que se actualiza en el sitio con `$inc`, sin joins; las órdenes crudas no tienen esquema fijo garantizado. Un modelo relacional exigiría `GROUP BY` sobre millones de filas para la misma consulta.
- **Sharding como prueba de concepto**: `mongos` + config server + 2 shards, cada uno replica set de un nodo (basta para demostrar el mecanismo sin ahogar la laptop).
  - `sh.shardCollection("bolsa.ordenes_crudas", { symbol: "hashed" })`
  - `balance_exposicion` **no** se shardea: son ~40 documentos.
  - Demostrar con `sh.status()` y `db.ordenes_crudas.getShardDistribution()` que los chunks quedan repartidos. **Esa captura es la evidencia del criterio de escalabilidad — guardarla.**
- *Hashed* sobre rangos: mi generador es Pareto por diseño, así que un rango sobre `symbol` mandaría todas las líquidas al mismo shard. Costo aceptado: se pierden las consultas por rango de símbolo, que este sistema no necesita.

→ ADR-008 (documental sobre relacional), ADR-009 (hashed sobre rangos).

**2.3 Job de Spark (2 h)**

- PySpark batch sobre el topic completo (`startingOffsets: earliest`, `endingOffsets: latest`): parsea el JSON, agrupa por `symbol` y `tipo`, escribe en `balance_batch`.
- Se corre como contenedor con `spark-submit`, no desde un notebook: se ve mejor y es reproducible en la demo.
- **Riesgo conocido**: el conector `spark-sql-kafka-0-10` se baja con `--packages` y necesita red. **Mitigación: descargar el jar el Día 1 y montarlo en la imagen.** Plan B si sigue fallando: Spark lee las órdenes crudas exportadas a Parquet.
- Añadir **reconciliación**: comparar `balance_exposicion` (incremental) con `balance_batch` (Spark) y mostrar la diferencia. Si es cero, la consistencia se demuestra, no se afirma.
- Este job responde a "procesar cerca del dato / MapReduce": el `groupBy` es literalmente un map-reduce, cada ejecutor procesa su partición sin traer los datos al driver.

→ ADR-010 (híbrido: capa de velocidad + capa de lotes).

**2.4 API de consulta + dashboard (2.5 h)**

- `GET /api/balance` → ranking por `|exposicion_neta|`
- `GET /api/balance/{symbol}` → detalle de una acción
- `GET /api/ordenes/{symbol}?limite=50` → feed reciente
- `GET /api/salud` → contadores de ingesta, descartes por categoría, lag del consumer
- Dashboard: HTML + `fetch` + `setInterval(3000)`, sin librerías de gráficos, mismo patrón del proyecto Mundial y de `PizzeriaApi`. Dos pantallas: ranking → clic → detalle.
- **Requisito crítico de la defensa**: *"para una acción específica que el docente elija en el momento"*. Por tanto el detalle necesita **campo de búsqueda por símbolo**, no solo navegación por clic. Si el docente pide `TSLA` y no está en el top 10, tengo que poder escribirlo. Este detalle decide si visualización vale 4 o vale 2.
- ✅ Checkpoint Día 2: **pipeline de punta a punta**. Disparo 10 000 órdenes desde el navegador y el dashboard cambia solo.

### Día 3 — lunes 03/08 · Resiliencia, documentación, ensayo (≈ 5 h)

**3.1 Pruebas de resiliencia (1.5 h)**

El docente pedirá una modificación no anticipada. Los tres escenarios más probables, **ensayados de antemano**:

1. *"Duplica el volumen en vivo"* → subir `n` en el generador y/o `docker compose up -d --scale api=3`. Mostrar el lag subiendo y bajando.
2. *"Simula la caída de un nodo"* → `docker stop bolsa-api-2`: Nginx reparte al resto vía `proxy_next_upstream` y no se pierde ninguna orden. Mejor aún con `docker stop bolsa-consumer`: Kafka retiene, y al reiniciar el consumer retoma **desde su último offset commiteado** y drena el atraso. Esa es *la* demostración de que Kafka no pierde eventos.
3. *"Agrega una partición"* → `kafka-topics --alter --partitions 6`, explicando el efecto en el paralelismo y que el orden solo se garantiza dentro de cada partición.

Cada uno se ejecuta una vez y se cronometra. Un comando que ya corrí no falla en vivo.

**3.2 Bitácora y README (1.5 h)**

- `docs/bitacora.md` con los ADR-001…012: contexto → decisión → alternativa descartada → consecuencias (incluidas las negativas).
- **Cada ADR lleva un número propio.** "Elegí lotes porque son más rápidos" vale poco; "el individual dio 340 órdenes/s y el lote 18 500 órdenes/s, 54× más" vale los 4 puntos. Los números salen de `pruebas_carga.md`.
- README: arquitectura en 5 líneas, `docker compose up -d`, cómo abrir generador y dashboard, cómo lanzar Spark, cómo correr la prueba de carga.
- Actualizar `contexto.md` §2: sigue con los placeholders `[Nombre 1]` y `[Nombre del docente]`.

**3.3 Preparación de la defensa (2 h)**

Vale 8 puntos: el bloque de mayor retorno por hora del proyecto.

- `docs/guion_defensa.md` con las **7 preguntas de investigación** respondidas con mis palabras, cada una apuntando a la línea de código o al número que la evidencia:
  1. individual vs. lote → mis dos números y el papel de `linger.ms`/`batch.size`
  2. topic, partición, offset → mi topic de 3 particiones y qué pasa al subir a 6
  3. no perder eventos → `acks=all` + réplicas ISR + commit manual + retención del log
  4. documental vs. relacional → mi documento de balance y el `GROUP BY` que me ahorro
  5. cerca del dato → mi `groupBy` de Spark ejecutándose por partición
  6. cálculo de la exposición → mi fórmula y el `sesgo` normalizado
  7. escalabilidad/disponibilidad/costo → particiones, réplicas, shards y qué cuesta cada uno
- **Guion de demo de 8 minutos**, cronometrado: arranque → orden individual → lote de 50 000 → dashboard moviéndose → detalle de la acción que pida el docente → `sh.status()` → matar un nodo → recuperación → Spark reconciliando.
- **Autoevaluación y coevaluación** (entregable explícito, fácil de olvidar). La coevaluación aplicaba a equipos de 2–3; como ahora es individual, conviene **preguntarle al docente** cómo se maneja.
- Ensayo completo en voz alta, una vez, con cronómetro.

**Martes 04/08**: día colchón. Si todo salió, se usa para repetir el ensayo. Nunca para empezar algo nuevo.

---

## 5. ADRs previstos

| ADR | Decisión | Alternativa descartada |
|---|---|---|
| 001 | Modelo del evento de orden bursátil | esquema mínimo sin `monto` ni `moneda` |
| 002 | Un topic particionado por `symbol` | un topic por acción |
| 003 | Generador Pareto + imperfecciones | distribución uniforme |
| 004 | `acks=all` + productor idempotente | `acks=1` (más rápido, con ventana de pérdida) |
| 005 | Validación permisiva en ingesta | rechazar en la API con 422 |
| 006 | Deduplicación por índice único en `id_orden` | deduplicación en memoria del consumer |
| 007 | Commit manual de offsets (at-least-once) | auto-commit (patrón de `PizzeriaApi`) |
| 008 | MongoDB documental | PostgreSQL relacional |
| 009 | Hashed sharding sobre `symbol` | sharding por rangos |
| 010 | Híbrido consumer + Spark | solo consumer, o solo Spark |
| 011 | Python/FastAPI en todo el stack | .NET 8 |
| 012 | Todo en docker-compose | instalación nativa |

Formato: **Contexto → Decisión → Alternativa descartada y por qué → Consecuencias (incluidas las negativas)**. Admitir un costo ("el hashed sharding me impide consultas por rango de símbolo") da más credibilidad que presentar la decisión como gratis.

---

## 6. Riesgos y plan de recorte

Con 3 días importa más saber qué soltar que qué agregar.

| Riesgo | Prob. | Mitigación / recorte |
|---|---|---|
| El cluster sharded de Mongo no arranca | media | **Recorte 1**: Mongo de un solo nodo. Se pierde parte de escalabilidad (4 pts) pero el diseño de sharding queda documentado en la bitácora con la configuración intentada. El pipeline no se bloquea. |
| El conector Kafka de Spark falla | media | Jar descargado el Día 1. Plan B: Spark lee Parquet exportado desde Mongo. |
| Docker Desktop sin recursos | media | Bajar a 2 particiones y 1 shard; lote de 20 000 en vez de 50 000. |
| El lote masivo tumba la API | baja | Es un hallazgo, no un fracaso: se documenta, se aplica backpressure o envío por chunks y se explica. Documentar un fallo y su solución es exactamente lo que pide la Fase 2. |
| Sin tiempo el Día 3 | media | **Recorte 2**: Spark se reduce a un `groupBy` mínimo. **Nunca se recorta la bitácora ni el ensayo** — juntos valen 12 pts y cuestan 3 h. |

**Orden de sacrificio**: sharding real → job de Spark elaborado → segunda API + Nginx → pulido visual del dashboard.
**Nunca se sacrifica**: pipeline funcional de punta a punta, bitácora con números propios, ensayo de la defensa.

---

## 7. Checkpoints de decisión

- **Sábado, fin del día**: ¿el pico llega íntegro a Kafka? Si no, el Día 2 empieza arreglando eso y se activa el Recorte 1.
- **Domingo, mediodía**: ¿el consumer escribe en Mongo? Si no, se congela Spark y se prioriza el pipeline básico.
- **Domingo, fin del día**: ¿el dashboard muestra datos reales? Si no, el Día 3 se dedica entero a cerrarlo y se activa el Recorte 2.

---

## 8. Primer paso concreto

1. `git clone https://github.com/LuisMedina420/Bolsa_Valores-BigData.git`
2. Crear la estructura de §3 y el `.gitignore`.
3. Escribir `docker-compose.yml` con Kafka en KRaft + MongoDB y levantarlo.
4. Confirmar `docker compose ps` en verde **antes** de escribir una línea de Python.

Nada de código de aplicación hasta que la infraestructura arranque. Depurar Kafka y depurar mi propio código a la vez es la forma más rápida de perder medio día.
