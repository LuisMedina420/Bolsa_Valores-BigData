# Plataforma de Bolsa de Valores en Tiempo Real

Proyecto integrador — Big Data (IF350), Universidad Católica de Honduras.

Infraestructura de datos que genera, ingiere, procesa y visualiza un flujo
masivo de órdenes de compra/venta de acciones, calculando en tiempo real el
**balance de exposición** por acción.

## Arquitectura

```
Navegador (generador)  →  Nginx  →  API ×2 (FastAPI)  →  Kafka
                                                          │
                                       ┌──────────────────┴──────────────────┐
                                       ▼                                     ▼
                              consumer (ruta caliente)            Spark (ruta fría)
                              balance incremental                 reproceso por lotes
                                       └──────────────────┬──────────────────┘
                                                          ▼
                                                      MongoDB
                                                          ▼
                                             API de consulta → Dashboard
```

El **consumer** mantiene el balance actualizado en segundos; el **job de Spark**
recorre el topic completo y recalcula desde cero para reconciliar. Es una
*lambda architecture* en miniatura: capa de velocidad rápida pero frágil, capa
de lotes lenta pero autoritativa. Detalle en
[`docs/decisiones/`](docs/decisiones/).

## Puesta en marcha

Requisitos: Docker Desktop.

```bash
cp .env.example .env
docker compose up -d
docker compose ps
```

`bolsa-crear-topic` aparece como `Exited (0)`: es correcto, es un servicio de un
solo uso que crea el topic y termina. Su salida (`docker compose logs
crear-topic`) muestra el topic con sus 3 particiones. El resto debe quedar en
`running` / `healthy`.

| Qué | Dónde |
|---|---|
| Generador de órdenes | http://localhost:8080/generador/ |
| Dashboard — ranking de exposición | http://localhost:8080/panel/ |
| Dashboard — detalle de una acción | http://localhost:8080/panel/detalle.html?symbol=TSLA |
| Documentación de la API | http://localhost:8080/docs |
| API-1 directa (sin balanceador) | http://localhost:8001 |
| API-2 directa | http://localhost:8002 |

### Reproceso por lotes con Spark

No arranca con el stack: es un job que empieza, calcula y termina.

```bash
docker compose run --rm spark
```

Recorre el topic completo, recalcula el balance desde cero y lo **reconcilia**
contra el que mantiene el consumer. El resultado aparece en el dashboard y se
guarda en la colección `reconciliaciones`.

### Cluster sharded de MongoDB (prueba de concepto)

Stack independiente, para no arriesgar el pipeline principal:

```bash
docker compose -f docker-compose.sharding.yml up -d
docker compose -f docker-compose.sharding.yml run --rm init-sharding
pip install pymongo && python scripts/demo_sharding.py
```

Carga 50 000 órdenes a través de `mongos` y mide cómo se reparten los chunks
entre los dos shards. La salida de este script es la evidencia del criterio de
escalabilidad.

## Prueba de carga

Genera `docs/pruebas_carga.md` con los números medidos en esta máquina. Solo usa
biblioteca estándar: no hay que instalar nada.

```bash
python scripts/prueba_carga.py
```

Tres escenarios: 200 órdenes individuales, lote de 1 000 y lote de 50 000.

Conteo autoritativo de lo que entró al topic:

```bash
docker exec bolsa-kafka kafka-run-class kafka.tools.GetOffsetShell \
  --bootstrap-server localhost:9092 --topic ordenes-bolsa
```

## Endpoints

**Ingesta**

| Método | Ruta | Qué hace |
|---|---|---|
| POST | `/api/ordenes` | Publica una orden (la genera el servidor si no se envía cuerpo) |
| POST | `/api/ordenes/lote?n=50000` | Genera y publica N órdenes con un único `flush()` |

**Consulta**

| Método | Ruta | Qué hace |
|---|---|---|
| GET | `/api/balance?ordenar_por=exposicion` | Ranking de acciones por exposición |
| GET | `/api/balance/{symbol}` | Detalle de una acción (búsqueda directa) |
| GET | `/api/ordenes/{symbol}?limite=50` | Últimas órdenes de una acción |
| GET | `/api/reconciliacion` | Última comparación consumer vs. Spark |

**Operación**

| Método | Ruta | Qué hace |
|---|---|---|
| GET | `/api/salud` | Entregas a Kafka, descartes por categoría, volumen en Mongo |
| GET | `/api/universo` | Catálogo de acciones, precios vivos, hora de sesión |
| GET | `/api/instancia` | Qué instancia respondió (para ver el balanceo) |

## Estructura

```
comun/esquema.py            modelo del evento + limpieza
                            (compartido por API, consumer y Spark — a propósito)
generador/modelo_ordenes.py generador Pareto con imperfecciones controladas
generador/static/           interfaz web del generador
api/main.py                 ingesta + consulta
api/productor.py            productor Kafka (acks=all, idempotente)
consumer/consumer.py        limpieza, deduplicación y balance incremental
spark/job_balance.py        reproceso por lotes y reconciliación
dashboard/index.html        ranking de exposición
dashboard/detalle.html      detalle por acción, con búsqueda directa
scripts/                    topic, índices, sharding, prueba de carga
docs/decisiones/            ADR — una decisión por archivo
docs/bitacora.md            índice de decisiones y hilo argumental
docs/plan_ejecucion.md      cronograma, riesgos y plan de recorte
```

## Cómo se garantiza que no se pierdan eventos

Tres mecanismos encadenados; ninguno funciona solo:

1. **API → broker**: `acks=all` (el líder no confirma hasta que las réplicas
   ISR escribieron) + productor idempotente (los reintentos no duplican).
2. **Broker → Mongo**: commit manual de offsets **después** de que Mongo
   confirme. Si el consumer muere, se reprocesa; nunca se pierde.
3. **Duplicados del reproceso**: índice único sobre `id_orden`. El
   at-least-once del paso 2 se convierte en efectivamente-una-vez.

Detalle en [ADR-004](docs/decisiones/ADR-004-acks-e-idempotencia.md),
[ADR-006](docs/decisiones/ADR-006-deduplicacion-por-indice-unico.md) y
[ADR-007](docs/decisiones/ADR-007-commit-manual-de-offsets.md).

## Comandos útiles

```bash
# Ver el balanceo de Nginx alternando instancias
for i in 1 2 3 4; do curl -s localhost:8080/api/instancia; echo; done

# Simular la caída de un nodo de API
docker stop bolsa-api-2       # el generador sigue funcionando sin errores
docker start bolsa-api-2

# LA demostración de que Kafka no pierde eventos:
docker stop bolsa-consumer                      # 1. matar el consumer
#    ...generar 50 000 órdenes desde el generador...
docker exec bolsa-kafka kafka-consumer-groups \
  --bootstrap-server localhost:9092 --describe --group grupo-balance   # 2. ver el LAG
docker start bolsa-consumer                     # 3. verlo drenar hasta 0

# Escalar horizontalmente en vivo
docker compose up -d --scale api-1=3

# Inspeccionar el topic
docker exec bolsa-kafka kafka-topics \
  --bootstrap-server localhost:9092 --describe --topic ordenes-bolsa

# Leer mensajes crudos del topic
docker exec bolsa-kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 --topic ordenes-bolsa --from-beginning --max-messages 5

# Volver a cero
docker compose down -v && docker compose up -d
```

## Estado

- [x] Día 1 — infraestructura, generador, ingesta a Kafka, medición de throughput
- [x] Día 2 — consumer, sharding, job de Spark con reconciliación, dashboard completo
- [x] Día 3 — pruebas de resiliencia, guion de defensa, autoevaluación

### Resultados medidos

| Métrica | Valor |
|---|---|
| Throughput individual vs. por lotes | 44 → **3 578** órdenes/s (**81×**) |
| Reconciliación consumer vs. Spark | **419 314 = 419 314**, diferencia **0** |
| Tasa de descarte | 1,27% (663 de 52 200), desglosada por categoría |
| Concentración Pareto (top 8 de 42) | **79,2%** del volumen |
| Reparto entre shards | 46,4% / 53,6%; mega-caps **4 y 4** |

Detalle en [`docs/bitacora.md`](docs/bitacora.md).

### Documentos clave

| Archivo | Qué contiene |
|---|---|
| [`docs/bitacora.md`](docs/bitacora.md) | Índice de las 12 decisiones, hilo argumental y números medidos |
| [`docs/guion_defensa.md`](docs/guion_defensa.md) | Las 7 preguntas respondidas, demo de 8 min, retos y respuestas |
| [`docs/autoevaluacion.md`](docs/autoevaluacion.md) | Evaluación contra la rúbrica, errores cometidos y aprendizajes |
| [`docs/plan_ejecucion.md`](docs/plan_ejecucion.md) | Cronograma, riesgos y plan de recorte |

### Pruebas de resiliencia

```powershell
.\scripts\demo_resiliencia.ps1          # escenarios 1 y 2
.\scripts\demo_resiliencia.ps1 -Escenario 3   # aumentar particiones (irreversible)
```
