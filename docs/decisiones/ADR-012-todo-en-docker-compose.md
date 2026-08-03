# ADR-012 — Toda la infraestructura en `docker-compose`

Fecha: 2026-08-01 · Estado: aceptada · Implementa: `docker-compose.yml`

## Contexto

Hay que ejecutar Kafka, MongoDB, dos instancias de API, Nginx y (Día 2) un
consumer y Spark. La máquina de desarrollo es Windows. La defensa es en vivo y
la consigna advierte que el docente pedirá una modificación no anticipada —
típicamente "duplica la carga" o "simula la caída de un nodo".

## Decisión

Todo en un único `docker-compose.yml`. `docker compose up -d` levanta el stack
completo.

El argumento decisivo no es la comodidad de desarrollo, es la **demostrabilidad**.
Los tres retos más probables se responden con un comando delante del docente:

| Reto | Respuesta | Duración |
|---|---|---|
| "Simula la caída de un nodo" | `docker stop bolsa-api-2` | 3 s |
| "Duplica la capacidad" | `docker compose up -d --scale api=3` | 15 s |
| "Demuestra que Kafka no pierde eventos" | `docker stop bolsa-consumer`, generar carga, reiniciarlo y ver el lag drenar | 60 s |

Con instalaciones nativas, cada una de estas respuestas sería una explicación
teórica. La diferencia entre "esto es lo que pasaría" y "mira lo que pasa" son
los 4 puntos del criterio de escalabilidad y disponibilidad.

## Alternativa descartada: instalación nativa en Windows

Es la vía que siguen los apuntes de clase (`instalacionmongo.pdf`). Se descartó:

- Levantar réplicas o shards de Mongo a mano en Windows es laborioso y frágil.
- No hay forma limpia de "matar un nodo" y volver a levantarlo en segundos.
- No es reproducible: si algo se rompe la noche antes, no hay un estado limpio
  al que volver. Con Compose, `docker compose down -v && docker compose up -d`
  devuelve el sistema a cero.

## Alternativa descartada: Kubernetes (kind / minikube)

Demostraría escalabilidad con más autoridad (réplicas declarativas,
auto-recuperación). Se descartó por tiempo: los manifiestos, el ingress y el
registro de imágenes son medio día que en un proyecto de 3 días no existe. El
riesgo de terminar con orquestación a medias y pipeline sin terminar es alto, y
la rúbrica premia el pipeline.

## Decisiones internas que conviene poder justificar

- **Kafka en modo KRaft, sin ZooKeeper.** ZooKeeper está deprecado desde Kafka
  3.5 y eliminado en 4.0. El mismo proceso hace de broker y de controller: un
  contenedor menos y una dependencia menos.
- **Imagen `confluentinc/cp-kafka` y no `apache/kafka`.** Las dos aceptan
  variables `KAFKA_*`, lo que hace fácil creer que son intercambiables. No lo
  son: con `apache/kafka` y nombres de listener personalizados
  (INTERNO/EXTERNO), `KAFKA_ADVERTISED_LISTENERS` no se aplicaba y el broker
  caía de vuelta a `listeners`, muriendo con
  `advertised.listeners cannot use the nonroutable meta-address 0.0.0.0`.
  Confluent respeta los nombres personalizados y usa `/var/lib/kafka/data` como
  ruta de datos. Lección aplicable a la defensa: `advertised.listeners` son las
  direcciones que el broker le **dice al cliente** que use, así que `0.0.0.0`
  —"escucho en todas mis interfaces"— nunca puede ir ahí.
  `scripts/crear-topic.sh` detecta ahora cuál de las dos convenciones de
  binarios está disponible, para no volver a atarse a una imagen.
- **`auto.create.topics.enable=false`.** Sin esto, un typo en el nombre del
  topic crea un topic fantasma con 1 partición y la ingesta parece funcionar
  mientras el consumer no recibe nada. El topic se crea explícitamente en
  `scripts/crear-topic.sh` para que el número de particiones sea una decisión
  visible en el repo (ADR-002).
- **Volúmenes con nombre para Kafka y Mongo.** Necesarios para la demo de
  recuperación: si el log de Kafka se borrase al reiniciar, el consumer no
  tendría de dónde ponerse al día.
- **APIs sin estado.** Todo el estado vive en Kafka y Mongo, así que matar una
  instancia no pierde nada. Es la base de la demo de disponibilidad.
- **Puertos directos además de Nginx** (8001 y 8002). Permiten comprobar que el
  balanceo es real comparando la cabecera `X-Instancia` con y sin balanceador.

## Consecuencias

**A favor**

- Un comando levanta todo; un comando lo devuelve a cero.
- Los retos en vivo se responden ejecutando, no explicando.
- El entorno es idéntico en cualquier máquina con Docker: la defensa no depende
  de esta laptop.

**En contra (aceptado)**

- **Docker Desktop en Windows consume bastante RAM.** El plan de recorte
  contempla bajar a 2 particiones y 1 shard si la máquina no da (ver
  `docs/plan_ejecucion.md`, §6).
- Todo corre en una sola máquina: "nodos distintos" son en realidad
  contenedores del mismo host. La demostración de tolerancia a fallos es válida
  a nivel de proceso, no de hardware. Conviene decirlo antes de que lo pregunten
  — reconocer el límite da más credibilidad que dejar que lo descubran.
- El primer arranque tarda (descarga de imágenes y build). Mitigación: dejarlas
  descargadas antes de la defensa, nunca hacer `docker compose build --no-cache`
  el día de la presentación.
