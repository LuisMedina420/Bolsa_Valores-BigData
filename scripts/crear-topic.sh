#!/bin/bash
# Crea el topic `ordenes-bolsa` de forma explícita e idempotente.
#
# Se hace aquí y no con auto.create.topics.enable porque el número de particiones
# es una decisión de diseño (ADR-002): define el paralelismo máximo del grupo de
# consumidores. Si el broker lo crea solo, lo hace con 1 partición y sin avisar.

set -euo pipefail

BOOTSTRAP="${KAFKA_BOOTSTRAP:-kafka:9092}"
TOPIC="${KAFKA_TOPIC:-ordenes-bolsa}"
PARTICIONES="${KAFKA_PARTICIONES:-3}"
REPLICACION="${KAFKA_REPLICACION:-1}"

# Las imágenes de Confluent traen `kafka-topics` en el PATH; las de Apache lo
# tienen como /opt/kafka/bin/kafka-topics.sh. Se detecta cuál existe para que el
# script funcione con cualquiera de las dos y no haya que tocarlo si se cambia
# de imagen — que es exactamente lo que pasó una vez.
if command -v kafka-topics >/dev/null 2>&1; then
  KT=kafka-topics
else
  KT=/opt/kafka/bin/kafka-topics.sh
fi

echo "Esperando a Kafka en ${BOOTSTRAP}..."
for i in $(seq 1 30); do
  if "$KT" --bootstrap-server "$BOOTSTRAP" --list >/dev/null 2>&1; then
    break
  fi
  sleep 2
done

# --if-not-exists hace que relanzar el stack no falle ni recree el topic.
"$KT" --bootstrap-server "$BOOTSTRAP" \
      --create --if-not-exists \
      --topic "$TOPIC" \
      --partitions "$PARTICIONES" \
      --replication-factor "$REPLICACION"

echo "--- Descripción del topic ---"
"$KT" --bootstrap-server "$BOOTSTRAP" --describe --topic "$TOPIC"
echo "Topic '${TOPIC}' listo con ${PARTICIONES} particiones."
