# Imagen de Spark con el conector de Kafka YA INCLUIDO.
#
# Esta es la decisión importante de este archivo. La forma habitual de usar el
# conector es:
#     spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3
# que descarga los jars de Maven EN TIEMPO DE EJECUCIÓN. Eso significa que el
# job necesita red —y que Maven Central responda— justo en el momento de la
# demostración. Es un riesgo innecesario en una defensa en vivo.
#
# Aquí los jars se descargan al construir la imagen y quedan dentro. El job
# arranca sin red y sin sorpresas.

FROM apache/spark:3.5.3-scala2.12-java11-python3-ubuntu

USER root

WORKDIR /app

# --- Jars del conector Kafka ---
# Las cuatro dependencias, con versiones que deben coincidir con Spark 3.5.3.
# Descuadrar estas versiones produce NoSuchMethodError en tiempo de ejecución,
# que es de los errores más opacos de diagnosticar.
ARG SPARK_V=3.5.3
ARG SCALA_V=2.12
ARG KAFKA_CLIENTS_V=3.4.1
ARG COMMONS_POOL_V=2.11.1
ARG M2=https://repo1.maven.org/maven2

RUN set -eux; \
    cd /opt/spark/jars; \
    curl -fsSLO ${M2}/org/apache/spark/spark-sql-kafka-0-10_${SCALA_V}/${SPARK_V}/spark-sql-kafka-0-10_${SCALA_V}-${SPARK_V}.jar; \
    curl -fsSLO ${M2}/org/apache/spark/spark-token-provider-kafka-0-10_${SCALA_V}/${SPARK_V}/spark-token-provider-kafka-0-10_${SCALA_V}-${SPARK_V}.jar; \
    curl -fsSLO ${M2}/org/apache/kafka/kafka-clients/${KAFKA_CLIENTS_V}/kafka-clients-${KAFKA_CLIENTS_V}.jar; \
    curl -fsSLO ${M2}/org/apache/commons/commons-pool2/${COMMONS_POOL_V}/commons-pool2-${COMMONS_POOL_V}.jar

RUN pip install --no-cache-dir pymongo==4.10.1 pydantic==2.10.4

# comun/ va dentro: el job usa la MISMA limpiar_orden() que el consumer, que es
# lo que hace significativa la reconciliación (ADR-010).
COPY comun/ /app/comun/
COPY spark/ /app/spark/

ENV PYTHONPATH=/app
ENV PYTHONUNBUFFERED=1

CMD ["/opt/spark/bin/spark-submit", "--master", "local[*]", "/app/spark/job_balance.py"]
