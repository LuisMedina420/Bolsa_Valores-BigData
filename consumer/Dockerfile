# Contexto de build = raíz del repo: el consumer importa comun/esquema.py, la
# MISMA función de limpieza que usa la API. Duplicarla aquí sería el error que
# haría inútil la reconciliación contra Spark (ADR-011).
FROM python:3.11-slim

WORKDIR /app

COPY consumer/requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt

COPY comun/    /app/comun/
COPY consumer/ /app/consumer/

ENV PYTHONPATH=/app
ENV PYTHONUNBUFFERED=1

# Sin `-u` o PYTHONUNBUFFERED, los prints se quedan en el buffer y
# `docker logs` no muestra nada durante la demo. Detalle menor, efecto grande
# cuando hay que enseñar que el consumer está drenando el lag.
CMD ["python", "/app/consumer/consumer.py"]
