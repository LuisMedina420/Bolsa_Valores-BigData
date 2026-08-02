# Contexto de build = raíz del repo (ver docker-compose.yml), porque la imagen
# necesita también generador/ y comun/.
FROM python:3.11-slim

WORKDIR /app

# Dependencias primero, en su propia capa: cambiar una línea de main.py no debe
# obligar a reinstalar confluent-kafka. En 3 días, cada rebuild de 90 s cuenta.
COPY api/requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt

COPY comun/     /app/comun/
COPY generador/ /app/generador/
COPY dashboard/ /app/dashboard/
COPY api/       /app/api/

ENV PYTHONPATH=/app:/app/api
ENV PYTHONUNBUFFERED=1

EXPOSE 8000

# Un solo worker por contenedor: la escala horizontal se hace con más
# contenedores (api-1, api-2, ...), que es lo que se puede demostrar apagando
# uno. Varios workers dentro del mismo contenedor no demuestran nada y además
# multiplicarían los productores Kafka y sus colas en memoria.
CMD ["uvicorn", "api.main:app", "--host", "0.0.0.0", "--port", "8000", "--workers", "1"]
