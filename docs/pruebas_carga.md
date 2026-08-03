# Pruebas de carga — throughput medido

Generado por `scripts/prueba_carga.py` el 2026-08-02 20:09.
Punto de entrada: `http://localhost:8080`

> Estos son números medidos en esta máquina, no cifras de referencia.
> Son la evidencia que respalda ADR-004 (acks e idempotencia) y la respuesta a
> la pregunta 1 de la guía: *envío individual vs. por lotes*.

## Resultados

| Escenario | Duración | Órdenes/segundo | Sin confirmar / fallos |
|---|---|---|---|
| Individual (200 órdenes) | 4.587 s | **44** | 0 |
| Lote de 1 000 órdenes | 0.28 s | **3 578** (82× vs. individual) | 0 |
| Lote de 50 000 órdenes | 17.28 s | **2 894** (66× vs. individual) | 0 |

## Integridad del pico

| Métrica | Valor |
|---|---|
| Órdenes enviadas en esta corrida | 51 200 |
| Confirmaciones de Kafka antes | 1 000 |
| Confirmaciones de Kafka después | 1 100 |
| Delta de confirmaciones | 100 |
| Entregas fallidas | 0 |

**Lectura**: si el delta de confirmaciones coincide con las órdenes enviadas y
las fallidas son 0, ninguna orden se perdió entre la API y el broker. Nota: la
API tiene dos instancias y `/api/salud` solo reporta la que atendió la consulta,
así que este delta puede quedarse corto — el conteo autoritativo es el del topic.

Conteo real del topic (fuente de verdad):

```bash
docker exec bolsa-kafka /opt/kafka/bin/kafka-run-class.sh \
  kafka.tools.GetOffsetShell --bootstrap-server localhost:9092 --topic ordenes-bolsa
```

Lag del grupo de consumidores durante el pico (Día 2, con el consumer activo):

```bash
docker exec bolsa-kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 --describe --group grupo-balance
```

Ver el LAG subir durante el pico y bajar después es la demostración visual de
que Kafka absorbe la ráfaga: la API nunca frena y el consumer drena a su ritmo.

## Detalle crudo

```json
[
  {
    "escenario": "Individual (200 órdenes)",
    "ordenes": 200,
    "segundos": 4.587,
    "ordenes_seg": 43.6,
    "latencia_mediana_ms": 18.37,
    "latencia_p95_ms": 41.18,
    "fallos": 0,
    "instancias": {
      "API-2": 100,
      "API-1": 100
    }
  },
  {
    "escenario": "Lote de 1 000 órdenes",
    "ordenes": 1000,
    "segundos": 0.28,
    "ordenes_seg": 3577.7,
    "servidor_seg": 0.245,
    "servidor_ordenes_seg": 4074.3,
    "sin_confirmar": 0,
    "publicadas": 1000,
    "instancias": {
      "API-2": 1
    }
  },
  {
    "escenario": "Lote de 50 000 órdenes",
    "ordenes": 50000,
    "segundos": 17.28,
    "ordenes_seg": 2893.5,
    "servidor_seg": 17.267,
    "servidor_ordenes_seg": 2895.6,
    "sin_confirmar": 0,
    "publicadas": 50000,
    "instancias": {
      "API-1": 1
    }
  }
]
```

## Qué anotar en la bitácora

- Throughput individual: **44 órdenes/s**
- Throughput por lotes (mejor caso): **3 578 órdenes/s**
- Ventaja del lote: la diferencia entre ambos NO es magia de Kafka, es
  `linger.ms` + `batch.size` amortizando el coste de red, y un solo `flush()`
  en lugar de N. El coste asumido: entre `produce()` y `flush()` las órdenes
  viven solo en memoria del proceso.
