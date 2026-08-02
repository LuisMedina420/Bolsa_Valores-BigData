# ADR-011 — Python en todo el stack

Fecha: 2026-08-01 · Estado: aceptada

## Contexto

En clase se trabajó con .NET 8 (`PizzeriaApi`, con `Confluent.Kafka`). El
proyecto necesita cuatro piezas ejecutables: generador, API productora, consumer
y job de Spark. Hay 3 días y una sola persona.

## Decisión

**Python 3.11 en todo**: FastAPI + `confluent-kafka` + `pymongo` + PySpark.

El factor decisivo es Spark. PySpark es el binding de primera clase de Spark; la
alternativa desde .NET sería *.NET for Spark*, un proyecto cuyo soporte está
efectivamente muerto. Quedaría entonces mezclar dos lenguajes: .NET para
API/consumer y Python para Spark. Eso significa dos toolchains, dos formatos de
imagen Docker y —lo más caro— **dos implementaciones de la limpieza de órdenes**,
que tendrían que dar exactamente el mismo resultado para que la reconciliación
del Día 2 signifique algo. Con un solo lenguaje, `limpiar_orden()` es una única
función que los tres componentes importan.

Con 3 días, cada lenguaje adicional es tiempo de depuración que no hay.

## Alternativa descartada: .NET 8 para la API y el consumer

A favor tenía un argumento fuerte: el patrón de `PizzeriaApi` ya está probado en
clase y reduce el riesgo de lo desconocido.

Se descartó porque obliga a un segundo stack solo para Spark, y porque duplica
la lógica de limpieza. El riesgo que se evita (aprender FastAPI) es menor que el
que se asume (dos implementaciones que deben coincidir exactamente).

Compensación: los patrones de `PizzeriaApi` se conservan, traducidos —
configuración por variables de entorno, un endpoint de estado, productor único
por proceso. Lo que cambia es la sintaxis, no el diseño. Con una excepción
deliberada: `PizzeriaApi` usa auto-commit de offsets y aquí se usa commit
manual, por las razones de ADR-007.

## Alternativa descartada: Node.js

Ecosistema de Kafka correcto (`kafkajs`) y HTTP muy rápido. Mismo problema que
.NET con Spark, y sin la ventaja de ser lo ya visto en clase.

## Consecuencias

**A favor**

- Un solo `requirements.txt`, una sola imagen base, un solo depurador.
- `comun/esquema.py` compartido literalmente por API, consumer y Spark: la
  reconciliación compara dos rutas de cálculo, no dos implementaciones distintas
  de la misma limpieza.
- PySpark es la vía natural y documentada para el job de lotes.

**En contra (aceptado)**

- Python es más lento por operación que .NET. Importa poco aquí: el cuello de
  botella de la ingesta es la red y el broker, no la CPU del proceso, y
  `confluent-kafka` es un envoltorio sobre `librdkafka` en C — el trabajo
  pesado ya ocurre fuera de Python.
- El GIL limita el paralelismo dentro de un proceso. Mitigado por diseño: la
  escala es horizontal (más contenedores), que además es lo que se puede
  demostrar apagando uno.
- Se pierde el aprovechamiento directo del código de clase. Coste real, asumido
  a cambio de no mantener dos stacks.
