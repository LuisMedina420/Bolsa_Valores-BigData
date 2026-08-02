# ADR-005 — Validación permisiva en la ingesta

Fecha: 2026-08-01 · Estado: aceptada
Implementa: `comun/esquema.py` (`OrdenEntrada`), `api/main.py`

## Contexto

FastAPI y Pydantic invitan a validar estrictamente en el borde: se declara el
modelo, y cualquier petición que no encaje recibe un 422 automático. Es la
práctica habitual y normalmente la correcta.

Aquí choca de frente con dos decisiones ya tomadas: el generador inyecta
imperfecciones a propósito (ADR-003) y el consumer tiene que demostrar que las
limpia (ADR-006). Si la API rechazara las órdenes malformadas, nunca llegarían
al pipeline y no habría nada que limpiar.

## Decisión

`OrdenEntrada` declara **todos los campos opcionales** y acepta campos extra
(`extra="allow"`). `cantidad` y `precio` se tipan como `Any` porque pueden
llegar como texto, negativos o vacíos. **La API no rechaza ninguna orden**: todo
lo que entra se publica en Kafka.

La validación ocurre una sola vez, más adelante, en `limpiar_orden()`, que es
compartida por consumer y Spark.

## Razones, más allá de la conveniencia para la rúbrica

1. **La ingesta debe ser barata.** Validar a fondo consume CPU justo en el punto
   donde llega el pico. La API tiene que absorber la ráfaga y pasarla a Kafka;
   cuanto menos haga por mensaje, mejor aguanta.

2. **Un rechazo es una pérdida sin rastro.** Un 422 deja el evento fuera del
   sistema para siempre. Guardándolo crudo, si mañana se descubre que el bug
   estaba en el parser y no en el dato, se puede reprocesar el topic entero. Con
   el 422, ese dato no existe en ninguna parte.

3. **Separación de responsabilidades.** Ingesta = capturar y no perder.
   Procesamiento = decidir qué es válido. Mezclarlas hace que un cambio en las
   reglas de negocio obligue a redesplegar la capa de entrada.

## Alternativa descartada: validación estricta con 422

La opción por defecto. Se descartó por las tres razones anteriores. El
contraargumento legítimo —"así entra basura al sistema"— es cierto, y por eso la
basura se cuenta y se expone por categoría en `/api/salud` en lugar de
descartarse en silencio.

## Alternativa descartada: dos topics (válidas y `dead-letter`)

Un patrón sólido en producción: la API valida y desvía lo inválido a un topic
aparte para inspección. Se descartó por tiempo —son dos topics, dos consumers y
más superficie que explicar en 3 días— y porque devuelve la validación a la
ingesta, que es justo lo que se quiere evitar. Merece mencionarse en la defensa
como el siguiente paso natural del diseño.

## Consecuencias

**A favor**

- La ingesta es lo más rápida y tolerante posible.
- El pipeline recibe datos realistas y la limpieza es demostrable con números.
- Los datos crudos permiten reprocesar si cambian las reglas.

**En contra (aceptado)**

- **Un cliente puede meter basura arbitraria en el topic.** No hay ninguna
  barrera. En producción esto exigiría autenticación y límites de tasa por
  cliente; aquí no existe ninguno de los dos, y hay que decirlo antes de que lo
  señalen.
- Los descartes se conocen tarde, en el consumer. Quien envió la orden recibe
  200 OK aunque su orden acabe descartada. Es engañoso desde el punto de vista
  del cliente. Mitigación posible (no implementada): un endpoint para consultar
  el destino de un `id_orden`.
- El almacenamiento crece con datos que se van a descartar. A esta escala es
  irrelevante; a escala real exigiría una política de retención.
