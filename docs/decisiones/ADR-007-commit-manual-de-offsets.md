# ADR-007 — Commit manual de offsets (at-least-once)

Fecha: 2026-08-02 · Estado: aceptada · Implementa: `consumer/consumer.py`

## Contexto

El *offset* es la posición del consumer dentro de cada partición: "ya he
procesado hasta aquí". Kafka lo guarda por grupo de consumidores. Cuándo se
confirma ese offset determina qué pasa cuando el consumer se cae, y es la
decisión que responde directamente a la pregunta 3 de la guía: *¿cómo se
garantiza que no se pierdan eventos?*

Con `enable.auto.commit=true` (el valor por defecto, y el que usa el
`PizzeriaApi` visto en clase), Kafka confirma automáticamente cada 5 segundos,
**haya terminado o no el procesamiento**.

## El escenario que rompe el auto-commit

```
t=0.0s   el consumer recibe 500 mensajes
t=0.1s   Kafka auto-comitea el offset  →  "procesados"
t=0.2s   el consumer empieza a escribir en Mongo
t=0.3s   el proceso muere
```

Al reiniciar, el consumer lee desde el offset comiteado: esos 500 mensajes
**nunca se escribieron en Mongo y nunca se volverán a leer**. Se perdieron, sin
error, sin log, sin rastro. El balance queda mal para siempre y nada lo indica.

## Decisión

```python
"enable.auto.commit": False
```

y el commit explícito **después** de que Mongo confirme la escritura:

```python
aceptadas = procesar_lote(bd, buffer)   # Mongo confirma aquí
guardar_descartes(bd)
consumer.commit(asynchronous=False)     # y solo entonces se comitea
```

Esto da semántica **at-least-once**: si el proceso muere entre la escritura y el
commit, al reiniciar se reprocesa ese lote. Nunca se pierde nada; como mucho se
repite.

Y lo que se repite no hace daño, porque el índice único sobre `id_orden`
(ADR-006) rechaza las órdenes ya insertadas. **At-least-once + deduplicación en
el destino = efectivamente-una-vez.** Esa combinación es la respuesta completa a
la pregunta, y es más robusta y mucho más simple de explicar que las
transacciones de Kafka, que además no cubrirían la escritura en Mongo (ADR-004).

`asynchronous=False` a propósito: el commit asíncrono volvería a abrir una
ventana entre "creo que comiteé" y "comiteé de verdad".

## Alternativa descartada: auto-commit

Es lo que hace el código de clase, y funciona bien mientras nada falle. Se
descartó por el escenario de arriba. **Apartarse del patrón de clase es una
decisión consciente y hay que poder justificarla en la defensa**, no un descuido:
el proyecto se evalúa por eventos no perdidos, y el auto-commit es precisamente
el mecanismo por el que se pierden.

## Alternativa descartada: commit por mensaje

Máxima granularidad: reprocesar como mucho un mensaje. Se descartó por
rendimiento — cada commit es una petición al broker, y con 50 000 mensajes serían
50 000 peticiones extra. El commit por micro-lote de 500 reduce eso a ~100
commits con la misma garantía; lo único que cambia es cuánto se reprocesa en el
peor caso.

## Alternativa descartada: at-most-once (comitear antes de procesar)

Garantiza que nada se procesa dos veces, a costa de poder perder. Es válido para
métricas aproximadas o telemetría. Aquí es inaceptable: perder una orden falsea
el balance de forma irrecuperable, mientras que un duplicado es detectable y ya
está resuelto.

## Consecuencias

**A favor**

- Ningún evento se pierde, ni siquiera si el consumer muere en el peor momento.
- Habilita la mejor demostración del proyecto:
  `docker stop bolsa-consumer` → generar 50 000 órdenes → ver el LAG subir →
  `docker start bolsa-consumer` → ver el LAG drenar hasta 0 sin pérdidas.
  Eso demuestra en vivo que Kafka es un amortiguador y no un tubo.
- El apagado ordenado (`SIGTERM`) termina el lote en curso y comitea antes de
  morir, así que en la práctica ni siquiera se reprocesa.

**En contra (aceptado)**

- Los duplicados por reproceso son inevitables por diseño. Requiere que ADR-006
  esté implementado: **estas dos decisiones no se sostienen por separado**.
- El tamaño del lote fija cuánto se reprocesa en el peor caso: con 500, se
  repiten como mucho 500 órdenes.
- `TAM_LOTE` es un compromiso explícito entre latencia y throughput. Más grande
  → menos ida y vuelta a Mongo, pero el dashboard tarda más en reflejar una
  orden. Con 500 + 1 s de espera máxima, el dashboard reacciona en ~1 s y un
  pico de 50 000 se drena en ~100 escrituras a Mongo en lugar de 50 000.
