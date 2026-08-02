# ADR-001 — Modelo del evento de orden bursátil

Fecha: 2026-08-01 · Estado: aceptada · Implementa: `comun/esquema.py`

## Contexto

Todo el sistema gira alrededor de un solo tipo de evento: una orden de compra o
venta. El esquema hay que fijarlo antes que nada, porque lo consumen cuatro
componentes (generador, API, consumer, Spark) y cambiarlo después obliga a tocar
los cuatro y a invalidar lo que ya haya en el topic.

La consigna exige unos campos mínimos: acción, tipo, cantidad, precio, inversor
y momento.

## Decisión

```json
{
  "id_orden":    "uuid4",
  "symbol":      "AAPL",
  "id_inversor": "INV-004821",
  "tipo":        "COMPRA",
  "cantidad":    250,
  "precio":      189.42,
  "monto":       47355.00,
  "moneda":      "USD",
  "timestamp":   "2026-08-01T14:32:11.482Z",
  "origen":      "web"
}
```

Tres campos van más allá del mínimo pedido, y cada uno resuelve un problema
concreto:

**`id_orden` (UUID v4)** — es la clave de deduplicación. Un UUID se genera sin
consultar a nadie: cada instancia de la API produce identificadores únicos sin
coordinación central, que es lo que permite escalar horizontalmente a N
instancias. Un contador autoincremental exigiría un punto único de asignación,
y ese punto sería a la vez cuello de botella y punto único de fallo.

**`monto`** — se persiste aunque sea `cantidad × precio`. Ver más abajo.

**`origen`** (`web` | `lote` | `prueba_carga`) — permite separar en el análisis
las órdenes de una demostración manual de las de un pico sintético. Sin este
campo, después de una prueba de carga de 50 000 órdenes es imposible aislar las
5 que se enviaron a mano.

## Alternativa descartada: no guardar `monto`

Lo normal en un modelo relacional normalizado sería no almacenar un campo
derivable. Se descartó por dos razones:

1. **Semántica**: `monto` es el valor *en el instante de la orden*. El precio se
   mueve; recalcularlo mañana con el precio de mañana daría un número distinto y
   falso. No es un dato redundante, es un dato histórico.
2. **Rendimiento**: el consumer hace `$inc` sobre `total_compra` con este valor.
   Si no estuviera, cada agregación tendría que multiplicar en tiempo de
   consulta, sobre millones de documentos.

Es desnormalización deliberada, y es exactamente el tipo de decisión que un
modelo documental habilita y uno relacional penaliza (ver ADR-008).

## Alternativa descartada: esquema estricto con tipos fuertes

Se consideró un esquema cerrado que rechazara cualquier documento no conforme.
Se descartó: el generador inyecta imperfecciones a propósito (ADR-003) y la
ingesta es permisiva a propósito (ADR-005). Un esquema estricto en el borde
mataría ambas decisiones.

## Consecuencias

**A favor**

- Un solo módulo (`comun/esquema.py`) define qué es una orden válida; API,
  consumer y Spark comparten la misma función `limpiar_orden()`. Si cada uno
  limpiara por su cuenta, la reconciliación del Día 2 mediría mis bugs en lugar
  de medir pérdida de eventos.
- El documento es autocontenido: no hace falta ninguna otra colección para
  calcular el balance.

**En contra (aceptado)**

- `monto` puede contradecir a `cantidad × precio` si un productor mal escrito lo
  manda mal. Mitigación: `limpiar_orden()` recalcula y sobrescribe cuando la
  diferencia supera 0.01.
- El evento pesa ~230 bytes en JSON, más que un formato binario tipo Avro o
  Protobuf. Con 50 000 órdenes son ~11 MB por pico: irrelevante a esta escala, y
  poder leer un mensaje con `kafka-console-consumer` durante la defensa vale más
  que los bytes ahorrados. A escala real, la decisión se invertiría.
