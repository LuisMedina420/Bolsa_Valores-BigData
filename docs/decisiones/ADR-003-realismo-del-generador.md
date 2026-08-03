# ADR-003 — Generador con distribución Pareto e imperfecciones controladas

Fecha: 2026-08-01 · Estado: aceptada · Implementa: `generador/modelo_ordenes.py`

## Contexto

El generador podría ser diez líneas: elegir una acción al azar, una cantidad al
azar y emitir. Produciría el mismo número de eventos por segundo que el actual.

El problema es que un flujo uniforme y limpio deja sin sustento a media
arquitectura: no justifica el hashed sharding, deja la limpieza del consumer
como código que nunca se ejecuta, y produce un dashboard donde todas las
acciones se parecen. La rúbrica evalúa este componente por su realismo.

## Decisión

Cinco mecanismos, cada uno con una consecuencia concreta aguas abajo:

| Mecanismo | Implementación | Para qué sirve |
|---|---|---|
| Distribución Pareto | 42 símbolos con `peso`; muestreo con `random.choices(weights=)`. Los 8 primeros (19%) suman 80 de 100 puntos de peso — **medido: 79,2% del volumen real** | Justifica el hashed sharding (ADR-009) |
| Perfil horario | Curva en U con picos en apertura y cierre; sesión de 6.5 h comprimida en 13 min reales | Hace visibles los picos durante una demo de 8 min |
| Precio en movimiento | Caminata aleatoria multiplicativa `precio *= 1 + N(0, vol/8)`, con banda de ±35% | El detalle por acción cambia entre refrescos |
| Sesgo por acción | Cada símbolo tiene `sesgo` ∈ [-1, 1] que desplaza la probabilidad de compra desde 0.5 | Sin esto la exposición neta tendería a 0 y el ranking quedaría plano |
| Imperfecciones | 2% de los eventos, configurable vía `TASA_IMPERFECCIONES` | Da trabajo real al paso de limpieza |

### Sobre el sesgo por acción

Es el mecanismo menos obvio y el más importante para la demo. Con compra/venta
al 50/50 puro, por ley de los grandes números la exposición neta de cada acción
converge a cero: tras 50 000 órdenes el ranking del dashboard mostraría cuarenta
filas cercanas a 0 y no habría nada que enseñar. El sesgo por símbolo (RIVN
-0.30, PLTR +0.28) produce desequilibrios estables y realistas.

### Sobre las imperfecciones

Seis tipos, con pesos distintos, cada uno ejercitando una rama diferente de
`limpiar_orden()`:

| Tipo | % | Resultado esperado |
|---|---|---|
| duplicado (mismo `id_orden`) | 25 | descarte por índice único |
| campo faltante o `null` | 25 | descarte si es crítico; valor por defecto si es opcional |
| cantidad 0, negativa o `""` | 20 | descarte por regla de negocio |
| timestamp malformado | 15 | **corrección**, no descarte, con marca `timestamp_corregido` |
| tipo desconocido (`"COMRPA"`, `"buy"`) | 10 | descarte: sin tipo el balance es ambiguo |
| precio como texto (`"189.42"`) | 5 | **recuperación** por conversión tolerante |

Que dos de los seis se recuperen en lugar de descartarse es deliberado: tirar
todo dato "raro" también es un error de diseño, y el generador tiene que poder
demostrar la diferencia.

El duplicado es un duplicado *real* — se reenvía una orden anterior tal cual,
con su mismo `id_orden`, desde una ventana de las 200 últimas. Es lo que ocurre
cuando un cliente reintenta tras un timeout.

## Alternativa descartada: distribución uniforme entre acciones

Más simple y sin ningún sesgo que justificar. Se descartó porque haría
**incorrecta** la decisión de sharding: con volumen uniforme, un sharding por
rangos sobre `symbol` funcionaría perfectamente y el hashed sharding sería una
complicación gratuita. La distribución del generador y la shard key son la misma
decisión mirada desde dos lados.

## Alternativa descartada: generar solo datos limpios

Se descartó por la razón inversa: sin datos sucios no hay nada que limpiar, y el
criterio de procesamiento de la rúbrica se quedaría sin evidencia. Además, todo
sistema de ingesta real recibe basura de clientes heterogéneos; un generador que
solo emite datos perfectos modela un mundo que no existe.

## Consecuencias

**A favor**

- Cada decisión de infraestructura aguas abajo tiene una causa observable aguas
  arriba, y se puede señalar la línea de código que la produce.
- `TASA_IMPERFECCIONES=0` da un flujo limpio para comparar: si con datos sucios
  se descarta el 2% y con datos limpios el 0%, la limpieza funciona.

**En contra (aceptado)**

- Los pesos, sesgos y volatilidades son inventados, no calibrados contra datos
  de mercado reales. El objetivo es la forma de la distribución, no la fidelidad
  numérica, y conviene decirlo así antes de que lo pregunten.
- El generador tiene estado en memoria del proceso (precios vivos, cola de
  órdenes recientes). Con dos instancias de la API, cada una lleva su propia
  serie de precios, así que las series divergen. Irrelevante para el balance
  —que agrega montos, no precios— pero es una inconsistencia real que existe.
