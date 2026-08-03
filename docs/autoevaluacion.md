# Autoevaluación

Proyecto integrador — Big Data (IF350), III parcial (40 pts)
Alumno: Luis Medina · Fecha: 2026-08-03

> Nota sobre la **coevaluación**: la consigna la contempla para equipos de 2–3
> personas. Este proyecto se desarrolló individualmente, así que no hay a quién
> coevaluar. **Pendiente de consultar al docente** cómo debe manejarse este
> entregable en un trabajo individual.

---

## Evaluación contra la rúbrica

| Criterio | Pts | Autoevaluación | Justificación |
|---|---|---|---|
| App generadora | 4 | **4** | 42 símbolos con Pareto medido (79,2% en el top 8), perfil horario en U, precios en caminata aleatoria, sesgo por acción y 6 tipos de imperfección al 2%. Cada mecanismo tiene una consecuencia justificable aguas abajo. |
| Ingesta con Kafka | 8 | **7** | `acks=all` + idempotencia, clave por `symbol`, 3 particiones explícitas, throughput medido (44 vs. 3 578 órd./s). **Resto un punto**: un solo broker, así que la replicación —parte central del criterio— está razonada pero no montada. |
| Procesamiento y almacenamiento | 8 | **8** | Consumer con commit manual y deduplicación por índice único, agregación atómica con *update pipeline*, job de Spark reprocesando el log completo y reconciliación con diferencia 0 sobre 419 314 órdenes. |
| Visualización | 4 | **4** | Ranking con barras divergentes, detalle por acción con **búsqueda directa** (requisito de la defensa), feed de órdenes recientes, panel de descartes por categoría y estado de la reconciliación. |
| Escalabilidad y disponibilidad | 4 | **3** | Cluster sharded funcionando con reparto medido (46/54, mega-caps 4 y 4), dos APIs tras Nginx, escenarios de caída ensayados. **Resto un punto**: la aplicación escribe en el Mongo de un nodo, no en el cluster sharded. |
| Bitácora de decisiones | 4 | **4** | 12 ADR con contexto, decisión, **alternativa descartada** y consecuencias negativas. Números propios en cada uno. Incluye una reversión documentada con su stack trace. |
| Defensa oral e integración | 8 | — | Se evalúa en vivo. Preparada en `docs/guion_defensa.md`: 7 preguntas respondidas con números medidos, demo cronometrada de 8 min y respuestas a los retos probables. |
| **Total sin defensa** | **32** | **30** | |

---

## Lo que salió bien

**La reconciliación entre las dos rutas de cálculo.** Es lo mejor del proyecto y
no estaba en la consigna. Que el consumer incremental y el job de Spark cuenten
419 314 órdenes cada uno, con diferencia cero, convierte "no se pierden eventos"
de afirmación en hecho verificado. Es además la respuesta más fuerte a la
pregunta 3 de la guía.

**Escribir los ADR el mismo día de cada decisión.** El plan lo imponía como
regla y funcionó: las razones están frescas y concretas en lugar de
reconstruidas. Los ADR con la alternativa descartada y el coste asumido son lo
que hace defendible el proyecto.

**Que el generador no sea decorativo.** La distribución Pareto justifica el
hashed sharding; las imperfecciones dan trabajo real a la limpieza; el sesgo por
acción hace que el dashboard muestre algo. Cada mecanismo tiene una consecuencia
observable aguas abajo, y eso permite recorrer el sistema entero explicando
causas en vez de describiendo componentes.

---

## Lo que salió mal, y qué aprendí

**La UDF de Python en Spark.** Compartir `limpiar_orden()` entre consumer y
Spark era la decisión correcta sobre el papel: garantizaba que la reconciliación
comparase el mismo código. Falló al ejecutarla — Spark lanza un proceso Python
por tarea y esos procesos murieron por memoria durante el shuffle. Tuve que
reescribirlo con Spark SQL nativo.

*Lo que aprendí*: una decisión de diseño que ignora las restricciones del motor
de ejecución no es una buena decisión, por elegante que sea el argumento.
Curiosamente, la verificación quedó **más fuerte**: dos implementaciones
independientes que coinciden prueban más que dos ejecuciones del mismo código.

**Confundir las imágenes de Kafka.** Escribí la configuración con la convención
de Confluent pero usando la imagen `apache/kafka`. Ambas aceptan variables
`KAFKA_*`, así que el error no apareció hasta el arranque, con un mensaje sobre
`advertised.listeners` y `0.0.0.0`. Perdí un rato largo.

*Lo que aprendí*: que dos herramientas acepten la misma configuración no
significa que la interpreten igual. La pista estaba delante —monté el volumen en
`/var/lib/kafka/data`, que es la ruta de Confluent— y no la vi.

**La carrera del consumer al arrancar.** El consumer se suscribía antes de que
`crear-topic` terminara, reventaba y se reiniciaba en bucle hasta que el topic
existía. Acababa funcionando, así que era fácil no darse cuenta.

*Lo que aprendí*: `depends_on` con `service_healthy` no garantiza que exista el
recurso que necesitas, solo que el servicio responde. Lo arreglé en dos capas:
orden de arranque en Compose y tolerancia al error en el código.

---

## Lo que haría distinto con más tiempo

1. **Topic *dead-letter*** para las órdenes inválidas, en lugar de descartarlas
   contándolas. Permitiría inspeccionar y reprocesar.
2. **Réplicas reales de Kafka** (3 brokers, `min.insync.replicas=2`) para poder
   demostrar tolerancia a la caída de un broker y no solo razonarla.
3. **Tests automáticos de `limpiar_orden()`**. Hoy solo está validada por la
   reconciliación, que es una red de seguridad indirecta.
4. **Apuntar la aplicación al cluster sharded**, con el consumer deduplicando
   contra un almacén externo para sortear la limitación del índice único.

---

## Distribución del esfuerzo

| Bloque | Horas aprox. |
|---|---|
| Infraestructura, generador e ingesta | 9 |
| Consumer, sharding, Spark y dashboard | 9 |
| Depuración de entorno (Docker, Kafka, Spark) | 3 |
| Documentación y preparación de la defensa | 5 |
| **Total** | **~26** |

Las 3 horas de depuración de entorno no estaban en el plan y salieron del
colchón previsto para el día 3. El plan contemplaba un día de margen justo para
esto, y se usó.
