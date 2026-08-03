# Contexto del proyecto — Plataforma de Bolsa de Valores en Tiempo Real

Última actualización: 2026-07-29

## 1. Qué es este proyecto

Proyecto integrador de la asignatura Big Data (IF350), Universidad Católica de Honduras.
Anteriormente era un equipo de 2-3 personas pero ahora solo se desarrollara por una persona. Valor: 40 pts del III parcial.

**Objetivo**: construir la infraestructura de datos (no la bolsa en sí) que genera, ingiere,
procesa y visualiza un flujo masivo de órdenes de compra/venta de acciones, calculando en
tiempo real el balance de exposición por acción.

**Regla de oro**: el uso de IA para escribir código está permitido, pero se debe de poder explicar cualquier parte del sistema y defender las decisiones tomadas.
La evaluación se concentra en las decisiones, los trade-offs y la defensa en vivo.

## 2. Nombre del Alumno

- Luis Medina

- Docente: **DAVID REINALDO BENAVIDES DEL CID**

## 3. Arquitectura general (4 componentes, en orden)

```
A. App generadora → B. Kafka → C. Procesamiento → D. MongoDB → E. Dashboard
```

| Componente | Qué hace | Tecnología elegida |
|---|---|---|
| A. App generadora | Emite órdenes individuales y por lotes (picos de miles) | [.NET / Python — definir] |
| B. Kafka | Ingesta y buffer ante ráfagas de órdenes | Apache Kafka, 1 topic (`ordenes-bolsa`) particionado por `symbol` |
| C. Procesamiento | Limpieza, agregación, cálculo del balance de exposición | Consumer simple (ingesta) + Spark (agregación por lotes) — enfoque híbrido |
| D. Almacenamiento | Guarda el balance de exposición por acción | MongoDB (documental) |
| E. Dashboard | Muestra balance general y detalle por acción específica | Web propia (HTML/JS + fetch), mismo patrón que el proyecto Mundial |

## 4. Decisiones de arquitectura ya tomadas (resumen — ver bitácora completa para el detalle)

- **Kafka**: un solo topic particionado por `symbol` (no un topic por acción), para no
  explotar el número de topics y mantener orden por acción dentro de cada partición.
- **Procesamiento**: enfoque híbrido — un consumer simple garantiza que no se pierda
  ningún evento (igual que en el proyecto Mundial), y un job de Spark aparte demuestra
  procesamiento distribuido/por lotes, que la rúbrica evalúa explícitamente.
- **Almacenamiento**: MongoDB, porque el balance de exposición es un documento por acción
  que se actualiza constantemente, sin necesidad de esquema fijo ni joins.
- **Sharding**: no es necesario por volumen real, pero se implementa como prueba de
  concepto para responder al reto de escalabilidad que puede pedir el docente en vivo.
  - Shard key elegida: `symbol` con **hashed sharding** (no por rangos), porque el
    generador simula distribución tipo Pareto (pocas acciones concentran el volumen) y
    un particionamiento por rangos generaría un *hot shard*.
  - Solo la colección de órdenes crudas necesitaría sharding; la de balance agregado
    por acción es pequeña y acotada.
- **UI**: dos pantallas — (1) dashboard general con ranking de exposición por acción,
  (2) detalle de una acción específica (a la que se llega haciendo clic en el ranking),
  con métricas de compra/venta y feed de órdenes recientes. Mismo patrón fetch/JS simple
  que el proyecto Mundial, sin librerías de gráficos.

## 5. Convenciones del equipo

- Idioma de entrega: español, **también en el código** (nombres de archivos,
  campos, endpoints y comentarios).
- Documentación de decisiones: formato ADR, un archivo por decisión, en
  `docs/decisiones/`. Cada ADR se escribe el mismo día que se toma la decisión,
  no al final: una razón reconstruida tres días después sale genérica.
- Estructura del repo: ver README. La regla es que `comun/` contiene lo que
  comparten varios servicios, y cada servicio tiene su propia carpeta con su
  Dockerfile.
- Los comentarios explican el **por qué**, no el **qué**. Son las notas para la
  defensa: si un comentario solo repite lo que hace la línea, sobra.

## 6. Preguntas de investigación pendientes (guía de la consigna, sección 5 del PDF)

Estas deben responderse con palabras propias y evidencia de la implementación —no copiar
respuestas genéricas:
- Envío individual vs. por lotes: diferencia y por qué importa para el rendimiento.
- Topic, partición y offset en Kafka; efecto del número de particiones en el paralelismo.
- Cómo garantiza Kafka no perder eventos ante un pico o una caída (rol de la replicación).
- Por qué un modelo documental/NoSQL puede ser más apropiado que uno relacional aquí.
- Qué significa procesar "cerca del dato" y su relación con MapReduce/procesamiento por lotes.
- Cómo se calcula la exposición de una plataforma de trading y por qué es un problema de
  agregación sobre datos masivos.
- Qué decisiones de infraestructura afectan escalabilidad, disponibilidad y costo.

## 7. Entregables pendientes

- [x] Repositorio con generador, productores, consumidores, visualización + README.
- [x] Bitácora de decisiones técnicas con trade-offs — `docs/bitacora.md` + 12 ADR.
- [x] Diagrama de arquitectura del sistema completo — `docs/arquitectura_General_bolsa_valores.drawio.png`.
- [x] Defensa oral con demostración funcional en vivo — preparada en `docs/guion_defensa.md`; falta el ensayo cronometrado.
- [x] Autoevaluación — `docs/autoevaluacion.md`.
- [ ] **Coevaluación**: la consigna la contempla para equipos de 2–3. Al ser
      trabajo individual, no hay a quién coevaluar. **Consultar al docente** cómo
      debe manejarse este entregable.
