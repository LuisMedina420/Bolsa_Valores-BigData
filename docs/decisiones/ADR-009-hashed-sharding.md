# ADR-009 — Hashed sharding sobre `symbol`

Fecha: 2026-08-02 · Estado: aceptada (prueba de concepto)
Implementa: `docker-compose.sharding.yml`, `scripts/init-sharding.js`,
`scripts/demo_sharding.py`

## Contexto

El volumen real de este proyecto no necesita sharding: cabe de sobra en un solo
nodo. Se implementa como **prueba de concepto**, para poder responder al reto de
escalabilidad que la consigna anticipa que el docente planteará en vivo.

Elegir la shard key es la decisión irreversible del sharding: una vez shardeada
la colección, cambiarla exige volcar y recargar los datos.

## Decisión

**`{ symbol: "hashed" }`** sobre `ordenes_crudas`.
**`balance_exposicion` NO se shardea.**

## Por qué hashed y no por rangos

Aquí es donde la decisión del generador (ADR-003) y la del sharding se tocan.

El generador emite con distribución Pareto: 8 de 42 símbolos concentran el
**79,2% del volumen** (medido sobre 52 200 órdenes, ver `docs/bitacora.md`). Con
**sharding por rangos** sobre `symbol`, Mongo reparte por intervalos
alfabéticos:

```
shard1: [AAPL … MSFT]     ← AAPL, AMD, AMZN, GOOGL, META, MSFT
shard2: [NFLX … XOM]      ← NVDA, TSLA, y la mayoría de la cola larga
```

Seis de las ocho mega-caps caerían en el mismo shard. Ese shard recibiría la
mayor parte de la escritura mientras el otro está ocioso: un **hot shard**
clásico. El cluster tendría el doble de hardware y aproximadamente el mismo
rendimiento — que es la peor combinación posible.

Con **hashed**, Mongo aplica una función hash al valor de `symbol` y reparte por
el hash. La correlación entre el nombre de la acción y el shard de destino
desaparece, y las mega-caps se distribuyen.

`scripts/demo_sharding.py` mide esto y produce la evidencia para la defensa.

**Resultado medido** (50 000 órdenes, 2026-08-02): 23 221 documentos en
shard1rs y 26 779 en shard2rs (46,4% / 53,6%), y las 8 mega-caps repartidas
**4 y 4** — AAPL, TSLA, GOOGL y AMD en uno; NVDA, MSFT, AMZN y META en el otro.
Cada consulta por `symbol` se dirige además a un solo shard, confirmando que la
localidad se conserva.

El desvío de 4 puntos respecto al 50/50 exacto es esperable: solo hay 42 valores
distintos de shard key, así que el hash no dispone de suficientes claves para
repartirse perfectamente. Con un universo mayor convergería.

**Precisión importante sobre el argumento.** Este resultado demuestra que el
hash reparte bien; no demuestra por sí solo que el rango repartiría mal, porque
eso no se ha medido. El argumento sólido a favor del hash no es "en este caso
el rango habría fallado", sino que **el rango hace que el equilibrio dependa
del accidente alfabético** de qué símbolos resultan ser los pesados. Hoy los
líderes están repartidos por el abecedario; si mañana los cuatro más operados
empezaran todos por A, el rango los mandaría al mismo shard y el hash seguiría
siendo indiferente. El hash elimina la correlación entre el nombre y el
destino, y esa independencia es la propiedad que se compra.

## Por qué `balance_exposicion` no se shardea

Son ~40 documentos. Shardear una colección diminuta solo añade saltos de red:
mongos tendría que preguntar a los dos shards y fusionar resultados para
devolver 40 filas. **Saber cuándo NO shardear es parte de la decisión**, y es la
clase de matiz que distingue una elección razonada de una aplicada por reflejo.

## Alternativa descartada: sharding por rangos sobre `symbol`

Descartada por el hot shard. Su ventaja —consultas eficientes por rango de
símbolo (`symbol >= "A" AND symbol < "D"`)— no la necesita este sistema: todas
las consultas son por símbolo exacto.

## Alternativa descartada: `id_orden` como shard key

Daría el reparto más uniforme posible (es un UUID). Se descartó porque destruye
la **localidad**: las órdenes de una misma acción quedarían repartidas entre
todos los shards, y el feed reciente por acción o cualquier agregación por
símbolo tendría que consultar todos los shards y fusionar. Con `symbol`, esa
consulta va a un solo shard.

Es el intercambio central del sharding: reparto uniforme frente a localidad de
consulta. Aquí gana la localidad, porque *todas* las consultas del sistema son
por símbolo.

## Alternativa descartada: clave compuesta `{symbol: 1, timestamp: 1}`

Daría localidad y además orden temporal dentro de cada shard. Se descartó porque
reintroduce el problema del hot shard por otra vía: las órdenes más recientes
—las que reciben toda la escritura— caerían siempre en el mismo chunk, el del
extremo superior del rango. Es el patrón *monotonically increasing shard key*,
el error más común del sharding.

## Consecuencias

**A favor**

- Reparto equilibrado a pesar de una distribución de entrada muy sesgada.
- Las consultas por símbolo exacto siguen yendo a un solo shard.
- La aplicación no cambia: mongos es indistinguible de un Mongo normal. Esa
  transparencia es el argumento central a favor del sharding — se añade
  capacidad sin tocar el código.

**En contra (aceptado)**

- **Se pierden las consultas por rango de símbolo.** Con hashed, un rango
  alfabético obliga a un *scatter-gather* contra todos los shards. Este sistema
  no lo necesita, pero es una puerta que se cierra para siempre.
- **El índice único sobre `id_orden` deja de poder ser único** (ver ADR-006): en
  una colección sharded, un índice único exige que su prefijo sea la shard key.
  La deduplicación funciona en el Mongo operativo de un solo nodo; en un
  despliegue sharded real habría que resolverlo de otra forma.
- **El cluster sharded es un stack aparte y la aplicación no escribe en él.** Es
  gestión de riesgo, no arquitectura: un cluster sharded tiene cuatro procesos y
  dos replica sets que iniciar en orden, y si falla la víspera de la defensa, con
  esta separación el pipeline principal sigue vivo. Apuntar la aplicación al
  cluster es cambiar `MONGO_URI` a `mongodb://mongos:27017`. Hay que decirlo así
  y no dar a entender que la aplicación corre sobre shards.
- Cada shard es un replica set de **un** nodo: se demuestra distribución, no
  alta disponibilidad. En producción cada shard sería un replica set de 3.
