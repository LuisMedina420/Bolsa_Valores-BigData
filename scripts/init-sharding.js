// Registra los shards y activa el hashed sharding sobre `ordenes_crudas`.
// Se ejecuta a través de mongos. Idempotente.

// --- 1. Registrar los shards ---
// El formato es "nombreDelReplicaSet/host:puerto". mongos guarda esto en el
// config server y a partir de ahí sabe a quién enrutar.
[
  "shard1rs/shard1:27017",
  "shard2rs/shard2:27017",
].forEach(function (s) {
  try {
    sh.addShard(s);
    print("shard añadido: " + s);
  } catch (e) {
    print("shard ya presente (" + s + "): " + e.codeName);
  }
});

// --- 2. Habilitar sharding en la base ---
try {
  sh.enableSharding("bolsa");
} catch (e) {
  print("sharding ya habilitado en 'bolsa': " + e.codeName);
}

const bd = db.getSiblingDB("bolsa");

// --- 3. Índices ---
// El índice sobre la shard key es OBLIGATORIO y debe existir ANTES de
// shardCollection. Mongo lo necesita para localizar documentos por su clave.
bd.ordenes_crudas.createIndex({ symbol: "hashed" }, { name: "hashed_symbol" });

// El índice único de deduplicación (ADR-006) también se crea aquí.
//
// LIMITACIÓN IMPORTANTE, y hay que conocerla antes de que la pregunten:
// en una colección sharded, un índice único solo puede existir si su prefijo
// es la shard key. Aquí la shard key es `symbol` (hashed) y el índice único es
// sobre `id_orden`: Mongo NO puede garantizar unicidad global, porque tendría
// que consultar todos los shards en cada inserción.
//
// Por eso se crea sin `unique` en el cluster sharded. La deduplicación seguiría
// funcionando en el Mongo de un solo nodo del stack principal, que es el
// operativo. En un despliegue sharded real habría dos salidas:
//   a) usar `id_orden` como shard key (pierde la localidad por acción), o
//   b) deduplicar en el consumer contra un almacén aparte tipo Redis.
// Es un trade-off real del sharding que conviene poder nombrar.
bd.ordenes_crudas.createIndex({ id_orden: 1 }, { name: "ix_id_orden" });
bd.ordenes_crudas.createIndex({ symbol: 1, timestamp: -1 }, { name: "ix_symbol_ts" });

// --- 4. Shardear la colección ---
// hashed y no por rangos: el generador es Pareto por diseño (ADR-003), así que
// un rango alfabético sobre `symbol` llevaría varias mega-caps al mismo shard.
// El hash rompe la correlación entre el nombre y el destino.
try {
  sh.shardCollection("bolsa.ordenes_crudas", { symbol: "hashed" });
  print("colección 'bolsa.ordenes_crudas' shardeada por symbol (hashed)");
} catch (e) {
  print("shardCollection: " + e.codeName);
}

// --- 5. balance_exposicion NO se shardea ---
// Son ~40 documentos. Shardear una colección diminuta solo añade saltos de red
// a cada consulta: el router tendría que preguntar a los dos shards y fusionar
// resultados para devolver 40 filas. Saber CUÁNDO NO shardear es parte de la
// decisión.
bd.balance_exposicion.createIndex({ exposicion_neta: -1 }, { name: "ix_exposicion" });

print("");
print("Configuración de sharding completada.");
