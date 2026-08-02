// Se ejecuta una sola vez, al crear el volumen de datos de Mongo.
// Crea los índices antes de que entre el primer dato: si se crean después,
// sobre millones de documentos, el bloqueo es largo y en la demo se nota.

const bd = db.getSiblingDB('bolsa');

// --- ordenes_crudas: cada orden tal como llegó, ya limpia ---
// El índice ÚNICO sobre id_orden es el mecanismo de deduplicación (ADR-006).
// Hace dos cosas a la vez:
//   1. descarta los duplicados que el generador inyecta a propósito;
//   2. convierte el at-least-once de Kafka en efectivamente-una-vez, porque si
//      el consumer reprocesa tras un reinicio, el reinsert falla y no infla el balance.
bd.createCollection('ordenes_crudas');
bd.ordenes_crudas.createIndex({ id_orden: 1 }, { unique: true, name: 'ux_id_orden' });

// Consulta del feed reciente por acción: /api/ordenes/{symbol}?limite=50
bd.ordenes_crudas.createIndex({ symbol: 1, timestamp: -1 }, { name: 'ix_symbol_ts' });

// --- balance_exposicion: un documento por acción (~40 en total) ---
// _id es el symbol: la clave natural. Evita un índice extra y hace que el upsert
// del consumer sea una búsqueda por clave primaria.
bd.createCollection('balance_exposicion');

// Ranking del dashboard: ordenar por exposición neta.
bd.balance_exposicion.createIndex({ exposicion_neta: -1 }, { name: 'ix_exposicion' });

// --- balance_batch: resultado del job de Spark, para reconciliar (Día 2) ---
bd.createCollection('balance_batch');

print('Índices de la base "bolsa" creados.');
