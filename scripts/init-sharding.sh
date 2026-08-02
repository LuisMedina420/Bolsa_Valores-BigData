#!/bin/bash
# Inicializa el cluster sharded. Idempotente: se puede relanzar sin romper nada.
#
# El orden NO es negociable y es la parte que más se equivoca:
#   1. iniciar el replica set del config server
#   2. iniciar los replica sets de cada shard
#   3. solo entonces, registrar los shards en mongos
# mongos no puede añadir un shard que todavía no se ha constituido como replica
# set, y falla con un error que no dice eso.

set -uo pipefail

esperar() {
  local host=$1
  echo "Esperando a ${host}..."
  for _ in $(seq 1 40); do
    if mongosh --quiet --host "${host}" --eval 'db.adminCommand({ping:1})' >/dev/null 2>&1; then
      return 0
    fi
    sleep 2
  done
  echo "TIEMPO AGOTADO esperando a ${host}"
  return 1
}

esperar configsvr:27017
esperar shard1:27017
esperar shard2:27017

# --- 1. Replica set del config server ---
# `|| true` en todos los initiate: si ya estaban iniciados (relanzar el script),
# devuelve "already initialized" y no es un fallo.
echo "--- Iniciando replica set del config server ---"
mongosh --quiet --host configsvr:27017 --eval '
  try { rs.initiate({_id:"cfgrs", configsvr:true, members:[{_id:0, host:"configsvr:27017"}]}) }
  catch(e) { print("cfgrs: " + e.codeName) }
' || true

# --- 2. Replica sets de los shards ---
echo "--- Iniciando replica sets de los shards ---"
mongosh --quiet --host shard1:27017 --eval '
  try { rs.initiate({_id:"shard1rs", members:[{_id:0, host:"shard1:27017"}]}) }
  catch(e) { print("shard1rs: " + e.codeName) }
' || true

mongosh --quiet --host shard2:27017 --eval '
  try { rs.initiate({_id:"shard2rs", members:[{_id:0, host:"shard2:27017"}]}) }
  catch(e) { print("shard2rs: " + e.codeName) }
' || true

# Los replica sets tardan unos segundos en elegir primario. Sin esta pausa,
# addShard falla con "could not find host matching read preference".
echo "Esperando la elección de primarios (15 s)..."
sleep 15

esperar mongos:27017

# --- 3. Registrar shards y activar el sharding de la colección ---
echo "--- Configurando el sharding a través de mongos ---"
mongosh --quiet --host mongos:27017 --file /init-sharding.js

echo ""
echo "=== Cluster listo. Evidencia: ==="
mongosh --quiet --host mongos:27017 --eval 'sh.status()'
