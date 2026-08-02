"""Demostración del sharding: carga órdenes y mide cómo se reparten.

Genera evidencia para el criterio de escalabilidad de la rúbrica. La captura de
la salida de este script es lo que hay que llevar a la defensa.

Requisitos:
    pip install pymongo
    docker compose -f docker-compose.sharding.yml up -d
    docker compose -f docker-compose.sharding.yml run --rm init-sharding

Uso:
    python scripts/demo_sharding.py            # carga 50 000 órdenes y mide
    python scripts/demo_sharding.py --n 200000 # más carga = reparto más nítido
    python scripts/demo_sharding.py --solo-medir
"""

from __future__ import annotations

import argparse
import sys
import time
from collections import Counter
from pathlib import Path

RAIZ = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(RAIZ))

try:
    from pymongo import MongoClient
except ImportError:
    print("Falta pymongo.  Instálalo con:  pip install pymongo")
    sys.exit(1)

from comun.esquema import limpiar_orden
from generador.modelo_ordenes import generar_lote

# mongos publicado en 27018 para no chocar con el Mongo del stack principal.
URI = "mongodb://localhost:27018"


def cargar(bd, n: int, tam_lote: int = 5000) -> int:
    """Inserta n órdenes limpias a través de mongos.

    La aplicación no sabe que hay sharding: escribe contra mongos exactamente
    igual que contra un Mongo normal. Esa transparencia es el argumento central
    a favor del sharding — se añade capacidad sin tocar el código.
    """
    print(f"Cargando {n:,} órdenes a través de mongos...".replace(",", " "))
    total = 0
    lote = []
    t0 = time.perf_counter()

    for bruto in generar_lote(n, origen="demo_sharding", tasa_imperfecciones=0.0):
        limpia, _ = limpiar_orden(bruto)
        if limpia:
            lote.append(limpia)
        if len(lote) >= tam_lote:
            bd.ordenes_crudas.insert_many(lote, ordered=False)
            total += len(lote)
            lote = []
            print(f"  {total:,}...".replace(",", " "))

    if lote:
        bd.ordenes_crudas.insert_many(lote, ordered=False)
        total += len(lote)

    seg = time.perf_counter() - t0
    print(f"Insertadas {total:,} en {seg:.1f} s ({total/seg:,.0f} docs/s)".replace(",", " "))
    return total


def medir(cliente, bd) -> None:
    """Imprime la evidencia de distribución. Esto es lo que se lleva a la defensa."""
    print("\n" + "=" * 68)
    print("DISTRIBUCIÓN DE CHUNKS ENTRE SHARDS")
    print("=" * 68)

    config = cliente["config"]

    shards = list(config.shards.find())
    print(f"\nShards registrados: {len(shards)}")
    for s in shards:
        print(f"  · {s['_id']:<12} → {s['host']}")

    # config.chunks es la tabla que consulta mongos para enrutar. Es el mapa
    # real del cluster, no una estimación.
    ns = "bolsa.ordenes_crudas"
    coleccion = config.collections.find_one({"_id": ns})
    filtro = {"uuid": coleccion["uuid"]} if coleccion and "uuid" in coleccion else {"ns": ns}

    chunks = Counter(c["shard"] for c in config.chunks.find(filtro))
    total_chunks = sum(chunks.values())

    print(f"\nChunks de {ns}: {total_chunks}")
    for shard, n in sorted(chunks.items()):
        pct = 100 * n / total_chunks if total_chunks else 0
        barra = "█" * int(pct / 2)
        print(f"  {shard:<12} {n:>4} chunks  {pct:5.1f}%  {barra}")

    print("\n" + "-" * 68)
    print("DOCUMENTOS POR SHARD")
    print("-" * 68)
    # $collStats devuelve una fila POR SHARD cuando la colección está sharded.
    # Se usa esto y no una conexión directa a cada shard porque los nombres de
    # contenedor (shard1, shard2) no son resolubles desde Windows: solo mongos
    # está publicado en el host.
    try:
        tuberia = [{"$collStats": {"storageStats": {}}}]
        for est in bd.ordenes_crudas.aggregate(tuberia):
            shard = est.get("shard", "?")
            cuenta = est.get("storageStats", {}).get("count", 0)
            tam_mb = est.get("storageStats", {}).get("size", 0) / 1_048_576
            print(f"  {shard:<12} {cuenta:>10,} docs   {tam_mb:>8.1f} MB".replace(",", " "))
    except Exception as e:
        print(f"  (no se pudo obtener $collStats: {e})")

    total = bd.ordenes_crudas.estimated_document_count()
    print(f"\n  {'TOTAL':<12} {total:>10,} docs".replace(",", " "))

    print("\n" + "-" * 68)
    print("REPARTO DE LAS ACCIONES MÁS PESADAS")
    print("-" * 68)
    print("Si el hash funciona, las mega-caps NO caen todas en el mismo shard.")
    print("Con sharding por rangos, un rango alfabético las agruparía.\n")

    top = bd.ordenes_crudas.aggregate([
        {"$group": {"_id": "$symbol", "n": {"$sum": 1}}},
        {"$sort": {"n": -1}},
        {"$limit": 8},
    ])
    for fila in top:
        print(f"  {fila['_id']:<8} {fila['n']:>9,} órdenes".replace(",", " "))

    print("\n" + "=" * 68)
    print("Comandos de evidencia adicionales (ejecutar y capturar pantalla):")
    print("=" * 68)
    print("""
docker exec shard-mongos mongosh --quiet --eval "sh.status()"

docker exec shard-mongos mongosh --quiet --eval \\
  "db.getSiblingDB('bolsa').ordenes_crudas.getShardDistribution()"
""")


def main() -> None:
    p = argparse.ArgumentParser(description="Demostración del sharding de MongoDB")
    p.add_argument("--n", type=int, default=50000, help="Órdenes a cargar")
    p.add_argument("--solo-medir", action="store_true", help="No cargar, solo medir")
    args = p.parse_args()

    try:
        cliente = MongoClient(URI, serverSelectionTimeoutMS=5000)
        cliente.admin.command("ping")
    except Exception as e:
        print(f"No se pudo conectar a mongos en {URI}: {e}")
        print("\n¿Está levantado el cluster?")
        print("  docker compose -f docker-compose.sharding.yml up -d")
        print("  docker compose -f docker-compose.sharding.yml run --rm init-sharding")
        return

    bd = cliente["bolsa"]

    if not args.solo_medir:
        cargar(bd, args.n)
        # El balanceador de Mongo reparte los chunks en segundo plano; sin esta
        # pausa la medición puede pillarlo a medias y parecer desbalanceado.
        print("\nEsperando 10 s a que el balanceador termine de repartir chunks...")
        time.sleep(10)

    medir(cliente, bd)


if __name__ == "__main__":
    main()
