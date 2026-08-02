"""Prueba de carga: mide el throughput real de la ingesta.

La consigna pide explícitamente "midan su propio throughput, documenten el
número". Este script produce esos números y escribe docs/pruebas_carga.md, que
es la fuente de la que salen las cifras de la bitácora y de la defensa.

Solo biblioteca estándar (urllib): correrlo desde Windows no debe requerir
instalar nada. Una dependencia menos es un fallo menos el día de la demo.

Uso:
    python scripts/prueba_carga.py                    # los 3 escenarios
    python scripts/prueba_carga.py --individual 200
    python scripts/prueba_carga.py --url http://localhost:8001   # sin Nginx
"""

from __future__ import annotations

import argparse
import json
import statistics
import time
import urllib.error
import urllib.request
from datetime import datetime
from pathlib import Path

RAIZ = Path(__file__).resolve().parent.parent
SALIDA = RAIZ / "docs" / "pruebas_carga.md"


def _peticion(url: str, metodo: str = "POST", tiempo_max: int = 300) -> dict:
    # data=b"" y no None: con None, urllib no envía Content-Length y algunos
    # proxies (Nginx incluido, según configuración) tratan el POST sin longitud
    # de forma inconsistente. Un cuerpo vacío explícito evita ese ruido — y la
    # API lo interpreta como "genera tú la orden".
    cuerpo_vacio = b"" if metodo == "POST" else None
    pet = urllib.request.Request(url, data=cuerpo_vacio, method=metodo)
    pet.add_header("Content-Type", "application/json")
    with urllib.request.urlopen(pet, timeout=tiempo_max) as r:
        cuerpo = json.loads(r.read().decode("utf-8"))
        cuerpo["_instancia"] = r.headers.get("X-Instancia", "?")
        return cuerpo


# ---------------------------------------------------------------------------
# Escenario A — envío individual
# ---------------------------------------------------------------------------

def escenario_individual(url: str, n: int) -> dict:
    """N peticiones HTTP, una orden cada una, esperando confirmación.

    Es la línea base. Mide el coste completo de una orden: HTTP + Nginx +
    FastAPI + produce + flush + acks=all. Se reportan la mediana y el p95, no
    solo la media: en una demo lo que se nota es la cola lenta, y la media la
    esconde.
    """
    print(f"\n[A] Individual — {n} peticiones...")
    latencias = []
    fallos = 0
    instancias = {}

    t0 = time.perf_counter()
    for i in range(n):
        try:
            ti = time.perf_counter()
            r = _peticion(f"{url}/api/ordenes")
            latencias.append((time.perf_counter() - ti) * 1000)
            instancias[r["_instancia"]] = instancias.get(r["_instancia"], 0) + 1
        except (urllib.error.URLError, TimeoutError) as e:
            fallos += 1
            print(f"    fallo en la petición {i}: {e}")
        if (i + 1) % 50 == 0:
            print(f"    {i + 1}/{n}")
    total = time.perf_counter() - t0

    latencias.sort()
    return {
        "escenario": f"Individual ({n} órdenes)",
        "ordenes": n,
        "segundos": round(total, 3),
        "ordenes_seg": round(n / total, 1) if total else 0,
        "latencia_mediana_ms": round(statistics.median(latencias), 2) if latencias else None,
        "latencia_p95_ms": round(latencias[int(len(latencias) * 0.95)], 2) if latencias else None,
        "fallos": fallos,
        # Reparto entre instancias: prueba de que Nginx balancea de verdad.
        "instancias": instancias,
    }


# ---------------------------------------------------------------------------
# Escenario B/C — envío por lotes
# ---------------------------------------------------------------------------

def escenario_lote(url: str, n: int) -> dict:
    """Una petición, N órdenes, un solo flush en el servidor.

    Se miden dos tiempos porque responden a preguntas distintas:
      - `segundos` (extremo a extremo): lo que percibe el cliente. Es el número
        que va a la bitácora.
      - `servidor_seg`: solo generación + publicación. La diferencia entre ambos
        es el coste de HTTP y de Nginx, y conviene conocerla para no atribuir a
        Kafka una lentitud que es de la red.
    """
    print(f"\n[{'B' if n <= 1000 else 'C'}] Lote de {n:,} órdenes...")
    t0 = time.perf_counter()
    try:
        r = _peticion(f"{url}/api/ordenes/lote?n={n}")
    except (urllib.error.URLError, TimeoutError) as e:
        print(f"    FALLÓ: {e}")
        return {"escenario": f"Lote de {n}", "ordenes": n, "error": str(e)}
    total = time.perf_counter() - t0

    return {
        "escenario": f"Lote de {n:,} órdenes".replace(",", " "),
        "ordenes": n,
        "segundos": round(total, 3),
        "ordenes_seg": round(n / total, 1) if total else 0,
        "servidor_seg": r.get("segundos"),
        "servidor_ordenes_seg": r.get("ordenes_por_segundo"),
        # sin_confirmar > 0 significaría pérdida potencial: es el número que
        # demuestra (o refuta) que el pico entró íntegro.
        "sin_confirmar": r.get("sin_confirmar"),
        "publicadas": r.get("publicadas"),
        "instancias": {r.get("_instancia", "?"): 1},
    }


# ---------------------------------------------------------------------------
# Verificación de integridad
# ---------------------------------------------------------------------------

def leer_salud(url: str) -> dict:
    try:
        return _peticion(f"{url}/api/salud", metodo="GET", tiempo_max=10)
    except Exception as e:
        return {"error": str(e)}


# ---------------------------------------------------------------------------
# Informe
# ---------------------------------------------------------------------------

def _mil(n) -> str:
    """Separador de miles con espacio fino, como se usa en español.

    Se aplica número a número y NO con un replace global sobre el informe:
    un replace global rompería las comas del bloque JSON del final.
    """
    if n is None:
        return "—"
    return f"{n:,.0f}".replace(",", " ")


def escribir_informe(resultados: list[dict], antes: dict, despues: dict, url: str) -> None:
    ahora = datetime.now().strftime("%Y-%m-%d %H:%M")

    base = next((r for r in resultados if r["escenario"].startswith("Individual")), None)
    tput_base = base.get("ordenes_seg") if base else None

    filas = []
    for r in resultados:
        if "error" in r:
            filas.append(f"| {r['escenario']} | — | — | ERROR: {r['error'][:60]} |")
            continue
        ventaja = ""
        if tput_base and not r["escenario"].startswith("Individual"):
            ventaja = f" ({r['ordenes_seg'] / tput_base:.0f}× vs. individual)"
        filas.append(
            f"| {r['escenario']} | {r['segundos']} s | **{_mil(r['ordenes_seg'])}**{ventaja} | "
            f"{r.get('sin_confirmar', r.get('fallos', 0))} |"
        )

    conf_antes = antes.get("kafka", {}).get("confirmadas", 0)
    conf_despues = despues.get("kafka", {}).get("confirmadas", 0)
    fall_despues = despues.get("kafka", {}).get("fallidas", 0)
    enviadas = sum(r.get("ordenes", 0) for r in resultados if "error" not in r)

    texto = f"""# Pruebas de carga — throughput medido

Generado por `scripts/prueba_carga.py` el {ahora}.
Punto de entrada: `{url}`

> Estos son números medidos en esta máquina, no cifras de referencia.
> Son la evidencia que respalda ADR-004 (acks e idempotencia) y la respuesta a
> la pregunta 1 de la guía: *envío individual vs. por lotes*.

## Resultados

| Escenario | Duración | Órdenes/segundo | Sin confirmar / fallos |
|---|---|---|---|
{chr(10).join(filas)}

## Integridad del pico

| Métrica | Valor |
|---|---|
| Órdenes enviadas en esta corrida | {_mil(enviadas)} |
| Confirmaciones de Kafka antes | {_mil(conf_antes)} |
| Confirmaciones de Kafka después | {_mil(conf_despues)} |
| Delta de confirmaciones | {_mil(conf_despues - conf_antes)} |
| Entregas fallidas | {fall_despues} |

**Lectura**: si el delta de confirmaciones coincide con las órdenes enviadas y
las fallidas son 0, ninguna orden se perdió entre la API y el broker. Nota: la
API tiene dos instancias y `/api/salud` solo reporta la que atendió la consulta,
así que este delta puede quedarse corto — el conteo autoritativo es el del topic.

Conteo real del topic (fuente de verdad):

```bash
docker exec bolsa-kafka /opt/kafka/bin/kafka-run-class.sh \\
  kafka.tools.GetOffsetShell --bootstrap-server localhost:9092 --topic ordenes-bolsa
```

Lag del grupo de consumidores durante el pico (Día 2, con el consumer activo):

```bash
docker exec bolsa-kafka /opt/kafka/bin/kafka-consumer-groups.sh \\
  --bootstrap-server localhost:9092 --describe --group grupo-balance
```

Ver el LAG subir durante el pico y bajar después es la demostración visual de
que Kafka absorbe la ráfaga: la API nunca frena y el consumer drena a su ritmo.

## Detalle crudo

```json
{json.dumps(resultados, indent=2, ensure_ascii=False)}
```

## Qué anotar en la bitácora

- Throughput individual: **{_mil(tput_base)} órdenes/s**
- Throughput por lotes (mejor caso): **{_mil(max((r.get('ordenes_seg', 0) for r in resultados), default=0))} órdenes/s**
- Ventaja del lote: la diferencia entre ambos NO es magia de Kafka, es
  `linger.ms` + `batch.size` amortizando el coste de red, y un solo `flush()`
  en lugar de N. El coste asumido: entre `produce()` y `flush()` las órdenes
  viven solo en memoria del proceso.
"""

    SALIDA.parent.mkdir(parents=True, exist_ok=True)
    SALIDA.write_text(texto, encoding="utf-8")
    print(f"\nInforme escrito en {SALIDA}")


# ---------------------------------------------------------------------------

def main() -> None:
    p = argparse.ArgumentParser(description="Prueba de carga de la ingesta")
    p.add_argument("--url", default="http://localhost:8080", help="Entrada (Nginx por defecto)")
    p.add_argument("--individual", type=int, default=200, help="Órdenes del escenario A")
    p.add_argument("--lote-chico", type=int, default=1000)
    p.add_argument("--lote-pico", type=int, default=50000)
    args = p.parse_args()

    print(f"Objetivo: {args.url}")
    antes = leer_salud(args.url)
    if "error" in antes:
        print(f"No se pudo contactar la API: {antes['error']}")
        print("¿Está levantado el stack?  docker compose up -d")
        return

    resultados = [
        escenario_individual(args.url, args.individual),
        escenario_lote(args.url, args.lote_chico),
        escenario_lote(args.url, args.lote_pico),
    ]

    # Pausa para que lleguen los últimos callbacks de entrega antes de leer salud.
    time.sleep(2)
    despues = leer_salud(args.url)

    print("\n" + "=" * 62)
    for r in resultados:
        if "error" in r:
            print(f"{r['escenario']:<32} ERROR")
        else:
            print(f"{r['escenario']:<32} {_mil(r['ordenes_seg']):>10} órdenes/s")
    print("=" * 62)

    escribir_informe(resultados, antes, despues, args.url)


if __name__ == "__main__":
    main()
