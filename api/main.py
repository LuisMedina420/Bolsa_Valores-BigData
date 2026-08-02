"""API de la plataforma: ingesta de órdenes + consulta del balance.

Las dos mitades viven en el mismo servicio a propósito. Son cargas muy
distintas (escritura masiva vs. lectura ligera) y en producción se separarían,
pero aquí duplicar el despliegue no aporta nada demostrable y sí resta tiempo.
Es un intercambio consciente, no un descuido: queda anotado en ADR-011.
"""

from __future__ import annotations

import os
import time
import uuid
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.responses import JSONResponse, RedirectResponse
from fastapi.staticfiles import StaticFiles
from pymongo import MongoClient

from comun.esquema import MOTIVOS, OrdenEntrada, calcular_metricas
from generador.modelo_ordenes import generar_lote, generar_orden, resumen_universo

from productor import contadores, publicar_lote, publicar_una

INSTANCIA = os.getenv("INSTANCIA", "API-local")
MONGO_URI = os.getenv("MONGO_URI", "mongodb://localhost:27017")
MONGO_BD = os.getenv("MONGO_BD", "bolsa")
TASA_IMPERFECCIONES = float(os.getenv("TASA_IMPERFECCIONES", "0.02"))
LOTE_MAXIMO = int(os.getenv("LOTE_MAXIMO", "200000"))

RAIZ = Path(__file__).resolve().parent.parent

app = FastAPI(
    title="Plataforma de Bolsa de Valores — API",
    description="Ingesta de órdenes hacia Kafka y consulta del balance de exposición.",
    version="1.0.0",
)

# Métricas locales de la instancia, para /api/salud y para la demo de balanceo.
_metricas = Counter()
_arranque = time.time()

# Conexión perezosa: si Mongo tarda en levantar, la API arranca igual y la
# ingesta funciona. La ingesta NO depende de Mongo — solo de Kafka. Esa
# independencia es parte del diseño: Kafka es el amortiguador.
_cliente: MongoClient | None = None


def bd():
    global _cliente
    if _cliente is None:
        _cliente = MongoClient(MONGO_URI, serverSelectionTimeoutMS=3000)
    return _cliente[MONGO_BD]


@app.middleware("http")
async def marcar_instancia(request: Request, call_next):
    """Cada respuesta dice qué instancia la atendió.

    Es lo que hace visible el balanceo de Nginx: recargando el dashboard se ve
    alternar API-1 y API-2, y al hacer `docker stop bolsa-api-2` todas pasan a
    decir API-1 sin un solo error. Sin esta cabecera, el balanceo habría que
    creérselo.
    """
    respuesta = await call_next(request)
    respuesta.headers["X-Instancia"] = INSTANCIA
    return respuesta


# ---------------------------------------------------------------------------
# INGESTA
# ---------------------------------------------------------------------------

@app.post("/api/ordenes", tags=["ingesta"])
def ingerir_orden(orden: OrdenEntrada | None = None):
    """Publica UNA orden. Si no se envía cuerpo, la genera el servidor.

    Validación permisiva (ADR-005): `OrdenEntrada` acepta campos faltantes,
    nulos o con tipos raros y no devuelve 422. Todo lo que entra se publica. La
    limpieza es responsabilidad del procesamiento, no de la ingesta.
    """
    # exclude_none=True: un campo que el cliente no envió no debe viajar como
    # `null`. Son cosas distintas —"no lo mandé" vs. "lo mando vacío"— y el
    # generador usa el segundo caso a propósito para ensuciar datos (ADR-003).
    datos = orden.model_dump(exclude_none=True) if orden else {}

    if not datos:
        # Sin cuerpo: la genera el servidor. Es el botón "enviar 1 aleatoria".
        datos = generar_orden(origen="web", tasa_imperfecciones=TASA_IMPERFECCIONES)
    else:
        # Cuerpo parcial (formulario manual de la UI). `id_orden` y `timestamp`
        # los pone la ingesta si faltan: son metadatos de captura, no datos de
        # negocio, y no es razonable pedirle a un cliente que genere UUIDs.
        # El resto NO se completa: si el cliente manda cantidad -50, se publica
        # tal cual y el consumer la descartará contándola (ADR-005).
        datos.setdefault("id_orden", str(uuid.uuid4()))
        datos.setdefault("timestamp", datetime.now(timezone.utc).isoformat())
        datos.setdefault("origen", "web")

    inicio = time.perf_counter()
    resultado = publicar_una(datos)
    ms = (time.perf_counter() - inicio) * 1000

    _metricas["ordenes_individuales"] += 1
    return {
        "instancia": INSTANCIA,
        "orden": datos,
        "latencia_ms": round(ms, 2),
        **resultado,
    }


@app.post("/api/ordenes/lote", tags=["ingesta"])
def ingerir_lote(n: int = Query(1000, ge=1, description="Número de órdenes a generar y publicar")):
    """Genera y publica N órdenes con un único flush.

    Definido con `def` y no `async def` a propósito: FastAPI ejecuta las rutas
    síncronas en un hilo aparte del bucle de eventos. Con `async def`, un lote de
    50 000 bloquearía el bucle y la API dejaría de responder a /api/salud
    justo durante el pico — precisamente cuando hay que demostrar que sigue viva.

    Las órdenes se generan de forma perezosa y se van encolando: nunca existen
    las 50 000 a la vez en memoria.
    """
    if n > LOTE_MAXIMO:
        raise HTTPException(400, f"Lote máximo permitido: {LOTE_MAXIMO}")

    inicio = time.perf_counter()
    ordenes = generar_lote(n, origen="lote", tasa_imperfecciones=TASA_IMPERFECCIONES)
    resultado = publicar_lote(ordenes)
    segundos = time.perf_counter() - inicio

    _metricas["ordenes_lote"] += n
    _metricas["lotes"] += 1

    return {
        "instancia": INSTANCIA,
        "solicitadas": n,
        "segundos": round(segundos, 3),
        # El número que va a la bitácora y a la defensa.
        "ordenes_por_segundo": round(n / segundos, 1) if segundos > 0 else None,
        **resultado,
    }


# ---------------------------------------------------------------------------
# CONSULTA
# ---------------------------------------------------------------------------

@app.get("/api/balance", tags=["consulta"])
def listar_balance(
    limite: int = Query(40, ge=1, le=200),
    ordenar_por: str = Query("exposicion", pattern="^(exposicion|volumen|sesgo|ordenes)$"),
):
    """Ranking de acciones por exposición.

    Por defecto ordena por |exposicion_neta|: la pregunta de riesgo es "¿dónde
    está el desequilibrio más grande?", y una exposición de -8 M es tan relevante
    como una de +8 M. Ordenar por el valor con signo dejaría las posiciones
    cortas al final de la lista, que es donde no se miran.
    """
    campo = {
        "exposicion": "abs_exposicion",
        "volumen": "volumen_total",
        "sesgo": "abs_sesgo",
        "ordenes": "n_ordenes",
    }[ordenar_por]

    tuberia = [
        {"$addFields": {
            "abs_exposicion": {"$abs": {"$ifNull": ["$exposicion_neta", 0]}},
            "abs_sesgo": {"$abs": {"$ifNull": ["$sesgo", 0]}},
        }},
        {"$sort": {campo: -1}},
        {"$limit": limite},
    ]
    filas = list(bd().balance_exposicion.aggregate(tuberia))

    total_volumen = sum(f.get("volumen_total", 0) for f in filas)
    return {
        "instancia": INSTANCIA,
        "ordenar_por": ordenar_por,
        "n_acciones": len(filas),
        "volumen_total_mostrado": round(total_volumen, 2),
        "acciones": [_serializar(f) for f in filas],
    }


@app.get("/api/balance/{symbol}", tags=["consulta"])
def detalle_balance(symbol: str):
    """Detalle de UNA acción.

    Existe como ruta propia por búsqueda directa, no solo por clic en el ranking:
    en la defensa el docente elige la acción en el momento y puede pedir una que
    no esté en el top 10. Sin búsqueda directa esa petición no se podría atender.
    """
    symbol = symbol.strip().upper()
    doc = bd().balance_exposicion.find_one({"_id": symbol})
    if not doc:
        raise HTTPException(404, f"Sin órdenes registradas para '{symbol}'")

    metricas = calcular_metricas(doc.get("total_compra", 0), doc.get("total_venta", 0))
    return {"instancia": INSTANCIA, **_serializar(doc), **metricas}


@app.get("/api/ordenes/{symbol}", tags=["consulta"])
def ordenes_recientes(symbol: str, limite: int = Query(50, ge=1, le=500)):
    """Feed de las últimas órdenes de una acción.

    Usa el índice compuesto (symbol, timestamp desc) creado en init-mongo.js: sin
    él, Mongo escanearía la colección entera para cada refresco del dashboard.
    """
    symbol = symbol.strip().upper()
    cursor = (
        bd().ordenes_crudas
        .find({"symbol": symbol}, {"_id": 0})
        .sort("timestamp", -1)
        .limit(limite)
    )
    return {"instancia": INSTANCIA, "symbol": symbol, "ordenes": list(cursor)}


# ---------------------------------------------------------------------------
# OPERACIÓN
# ---------------------------------------------------------------------------

@app.get("/api/reconciliacion", tags=["consulta"])
def ultima_reconciliacion():
    """Resultado de la última comparación consumer vs. Spark.

    La escribe el job de Spark (`docker compose run --rm spark`). Se expone en
    el dashboard porque una reconciliación que solo se ve en la consola no
    demuestra nada durante la defensa.
    """
    doc = bd().reconciliaciones.find_one(sort=[("ejecutado_en", -1)])
    if not doc:
        return {"sin_datos": True, "instancia": INSTANCIA}
    doc.pop("_id", None)
    doc["ejecutado_en"] = doc["ejecutado_en"].isoformat()
    return {"instancia": INSTANCIA, **doc}


@app.get("/api/universo", tags=["operacion"])
def universo():
    """Catálogo de acciones + estado del generador (hora de sesión, precios)."""
    return {"instancia": INSTANCIA, **resumen_universo()}


@app.get("/api/salud", tags=["operacion"])
def salud():
    """Estado de la instancia: entregas a Kafka, descartes y volumen en Mongo.

    Los descartes se exponen POR CATEGORÍA. Ese desglose es lo que convierte
    "limpio los datos" en "de 50 000 órdenes se descartaron 1 043: 412 duplicados,
    287 sin symbol...". Es el número que sostiene la defensa del criterio de
    procesamiento.
    """
    estado = {
        "instancia": INSTANCIA,
        "segundos_activa": round(time.time() - _arranque, 1),
        "kafka": contadores(),
        "ingesta_local": dict(_metricas),
    }

    try:
        base = bd()
        descartes = base.descartes.find_one({"_id": "global"}) or {}
        estado["mongo"] = {
            "conectado": True,
            "ordenes_crudas": base.ordenes_crudas.estimated_document_count(),
            "acciones_con_balance": base.balance_exposicion.estimated_document_count(),
            "descartes": {m: descartes.get(m, 0) for m in MOTIVOS},
            "descartes_total": sum(descartes.get(m, 0) for m in MOTIVOS),
        }
    except Exception as exc:
        # Que Mongo esté caído NO hace que la API esté caída: la ingesta hacia
        # Kafka sigue funcionando. Se reporta degradado, no muerto.
        estado["mongo"] = {"conectado": False, "error": str(exc)[:200]}

    return estado


@app.get("/api/instancia", tags=["operacion"])
def instancia():
    """Endpoint mínimo para ver el round-robin de Nginx en acción."""
    return {"instancia": INSTANCIA}


# ---------------------------------------------------------------------------
# Utilidades y estáticos
# ---------------------------------------------------------------------------

def _serializar(doc: dict) -> dict:
    """Mongo devuelve `_id`; el front espera `symbol`."""
    d = dict(doc)
    d["symbol"] = d.pop("_id", d.get("symbol"))
    d.pop("abs_exposicion", None)
    d.pop("abs_sesgo", None)
    return d


@app.exception_handler(Exception)
async def error_no_controlado(request: Request, exc: Exception):
    # Devolver 500 con cuerpo JSON (y no reventar) permite a Nginx aplicar
    # proxy_next_upstream y reintentar contra la otra instancia.
    return JSONResponse(
        status_code=500,
        content={"error": type(exc).__name__, "detalle": str(exc)[:300], "instancia": INSTANCIA},
    )


app.mount("/generador", StaticFiles(directory=RAIZ / "generador" / "static", html=True), name="generador")
app.mount("/panel", StaticFiles(directory=RAIZ / "dashboard", html=True), name="panel")


@app.get("/", include_in_schema=False)
def raiz():
    return RedirectResponse("/generador/")
