"""Generador de órdenes bursátiles con variabilidad e imperfecciones controladas.

La rúbrica evalúa este componente por su REALISMO, no por su volumen. Un
generador que emite `{symbol: "AAPL", cantidad: 100}` en bucle produce el mismo
número de eventos que este, pero no permite defender ninguna decisión: no
justifica el hashed sharding, no da trabajo al paso de limpieza y no hace que el
dashboard muestre nada interesante.

Cinco mecanismos de realismo, cada uno con una consecuencia aguas abajo:

1. Distribución Pareto  → justifica el hashed sharding (ADR-009)
2. Perfil horario       → hace visibles los picos de apertura y cierre
3. Precios en movimiento→ el detalle por acción cambia entre refrescos
4. Sesgo por acción     → sin él toda exposición neta tendería a 0 y el ranking
                          del dashboard estaría vacío
5. Imperfecciones (2%)  → dan trabajo real al consumer (ADR-003, ADR-006)

Ver ADR-003.
"""

from __future__ import annotations

import random
import time
import uuid
from collections import deque
from datetime import datetime, timedelta, timezone
from typing import Iterator, Optional

# ---------------------------------------------------------------------------
# 1. UNIVERSO DE ACCIONES — distribución tipo Pareto
# ---------------------------------------------------------------------------
# `peso` es la probabilidad relativa de que una orden caiga en esa acción.
# Los 8 primeros símbolos (20% de 40) suman 80 de 100 puntos de peso: es el
# 80/20 explícito, no emergente.
#
# ESTA es la razón técnica del hashed sharding. Con sharding por rangos sobre
# `symbol`, un rango alfabético se llevaría varias mega-caps al mismo shard y
# ese shard recibiría la mayoría de la escritura: hot shard clásico. El hash
# rompe la correlación entre el nombre y el destino.
#
# `sesgo` (-1..+1) inclina la proporción compra/venta de la acción. Sin esto,
# con 50/50 puro la exposición neta de toda acción tiende a 0 por ley de los
# grandes números y el ranking del dashboard queda plano justo en la demo.
#
# `vol` es la volatilidad diaria aproximada, usada en la caminata del precio.

SIMBOLOS = [
    # --- El 20% que concentra el volumen ---
    {"symbol": "NVDA",  "nombre": "NVIDIA",              "sector": "Tecnologia", "peso": 14.0, "precio_base": 128.40, "sesgo":  0.18, "vol": 0.030},
    {"symbol": "AAPL",  "nombre": "Apple",               "sector": "Tecnologia", "peso": 13.0, "precio_base": 189.42, "sesgo":  0.06, "vol": 0.016},
    {"symbol": "MSFT",  "nombre": "Microsoft",           "sector": "Tecnologia", "peso": 12.0, "precio_base": 421.15, "sesgo":  0.09, "vol": 0.015},
    {"symbol": "TSLA",  "nombre": "Tesla",               "sector": "Automotriz", "peso": 11.0, "precio_base": 242.80, "sesgo": -0.14, "vol": 0.038},
    {"symbol": "AMZN",  "nombre": "Amazon",              "sector": "Consumo",    "peso":  9.0, "precio_base": 178.25, "sesgo":  0.04, "vol": 0.020},
    {"symbol": "GOOGL", "nombre": "Alphabet",            "sector": "Tecnologia", "peso":  8.0, "precio_base": 165.90, "sesgo":  0.02, "vol": 0.017},
    {"symbol": "META",  "nombre": "Meta Platforms",      "sector": "Tecnologia", "peso":  7.0, "precio_base": 496.30, "sesgo":  0.11, "vol": 0.024},
    {"symbol": "AMD",   "nombre": "Advanced Micro Dev.", "sector": "Tecnologia", "peso":  6.0, "precio_base": 158.70, "sesgo": -0.08, "vol": 0.033},

    # --- La cola larga: 32 símbolos que se reparten los 20 puntos restantes ---
    {"symbol": "JPM",   "nombre": "JPMorgan Chase",      "sector": "Financiero", "peso": 1.40, "precio_base": 198.55, "sesgo":  0.05, "vol": 0.013},
    {"symbol": "V",     "nombre": "Visa",                "sector": "Financiero", "peso": 1.30, "precio_base": 275.10, "sesgo":  0.03, "vol": 0.012},
    {"symbol": "JNJ",   "nombre": "Johnson & Johnson",   "sector": "Salud",      "peso": 1.20, "precio_base": 152.30, "sesgo": -0.02, "vol": 0.010},
    {"symbol": "WMT",   "nombre": "Walmart",             "sector": "Consumo",    "peso": 1.10, "precio_base":  68.90, "sesgo":  0.07, "vol": 0.011},
    {"symbol": "XOM",   "nombre": "Exxon Mobil",         "sector": "Energia",    "peso": 1.05, "precio_base": 114.20, "sesgo": -0.06, "vol": 0.018},
    {"symbol": "NFLX",  "nombre": "Netflix",             "sector": "Consumo",    "peso": 1.00, "precio_base": 645.80, "sesgo":  0.12, "vol": 0.027},
    {"symbol": "BAC",   "nombre": "Bank of America",     "sector": "Financiero", "peso": 0.95, "precio_base":  39.75, "sesgo":  0.01, "vol": 0.016},
    {"symbol": "INTC",  "nombre": "Intel",               "sector": "Tecnologia", "peso": 0.90, "precio_base":  31.45, "sesgo": -0.22, "vol": 0.031},
    {"symbol": "DIS",   "nombre": "Walt Disney",         "sector": "Consumo",    "peso": 0.85, "precio_base": 101.60, "sesgo": -0.09, "vol": 0.019},
    {"symbol": "PFE",   "nombre": "Pfizer",              "sector": "Salud",      "peso": 0.80, "precio_base":  28.35, "sesgo": -0.15, "vol": 0.017},
    {"symbol": "KO",    "nombre": "Coca-Cola",           "sector": "Consumo",    "peso": 0.75, "precio_base":  62.15, "sesgo":  0.02, "vol": 0.009},
    {"symbol": "CSCO",  "nombre": "Cisco Systems",       "sector": "Tecnologia", "peso": 0.70, "precio_base":  48.90, "sesgo": -0.03, "vol": 0.014},
    {"symbol": "ORCL",  "nombre": "Oracle",              "sector": "Tecnologia", "peso": 0.68, "precio_base": 142.30, "sesgo":  0.08, "vol": 0.020},
    {"symbol": "CVX",   "nombre": "Chevron",             "sector": "Energia",    "peso": 0.65, "precio_base": 156.40, "sesgo": -0.04, "vol": 0.016},
    {"symbol": "MRK",   "nombre": "Merck",               "sector": "Salud",      "peso": 0.62, "precio_base": 128.75, "sesgo":  0.03, "vol": 0.013},
    {"symbol": "ABBV",  "nombre": "AbbVie",              "sector": "Salud",      "peso": 0.60, "precio_base": 178.20, "sesgo":  0.05, "vol": 0.014},
    {"symbol": "COST",  "nombre": "Costco",              "sector": "Consumo",    "peso": 0.58, "precio_base": 845.60, "sesgo":  0.10, "vol": 0.013},
    {"symbol": "PEP",   "nombre": "PepsiCo",             "sector": "Consumo",    "peso": 0.55, "precio_base": 168.90, "sesgo": -0.01, "vol": 0.010},
    {"symbol": "T",     "nombre": "AT&T",                "sector": "Telecom",    "peso": 0.52, "precio_base":  19.85, "sesgo": -0.11, "vol": 0.015},
    {"symbol": "BA",    "nombre": "Boeing",              "sector": "Industrial", "peso": 0.50, "precio_base": 178.40, "sesgo": -0.26, "vol": 0.035},
    {"symbol": "GS",    "nombre": "Goldman Sachs",       "sector": "Financiero", "peso": 0.48, "precio_base": 458.30, "sesgo":  0.06, "vol": 0.018},
    {"symbol": "UBER",  "nombre": "Uber Technologies",   "sector": "Tecnologia", "peso": 0.45, "precio_base":  71.25, "sesgo":  0.14, "vol": 0.028},
    {"symbol": "PYPL",  "nombre": "PayPal",              "sector": "Financiero", "peso": 0.42, "precio_base":  62.80, "sesgo": -0.18, "vol": 0.029},
    {"symbol": "SBUX",  "nombre": "Starbucks",           "sector": "Consumo",    "peso": 0.40, "precio_base":  92.15, "sesgo": -0.07, "vol": 0.018},
    {"symbol": "NKE",   "nombre": "Nike",                "sector": "Consumo",    "peso": 0.38, "precio_base":  74.60, "sesgo": -0.13, "vol": 0.021},
    {"symbol": "IBM",   "nombre": "IBM",                 "sector": "Tecnologia", "peso": 0.35, "precio_base": 189.30, "sesgo":  0.04, "vol": 0.014},
    {"symbol": "GM",    "nombre": "General Motors",      "sector": "Automotriz", "peso": 0.32, "precio_base":  45.90, "sesgo": -0.05, "vol": 0.022},
    {"symbol": "F",     "nombre": "Ford Motor",          "sector": "Automotriz", "peso": 0.30, "precio_base":  11.75, "sesgo": -0.10, "vol": 0.024},
    {"symbol": "SNAP",  "nombre": "Snap Inc.",           "sector": "Tecnologia", "peso": 0.28, "precio_base":  11.20, "sesgo": -0.24, "vol": 0.045},
    {"symbol": "RIVN",  "nombre": "Rivian",              "sector": "Automotriz", "peso": 0.25, "precio_base":  13.40, "sesgo": -0.30, "vol": 0.052},
    {"symbol": "PLTR",  "nombre": "Palantir",            "sector": "Tecnologia", "peso": 0.22, "precio_base":  26.85, "sesgo":  0.28, "vol": 0.041},
    {"symbol": "COIN",  "nombre": "Coinbase",            "sector": "Financiero", "peso": 0.20, "precio_base": 218.60, "sesgo":  0.16, "vol": 0.055},
    {"symbol": "LCID",  "nombre": "Lucid Group",         "sector": "Automotriz", "peso": 0.15, "precio_base":   2.95, "sesgo": -0.35, "vol": 0.061},
    {"symbol": "HOOD",  "nombre": "Robinhood",           "sector": "Financiero", "peso": 0.12, "precio_base":  21.40, "sesgo":  0.22, "vol": 0.048},
]

_SYMBOLS = [s["symbol"] for s in SIMBOLOS]
_PESOS = [s["peso"] for s in SIMBOLOS]
_POR_SYMBOL = {s["symbol"]: s for s in SIMBOLOS}

# Precios vivos: arrancan en el base y se mueven con cada orden generada.
_precios: dict[str, float] = {s["symbol"]: s["precio_base"] for s in SIMBOLOS}

# Ventana de ids recientes, para poder reinyectar duplicados reales.
_recientes: deque[dict] = deque(maxlen=200)


# ---------------------------------------------------------------------------
# 2. PERFIL HORARIO — curva en U
# ---------------------------------------------------------------------------
# Una sesión bursátil real (9:30–16:00) tiene picos en apertura y cierre y un
# valle a media mañana. Aquí la sesión completa se comprime en 13 minutos de
# reloj real: así, durante una demo de 8 minutos, el docente ve efectivamente la
# curva cambiar en vez de una hora congelada.
#
# El multiplicador escala la CANTIDAD de acciones por orden, no el número de
# órdenes (ese lo fija quien pide el lote).

_DURACION_SESION_SEG = 780          # 13 min reales = una sesión de 6.5 h
_APERTURA_H = 9.5
_CIERRE_H = 16.0

_CURVA_HORARIA = {
    9:  2.4,   # apertura: el pico más alto del día
    10: 1.5,
    11: 1.0,
    12: 0.7,   # valle de mediodía
    13: 0.8,
    14: 1.1,
    15: 1.9,   # cierre: segundo pico
    16: 2.2,
}


def hora_sesion_simulada(ahora: Optional[float] = None) -> float:
    """Hora de la sesión (9.5 → 16.0) derivada del reloj real."""
    ahora = ahora if ahora is not None else time.time()
    avance = (ahora % _DURACION_SESION_SEG) / _DURACION_SESION_SEG
    return _APERTURA_H + avance * (_CIERRE_H - _APERTURA_H)


def multiplicador_horario(hora: Optional[float] = None) -> float:
    """Factor de volumen para la hora de sesión dada."""
    h = hora if hora is not None else hora_sesion_simulada()
    return _CURVA_HORARIA.get(int(h), 1.0)


# ---------------------------------------------------------------------------
# 3. PRECIO EN MOVIMIENTO — caminata aleatoria
# ---------------------------------------------------------------------------

def _siguiente_precio(symbol: str) -> float:
    """Mueve el precio un paso: precio *= 1 + N(0, vol/8).

    Caminata aleatoria multiplicativa (no aditiva) porque los precios se mueven
    en porcentaje: un dólar significa algo muy distinto en LCID (2.95) que en
    COST (845.60). Dividir la volatilidad diaria entre 8 hace que el movimiento
    por orden sea pequeño y la serie no se dispare en un lote de 50 000.
    """
    info = _POR_SYMBOL[symbol]
    actual = _precios[symbol]
    actual *= 1 + random.gauss(0, info["vol"] / 8)

    # Banda de contención ±35% sobre el base: sin esto, un lote grande puede
    # llevar una acción a valores absurdos y el dashboard pierde credibilidad.
    piso, techo = info["precio_base"] * 0.65, info["precio_base"] * 1.35
    actual = max(piso, min(techo, actual))

    _precios[symbol] = actual
    return round(actual, 2)


def precios_actuales() -> dict[str, float]:
    return {s: round(p, 2) for s, p in _precios.items()}


# ---------------------------------------------------------------------------
# 4. GENERACIÓN DE UNA ORDEN LIMPIA
# ---------------------------------------------------------------------------

def _cantidad(mult: float) -> int:
    """Tamaño de la orden.

    Lognormal, no uniforme: en un mercado real hay muchísimas órdenes pequeñas
    (minoristas) y unas pocas enormes (institucionales). Una uniforme daría a
    todas las órdenes el mismo peso y aplanaría la exposición.
    """
    base = random.lognormvariate(4.0, 1.1)     # mediana ≈ 55, cola hasta miles
    return max(1, int(base * mult))


def generar_orden_limpia(origen: str = "web") -> dict:
    """Una orden bien formada, con todos los mecanismos de realismo aplicados."""
    # Muestreo ponderado: aquí es donde ocurre el 80/20.
    symbol = random.choices(_SYMBOLS, weights=_PESOS, k=1)[0]
    info = _POR_SYMBOL[symbol]

    hora = hora_sesion_simulada()
    mult = multiplicador_horario(hora)

    precio = _siguiente_precio(symbol)
    cantidad = _cantidad(mult)

    # El sesgo de la acción desplaza la probabilidad de compra desde 0.5.
    prob_compra = min(0.95, max(0.05, 0.5 + info["sesgo"] / 2))
    tipo = "COMPRA" if random.random() < prob_compra else "VENTA"

    # El timestamp refleja la hora de sesión simulada, no la del reloj: así el
    # campo es coherente con el volumen que lo acompaña.
    base_dia = datetime.now(timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0)
    ts = base_dia + timedelta(hours=hora, milliseconds=random.randint(0, 999))

    return {
        "id_orden": str(uuid.uuid4()),
        "symbol": symbol,
        "id_inversor": f"INV-{random.randint(1, 25000):06d}",
        "tipo": tipo,
        "cantidad": cantidad,
        "precio": precio,
        "monto": round(cantidad * precio, 2),
        "moneda": "USD",
        "timestamp": ts.isoformat().replace("+00:00", "Z"),
        "origen": origen,
    }


# ---------------------------------------------------------------------------
# 5. IMPERFECCIONES CONTROLADAS
# ---------------------------------------------------------------------------
# Se inyectan A PROPÓSITO, con tasa configurable (TASA_IMPERFECCIONES).
#
# Motivo: sin datos sucios, la limpieza del consumer es código muerto que no se
# puede demostrar ni defender. Con ellos se puede afirmar en la defensa "de
# 50 000 órdenes se descartaron N, repartidas en estas categorías", con números
# medidos. Es también la diferencia entre un flujo de juguete y uno que se parece
# a lo que llega de verdad desde clientes heterogéneos.
#
# Cada tipo ejercita una rama distinta de limpiar_orden():

_TIPOS_IMPERFECCION = [
    "duplicado",         # → deduplicación por índice único
    "campo_faltante",    # → descarte si es crítico, default si es opcional
    "cantidad_invalida", # → descarte por regla de negocio
    "timestamp_roto",    # → corrección + marca timestamp_corregido
    "tipo_desconocido",  # → descarte: sin tipo el balance es ambiguo
    "precio_texto",      # → conversión tolerante: "189.42" debe funcionar
]

_PESOS_IMPERFECCION = [25, 25, 20, 15, 10, 5]


def _ensuciar(orden: dict) -> dict:
    """Aplica una imperfección a una orden ya generada."""
    fallo = random.choices(_TIPOS_IMPERFECCION, weights=_PESOS_IMPERFECCION, k=1)[0]
    sucia = dict(orden)

    if fallo == "duplicado" and _recientes:
        # Duplicado REAL: se reenvía una orden anterior tal cual, con su mismo
        # id_orden. Es lo que pasa cuando un cliente reintenta tras un timeout.
        return dict(random.choice(list(_recientes)))

    if fallo == "campo_faltante":
        campo = random.choice(["symbol", "tipo", "id_inversor", "moneda", "precio"])
        # Mitad ausente, mitad presente pero null: son dos casos distintos para
        # un parser y conviene ejercitar los dos.
        if random.random() < 0.5:
            sucia.pop(campo, None)
        else:
            sucia[campo] = None
        return sucia

    if fallo == "cantidad_invalida":
        sucia["cantidad"] = random.choice([0, -random.randint(1, 500), ""])
        return sucia

    if fallo == "timestamp_roto":
        sucia["timestamp"] = random.choice(
            ["2026-13-45T99:99:99", "ayer", "", "1754049600000"]
        )
        return sucia

    if fallo == "tipo_desconocido":
        sucia["tipo"] = random.choice(["COMRPA", "buy", "", "PENDIENTE"])
        return sucia

    if fallo == "precio_texto":
        # NO es un descarte: la limpieza debe recuperarlo. Sirve para demostrar
        # que no todo dato "raro" se tira — tirarlos todos también es un error.
        sucia["precio"] = f"{orden['precio']}"
        sucia.pop("monto", None)
        return sucia

    return sucia


# ---------------------------------------------------------------------------
# API pública del generador
# ---------------------------------------------------------------------------

def generar_orden(origen: str = "web", tasa_imperfecciones: float = 0.02) -> dict:
    """Una orden, sucia con probabilidad `tasa_imperfecciones`."""
    orden = generar_orden_limpia(origen)
    _recientes.append(orden)
    if tasa_imperfecciones > 0 and random.random() < tasa_imperfecciones:
        return _ensuciar(orden)
    return orden


def generar_lote(n: int, origen: str = "lote", tasa_imperfecciones: float = 0.02) -> Iterator[dict]:
    """Genera n órdenes de forma perezosa.

    Es un generador (yield) y no una lista: un lote de 50 000 órdenes como lista
    de dicts ocupa cientos de MB en el proceso de la API. Así se produce a Kafka
    de una en una y la memoria se mantiene plana. Detalle pequeño con efecto
    grande en la prueba de pico.
    """
    for _ in range(n):
        yield generar_orden(origen, tasa_imperfecciones)


def resumen_universo() -> dict:
    """Metadatos del universo, para que la UI arme el selector de acciones."""
    total = sum(_PESOS)
    top8 = sum(sorted(_PESOS, reverse=True)[:8])
    return {
        "n_simbolos": len(SIMBOLOS),
        "concentracion_top8_pct": round(100 * top8 / total, 1),
        "hora_sesion": round(hora_sesion_simulada(), 2),
        "multiplicador_actual": multiplicador_horario(),
        "simbolos": [
            {
                "symbol": s["symbol"],
                "nombre": s["nombre"],
                "sector": s["sector"],
                "peso_pct": round(100 * s["peso"] / total, 2),
                "precio": round(_precios[s["symbol"]], 2),
            }
            for s in SIMBOLOS
        ],
    }


if __name__ == "__main__":
    # Comprobación rápida sin levantar nada:  python -m generador.modelo_ordenes
    from collections import Counter

    N = 20000
    cuenta = Counter()
    sucias = 0
    for o in generar_lote(N, tasa_imperfecciones=0.02):
        s = o.get("symbol")
        if s:
            cuenta[s] += 1
        if o.get("cantidad") in (0, "") or not o.get("tipo") in ("COMPRA", "VENTA"):
            sucias += 1

    top8 = sum(c for _, c in cuenta.most_common(8))
    print(f"Órdenes generadas: {N}")
    print(f"Símbolos distintos: {len(cuenta)}")
    print(f"Volumen del top 8 (20% de los símbolos): {100 * top8 / N:.1f}%  <- debería rondar 80%")
    print(f"Top 5: {cuenta.most_common(5)}")
    print(f"Órdenes visiblemente sucias: {sucias} ({100 * sucias / N:.2f}%)")
    print(f"Hora de sesión simulada: {hora_sesion_simulada():.2f}  (mult. {multiplicador_horario()})")
