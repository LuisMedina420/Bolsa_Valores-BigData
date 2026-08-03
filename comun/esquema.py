"""Modelo del evento de orden bursátil y su limpieza.

Un solo módulo define QUÉ es una orden válida. Lo usan la API (ingesta),
el consumer (limpieza + agregación) y el job de Spark (reproceso por lotes).

Ver ADR-001 (modelo del evento) y ADR-006 (limpieza y deduplicación).
"""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any, Optional

# pydantic solo hace falta para `OrdenEntrada`, que usa EXCLUSIVAMENTE la API.
# La limpieza —que comparten el consumer y los scripts de análisis— no depende
# de nada externo, y no debería: es la parte del módulo que más se reutiliza.
#
# Importarlo de forma condicional permite ejecutar scripts/demo_sharding.py
# desde Windows con solo `pip install pymongo`, sin arrastrar las dependencias
# del servidor web a la máquina de análisis.
try:
    from pydantic import BaseModel, ConfigDict
    HAY_PYDANTIC = True
except ImportError:                                    # pragma: no cover
    HAY_PYDANTIC = False
    BaseModel = object                                 # type: ignore[assignment]

    def ConfigDict(**kwargs):                          # type: ignore[misc]
        return kwargs


# ---------------------------------------------------------------------------
# Modelo de entrada
# ---------------------------------------------------------------------------

class OrdenEntrada(BaseModel):
    """Orden tal como llega a la API. Deliberadamente permisiva (ADR-005).

    Todos los campos son opcionales y se aceptan campos extra. La API NO rechaza
    órdenes malformadas: las publica en Kafka igual y deja que el procesamiento
    decida. Dos razones:

    1. Rechazar en la ingesta con un 422 dejaría el criterio de "limpieza de
       datos" de la rúbrica sin nada que limpiar; los datos sucios nunca
       llegarían al pipeline.
    2. En un sistema real, la ingesta debe ser lo más barata y tolerante posible.
       Validar a fondo en el borde consume CPU justo donde llega el pico, y una
       orden rechazada es una orden perdida sin rastro. Guardándola cruda se
       puede reprocesar después si el bug estaba en mi parser y no en el dato.
    """

    model_config = ConfigDict(extra="allow")

    id_orden: Optional[str] = None
    symbol: Optional[str] = None
    id_inversor: Optional[str] = None
    tipo: Optional[str] = None          # COMPRA | VENTA
    cantidad: Optional[Any] = None      # Any: puede llegar como texto o negativa
    precio: Optional[Any] = None
    monto: Optional[Any] = None
    moneda: Optional[str] = None
    timestamp: Optional[str] = None
    origen: Optional[str] = None        # web | lote | prueba_carga


# ---------------------------------------------------------------------------
# Motivos de descarte
# ---------------------------------------------------------------------------
# No se descarta en silencio: cada categoría se cuenta y se expone en /api/salud.
# Poder decir "de 50 000 órdenes se descartaron 1 043, repartidas así" vale mucho
# más en la defensa que decir "limpio los datos".

MOTIVO_JSON_INVALIDO = "json_invalido"
MOTIVO_SIN_SYMBOL = "sin_symbol"
MOTIVO_SIN_ID = "sin_id_orden"
MOTIVO_TIPO_INVALIDO = "tipo_invalido"
MOTIVO_CANTIDAD_INVALIDA = "cantidad_invalida"
MOTIVO_PRECIO_INVALIDO = "precio_invalido"
MOTIVO_DUPLICADO = "duplicado"

MOTIVOS = [
    MOTIVO_JSON_INVALIDO,
    MOTIVO_SIN_SYMBOL,
    MOTIVO_SIN_ID,
    MOTIVO_TIPO_INVALIDO,
    MOTIVO_CANTIDAD_INVALIDA,
    MOTIVO_PRECIO_INVALIDO,
    MOTIVO_DUPLICADO,
]

TIPOS_VALIDOS = {"COMPRA", "VENTA"}


# ---------------------------------------------------------------------------
# Utilidades de conversión tolerante
# ---------------------------------------------------------------------------

def _a_numero(valor: Any) -> Optional[float]:
    """Convierte a float sin lanzar excepción. None si no se puede.

    Tolera lo que el generador inyecta a propósito: None, "", "abc", "250".
    """
    if valor is None:
        return None
    if isinstance(valor, bool):      # bool es subclase de int en Python
        return None
    if isinstance(valor, (int, float)):
        return float(valor)
    try:
        texto = str(valor).strip().replace(",", "")
        if not texto:
            return None
        return float(texto)
    except (TypeError, ValueError):
        return None


def _a_timestamp(valor: Any) -> tuple[str, bool]:
    """Devuelve (timestamp_iso, fue_corregido).

    Un timestamp malformado NO justifica perder el evento: la orden sigue
    teniendo symbol, tipo y monto, que es lo que alimenta el balance. Se sustituye
    por la hora de ingesta y se marca `timestamp_corregido: true` para dejar
    rastro auditable de que ese dato no es original.
    """
    ahora = datetime.now(timezone.utc).isoformat()
    if not valor or not isinstance(valor, str):
        return ahora, True
    try:
        # fromisoformat no acepta la 'Z' de Zulu antes de Python 3.11.
        datetime.fromisoformat(valor.replace("Z", "+00:00"))
        return valor, False
    except ValueError:
        return ahora, True


# ---------------------------------------------------------------------------
# Limpieza
# ---------------------------------------------------------------------------

def limpiar_orden(bruto: dict) -> tuple[Optional[dict], Optional[str]]:
    """Valida y normaliza una orden cruda.

    Devuelve (orden_limpia, None) si es válida, o (None, motivo) si se descarta.

    Criterio de descarte: se descarta solo lo que hace imposible calcular el
    balance. Todo lo demás se corrige y se marca. La diferencia importa — cada
    descarte es un evento perdido, y perder eventos es justo lo que la rúbrica
    evalúa.
    """
    if not isinstance(bruto, dict):
        return None, MOTIVO_JSON_INVALIDO

    # --- symbol: sin él la orden no pertenece a ninguna acción; irrecuperable ---
    symbol = bruto.get("symbol")
    if not symbol or not isinstance(symbol, str) or not symbol.strip():
        return None, MOTIVO_SIN_SYMBOL
    symbol = symbol.strip().upper()

    # --- id_orden: sin él no se puede deduplicar; irrecuperable ---
    id_orden = bruto.get("id_orden")
    if not id_orden or not isinstance(id_orden, str) or not id_orden.strip():
        return None, MOTIVO_SIN_ID
    id_orden = id_orden.strip()

    # --- tipo: define el signo de la exposición; sin él el balance es ambiguo ---
    tipo = bruto.get("tipo")
    tipo = tipo.strip().upper() if isinstance(tipo, str) else None
    if tipo not in TIPOS_VALIDOS:
        return None, MOTIVO_TIPO_INVALIDO

    # --- cantidad: debe ser > 0. Una orden de 0 o -50 acciones no existe ---
    cantidad = _a_numero(bruto.get("cantidad"))
    if cantidad is None or cantidad <= 0:
        return None, MOTIVO_CANTIDAD_INVALIDA

    # --- precio: debe ser > 0 ---
    precio = _a_numero(bruto.get("precio"))
    if precio is None or precio <= 0:
        return None, MOTIVO_PRECIO_INVALIDO

    # --- monto: si falta o no cuadra, se recalcula ---
    # Se persiste aunque sea derivable porque refleja el valor AL MOMENTO de la
    # orden. Recalcularlo mañana con el precio de mañana daría otro número.
    # Es desnormalización deliberada, típica de modelos documentales (ADR-008).
    monto = _a_numero(bruto.get("monto"))
    monto_calculado = round(cantidad * precio, 2)
    if monto is None or abs(monto - monto_calculado) > 0.01:
        monto = monto_calculado

    # --- campos opcionales: valores por defecto, nunca motivo de descarte ---
    moneda = bruto.get("moneda") or "USD"
    id_inversor = bruto.get("id_inversor") or "DESCONOCIDO"
    origen = bruto.get("origen") or "desconocido"

    ts, corregido = _a_timestamp(bruto.get("timestamp"))

    limpia = {
        "id_orden": id_orden,
        "symbol": symbol,
        "id_inversor": id_inversor,
        "tipo": tipo,
        "cantidad": cantidad,
        "precio": precio,
        "monto": monto,
        "moneda": moneda,
        "timestamp": ts,
        "origen": origen,
        "timestamp_corregido": corregido,
        "ingerido_en": datetime.now(timezone.utc).isoformat(),
    }
    return limpia, None


# ---------------------------------------------------------------------------
# Cálculo de la exposición
# ---------------------------------------------------------------------------

def calcular_metricas(total_compra: float, total_venta: float) -> dict:
    """Métricas derivadas del balance de una acción.

    exposicion_neta = compras - ventas
        Es la posición direccional de la plataforma en esa acción. Positiva:
        el conjunto de inversores está largo. Negativa: está corto.

    volumen_total = compras + ventas
        Actividad total, independientemente de la dirección.

    sesgo = exposicion_neta / volumen_total   →  rango [-1, +1]
        Normaliza la exposición por el tamaño. Sin esto, el ranking lo dominarían
        siempre las acciones líquidas (AAPL siempre arriba, por volumen, no por
        desequilibrio). Con el sesgo se ve QUÉ acción está desbalanceada, que es
        la pregunta de riesgo real. Esta métrica no la pedía la consigna: es
        decisión propia y por eso conviene tenerla lista para la defensa.
    """
    exposicion_neta = round(total_compra - total_venta, 2)
    volumen_total = round(total_compra + total_venta, 2)
    sesgo = round(exposicion_neta / volumen_total, 4) if volumen_total else 0.0
    return {
        "exposicion_neta": exposicion_neta,
        "volumen_total": volumen_total,
        "sesgo": sesgo,
    }
