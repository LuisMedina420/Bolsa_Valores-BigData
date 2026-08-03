# Pruebas de resiliencia — los tres retos más probables de la defensa.
#
# La consigna avisa de que el docente pedirá una modificación no anticipada en
# vivo. Estos son los tres escenarios más previsibles, ejecutados y cronometrados
# de antemano. Un comando que ya corriste una vez no falla delante del docente.
#
# Uso:
#     .\scripts\demo_resiliencia.ps1            # los tres, con pausas
#     .\scripts\demo_resiliencia.ps1 -Escenario 2
#     .\scripts\demo_resiliencia.ps1 -SinPausas # para cronometrar

param(
    [int]$Escenario = 0,        # 0 = todos
    [switch]$SinPausas
)

$ErrorActionPreference = "Continue"
$Base = "http://localhost:8080"

function Titulo($n, $texto) {
    Write-Host ""
    Write-Host ("=" * 72) -ForegroundColor Cyan
    Write-Host "  ESCENARIO $n — $texto" -ForegroundColor Cyan
    Write-Host ("=" * 72) -ForegroundColor Cyan
}

function Paso($texto) { Write-Host "`n> $texto" -ForegroundColor Yellow }

function Pausa($texto = "Enter para continuar...") {
    if (-not $SinPausas) { Read-Host "`n  [$texto]" | Out-Null }
}

function Lag() {
    docker exec bolsa-kafka kafka-consumer-groups `
        --bootstrap-server localhost:9092 --describe --group grupo-balance 2>$null |
        Select-String -Pattern "ordenes-bolsa|LAG"
}

function Instancias($n = 6) {
    1..$n | ForEach-Object {
        try { (Invoke-RestMethod "$Base/api/instancia" -TimeoutSec 5).instancia }
        catch { "ERROR: $($_.Exception.Message)" }
    }
}


# ============================================================================
# ESCENARIO 1 — Caída de un nodo de API
# ============================================================================
# Qué demuestra: las APIs son stateless, así que perder una no pierde datos.
# Nginx saca la instancia caída del pool con proxy_next_upstream y el cliente
# nunca ve el fallo.
# Duración objetivo: ~45 segundos.

function Escenario1 {
    Titulo 1 "Caída de un nodo de API"

    Paso "Estado normal: Nginx alterna entre las dos instancias"
    Instancias 6
    Pausa

    Paso "Matando api-2..."
    docker stop bolsa-api-2 | Out-Null
    Write-Host "  bolsa-api-2 detenida." -ForegroundColor Red

    Paso "Mismas peticiones. Todas deben responder — ahora solo API-1"
    Instancias 6
    Write-Host "`n  Ni un error. Nginx dejó de enviar tráfico a la instancia caída." -ForegroundColor Green
    Pausa

    Paso "Enviando 500 órdenes con el nodo caído (no se pierde ninguna)"
    try {
        $r = Invoke-RestMethod "$Base/api/ordenes/lote?n=500" -Method Post -TimeoutSec 60
        Write-Host "  Publicadas: $($r.publicadas) por $($r.instancia) en $($r.segundos)s" -ForegroundColor Green
    } catch { Write-Host "  ERROR: $_" -ForegroundColor Red }
    Pausa

    Paso "Levantando api-2 de nuevo..."
    docker start bolsa-api-2 | Out-Null
    Start-Sleep -Seconds 6
    Paso "Nginx la reincorpora al pool automáticamente"
    Instancias 6

    Write-Host "`n  QUÉ DEMUESTRA: las APIs no guardan estado — todo vive en Kafka y" -ForegroundColor Cyan
    Write-Host "  en Mongo. Por eso perder una instancia no pierde ni una orden, y" -ForegroundColor Cyan
    Write-Host "  recuperarla no requiere ninguna sincronización." -ForegroundColor Cyan
}


# ============================================================================
# ESCENARIO 2 — Caída del consumer: Kafka como amortiguador
# ============================================================================
# LA demostración del proyecto. Responde a la pregunta 3 de la guía con hechos.
# Duración objetivo: ~90 segundos.

function Escenario2 {
    Titulo 2 "Caída del consumer — Kafka retiene y el consumer se pone al día"

    Paso "Lag actual (debería estar en 0 o cerca)"
    Lag
    Pausa

    Paso "Matando el consumer..."
    docker stop bolsa-consumer | Out-Null
    Write-Host "  bolsa-consumer detenido. Nadie está procesando." -ForegroundColor Red

    Paso "Generando 20 000 órdenes SIN consumer vivo"
    $t0 = Get-Date
    try {
        $r = Invoke-RestMethod "$Base/api/ordenes/lote?n=20000" -Method Post -TimeoutSec 120
        Write-Host "  Publicadas $($r.publicadas) en $([math]::Round(((Get-Date)-$t0).TotalSeconds,1))s" -ForegroundColor Green
        Write-Host "  La ingesta NO se enteró de que el consumer estaba caído." -ForegroundColor Green
    } catch { Write-Host "  ERROR: $_" -ForegroundColor Red }

    Paso "Lag ahora: los mensajes están en Kafka, esperando"
    Lag
    Write-Host "`n  Esto es el amortiguador: Kafka guardó las 20 000 en disco." -ForegroundColor Cyan
    Pausa

    Paso "Levantando el consumer..."
    docker start bolsa-consumer | Out-Null

    Paso "Drenando el lag (muestreo cada 3 s)"
    for ($i = 1; $i -le 8; $i++) {
        Start-Sleep -Seconds 3
        Write-Host "`n  --- muestra $i ---"
        Lag
    }

    Write-Host "`n  QUÉ DEMUESTRA: el consumer retomó desde su ÚLTIMO OFFSET" -ForegroundColor Cyan
    Write-Host "  COMITEADO, no desde el final. Ni un evento perdido, ni uno" -ForegroundColor Cyan
    Write-Host "  duplicado — el commit manual posterior a la escritura (ADR-007)" -ForegroundColor Cyan
    Write-Host "  más el índice único sobre id_orden (ADR-006)." -ForegroundColor Cyan
    Write-Host "`n  Verificación definitiva:  docker compose run --rm spark" -ForegroundColor Cyan
    Write-Host "  Si la reconciliación sigue dando diferencia 0, no se perdió nada." -ForegroundColor Cyan
}


# ============================================================================
# ESCENARIO 3 — Aumentar particiones en caliente
# ============================================================================
# Duración objetivo: ~30 segundos.
#
# OJO: es IRREVERSIBLE. El número de particiones solo puede subir. Ejecutarlo
# durante la defensa está bien; hacerlo antes de medir el throughput no, porque
# cambia las condiciones de la medición.

function Escenario3 {
    Titulo 3 "Escalar el paralelismo — de 3 a 6 particiones"

    Paso "Estado actual del topic"
    docker exec bolsa-kafka kafka-topics --bootstrap-server localhost:9092 `
        --describe --topic ordenes-bolsa
    Pausa "Enter para AUMENTAR particiones (IRREVERSIBLE)"

    Paso "Subiendo a 6 particiones..."
    docker exec bolsa-kafka kafka-topics --bootstrap-server localhost:9092 `
        --alter --topic ordenes-bolsa --partitions 6

    Paso "Estado nuevo"
    docker exec bolsa-kafka kafka-topics --bootstrap-server localhost:9092 `
        --describe --topic ordenes-bolsa

    Write-Host "`n  QUÉ DEMUESTRA Y QUÉ CUESTA:" -ForegroundColor Cyan
    Write-Host "  · El paralelismo máximo del grupo pasa de 3 a 6 consumers." -ForegroundColor Cyan
    Write-Host "  · Ahora se puede escalar:  docker compose up -d --scale consumer=3" -ForegroundColor Cyan
    Write-Host "  · COSTE: la partición se elige con hash(symbol) %% n_particiones." -ForegroundColor Yellow
    Write-Host "    Al cambiar n, una acción puede pasar a OTRA partición, y su" -ForegroundColor Yellow
    Write-Host "    orden histórico deja de estar garantizado a través del corte." -ForegroundColor Yellow
    Write-Host "    Por eso 3 era una decisión (ADR-002) y no un valor por defecto." -ForegroundColor Yellow
    Write-Host "  · Y no tiene vuelta atrás: las particiones solo pueden aumentar." -ForegroundColor Yellow
}


# ============================================================================

Write-Host "PRUEBAS DE RESILIENCIA — Plataforma de Bolsa de Valores" -ForegroundColor White

try { Invoke-RestMethod "$Base/api/instancia" -TimeoutSec 5 | Out-Null }
catch {
    Write-Host "`nLa API no responde en $Base. ¿Está levantado el stack?" -ForegroundColor Red
    Write-Host "  docker compose up -d"
    exit 1
}

switch ($Escenario) {
    1 { Escenario1 }
    2 { Escenario2 }
    3 { Escenario3 }
    default {
        Escenario1
        Pausa "Enter para el escenario 2"
        Escenario2
        Write-Host "`n  El escenario 3 es IRREVERSIBLE (sube particiones sin vuelta atrás)."
        Write-Host "  Ejecútalo aparte cuando quieras:  .\scripts\demo_resiliencia.ps1 -Escenario 3"
    }
}

Write-Host "`nListo.`n" -ForegroundColor Green
