# Copia el proyecto al repositorio clonado y publica en GitHub.
#
# Existe porque el proyecto se construye en "Big Data Project" (donde también
# viven los PDFs de clase, que no van al repo) y se publica desde el clon de
# GitHub. Hacer la copia a mano es justo el tipo de paso que se hace mal a las
# dos de la mañana.
#
# Uso, desde PowerShell:
#     cd "C:\Users\Marcos\Documents\Big Data Project"
#     .\scripts\publicar.ps1 -Mensaje "feat: dia 1 y 2 - pipeline completo"
#
# Añade -SoloCopiar para revisar los cambios antes de comitear.

param(
    [string]$Mensaje = "",
    [switch]$SoloCopiar,
    [string]$Origen  = "C:\Users\Marcos\Documents\Big Data Project",
    [string]$Destino = "C:\Users\Marcos\Documents\GitHub\Bolsa_Valores-BigData"
)

$ErrorActionPreference = "Stop"

if (-not (Test-Path $Destino)) {
    Write-Error "No existe el repositorio en $Destino"
    exit 1
}

Write-Host "Copiando de:  $Origen"
Write-Host "         a:   $Destino`n"

# Carpetas que sí van al repo. Se listan de forma explícita en vez de copiar
# todo y excluir: así, si mañana aparece una carpeta nueva con material
# pesado, no acaba en el repo por descuido.
$Carpetas = @("api", "comun", "consumer", "dashboard", "docs", "generador", "nginx", "scripts", "spark")

foreach ($c in $Carpetas) {
    $ruta = Join-Path $Origen $c
    if (Test-Path $ruta) {
        # /MIR replica el estado exacto, incluidos los borrados: si se elimina
        # un archivo en origen, desaparece también del repo. Sin /MIR, los
        # archivos renombrados se quedarían duplicados para siempre.
        robocopy $ruta (Join-Path $Destino $c) /MIR /NFL /NDL /NJH /NJS /NP `
            /XD "__pycache__" ".venv" "venv" ".pytest_cache" `
            /XF "*.pyc" | Out-Null
        Write-Host "  [carpeta] $c"
    }
}

$Archivos = @("README.md", ".gitignore", ".gitattributes", ".env.example",
              "docker-compose.yml", "docker-compose.sharding.yml")

foreach ($a in $Archivos) {
    $ruta = Join-Path $Origen $a
    if (Test-Path $ruta) {
        Copy-Item $ruta -Destination (Join-Path $Destino $a) -Force
        Write-Host "  [archivo] $a"
    }
}

Set-Location $Destino

Write-Host "`n--- Estado del repositorio ---"
git status --short

if ($SoloCopiar) {
    Write-Host "`nSolo copia. Revisa los cambios y comitea a mano cuando quieras."
    exit 0
}

if ([string]::IsNullOrWhiteSpace($Mensaje)) {
    Write-Host "`nFalta el mensaje de commit. Ejemplo:"
    Write-Host '  .\scripts\publicar.ps1 -Mensaje "feat: dia 1 - ingesta con Kafka"'
    exit 1
}

git add -A
git commit -m $Mensaje

# La rama puede ser main o master según cómo se creara el repo.
$rama = git rev-parse --abbrev-ref HEAD
Write-Host "`nEmpujando la rama '$rama' a origin..."
git push -u origin $rama

Write-Host "`nListo."
