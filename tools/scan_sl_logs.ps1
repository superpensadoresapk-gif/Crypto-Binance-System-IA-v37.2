[CmdletBinding()]
param(
    [string]$DataDir = (Join-Path $PSScriptRoot "..\Datos"),
    [string]$Symbol = "SKYAIUSDT",
    [ValidateRange(0, 50)]
    [int]$Context = 4,
    [string]$TextFilter = ""
)

$ErrorActionPreference = "Stop"

if (-not (Test-Path -LiteralPath $DataDir -PathType Container)) {
    Write-Error "No existe el directorio de logs: $DataDir"
    exit 2
}

$logs = @(Get-ChildItem -LiteralPath $DataDir -Filter "bot.log*" -File |
    Sort-Object LastWriteTime -Descending)
if ($logs.Count -eq 0) {
    Write-Warning "No se encontraron archivos Datos\bot.log* en: $DataDir"
    exit 1
}

$patterns = @(
    '(?i)\bSL\b|STOP[_ -]?LOSS|STOP[_ -]?MARKET|algoOrder|algoId|triggerPrice',
    '(?i)\b(reject(?:ed)?|error|failed|failure|timeout|timed out|exception|invalid|insufficient)\b',
    '(?i)emergency|emergencia|close[_ -]?position|reduceOnly|positionSide|positionAmt|executedQty|orderId',
    '(?i)\-2021|\-2022|\-2019|\-1102|\-1111|\-1021|\-1003'
)
if (-not [string]::IsNullOrWhiteSpace($Symbol)) {
    $patterns += [regex]::Escape($Symbol)
}
$combinedPattern = '(?:' + ($patterns -join '|') + ')'
Write-Host "Buscando errores/estados de SL en $($logs.Count) archivo(s):"
$logs | ForEach-Object { Write-Host ("  {0}" -f $_.FullName) }
Write-Host ""

$found = $false
foreach ($log in $logs) {
    $searchHits = Select-String -LiteralPath $log.FullName -Pattern $combinedPattern `
        -Context $Context, $Context -ErrorAction SilentlyContinue
    $hitResults = @($searchHits)
    if (-not [string]::IsNullOrWhiteSpace($TextFilter)) {
        $hitResults = @($searchHits | Where-Object {
            $_.Line.IndexOf($TextFilter, [System.StringComparison]::OrdinalIgnoreCase) -ge 0
        })
    }
    if ($hitResults) {
        $found = $true
        Write-Host ("===== {0} =====" -f $log.Name) -ForegroundColor Cyan
        $hitResults | ForEach-Object {
            $lineInfo = "{0}:{1}: {2}" -f $_.Filename, $_.LineNumber, $_.Line.Trim()
            foreach ($before in $_.Context.PreContext) {
                Write-Host ("    {0}" -f $before)
            }
            Write-Host ("--> {0}" -f $lineInfo) -ForegroundColor Yellow
            foreach ($after in $_.Context.PostContext) {
                Write-Host ("    {0}" -f $after)
            }
            Write-Host ""
        }
    }
}

if (-not $found) {
    Write-Host "No hubo coincidencias para el patrón solicitado." -ForegroundColor DarkYellow
}

Write-Host "Tip: -TextFilter '18:14' exige que la línea coincida también con esa marca de tiempo."
