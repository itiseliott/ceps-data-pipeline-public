<#
.SYNOPSIS
    Import de TEST « en direct » du pipeline CEPS, version RAPIDE et ciblée (hors Kestra).

.DESCRIPTION
    Au lieu d'ingérer les centaines de fichiers quotidiens, on ne traite qu'une
    POIGNÉE de fichiers à des dates clés. C'est suffisant parce que chaque fichier
    CEPS est un snapshot COMPLET (pas un delta) :
      - les anciens prix (date d'effet différente) persistent dans ceps.tarif ;
      - les dates de l'export viennent du CONTENU des fichiers, pas de la cadence.

    Chaque fichier est sélectionné via AZURE_SOURCE_PREFIX = son chemin complet
    (un préfixe qui ne matche que ce blob). Les fichiers sont traités dans l'ordre
    de la liste (chronologique). L'export CSV n'est généré qu'au DERNIER fichier
    (l'état final). Le pipeline saute les fichiers déjà intégrés : relancer est sûr.

    Résultat final : .\exports\Ceps.csv

.NOTES
    Lancer depuis n'importe où :  .\ops\importer_test.ps1
    Le script résout lui-même la racine du dépôt (dossier parent de ops/).
    Pour élargir/ajuster : passer -Files avec ta propre liste de chemins de blobs.
#>

[CmdletBinding()]
param(
    # Fichiers à ingérer, DANS L'ORDRE chronologique (chemins blob dans le conteneur source).
    # La liste par défaut couvre : produit radié 2024, anciens prix 2022, décision TFR
    # transitoire (08/04 + Rectification), et l'état courant final.
    [string[]] $Files = @(
        '2024/04/CEPS_quotidien_20240425.xml',
        '2026/01/CEPS_quotidien_20260101.xml',
        '2026/02/CEPS_quotidien_20260209.xml',
        '2026/06/CEPS_quotidien_20260618.xml'
    ),
    [string]   $DbName = 'ceps_test',
    [string]   $SourceContainer = 'ceps',
    [string]   $Image = 'ceps-pipeline:latest',
    [string]   $Network = 'livrable_default',
    # Seed-import (optionnel) : chemin d'un Ceps.csv de référence servant de socle historique.
    # S'il est fourni, l'export final l'émet verbatim puis n'ajoute que les clés absentes
    # (comme en prod via CEPS_SEED_CSV). Vide = export 100 % calculé par le pipeline.
    [string]   $SeedCsv = ''
)

$ErrorActionPreference = 'Stop'
# Le script vit dans ops/ : la racine du depot est le dossier parent.
$repoRoot = Split-Path -Parent $PSScriptRoot
$root = $repoRoot -replace '\\', '/'

if (-not (Test-Path "$repoRoot/.env")) {
    throw "Fichier .env introuvable a la racine du depot ($repoRoot)."
}
if (-not (Test-Path "$repoRoot/src/ceps/injectionBDD.py")) {
    throw "src/ceps/injectionBDD.py introuvable (racine du depot : $repoRoot)."
}
$null = New-Item -ItemType Directory -Force -Path "$repoRoot/exports"

# Arguments Docker communs a toutes les passes.
$common = @(
    '--rm', '--network', $Network,
    '-v', "${root}/src/ceps:/workspace",
    '-v', "${root}/.env:/workspace/.env:ro",
    '-v', "${root}/exports:/exports",
    '-w', '/workspace',
    '-e', 'DB_SERVER=postgres-ceps',
    '-e', 'DB_PORT=5432',
    '-e', "DB_NAME=$DbName",
    '-e', 'DB_USER=postgres',
    '-e', 'DB_PASSWORD=postgres',
    '-e', 'CEPS_FTP_HOST=',
    '-e', "AZURE_CONTAINER_NAME=$SourceContainer"
)

# Seed-import : si un fichier de référence est fourni, on monte son dossier en lecture seule
# dans le conteneur et on prépare la variable d'env CEPS_SEED_CSV (utilisée à l'export final).
$seedEnv = @()
if ($SeedCsv) {
    if (-not (Test-Path $SeedCsv)) { throw "Fichier seed introuvable : $SeedCsv" }
    $seedDir  = (Resolve-Path (Split-Path -Parent $SeedCsv)).Path -replace '\\', '/'
    $seedName = Split-Path -Leaf $SeedCsv
    $common  += @('-v', "${seedDir}:/seed:ro")
    $seedEnv  = @('-e', "CEPS_SEED_CSV=/seed/$seedName")
    Write-Host "Seed-import actif : $SeedCsv -> /seed/$seedName" -ForegroundColor Cyan
}

Write-Host "=== Import de test CEPS (cible) -> base '$DbName' ===" -ForegroundColor Cyan
Write-Host "$($Files.Count) fichier(s), export CSV sur le dernier." -ForegroundColor Cyan
Write-Host ""

$global_start = Get-Date

for ($i = 0; $i -lt $Files.Count; $i++) {
    $file   = $Files[$i]
    $isLast = ($i -eq $Files.Count - 1)

    if ($isLast) {
        $passArgs = @('-e', "AZURE_SOURCE_PREFIX=$file", '-e', 'EXPORT_FORMAT=csv', '-e', 'EXPORT_LOCAL_DIR=/exports') + $seedEnv
        $exportLabel = if ($SeedCsv) { 'avec export CSV (seed)' } else { 'avec export CSV' }
    } else {
        $passArgs = @('-e', "AZURE_SOURCE_PREFIX=$file", '-e', 'EXPORT_FORMAT=')
        $exportLabel = 'sans export'
    }

    Write-Host ("--- Passe $($i + 1)/$($Files.Count) : $file ($exportLabel) ---") -ForegroundColor Yellow
    $passStart = Get-Date

    docker run @common @passArgs $Image python injectionBDD.py

    if ($LASTEXITCODE -ne 0) {
        Write-Host ""
        Write-Host "ECHEC sur $file (code $LASTEXITCODE). Arret." -ForegroundColor Red
        exit $LASTEXITCODE
    }

    $passElapsed = (Get-Date) - $passStart
    Write-Host ("Passe terminee en {0:mm\:ss}" -f $passElapsed) -ForegroundColor Green
    Write-Host ""
}

$totalElapsed = (Get-Date) - $global_start
Write-Host "=== Import termine ===" -ForegroundColor Cyan
Write-Host ("Duree totale : {0:mm\:ss}" -f $totalElapsed) -ForegroundColor Cyan
$csv = Join-Path $repoRoot 'exports/Ceps.csv'
if (Test-Path $csv) {
    $lignes = (Get-Content $csv | Measure-Object -Line).Lines
    Write-Host "Fichier de comparaison : $csv ($lignes lignes)" -ForegroundColor Green
} else {
    Write-Host "ATTENTION : exports/Ceps.csv introuvable (l'export a-t-il bien tourne ?)." -ForegroundColor Red
}
