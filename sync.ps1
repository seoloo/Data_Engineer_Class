# Copies class folders under C:\ into this repo, skipping virtualenvs and generated files.
# Usage (from the repo root):  powershell -ExecutionPolicy Bypass -File .\sync.ps1
# To add a new class, append one line to $Map: source folder => repo folder.

$ErrorActionPreference = 'Stop'
$RepoRoot = $PSScriptRoot

$Map = [ordered]@{
    'C:\pybo\main' = '01_pybo\main'
    'C:\jsonpd'    = '02_jsonpd'
    'C:\dstd'      = '03_dstd'
    'C:\sparkcamp' = '04_sparkcamp'
    'C:\kafkacamp' = '05_kafkacamp'
    'C:\mongocamp' = '06_mongocamp'
    'C:\myapp'     = '07_myapp'
    'C:\mlcamp'    = '08_mlcamp'
}

# Directory names skipped at any depth
$ExcludeDirs = @(
    '.venv', '.venv-1', 'venv', '__pycache__', '.ipynb_checkpoints', '.git',
    'tmp', 'spark-warehouse', 'out', 'metastore_db', 'ivy', 'lake', 'jars', 'chk'
)
# File patterns skipped
$ExcludeFiles = @('*.pyc', '*.crc', 'db.sqlite3', '.env', 'derby.log', '*.log', '*.exe', '*.dll')

foreach ($src in $Map.Keys) {
    $dst = Join-Path $RepoRoot $Map[$src]
    if (-not (Test-Path $src)) {
        Write-Warning "Skip (source not found): $src"
        continue
    }
    Write-Host "Sync $src -> $dst"
    $CourseExcludeDirs = @($ExcludeDirs)
    $CourseExcludeFiles = @($ExcludeFiles)
    if ($src -eq 'C:\mongocamp') {
        # MongoDB dumps and Compass exports are generated during class.
        $CourseExcludeDirs += 'backup'
    }
    if ($src -eq 'C:\mlcamp') {
        # Keep downloaded datasets, saved models and MLflow-generated tracking outputs local.
        $CourseExcludeDirs += @('data', 'models', 'mlartifacts', 'mlruns')
        $CourseExcludeFiles += @('mlflow.db', 'mlflow.db-*')
    }
    if ($src -eq 'C:\myapp') {
        # Keep React Native sources and lockfiles, skipping dependencies and generated output.
        $CourseExcludeDirs += @('node_modules', '.expo', '.metro-cache', '.gradle', 'Pods', 'build', 'dist')
        $CourseExcludeFiles += @('.env.*', 'local.properties', '*.jks', '*.keystore', '*.apk', '*.aab', '*.ipa')
    }
    # /MIR mirrors (also removes files deleted at the source); excluded items are left alone
    robocopy $src $dst /MIR /XD $CourseExcludeDirs /XF $CourseExcludeFiles /NFL /NDL /NJH /NP /R:1 /W:1 | Out-Host
    # robocopy exit codes 0-7 are success, 8+ are failures
    if ($LASTEXITCODE -ge 8) { throw "robocopy failed for $src (exit $LASTEXITCODE)" }
}
$global:LASTEXITCODE = 0
Write-Host "Done. Review with: git status"
