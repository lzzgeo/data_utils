param(
    [string]$Python = 'python',
    [string]$Wheelhouse = ''
)
$ErrorActionPreference = 'Stop'
$labRoot = $PSScriptRoot
$labPython = Join-Path $labRoot '.venv\Scripts\python.exe'
& $Python -c "import sys; sys.exit(0 if sys.version_info >= (3,11) else 2)"
if ($LASTEXITCODE -ne 0) { throw 'Python 3.11+ necessario; laboratorio verificado com Python 3.12.' }
if (-not (Test-Path -LiteralPath $labPython)) {
    & $Python -m venv (Join-Path $labRoot '.venv')
    if ($LASTEXITCODE -ne 0) { throw 'Falha ao criar .venv.' }
}
$pipArgs = @('-m', 'pip', 'install', '--disable-pip-version-check', '-r', (Join-Path $labRoot 'requirements-lab.lock'))
if ($Wheelhouse) { $pipArgs += @('--no-index', '--find-links', $Wheelhouse) }
& $labPython @pipArgs
if ($LASTEXITCODE -ne 0) { throw 'Instalacao falhou; nenhuma migracao foi iniciada.' }
& $labPython (Join-Path $labRoot 'lab.py') doctor --output (Join-Path $labRoot 'lab-results\runtime.json')
exit $LASTEXITCODE
