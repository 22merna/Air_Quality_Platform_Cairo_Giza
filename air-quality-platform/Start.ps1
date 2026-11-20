$ErrorActionPreference = 'Stop'
Set-Location $PSScriptRoot
python scripts/setup.py
if ($LASTEXITCODE -ne 0) { throw 'Configuration failed' }
docker compose up --build -d
if ($LASTEXITCODE -ne 0) { throw 'Docker startup failed. Check Docker Desktop and logs.' }
Write-Host 'Airflow: http://localhost:8080 | Superset: http://localhost:8088 | MinIO: http://localhost:9001'
Write-Host 'Read data/bootstrap-status.json and run docker compose logs bootstrap to check readiness.'
