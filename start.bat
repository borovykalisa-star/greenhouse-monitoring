
@echo off
cd /d "%~dp0"

echo Starting Greenhouse Monitoring...
docker run --rm -p 8000:8000 -v "%cd%:/app" -w /app python:3.11-slim bash -c "pip install fastapi uvicorn pymongo redis scylla-driver && uvicorn main:app --host 0.0.0.0 --port 8000"

pause
