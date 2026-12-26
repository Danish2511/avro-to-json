@echo off
cd /d "%~dp0"

REM Stop any old instance still listening on 8501 (may have been network-open).
for /f "tokens=5" %%P in ('netstat -ano ^| findstr ":8501" ^| findstr "LISTENING"') do (
    echo Stopping old process on port 8501 ^(PID %%P^)...
    taskkill /F /PID %%P >nul 2>&1
)

if not exist ".venv\Scripts\python.exe" (
    echo Creating virtual environment...
    python -m venv .venv
    echo Installing dependencies...
    ".venv\Scripts\python.exe" -m pip install -r requirements.txt
)

echo.
echo Starting Avro to JSON Converter (localhost only)...
echo Open: http://localhost:8501
echo Other PCs cannot access this app.
echo Keep this window open while using the app.
echo.
".venv\Scripts\python.exe" avro_to_json_app.py
pause
