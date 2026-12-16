@echo off
REM ==================================================================
REM  Unattended weekly job (Windows Task Scheduler). No pauses.
REM  1. scripts\joist_export.py  - download Joist exports into data\
REM  2. scripts\load_history.py  - sync them into the database
REM  3. restart dashboard        - show the new data
REM  Output is appended to logs\weekly_job.log. Exit code 0 = OK.
REM  Arguments are passed to joist_export.py, e.g. a full past month:
REM     weekly_job.bat --month 2026-11
REM  (no arguments = current month, + previous month in days 1-7)
REM  For a manual run with visible output use refresh.bat instead.
REM ==================================================================
cd /d "%~dp0"
if not exist logs mkdir logs
set LOG=logs\weekly_job.log
echo.>> %LOG%
echo ===== %date% %time% weekly job start >> %LOG%

echo [1/3] Joist export >> %LOG%
pushd scripts
python joist_export.py %* >> ..\%LOG% 2>&1 || (popd & goto :error)
popd

echo [2/3] Database sync >> %LOG%
REM start Docker Desktop if the engine is not running, wait up to ~3 minutes
docker info >nul 2>&1
if errorlevel 1 (
    start "" "C:\Program Files\Docker\Docker\Docker Desktop.exe"
    for /l %%i in (1,1,36) do (
        timeout /t 5 /nobreak >nul
        docker info >nul 2>&1 && goto :docker_ready
    )
    echo Docker Desktop did not start >> %LOG%
    goto :error
)
:docker_ready
docker compose up -d --wait db dashboard >> %LOG% 2>&1 || goto :error
pushd scripts
python load_history.py >> ..\%LOG% 2>&1 || (popd & goto :error)
popd

echo [3/3] Restart dashboard >> %LOG%
docker compose restart dashboard >> %LOG% 2>&1
echo ===== %date% %time% weekly job OK >> %LOG%
exit /b 0

:error
echo ===== %date% %time% weekly job FAILED - see messages above >> %LOG%
exit /b 1
