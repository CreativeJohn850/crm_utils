@echo off
REM ==================================================================
REM  Weekly refresh of the Creative Floors database + dashboard.
REM  1. Export from Joist and save (overwrite) the files:
REM       data\clients\Clients.csv
REM       data\estimates\<year>\<year>-<month>.csv    e.g. data\estimates\2026\2026-11.csv
REM       data\invoices\<year>\<year>-<month>.csv     e.g. data\invoices\2026\2026-11.csv
REM  2. Double-click this file (or run it from a terminal).
REM  Safe to run any number of times: new rows are added, changed rows updated.
REM ==================================================================
cd /d "%~dp0"

echo Starting database and dashboard...
docker compose up -d --wait db dashboard || goto :error

echo.
echo Loading Joist exports...
pushd scripts
python load_history.py || (popd & goto :error)
popd

REM clear the dashboard's 5-minute cache so it shows the new data now
docker compose restart dashboard >nul

echo.
echo Done. Dashboard: http://localhost:8501
echo Rows that need a manual look (if any) are in data\review\
pause
exit /b 0

:error
echo.
echo REFRESH FAILED - see the messages above. The database was not changed.
pause
exit /b 1
