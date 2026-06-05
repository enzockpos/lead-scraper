@echo off
cd /d "%~dp0"
echo Installing Python dependencies...
pip install -r requirements.txt
if %errorlevel% neq 0 (
    echo pip install failed
    pause
    exit /b %errorlevel%
)

echo Installing Playwright browsers...
python -m playwright install chromium
if %errorlevel% neq 0 (
    echo Playwright install failed
    pause
    exit /b %errorlevel%
)

echo Starting Python Scraper Service on port 5050...
python main.py
pause
