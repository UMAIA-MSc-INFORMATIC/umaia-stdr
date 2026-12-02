@echo off
py -m venv .venv
.venv\Scripts\python.exe -m pip install -r requirements.txt
echo Installation complete.
pause
