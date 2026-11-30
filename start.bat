@echo off
chcp 65001 > nul
echo 旬菜ライブ直売システムを起動しています...
pip install -r requirements.txt
start http://127.0.0.1:8000
py -muvicorn app.main:app --reload
pause
