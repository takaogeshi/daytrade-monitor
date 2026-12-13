#!/bin/bash
cd "$(dirname "$0")"
lsof -ti:18765,18766 | xargs kill 2>/dev/null
source .venv/bin/activate
(sleep 2; open http://127.0.0.1:18765) &
echo "シミュレーション再生中。止めるときはこの画面で Ctrl+C"
python3 server.py --sim
