#!/bin/bash
cd "$(dirname "$0")"
chmod +x ./*.command 2>/dev/null || true
xattr -dr com.apple.quarantine . 2>/dev/null || true
if [ ! -x .venv/bin/python ]; then
  echo "Python環境（.venv）がありません。install.command を先に実行してください。"
  read -p "Enterキーで閉じます"
  exit 1
fi
lsof -ti:18765,18766 | xargs kill 2>/dev/null
(sleep 2; open http://127.0.0.1:18765) &
echo "シミュレーション再生中。止めるときはこの画面で Ctrl+C"
exec .venv/bin/python server.py --sim
