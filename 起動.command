#!/bin/bash
# 実況モニター手動起動。実行権限・検疫属性・自己更新を自己修復してから起動する。
cd "$(dirname "$0")"
chmod +x ./*.command 2>/dev/null || true
xattr -dr com.apple.quarantine . 2>/dev/null || true
if [ -d .git ]; then
  GIT_TERMINAL_PROMPT=0 git -c http.lowSpeedLimit=1000 -c http.lowSpeedTime=5 \
    pull --ff-only 2>/dev/null || echo "自己更新できませんでした（ネットワーク？）。現行版で起動します。"
  chmod +x ./*.command 2>/dev/null || true
fi
if [ ! -x .venv/bin/python ]; then
  echo "Python環境（.venv）がありません。install.command を先に実行してください。"
  read -p "Enterキーで閉じます"
  exit 1
fi
lsof -ti:18765,18766 | xargs kill 2>/dev/null
(sleep 2; open http://127.0.0.1:18765) &
echo "実況モニター起動中。止めるときはこの画面で Ctrl+C"
exec .venv/bin/python server.py
