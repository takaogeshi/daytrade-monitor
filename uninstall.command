#!/bin/bash
# 自動起動を解除します（アプリ本体と記録は残します）
PLIST="$HOME/Library/LaunchAgents/com.takao.daytrade-monitor.plist"
launchctl unload "$PLIST" 2>/dev/null || true
rm -f "$PLIST"
lsof -ti:18765,18766 | xargs kill 2>/dev/null || true
echo "自動起動を解除しました。"
echo "アプリ本体（~/daytrade-monitor-app）と答え合わせ記録は残してあります。"
echo "完全に消す場合は、そのフォルダをゴミ箱へ入れてください。"
read -p "Enterキーで閉じます"
