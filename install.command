#!/bin/bash
# デイトレ実況モニター v2 初回インストーラ（ダブルクリック1回だけ）
# ~/daytrade-monitor-app に配置し、平日8:30に自動起動するよう設定します。
set -e
APP_DIR="$HOME/daytrade-monitor-app"
REPO="https://github.com/takaogeshi/daytrade-monitor.git"
PLIST="$HOME/Library/LaunchAgents/com.takao.daytrade-monitor.plist"

echo "=== デイトレ実況モニター インストール ==="

if [ -d "$APP_DIR/.git" ]; then
  echo "既存のアプリを更新します…"
  git -C "$APP_DIR" pull --ff-only || true
else
  echo "アプリを取得します…"
  git clone "$REPO" "$APP_DIR"
fi

cd "$APP_DIR"
if [ ! -d .venv ]; then
  echo "Python環境を作成します…"
  python3 -m venv .venv
fi
source .venv/bin/activate
echo "ライブラリを入れます…"
python3 -m pip install -q -r requirements.txt

xattr -dr com.apple.quarantine "$APP_DIR" 2>/dev/null || true

mkdir -p "$HOME/Library/LaunchAgents" "$HOME/Library/Logs"
cat > "$PLIST" <<EOF
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
  <key>Label</key><string>com.takao.daytrade-monitor</string>
  <key>ProgramArguments</key>
  <array>
    <string>$APP_DIR/.venv/bin/python</string>
    <string>$APP_DIR/server.py</string>
  </array>
  <key>WorkingDirectory</key><string>$APP_DIR</string>
  <key>EnvironmentVariables</key>
  <dict><key>DAYTRADE_AUTO</key><string>1</string></dict>
  <key>StartCalendarInterval</key>
  <array>
    <dict><key>Weekday</key><integer>1</integer><key>Hour</key><integer>8</integer><key>Minute</key><integer>30</integer></dict>
    <dict><key>Weekday</key><integer>2</integer><key>Hour</key><integer>8</integer><key>Minute</key><integer>30</integer></dict>
    <dict><key>Weekday</key><integer>3</integer><key>Hour</key><integer>8</integer><key>Minute</key><integer>30</integer></dict>
    <dict><key>Weekday</key><integer>4</integer><key>Hour</key><integer>8</integer><key>Minute</key><integer>30</integer></dict>
    <dict><key>Weekday</key><integer>5</integer><key>Hour</key><integer>8</integer><key>Minute</key><integer>30</integer></dict>
  </array>
  <key>KeepAlive</key>
  <dict><key>SuccessfulExit</key><false/></dict>
  <key>StandardOutPath</key><string>$HOME/Library/Logs/daytrade-monitor.log</string>
  <key>StandardErrorPath</key><string>$HOME/Library/Logs/daytrade-monitor.log</string>
</dict>
</plist>
EOF

launchctl unload "$PLIST" 2>/dev/null || true
launchctl load "$PLIST"

echo ""
echo "インストール完了。平日8:30に自動起動し、15:40に自動終了します。"
echo "普段はブラウザで http://127.0.0.1:18765 を開くだけです（ブックマーク推奨）。"
echo ""
echo "動作確認のため、シミュレーション画面を開きます。止めるときは Ctrl+C。"
(sleep 2; open http://127.0.0.1:18765) &
python3 server.py --sim
