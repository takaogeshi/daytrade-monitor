#!/bin/bash
cd "$(dirname "$0")"
chmod +x ./*.command 2>/dev/null || true
if [ -x .venv/bin/python ]; then
  .venv/bin/python check_ib_data.py
else
  python3 check_ib_data.py
fi
echo ""
read -p "Enterキーで閉じます"
