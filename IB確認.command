#!/bin/bash
cd "$(dirname "$0")"
source .venv/bin/activate
python3 check_ib_data.py
echo ""
read -p "Enterキーで閉じます"
