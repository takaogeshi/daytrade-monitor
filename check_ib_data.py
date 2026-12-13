#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
IB Gateway / TWS 接続・データ購読チェッカー（読み取り専用）

- 127.0.0.1 のポート [4001, 7497, 4002, 7496] を順に試して接続する
- 5802 住友電工 / 5803 フジクラ / 日経225先物(OSE) の
  リアルタイム性・気配・約定ティック・板(depth) が取れるかを確認する
- 発注系APIは一切呼ばない。観測のみ。

使い方:
    pip install -r requirements.txt
    python check_ib_data.py
出力結果をそのまま Muse に貼ってください。
"""

import datetime
import sys

import asyncio as _asyncio
try:
    _asyncio.get_event_loop()
except RuntimeError:
    _asyncio.set_event_loop(_asyncio.new_event_loop())
try:
    from ib_async import IB, Stock, Future
except ImportError:
    try:
        from ib_insync import IB, Stock, Future
    except ImportError:
        print("ib_async が入っていません。先に `pip install -r requirements.txt` を実行してください。")
        sys.exit(1)

PORTS = [4001, 7497, 4002, 7496]  # IB Gateway live / TWS paper / IB Gateway paper / TWS live
CLIENT_ID = 77

MD_TYPE_JA = {
    1: "リアルタイム",
    2: "フリーズ（場が閉まっている等で最終値固定）",
    3: "遅延データ（15〜20分遅れ）",
    4: "遅延フリーズ（遅延かつ場閉まり）",
}


def fmt(v):
    if v is None:
        return "-"
    try:
        if v != v:  # NaN
            return "-"
    except Exception:
        pass
    return f"{v:,.1f}" if isinstance(v, (int, float)) else str(v)


def main():
    ib = IB()
    errors = []

    def on_error(req_id, error_code, error_string, contract):
        # 2104/2106/2158 等は接続時の情報メッセージなので記録だけして表示は抑制
        errors.append((req_id, error_code, error_string))

    ib.errorEvent += on_error

    connected_port = None
    for port in PORTS:
        try:
            print(f"接続試行: 127.0.0.1:{port} ...", flush=True)
            ib.connect("127.0.0.1", port, clientId=CLIENT_ID, timeout=5, readonly=True)
            connected_port = port
            break
        except Exception as e:
            print(f"  -> 失敗 ({e.__class__.__name__})")
            try:
                ib.disconnect()
            except Exception:
                pass

    if connected_port is None:
        print()
        print("=== 結果 ===")
        print("IB Gateway / TWS に接続できませんでした。")
        print("確認してください:")
        print("  1. IB Gateway（またはTWS）が起動し、ログイン済みか")
        print("  2. 設定 > API > Settings で「ActiveX and Socket Clients を有効化」にチェックがあるか")
        print("  3. Socket port の番号（Gateway既定 4001 / TWS既定 7497）")
        print("  4. Trusted IPs に 127.0.0.1 が入っているか、または localhost 接続を許可しているか")
        return

    print(f"接続成功: ポート {connected_port}")
    # リアルタイムを要求する（購読がなければ遅延にフォールバックし、その旨が返る）
    ib.reqMarketDataType(1)

    now = datetime.datetime.now()
    print(f"現在時刻: {now:%Y-%m-%d %H:%M:%S}（東証が閉まっている時間帯はティックが来なくて正常です）")
    print()

    targets = []

    for symbol, name in [("5802", "住友電工"), ("5803", "フジクラ")]:
        c = Stock(symbol, "TSEJ", "JPY")
        try:
            ib.qualifyContracts(c)
            targets.append((f"{symbol} {name}", c))
        except Exception as e:
            print(f"{symbol} {name}: コントラクト解決に失敗 ({e})")

    # 日経225先物（OSE）: 期近を解決する。失敗しても続行。
    try:
        details = []
        for _sym, _ex in (("N225", "OSE.JPN"), ("N225M", "OSE.JPN"),
                          ("N225", "OSE"), ("N225M", "OSE")):
            details = ib.reqContractDetails(
                Future(symbol=_sym, exchange=_ex, currency="JPY"))
            if details:
                print(f"日経225先物: symbol={_sym} exchange={_ex} で解決")
                break
        today = datetime.date.today().strftime("%Y%m%d")
        cands = [d.contract for d in details
                 if getattr(d.contract, "lastTradeDateOrContractMonth", "") >= today]
        cands.sort(key=lambda c: c.lastTradeDateOrContractMonth)
        if cands:
            fut = cands[0]
            targets.append((f"日経225先物 {fut.localSymbol or fut.lastTradeDateOrContractMonth}", fut))
        else:
            print("日経225先物: 期近コントラクトが見つかりませんでした（要確認）")
    except Exception as e:
        print(f"日経225先物: 解決に失敗 ({e}) — 先物なしでも本体は動きます")

    summary = []

    for label, contract in targets:
        print(f"--- {label} ---")
        errors.clear()
        ticker = ib.reqMktData(contract, "", False, False)
        ib.sleep(3)
        md = ticker.marketDataType
        print(f"  データ種別: {md} = {MD_TYPE_JA.get(md, '不明')}")
        print(f"  bid={fmt(ticker.bid)} ask={fmt(ticker.ask)} last={fmt(ticker.last)} "
              f"close={fmt(ticker.close)} volume={fmt(ticker.volume)}")
        ib.cancelMktData(contract)

        # tick-by-tick AllLast が流れるか（約10秒観測）
        errors.clear()
        tbt = ib.reqTickByTickData(contract, "AllLast", 0, False)
        ib.sleep(10)
        n_ticks = len(tbt.tickByTicks)
        last_tick = tbt.tickByTicks[-1] if n_ticks else None
        if n_ticks:
            print(f"  約定ティック(AllLast): 10秒で {n_ticks} 件受信。"
                  f"直近 price={fmt(last_tick.price)} size={fmt(last_tick.size)}")
        else:
            print("  約定ティック(AllLast): 10秒で 0 件（場が閉まっていれば正常。"
                  "場中なら購読不足の可能性）")
        ib.cancelTickByTickData(contract, "AllLast")

        # 板（market depth 5本）が取れるか
        errors.clear()
        depth = ib.reqMktDepth(contract, numRows=5, isSmartDepth=False)
        ib.sleep(5)
        n_bid = len(depth.domBids)
        n_ask = len(depth.domAsks)
        depth_errors = [e for e in errors if e[1] not in (2104, 2106, 2158, 2119)]
        if n_bid or n_ask:
            print(f"  板(depth): 取得OK 買い{n_bid}本 / 売り{n_ask}本")
            for lvl in depth.domBids[:3]:
                print(f"    買 {fmt(lvl.price)} x {fmt(lvl.size)}")
            for lvl in depth.domAsks[:3]:
                print(f"    売 {fmt(lvl.price)} x {fmt(lvl.size)}")
        else:
            print("  板(depth): 取得できず（購読が必要な場合があります）")
            for req_id, code, msg in depth_errors:
                print(f"    エラー {code}: {msg}")
        try:
            ib.cancelMktDepth(contract, isSmartDepth=False)
        except Exception:
            pass

        summary.append((label, md, n_ticks, bool(n_bid or n_ask)))
        print()

    print("=== まとめ ===")
    for label, md, n_ticks, depth_ok in summary:
        print(f"{label}: データ={MD_TYPE_JA.get(md, '不明')} / "
              f"約定ティック={'あり' if n_ticks else 'なし'} / "
              f"板={'あり' if depth_ok else 'なし'}")
    print()
    print("この出力をそのまま Muse に貼ってください。")
    print("※ 日曜・夜間など場が閉まっている時間は「フリーズ」「ティックなし」が正常です。")
    print("※ リアルタイム判定の最終確認は、平日の場中（9:00-15:30）に再実行するのが確実です。")

    ib.disconnect()


if __name__ == "__main__":
    main()
