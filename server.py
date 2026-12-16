#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
デイトレ実況モニター（読み取り専用）

- IB Gateway API から気配・約定を「観測のみ」する。発注系APIは一切呼ばない。
- ブラウザ表示: http://127.0.0.1:18765 （WebSocket は 18766）
- テスト用シミュレーション: python server.py --sim [--speed 60]

v2: 朝のシナリオ（scenario.json）をGitHubから自動取得し、自己更新と
答え合わせ記録まで無人で回す。TAKAOはURLを開くだけ。
判定はルールベースで根拠（数えるシグナル5項目＋先物は参考表示）を画面に開示する。
最終判断は人間が行う。本アプリは発注しない。
"""

import argparse
import asyncio
import datetime
import json
import math
import os
import random
import signal
import subprocess
import threading
import time
import urllib.request
from collections import deque
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer

try:
    from websockets.asyncio.server import serve as ws_serve
except ImportError:  # 古い websockets 向け
    from websockets import serve as ws_serve

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
STATIC_DIR = os.path.join(BASE_DIR, "static")
HTTP_PORT = 18765
WS_PORT = 18766
JST = datetime.timezone(datetime.timedelta(hours=9))
SCENARIO_URL = os.environ.get(
    "SCENARIO_URL",
    "https://raw.githubusercontent.com/takaogeshi/daytrade-monitor"
    "/main/scenario.json")
RECORDS_DIR = os.environ.get(
    "RECORDS_DIR", os.path.join(BASE_DIR, "records"))
AUTO_MODE = os.environ.get("DAYTRADE_AUTO") == "1"  # launchd起動時
APP_VERSION = "v2.3 (2026-12-15)"
# 実況ハートビート間隔（秒）。2026-12-15、実況が途中で止まって
# リアルタイム感がないとの指摘を受け、15–20秒ごとに必ず出す。
HEARTBEAT_SEC = 18
MAX_RESUBSCRIBES = 6       # 1銘柄あたり自動再購読の上限（間隔は逓増）
# 自己更新（git pull）の結果。失敗したら画面の隅に小さく出す
SELF_UPDATE = {"status": "未実行", "detail": ""}
MARKET_CLOSE_MIN = 390      # 15:30 引け（寄り付き9:00から390分）
LUNCH_START_MIN = 150       # 11:30
LUNCH_END_MIN = 210         # 12:30

# 銘柄コード→銘柄名。朝の判定（cron）は symbol コードだけを書くことが
# あるため、名前はサーバー側で引く。scenario.json に symbol_name /
# peer_name があればそちらを優先する。未知のコードはコードのみ表示。
SYMBOL_NAMES = {
    "5801": "古河電工", "5802": "住友電工", "5803": "フジクラ",
    "7011": "三菱重工", "7012": "川崎重工", "3038": "神戸物産",
    "285A": "キオクシア", "6754": "アンリツ", "6762": "TDK",
    "6479": "ミネベアミツミ", "4063": "信越化学",
    "6965": "浜松ホトニクス", "6357": "三精テクノロジーズ",
    "6768": "タムラ製作所", "6962": "大真空",
    "9984": "ソフトバンクグループ", "7203": "トヨタ自動車",
    "7261": "マツダ", "5411": "JFEホールディングス",
    "5401": "日本製鉄", "5406": "神戸製鋼所",
    "6317": "北川鉄工所", "6471": "日本精工", "6268": "ナブテスコ",
    "6339": "新東工業", "5983": "イワブチ", "6643": "戸上電機製作所",
    "7228": "デイトナ", "4251": "恵和", "4231": "タイガースポリマー",
    "6482": "YUSHIN", "6151": "日東工器",
}


def symbol_name(code, given=None):
    """銘柄名を返す。given（scenario記載）優先、次に内蔵表、無ければ None。"""
    if given:
        return given
    return SYMBOL_NAMES.get(str(code)) if code else None


# ── 型ライブラリ（2026-12-14測定、9:00–11:00の2時間窓） ──────────
# 型は時刻ではなく形で定義する。適合スコアは固定時刻（9:10/20/30）で
# 区切らず、形の特徴量から毎分再計算する（TAKAO指示: 山と谷は時計に
# 合わせて来ない）。測定: ~/workspace/stocks/pattern-library-2026-12-14.md
# 基礎率はギャップ条件付き（測定のギャップ別表）。未分類58.7%が最大勢力で、
# 「型なし」は失敗ではなく正式な状態として表示する。
PATTERN_LABELS = {
    "A": "型A 戻り山", "B": "型B 鏡像", "C": "型C 横ばい",
    "F": "型F 垂れ流し", "G": "型G V字", "U": "型なし",
}
# ギャップ条件付き基礎率（A,B,C,E,F,G,U）。Eは警戒フラグ専用で
# 適合スコアの分母には入れないため、ここでは参考値として持つだけ。
PATTERN_PRIORS = {
    "gap_down": {"A": 0.096, "B": 0.002, "C": 0.066, "F": 0.109,
                 "G": 0.087, "U": 0.573},
    "gap_flat": {"A": 0.002, "B": 0.002, "C": 0.098, "F": 0.133,
                 "G": 0.062, "U": 0.634},
    "gap_up":   {"A": 0.002, "B": 0.212, "C": 0.082, "F": 0.056,
                 "G": 0.084, "U": 0.508},
    "unknown":  {"A": 0.021, "B": 0.056, "C": 0.086, "F": 0.109,
                 "G": 0.074, "U": 0.587},
}
PATTERN_KEYS = ("A", "B", "C", "F", "G", "U")


def _sigmoid(x):
    if x < -30:
        return 0.0
    if x > 30:
        return 1.0
    return 1.0 / (1.0 + math.exp(-x))


DEFAULT_CONFIG = {
    "symbol": "5802",
    "peerSymbol": "5803",
    "openZone": 1450,
    "peak1Low": 1470,
    "peak1High": 1480,
    "peak1ByMin": 15,
    "dipLow": 1440,
    "dipHigh": 1450,
    "peak2Low": 1465,
    "peak2High": 1475,
    "peak2ByMin": 60,
    "stopLine": 1485,
    "shares": 200,
    "lossLimit": -30000,
    "endMin": 90,
}


class Clock:
    """実時刻(JST) またはシミュレーション時刻を返す。"""

    def __init__(self, sim=False, speed=60.0):
        self.sim = sim
        self.speed = speed
        self._sim_start_real = None
        self._sim_base = None

    def start_sim(self):
        today = datetime.datetime.now(JST).date()
        self._sim_base = datetime.datetime.combine(
            today, datetime.time(9, 0), tzinfo=JST)
        self._sim_start_real = datetime.datetime.now(JST)

    def now(self):
        if self.sim and self._sim_base is not None:
            elapsed = (datetime.datetime.now(JST)
                       - self._sim_start_real).total_seconds()
            return self._sim_base + datetime.timedelta(
                seconds=elapsed * self.speed)
        return datetime.datetime.now(JST)

    def minutes_since_open(self):
        n = self.now()
        open_dt = n.replace(hour=9, minute=0, second=0, microsecond=0)
        return (n - open_dt).total_seconds() / 60.0


class SymbolState:
    def __init__(self, symbol):
        self.symbol = symbol
        self.price = None
        self.bid = None
        self.ask = None
        self.prev_trade_price = None
        self.high = None
        self.high_time = None
        self.low = None
        self.low_time = None
        self.open_price = None
        self.vwap_pv = 0.0
        self.vwap_v = 0.0
        self.trades = deque()
        self.minute_vol = {}
        self.peak_minute_vol = 0.0
        self.chart = []
        self._last_chart_min = -999
        self.bars = {}  # minute -> [minute, o, h, l, c, vol, vwap]

    @property
    def vwap(self):
        return self.vwap_pv / self.vwap_v if self.vwap_v > 0 else None

    def on_quote(self, bid, ask):
        if bid and bid > 0:
            self.bid = bid
        if ask and ask > 0:
            self.ask = ask

    def on_trade(self, now, minutes, price, size):
        if not price or price <= 0:
            return
        size = size or 0
        agg = 0
        if self.ask and price >= self.ask:
            agg = 1
        elif self.bid and price <= self.bid:
            agg = -1
        elif self.prev_trade_price is not None:
            if price > self.prev_trade_price:
                agg = 1
            elif price < self.prev_trade_price:
                agg = -1
        self.prev_trade_price = price
        self.price = price
        if self.open_price is None:
            self.open_price = price
        if self.high is None or price > self.high:
            self.high = price
            self.high_time = now
        if self.low is None or price < self.low:
            self.low = price
            self.low_time = now
        if size > 0:
            self.vwap_pv += price * size
            self.vwap_v += size
            mi = int(math.floor(minutes))
            self.minute_vol[mi] = self.minute_vol.get(mi, 0) + size
            if self.minute_vol[mi] > self.peak_minute_vol:
                self.peak_minute_vol = self.minute_vol[mi]
        self.trades.append((now, price, size, agg))
        cutoff = now - datetime.timedelta(minutes=10)
        while self.trades and self.trades[0][0] < cutoff:
            self.trades.popleft()
        mi = int(math.floor(minutes))
        if mi >= 0:
            bar = self.bars.get(mi)
            if bar is None:
                self.bars[mi] = [mi, price, price, price, price,
                                 size or 0, self.vwap]
            else:
                bar[2] = max(bar[2], price)
                bar[3] = min(bar[3], price)
                bar[4] = price
                bar[5] += size or 0
                bar[6] = self.vwap
        if minutes - self._last_chart_min >= 1.0 / 12.0:
            self._last_chart_min = minutes
            self.chart.append([round(minutes, 2), price,
                               round(self.vwap, 1) if self.vwap else None])
            if len(self.chart) > 3000:
                self.chart = self.chart[-3000:]

    def reference_peak_minute_vol(self, minutes):
        """出来高ピークアウトの参照ピーク。

        監査（2026-12-14）で、寄り付き直後の1分出来高を当日最大として
        持ち続けると b がほぼ常時点灯し選別に寄与しないことが分かった。
        参照窓は「寄り後3分を除く直近15分の、完了した1分足」に限る。
        現在進行中の分は未完了なので参照に入れない。
        """
        cur = int(math.floor(minutes))
        vals = [v for mi, v in self.minute_vol.items()
                if 3 <= mi < cur and mi >= cur - 15]
        return max(vals) if vals else 0.0

    def trailing(self, now, seconds=60):
        """直近 seconds 秒の出来高と買い成行比率（出来高加重）。"""
        cutoff = now - datetime.timedelta(seconds=seconds)
        vol = buy = sell = 0.0
        for t, _p, size, agg in reversed(self.trades):
            if t < cutoff:
                break
            vol += size
            if agg > 0:
                buy += size
            elif agg < 0:
                sell += size
        ratio = buy / (buy + sell) if (buy + sell) > 0 else None
        return vol, ratio


class SharedMarket:
    """全候補で共有する市場状態（日経先物）。"""

    def __init__(self):
        self.futures = SymbolState("N225")
        self.futures_available = False


class Engine:
    """候補1銘柄分の監視エンジン（状態機械・シグナル・複合ゲート・
    バー・アナウンサー）。複数候補は Monitor（統括）が束ねる。"""

    def __init__(self, sim=False, speed=60.0, clock=None, shared=None,
                 sink=None, meta=None, is_active_fn=None):
        self.clock = clock or Clock(sim=sim, speed=speed)
        self.sim = sim
        self.shared = shared or SharedMarket()
        self.sink = sink
        self.meta = meta or {}
        self.is_active_fn = is_active_fn or (lambda: True)
        self.config = dict(DEFAULT_CONFIG)
        self.badge = "シミュレーション" if sim else "接続なし"
        self.narration = []
        self.scenario = None
        self.transitions = []
        self.max_signal_lit = 0
        self._base_config = dict(self.config)
        # 相対ゾーン（寄り付き比%指定）。apply_scenario が設定し、
        # reset_session では消さない（寄り付きで円水準へ換算する）。
        self.zones_pct = None
        self.reset_session()

    @property
    def futures(self):
        return self.shared.futures

    @property
    def futures_available(self):
        return self.shared.futures_available

    @futures_available.setter
    def futures_available(self, v):
        self.shared.futures_available = v

    @property
    def display_name(self):
        return (symbol_name(self.config["symbol"],
                            (self.scenario or {}).get("symbol_name"))
                or str(self.config["symbol"]))

    def _key_event(self, kind, text):
        """統括へ重要イベントを通知（非表示銘柄のタブ点滅・
        メインログへの銘柄名付き実況用）。"""
        if self.sink:
            self.sink(self, kind, text)

    def reset_session(self):
        cfg = self.config
        self.main = SymbolState(cfg["symbol"])
        self.peer = SymbolState(cfg["peerSymbol"])
        self.state = "待機"
        self.state_since = self.clock.now()
        self.phase_high = None
        self.phase_high_time = None
        self.phase_low = None
        self.phase_low_time = None
        self._last_vwap_narrated = None
        self.peak1_actual = None
        self.dip_actual = None
        self.peak2_actual = None
        self.peak1_time = None
        self.dip_time = None
        self.peak2_time = None
        self.confirm1_time = None
        self.confirm2_time = None
        self.confirm3_time = None
        self._last_high_narrated = None
        self._last_signal_count = -1
        self._vwap_side = None
        # v2.1 リアルタイム適応
        self.zone_shift = 0.0
        self.zone_shifted = False
        self._open_anchored = False
        self.mountain = {"peak": False, "valley": False}
        self._mountain_last = {"peak": None, "valley": None}
        self.divergence = None
        self._divergence_narrated = False
        # v2.2 複合サインゲート（選別強化）
        self.composite = {
            "a": False, "b": False, "d": False, "f": False,
            "complete": False,
            "mirror": {"a": False, "b": False, "d": False, "f": False,
                       "complete": False},
        }
        self._composite_narrated = {"peak": False, "valley": False}
        self.composite_peak_time = None
        self.composite_peak_price = None
        # 約定方向などシグナルの時系列（15秒間隔）。実地監査用に記録へ残す。
        self.signal_series = []
        self._last_signal_sample = None
        self.composite_valley_time = None
        self.composite_valley_price = None
        # v3 実況アナウンサー（予測しない。規律維持が仕事）
        self.announcer_lines = []
        self.latest_announcer = None
        self._ann_last = {}       # category -> datetime
        self._hb_last_sig = None  # 直前ハートビートの内容署名
        self._hb_streak = 0       # 同内容が続いた回数（間隔を伸ばす）
        self._ann_open_done = False
        self._ann_rng = random.Random(20261214)
        # 相対ゾーンの寄り付き換算済みフラグ
        self.zones_anchored = False
        # 型適合スコア（常時更新。固定時刻で区切らない）
        self.pattern_fit = None
        self.pattern_series = []  # 毎分の適合スコア履歴（答え合わせ用）
        self._pat_hist = []       # [(minute, 寄り比%)] 形の系列
        self._pat_last_minute = None
        self._pat_prev_top = None
        self._pat_prev_top_pct = 0.0
        self._pat_none_dominant = False
        self._pat_e_warning = False
        self._pat_top40_armed = True
        # シナリオ想定時間帯（endMin）を過ぎても監視は引けまで続ける。
        # 「終了」は引け（15:30）だけ。2026-12-15、11:00で画面が
        # 突然「終了」になった問題への修正。
        self.scenario_window_ended = False
        self._window_end_noticed = False
        self.scenario_done = False
        self._peak2_timeout_noticed = False

    def narrate(self, text):
        t = self.clock.now().strftime("%H:%M:%S")
        self.narration.append(f"{t}　{text}")
        if len(self.narration) > 300:
            self.narration = self.narration[-300:]

    def announce(self, text, category="general", cooldown=0):
        """アナウンサー実況。断定は複合サイン成立時のみ（呼び出し側で担保）。"""
        now = self.clock.now()
        last = self._ann_last.get(category)
        if cooldown and last and (now - last).total_seconds() < cooldown:
            return False
        self._ann_last[category] = now
        self._ann_last["_any"] = now
        line = {"time": now.strftime("%H:%M:%S"), "text": text,
                "category": category, "state": self.state,
                "symbol": self.config["symbol"],
                "name": self.display_name,
                "price": self.main.price}
        self.announcer_lines.append(line)
        if len(self.announcer_lines) > 800:
            self.announcer_lines = self.announcer_lines[-800:]
        self.latest_announcer = line
        self.narrate(f"🎙 {text}")
        return True

    def _pick(self, pool):
        return self._ann_rng.choice(pool)

    def _velocity(self, seconds=60):
        """直近 seconds 秒の価格速度（円/分）。"""
        m = self.main
        if m.price is None or not m.trades:
            return None
        cutoff = self.clock.now() - datetime.timedelta(seconds=seconds)
        past = None
        for t, p, _s, _a in m.trades:
            if t >= cutoff:
                past = (t, p)
                break
        if past is None:
            return None
        dt = (self.clock.now() - past[0]).total_seconds()
        if dt < 10:
            return None
        return (m.price - past[1]) / dt * 60.0

    def _plateau_warning(self, minutes):
        """高止まり／安止まりの持続を検出する（2026-12-16の教訓）。

        後場に「下がる」と山を張って下がらず、売りを積み増して
        前場の利益を返した。「下がらないこと自体が情報」を実況し、
        逆張りの時間切れを思い出させる規律リマインダーであって、
        方向予測ではない。閾値は未検証の仮置きで、実地の記録で
        較正する。固定時刻の区切りではなく、直近30分の持続で見る。
        戻り値: ("high"|"low", 持続分) または None。
        """
        m = self.main
        if minutes < 60 or not m.price or not m.open_price:
            return None
        cur = int(math.floor(minutes))
        bars = [m.bars[mi] for mi in range(cur - 30, cur + 1)
                if mi in m.bars]
        if len(bars) < 20:
            return None
        span = bars[-1][0] - bars[0][0]
        # 昼休みを跨ぐと分が欠ける。欠けが多い窓は持続と数えない
        if span < 25 or len(bars) < span * 0.7:
            return None
        win_high = max(b[2] for b in bars)
        win_low = min(b[3] for b in bars)
        first_close = bars[0][4]
        min_close = min(b[4] for b in bars)
        max_close = max(b[4] for b in bars)
        ret_open = (m.price / m.open_price - 1) * 100
        vwap = m.vwap
        # 高止まり: 高値圏に張り付き、30分前から下げておらず、
        # 途中で崩れてもいない。複合サイン成立中は売り検討が
        # 優先するので出さない。
        if (ret_open >= 0.3
                and m.price >= win_high * 0.996
                and m.price >= first_close * 0.998
                and min_close >= first_close * 0.995
                and (vwap is None or m.price > vwap)
                and not self.composite.get("complete")):
            return ("high", span)
        # 安止まり（鏡像）: 上がらないこと自体が買い向かいの警戒
        if (ret_open <= -0.3
                and m.price <= win_low * 1.004
                and m.price <= first_close * 1.002
                and max_close <= first_close * 1.005
                and (vwap is None or m.price < vwap)
                and not self.composite.get("mirror", {})
                .get("complete")):
            return ("low", span)
        return None

    def _announcer_tick(self, aux):
        """状態・速度・約定方向・乖離・複合サインから実況文を生成する。

        原則: 複合サイン未成立の間はすべて留保付き（まだわからない/
        まだ入らない）。断定文は _composite_narration 側でのみ出す。
        """
        m = self.main
        price = m.price
        minutes = self.clock.minutes_since_open()
        # 旧版は寄り後90分で実況を打ち切っていた（2026-12-15指摘）。
        # 監視は引け15:30まで続くので、実況も引けまで続ける。
        if minutes < 0 or minutes > MARKET_CLOSE_MIN:
            return
        if self.state in ("見送り", "終了"):
            return
        if price is None:
            # 候補銘柄のデータが来ていないこと自体を実況する
            # （2026-12-15、マツダ7261が無表示のままだった問題）。
            # 購読の張り直しは ib_task のウォッチドッグが行う。
            if minutes >= 1:
                self.announce(
                    f"{self.display_name}（{self.config['symbol']}）の"
                    "データがまだ来ていない。購読を確認・張り直し中。"
                    "この銘柄はまだ入らない。",
                    "no_data", cooldown=45)
            return
        buy_ratio = aux.get("buy_ratio")
        vel = self._velocity(60)
        comp = self.composite
        peak_lit = sum(1 for k in ("a", "b", "d", "f") if comp.get(k))
        valley_lit = sum(1 for k in ("a", "b", "d", "f")
                         if comp.get("mirror", {}).get(k))
        in_dip = self.state.startswith("②")

        # 寄り付き
        if not self._ann_open_done and m.open_price:
            self._ann_open_done = True
            prev = (self.scenario or {}).get("prev_close")
            base = prev or self._base_config.get("openZone")
            pattern = (self.scenario or {}).get("pattern", "B")
            if base:
                gap = (m.open_price / base - 1) * 100
                expect = (self._base_config.get("openZone") or base)
                over = abs(m.open_price - expect) > abs(expect) * 0.005
                direction = "ギャップアップ" if gap >= 0 else "ギャップダウン"
                read = ("読み通り" if (gap >= 0) == (pattern == "B")
                        else "読みとは逆")
                self.announce(self._pick([
                    f"寄り付いた。{abs(gap):.1f}%{'高' if gap>=0 else '安'}、"
                    f"{read}{direction}で始まった。"
                    f"予測{'を超えた' if over else 'の範囲内'}。"
                    "でも山の形はまだわからない。",
                    f"寄り付き{m.open_price:,.0f}円、{read}。"
                    "ここからが本番。まだ何も決まっていない。",
                ]), "open")
            return

        # シナリオ乖離（留保付き）
        if self.divergence and self.divergence.get("over"):
            self.announce(self._pick([
                "シナリオから離れてきた。読みが外れているかもしれない。"
                "ゾーンより実測を優先。まだ入らない。",
                "想定経路とずれている。朝の読みは疑ってかかる。"
                "まだわからない。",
            ]), "divergence", cooldown=300)

        # 強い買い／売り（断定しない）
        if buy_ratio is not None and vel is not None:
            if buy_ratio >= 0.65 and vel > 2 and not in_dip:
                self.announce(self._pick([
                    "買い注文が大幅に上回っている。まだ上がりそう。"
                    "でもピークかどうかはまだわからない。",
                    "買いが強い。追いかけるな、山が立つまで待つ。"
                    "まだわからない。",
                ]), "strong_buy", cooldown=150)
            elif buy_ratio <= 0.35 and vel < -2 and in_dip:
                self.announce(self._pick([
                    "売り注文がまだ優勢。底かどうかはまだわからない。"
                    "まだ入らない。",
                    "下げ圧力が強い。押し目かもしれないが、"
                    "まだわからない。",
                ]), "strong_sell", cooldown=150)
            elif buy_ratio >= 0.60 and vel > 2 and in_dip:
                self.announce(self._pick([
                    "買いが戻ってきた。底打ちかもしれない。"
                    f"複合サインは{valley_lit}/4。まだわからない。",
                    "下げ止まりの気配。でも4条件が揃うまでは"
                    "まだ入らない。",
                ]), "dip_rebound", cooldown=150)

        # 減速（なだらか）
        secs_high = aux.get("secs_since_high") or 0
        if (not in_dip and m.high and price < m.high
                and 60 <= secs_high <= 240
                and vel is not None and abs(vel) <= 2
                and self.state in ("待機", "①接近", "①確認")):
            self.announce(self._pick([
                "チャートがなだらかになってきた。"
                "買いが尽きてきたかもしれない。でもピークかどうか"
                "まだわからない。",
                f"高値{m.high:,.0f}円から{int(secs_high)}秒、"
                "高値を更新できない。まだわからない。"
                f"複合サインは{peak_lit}/4。",
            ]), "deceleration", cooldown=180)

        # 下げ（複合未成立なら留保）
        if (not in_dip and m.high and vel is not None and vel < -3
                and not comp.get("complete")
                and self.state in ("①接近", "①確認", "③接近")):
            self.announce(self._pick([
                f"下がった。でもまだわからない。"
                f"複合サインは{peak_lit}/4。まだ入らない。",
                "下げに入ったように見える。でも4条件が揃うまでは"
                "まだわからない。",
            ]), "dip_move", cooldown=180)

        # 高止まり／安止まり（持続そのものが情報。逆張りの時間切れ）
        plateau = self._plateau_warning(minutes)
        if plateau:
            kind, span = plateau
            if kind == "high":
                self.announce(
                    f"高止まりが約{span}分続いている。"
                    "下がらないこと自体が情報で、売り向かう読みは"
                    "時間切れに近い。足し売りはしないで、"
                    "撤退条件を確認。まだ下がるとは言えない。",
                    "plateau_high", cooldown=900)
            else:
                self.announce(
                    f"安止まりが約{span}分続いている。"
                    "上がらないこと自体が情報で、買い向かう読みは"
                    "時間切れに近い。足し買いはしないで、"
                    "撤退条件を確認。まだ上がるとは言えない。",
                    "plateau_low", cooldown=900)

        # ハートビート（HEARTBEAT_SEC秒ごとに必ず出す。現在値・速度・
        # 約定方向・型適合・複合サインを毎回含める）。イベント実況に
        # 押し負けてデータ付き実況が途切れないよう、間隔は前回
        # ハートビートから数え、直近8秒以内に別実況が出ていた場合
        # だけ少しずらす。
        last_any = self._ann_last.get("_any")
        last_hb = self._ann_last.get("heartbeat")
        now_dt = self.clock.now()
        # 同じ文の繰り返しを避ける：価格・速度・約定方向・型・複合が
        # 変わらなければ間隔を 18→36→54秒と伸ばす（上限60秒）。
        # 値が動けば即座に通常間隔へ戻る。
        pf_top = (self.pattern_fit or {}).get("top") or []
        hb_sig = (self.state, round(price),
                  None if vel is None else round(vel),
                  None if buy_ratio is None
                  else round(buy_ratio * 20),
                  pf_top[0]["label"] if pf_top else None,
                  pf_top[0]["pct"] if pf_top else None,
                  valley_lit if in_dip else peak_lit,
                  self.scenario_window_ended, self.scenario_done)
        hb_interval = min(
            HEARTBEAT_SEC * (1 + min(self._hb_streak, 2)), 60)
        if hb_sig != self._hb_last_sig:
            hb_interval = HEARTBEAT_SEC
        if ((last_hb is None
             or (now_dt - last_hb).total_seconds() >= hb_interval)
                and (last_any is None
                     or (now_dt - last_any).total_seconds() >= 8)):
            if hb_sig == self._hb_last_sig:
                self._hb_streak += 1
            else:
                self._hb_streak = 0
            self._hb_last_sig = hb_sig
            peer_note = ""
            if self.peer.price and self.peer.open_price:
                pc = (self.peer.price / self.peer.open_price - 1) * 100
                peer_note = f"同業は寄りから{pc:+.1f}%。"
            fut_note = ""
            if self.futures_available and aux.get("fut_dd") is not None:
                fut_note = f"先物は高値から−{aux['fut_dd']:.2f}%。"
            gate = valley_lit if in_dip else peak_lit
            vel_note = (f"速度{vel:+.0f}円/分、" if vel is not None
                        else "速度は計測中、")
            agg_note = (f"買い成行{buy_ratio * 100:.0f}%、"
                        if buy_ratio is not None else "約定方向は計測中、")
            pf = self.pattern_fit or {}
            if pf.get("top"):
                fit_note = (f"{pf['top'][0]['label']}適合"
                            f"{pf['top'][0]['pct']}%"
                            f"（型なし{pf.get('nonePct', '-')}%)、")
            else:
                fit_note = "型はまだ定まらず、"
            window_note = ("シナリオ想定時間帯は終了、監視は継続中。"
                           if self.scenario_window_ended else "")
            done_note = ("シナリオは完了、監視は継続中。"
                         if self.scenario_done else "")
            if gate >= 4:
                # 複合成立中は断定可。③局面では利確検討として言う
                if self.state.startswith("③"):
                    text = (f"{self.state}、{price:,.0f}円。"
                            f"{vel_note}{agg_note}{fit_note}"
                            "複合サイン4/4。③の利確検討。"
                            "でも大きく入らないで。")
                elif in_dip:
                    text = (f"{self.state}、{price:,.0f}円。"
                            f"{vel_note}{agg_note}{fit_note}"
                            "複合サイン4/4。利確＋買い検討。"
                            "でも大きく入らないで。")
                else:
                    text = (f"{self.state}、{price:,.0f}円。"
                            f"{vel_note}{agg_note}{fit_note}"
                            "複合サイン4/4。売り検討。"
                            "でも大きく入らないで。")
                self.announce(text + window_note + done_note,
                              "heartbeat", cooldown=HEARTBEAT_SEC)
                return
            self.announce(
                f"{self.state}、現在{price:,.0f}円。"
                f"{vel_note}{agg_note}{fit_note}"
                f"複合サインは{gate}/4。{peer_note}{fut_note}"
                f"{window_note}{done_note}まだ入らない。",
                "heartbeat", cooldown=HEARTBEAT_SEC)

    def set_state(self, new_state, detail=""):
        if new_state != self.state:
            self.state = new_state
            self.state_since = self.clock.now()
            self.transitions.append({
                "time": self.clock.now().isoformat(),
                "state": new_state,
                "price": self.main.price,
                "detail": detail,
            })
            self.narrate(f"【{new_state}】{detail}")
            self._last_signal_count = -1
            if new_state == "①確認":
                weak = not self.composite.get("complete")
                self._key_event(
                    "confirm1_weak" if weak else "confirm1",
                    f"{self.display_name}で①確認"
                    + ("（弱）。複合サインは未成立。まだ入らない。"
                       if weak else "。複合サインも成立。売り検討。"))
            elif new_state == "シナリオ崩れ":
                self._key_event(
                    "broken",
                    f"{self.display_name}はシナリオ崩れ。{detail}")

    def _anchor_zones_to_open(self, price, minutes):
        """寄り付き実績でゾーンを再錨する（朝の想定との差を吸収）。

        相対ゾーン（zones_pct、寄り付き比%指定）の場合は、最初の約定
        （寄り付き価格）で円水準へ換算して確定する。絶対ゾーンの場合は
        従来通り想定寄り付きとの差だけシフトする（上限±2%）。
        """
        if minutes < 0 or self.state == "見送り":
            return
        if self.zones_pct and not self.zones_anchored:
            # シナリオ到着が寄り付き後でも、換算基準は当日の寄り付き価格
            anchor = self.main.open_price or price
            zp = self.zones_pct

            def lvl(pct):
                return round(anchor * (1 + pct / 100.0))

            def pair(name):
                v = zp.get(name)
                if isinstance(v, (list, tuple)) and len(v) == 2:
                    return lvl(v[0]), lvl(v[1])
                return None, None

            self.config["openZone"] = anchor
            (self.config["peak1Low"],
             self.config["peak1High"]) = pair("peak1")
            (self.config["dipLow"],
             self.config["dipHigh"]) = pair("dip")
            (self.config["peak2Low"],
             self.config["peak2High"]) = pair("peak2")
            if zp.get("stop") is not None:
                self.config["stopLine"] = lvl(zp["stop"])
            self._base_config = dict(self.config)
            self.zones_anchored = True
            self._open_anchored = True
            self.narrate(
                f"寄り付き{anchor:,.0f}円で相対ゾーンを確定した。"
                f"①{self.config['peak1Low']:,.0f}–"
                f"{self.config['peak1High']:,.0f}円 "
                f"②{self.config['dipLow']:,.0f}–"
                f"{self.config['dipHigh']:,.0f}円 "
                f"③{self.config['peak2Low']:,.0f}–"
                f"{self.config['peak2High']:,.0f}円 "
                f"損切り{self.config['stopLine']:,.0f}円超え。"
                "水準は寄り付き比%から換算したもの。")
            return
        if self._open_anchored:
            return
        if self.scenario is None and minutes < 5:
            return  # シナリオ到着待ち。5分過ぎたら既定ゾーンで再錨する
        self._open_anchored = True
        base_open = self._base_config.get("openZone")
        if not base_open:
            return
        raw_shift = price - base_open
        cap = abs(base_open) * 0.02
        shift = max(-cap, min(cap, raw_shift))
        shift = round(shift)  # 1円刻み。微小な差はノイズとして扱う
        if shift == 0:
            return
        self.zone_shift = shift
        self.zone_shifted = True
        for key in ("openZone", "peak1Low", "peak1High", "dipLow",
                    "dipHigh", "peak2Low", "peak2High", "stopLine"):
            if self._base_config.get(key) is not None:
                self.config[key] = self._base_config[key] + shift
        capped = "（調整上限±2%で頭打ち）" if abs(raw_shift) > cap else ""
        self.narrate(
            f"寄り付き{price:,.0f}円。想定との差{raw_shift:+,.0f}円で"
            f"ゾーンを自動調整した（{shift:+,.0f}円）{capped}。"
            f"①{self.config['peak1Low']:,.0f}–"
            f"{self.config['peak1High']:,.0f}円 "
            f"②{self.config['dipLow']:,.0f}–"
            f"{self.config['dipHigh']:,.0f}円 "
            f"③{self.config['peak2Low']:,.0f}–"
            f"{self.config['peak2High']:,.0f}円 "
            f"損切り{self.config['stopLine']:,.0f}円超え。")

    def on_main_trade(self, price, size):
        now = self.clock.now()
        minutes = self.clock.minutes_since_open()
        prev_high = self.main.high
        self.main.on_trade(now, minutes, price, size)
        self._anchor_zones_to_open(price, minutes)
        if self.state in ("③接近", "③確認"):
            if self.phase_high is None or price > self.phase_high:
                self.phase_high = price
                self.phase_high_time = now
        if self.state == "②接近":
            if self.phase_low is None or price < self.phase_low:
                self.phase_low = price
                self.phase_low_time = now
        if prev_high is not None and price >= prev_high + 2:
            if (self._last_high_narrated is None
                    or (now - self._last_high_narrated).total_seconds() >= 30):
                self._last_high_narrated = now
                self.narrate(f"高値更新 {price:,.0f}円。")
        vw = self.main.vwap
        if vw and abs(price - vw) >= 2:
            side = "上" if price >= vw else "下"
            if self._vwap_side and side != self._vwap_side:
                if (self._last_vwap_narrated is None
                        or (now - self._last_vwap_narrated).total_seconds() >= 60):
                    self._last_vwap_narrated = now
                    self.narrate(
                        f"VWAP（{vw:,.0f}円）を"
                        f"{'上抜け' if side == '上' else '割り込み'}。")
            self._vwap_side = side

    def signals(self):
        now = self.clock.now()
        m = self.main
        vol60, buy_ratio = m.trailing(now, 60)
        if self.state in ("③接近", "③確認") and self.phase_high_time:
            secs_since_high = (now - self.phase_high_time).total_seconds()
            ref_high = self.phase_high
        elif m.high_time:
            secs_since_high = (now - m.high_time).total_seconds()
            ref_high = m.high
        else:
            secs_since_high, ref_high = 0, None
        sig_a = bool(ref_high and m.price and m.price < ref_high
                     and secs_since_high >= 180)
        minutes = self.clock.minutes_since_open()
        ref_peak_vol = m.reference_peak_minute_vol(minutes)
        sig_b = bool(ref_peak_vol > 0
                     and vol60 < 0.55 * ref_peak_vol
                     and minutes >= 3)
        sig_c = bool(buy_ratio is not None and buy_ratio < 0.45
                     and vol60 > 0)
        sig_d = bool(m.vwap and m.price and m.price < m.vwap)
        fut_dd = None
        if self.futures_available and self.futures.high and self.futures.price:
            fut_dd = ((self.futures.high - self.futures.price)
                      / self.futures.high * 100)
        sig_e = bool(fut_dd is not None and fut_dd >= 0.15)
        # f: 素朴ルール「高値から-0.3%」を明示条件として取り込む。
        # 適合率の多くは譲り幅で買われていることは監査で明記済み。
        drawdown_pct = ((ref_high - m.price) / ref_high * 100
                        if ref_high and m.price else None)
        sig_f = bool(drawdown_pct is not None and drawdown_pct >= 0.3)
        items = [
            {"key": "a", "label": "高値更新の失敗（3分）", "lit": sig_a,
             "counted": True, "value": f"{int(secs_since_high)}秒"},
            {"key": "b",
             "label": "出来高ピークアウト（直近15分ピーク比55%未満）",
             "lit": sig_b, "counted": True,
             "value": (f"ピーク比{vol60 / ref_peak_vol * 100:.0f}%"
                       if ref_peak_vol else "参照待ち")},
            {"key": "c", "label": "約定方向が売り優勢（買い比率45%未満）",
             "lit": sig_c, "counted": True,
             "value": (f"買い比率{buy_ratio * 100:.0f}%"
                       if buy_ratio is not None else "-")},
            {"key": "d", "label": "VWAP割れ", "lit": sig_d,
             "counted": True,
             "value": f"VWAP {m.vwap:,.0f}円" if m.vwap else "-"},
            {"key": "f", "label": "高値から−0.3%以上", "lit": sig_f,
             "counted": True,
             "value": (f"−{drawdown_pct:.2f}%"
                       if drawdown_pct is not None else "-")},
            # e は監査で単独ではランダム以下。表示は残すが数え上げから外す。
            {"key": "e", "label": "先物の垂れ（参考・数えない）",
             "lit": sig_e, "counted": False,
             "value": f"{fut_dd:.2f}%" if fut_dd is not None else "先物なし"},
        ]
        return items, {"vol60": vol60, "buy_ratio": buy_ratio,
                       "secs_since_high": secs_since_high, "fut_dd": fut_dd,
                       "ref_peak_vol": ref_peak_vol,
                       "drawdown_pct": drawdown_pct}

    def mirror_signals(self):
        """②確認用: 売り尽くしの兆候（鏡像ロジック）。"""
        now = self.clock.now()
        m = self.main
        _vol60, buy_ratio = m.trailing(now, 60)
        ref_low = self.phase_low if self.phase_low is not None else m.low
        ref_low_time = (self.phase_low_time
                        if self.phase_low_time is not None else m.low_time)
        secs_since_low = ((now - ref_low_time).total_seconds()
                          if ref_low_time else 0)
        rebound_pct = ((m.price - ref_low) / ref_low * 100
                       if ref_low and m.price else None)
        return [
            {"key": "a2", "label": "安値更新の失敗（3分）",
             "lit": bool(ref_low and m.price and m.price > ref_low
                         and secs_since_low >= 180),
             "counted": True, "value": f"{int(secs_since_low)}秒"},
            {"key": "c2", "label": "売り圧力の後退（買い比率50%以上）",
             "lit": bool(buy_ratio is not None and buy_ratio >= 0.50),
             "counted": True,
             "value": (f"買い比率{buy_ratio * 100:.0f}%"
                       if buy_ratio is not None else "-")},
            {"key": "d2", "label": "VWAP回復",
             "lit": bool(m.vwap and m.price and m.price >= m.vwap),
             "counted": True,
             "value": f"VWAP {m.vwap:,.0f}円" if m.vwap else "-"},
            {"key": "f2", "label": "安値から+0.3%以上",
             "lit": bool(rebound_pct is not None and rebound_pct >= 0.3),
             "counted": True,
             "value": (f"+{rebound_pct:.2f}%"
                       if rebound_pct is not None else "-")},
        ]

    def scenario_path_points(self):
        """シナリオ経路（分, 価格）。調整済みゾーンを使う。"""
        cfg = self.config
        open_p = cfg["openZone"]
        peak1_mid = (cfg["peak1Low"] + cfg["peak1High"]) / 2
        dip_mid = (cfg["dipLow"] + cfg["dipHigh"]) / 2
        peak2_mid = (cfg["peak2Low"] + cfg["peak2High"]) / 2
        pattern = (self.scenario or {}).get("pattern", "B")
        if pattern == "A":
            # 型A: ギャップダウン→急落→戻り山→押し目→一段高い二回目の山
            return [
                [0, open_p],
                [10, min(cfg["dipLow"], open_p - (peak1_mid - open_p))],
                [25, peak1_mid],
                [35, dip_mid],
                [55, peak2_mid],
                [90, peak2_mid - (peak2_mid - dip_mid) / 2],
            ]
        return [
            [0, open_p],
            [10, peak1_mid],
            [25, dip_mid],
            [55, peak2_mid],
            [90, dip_mid],
        ]

    def _update_divergence(self, minutes):
        """シナリオ経路との乖離（円・%）。朝の読みと実勢のずれ自体を情報にする。"""
        price = self.main.price
        if price is None or minutes < 0 or minutes > 90 \
                or self.state == "見送り":
            self.divergence = None
            return
        expected = interp(self.scenario_path_points(), minutes)
        yen = price - expected
        mat = (self.scenario or {}).get("material", {})
        exp_range = mat.get("expected_range_yen")
        if not exp_range:
            exp_range = max(
                self.config["peak1High"] - self.config["dipLow"], 1)
        threshold = exp_range / 2
        over = abs(yen) > threshold
        self.divergence = {
            "yen": round(yen, 1),
            "pct": round(yen / expected * 100, 2) if expected else None,
            "expected": round(expected, 1),
            "threshold": round(threshold, 1),
            "over": over,
        }
        if over and not self._divergence_narrated:
            self._divergence_narrated = True
            self.narrate(
                f"シナリオ経路から大きく乖離している"
                f"（{yen:+,.0f}円、想定{expected:,.0f}円）。"
                "朝の読みと実勢がずれている。ゾーンより実測を優先。")

    def _mountain_check(self, sig_items):
        """ゾーン非依存の山・谷検知。状態機械には干渉しない。"""
        now = self.clock.now()
        m = self.main
        lit_items = [s for s in sig_items if s["lit"] and s.get("counted", True)]
        mirror_lit = [s for s in self.mirror_signals() if s["lit"]]
        peak_cond = bool(
            len(lit_items) >= 3 and m.price and m.high
            and m.price >= m.high * 0.997
            and self.state not in ("①確認", "③確認"))
        valley_cond = bool(
            len(mirror_lit) >= 2 and m.price and m.low
            and m.price <= m.low * 1.003
            and self.state != "②確認")
        self.mountain = {"peak": peak_cond, "valley": valley_cond}
        for side, cond, items, label in (
                ("peak", peak_cond, lit_items, "山"),
                ("valley", valley_cond, mirror_lit, "谷")):
            if not cond:
                continue
            last = self._mountain_last[side]
            if last and (now - last).total_seconds() < 180:
                continue
            self._mountain_last[side] = now
            names = "、".join(s["label"].split("（")[0] for s in items)
            self.narrate(
                f"シナリオ外の{label}形成の兆候：{m.price:,.0f}円、"
                f"シグナル{len(items)}個（{names}）。"
                "ゾーン到達を待たず実測で判断を。")

    # ── 型適合スコア（常時更新） ──────────────────────────────
    # 複数の型で待って、最も適合する型を当てる。ただし未分類58.7%が
    # 最大勢力であり、9:10判別は単一ラベルでは多数派予測に勝てない
    # （2026-12-14測定）。適合%は順位付けであって断定ではない。
    # 効く特徴量は寄り比リターン・高値からの下落・安値からの戻しの3つで、
    # 時刻位置・VWAP・出来高代理はほぼ効かなかった。よってスコアは
    # 形の特徴量だけで組み、固定時刻の区切りは持たない。毎分再計算し、
    # 実況は「形が変わったとき」だけ出す。
    def _pattern_features(self, minutes):
        m = self.main
        if not m.open_price or not m.price:
            return None
        open_p = m.open_price
        prev = (self.scenario or {}).get("prev_close")
        gap = (open_p / prev - 1) * 100 if prev else None
        ret = (m.price / open_p - 1) * 100          # 寄り比リターン
        hi_ret = (m.high / open_p - 1) * 100 if m.high else ret
        lo_ret = (m.low / open_p - 1) * 100 if m.low else ret
        dd = (m.high - m.price) / m.high * 100 if m.high else 0.0
        rb = (m.price - m.low) / m.low * 100 if m.low else 0.0
        rng = hi_ret - lo_ret
        # 形の系列（毎分の寄り比）から山→押し→二山目の進行度を取る
        hist = [r for _mi, r in self._pat_hist] + [ret]
        dip_depth = second_rise = 0.0
        rebound = pullback = second_rise_a = 0.0
        if len(hist) >= 3:
            i_max = max(range(len(hist)), key=lambda i: hist[i])
            after_max = hist[i_max:]
            trough = min(after_max)
            dip_depth = hist[i_max] - trough
            second_rise = ret - trough if trough < hist[i_max] else 0.0
            i_min = min(range(len(hist)), key=lambda i: hist[i])
            after_min = hist[i_min:]
            peak = max(after_min)
            rebound = peak - hist[i_min]
            i_peak = i_min + after_min.index(peak)
            trough2 = min(hist[i_peak:])
            pullback = peak - trough2
            second_rise_a = ret - trough2 if trough2 < peak else 0.0
        return {"gap": gap, "ret": ret, "hi_ret": hi_ret,
                "lo_ret": lo_ret, "dd": dd, "rb": rb, "rng": rng,
                "dip_depth": dip_depth, "second_rise": second_rise,
                "rebound": rebound, "pullback": pullback,
                "second_rise_a": second_rise_a, "minutes": minutes}

    def _pattern_scores(self, f):
        """基礎率（事前確率）＋形の証拠（対数オッズ加算）→ softmax。

        重みは測定の型定義の閾値（0.2/0.4/0.5/0.8/1.0%）を中心に
        シグモイドで滑らかにした透明なルール。学習モデルではない。
        表示%は較正のため基礎率へ15%縮小する（測定: トップ確率0.7以上
        でも的中63%。生確率をそのまま出すと精度の錯覚を作る）。
        """
        gap = f["gap"]
        if gap is None:
            priors = PATTERN_PRIORS["unknown"]
        elif gap <= -0.3:
            priors = PATTERN_PRIORS["gap_down"]
        elif gap >= 0.3:
            priors = PATTERN_PRIORS["gap_up"]
        else:
            priors = PATTERN_PRIORS["gap_flat"]
        s = _sigmoid
        adj = {}
        # 型A 戻り山: 安値→戻し→押し→二山目。戻しの証拠は安値が
        # 実際に深かった場合だけ数える（ゲート）。V字化で減点
        gate_a = s((-f["lo_ret"] - 0.2) / 0.25)
        adj["A"] = (1.5 * gate_a
                    + gate_a * (1.5 * s((f["rebound"] - 0.5) / 0.25)
                                + 1.3 * s((f["second_rise_a"] - 0.4)
                                           / 0.25))
                    - 1.0 * s((f["ret"] - 0.2) / 0.25))
        # 型B 鏡像: 山→押し→二山目。押しの証拠は山が実際に立った
        # 場合だけ数える。垂れ流し化（高値から−1%）で強く減点
        gate_b = s((f["hi_ret"] - 0.2) / 0.25)
        adj["B"] = (1.5 * gate_b
                    + gate_b * (1.5 * s((f["dip_depth"] - 0.5) / 0.25)
                                + 1.3 * s((f["second_rise"] - 0.4)
                                           / 0.25))
                    - 1.8 * s((f["dd"] - 1.0) / 0.3))
        # 型C 横ばい: レンジ1%を超えたら定義上消滅。時間経過で証拠が強まる
        if f["rng"] >= 1.0:
            adj["C"] = -6.0
        else:
            adj["C"] = (1.8 * min(1.0, f["minutes"] / 45.0)
                        * s((1.0 - f["rng"]) / 0.3)
                        + 0.8 * s((0.5 - abs(f["ret"])) / 0.25)
                        - 1.5 * s((f["rng"] - 0.7) / 0.2))
        # 型F 垂れ流し: 山→−1%以上垂れて寄り割れ、二山目が弱い
        adj["F"] = (1.2 * s((f["hi_ret"] - 0.3) / 0.25)
                    + 1.6 * s((f["dd"] - 1.0) / 0.3)
                    + 1.2 * s((-f["ret"] - 0.3) / 0.25)
                    - 1.3 * s((f["second_rise"] - 0.4) / 0.25))
        # 型G V字: −0.8%以下へ急落→寄り回復、戻し1.2%以上。
        # 回復の証拠は急落が実際にあった場合だけ数える（ゲート。
        # ギャップアップの上昇をV字と誤認しないため）
        gate_g = s((-f["lo_ret"] - 0.5) / 0.3)
        adj["G"] = (1.6 * s((-f["lo_ret"] - 0.8) / 0.3)
                    + gate_g * (1.6 * s((f["ret"] - 0.2) / 0.25)
                                + 1.0 * s((f["rb"] - 1.2) / 0.4)))
        # 型なし: 寄り付き直後は形が定まらない分を上乗せし、時間で減衰
        adj["U"] = 0.6 * math.exp(-max(f["minutes"], 0) / 30.0)
        # 証拠の合計が過信にならないよう温度0.7で割り引く
        # （測定: トップ確率0.7以上でも的中63%）
        logits = {k: math.log(priors[k]) + 0.7 * adj[k]
                  for k in PATTERN_KEYS}
        mx = max(logits.values())
        exps = {k: math.exp(v - mx) for k, v in logits.items()}
        total = sum(exps.values())
        probs = {}
        for k in PATTERN_KEYS:
            p = exps[k] / total
            probs[k] = 0.85 * p + 0.15 * priors[k]  # 較正縮小
        norm = sum(probs.values())
        return {k: v / norm for k, v in probs.items()}

    def _trend_warning(self, f):
        """型E（トレンド日）は判別不能（AUC 0.52）のため型にせず、
        「売り向かわない」警戒フラグとしてだけ出す。"""
        ret, rng = f["ret"], max(f["rng"], 0.01)
        efficiency = min(1.0, abs(ret) / rng)
        near_extreme = f["dd"] if ret > 0 else f["rb"]
        score = (_sigmoid((abs(ret) - 1.0) / 0.4)
                 * _sigmoid((0.3 - near_extreme) / 0.15)
                 * _sigmoid((efficiency - 0.3) / 0.15))
        gap = f["gap"]
        if gap is not None and abs(gap) >= 0.3 \
                and (gap > 0) != (ret > 0):
            score *= 0.3  # ギャップと方向が矛盾する場合は警戒を弱める
        # 寄り付き直後のスパイクは型Bの山そのもので、トレンドとは
        # 言えない。形が続いて初めて警戒にする（時刻の区切りではなく
        # 「続いた」という持続の条件）
        if f["minutes"] < 8:
            score *= 0.4
        return score

    def _pattern_tick(self, minutes):
        """毎分、型適合スコアを再計算する。実況は形の変化イベントのみ。

        測定は9:00–11:00窓だが、11:00で表示を凍らせると古い適合%を
        現在のものとして読ませるため、引けまで再計算を続ける
        （11:00以降は測定窓の外挿である点に注意）。
        """
        if minutes < 0 or minutes > MARKET_CLOSE_MIN or not self.main.price:
            return
        minute_floor = int(math.floor(minutes))
        if minute_floor == self._pat_last_minute:
            return
        self._pat_last_minute = minute_floor
        f = self._pattern_features(minutes)
        if f is None:
            return
        self._pat_hist.append((minute_floor, f["ret"]))
        probs = self._pattern_scores(f)
        ranked = sorted(
            ((k, probs[k]) for k in PATTERN_KEYS if k != "U"),
            key=lambda kv: -kv[1])
        top_key, top_p = ranked[0]
        none_p = probs["U"]
        e_score = self._trend_warning(f)
        # 警戒フラグはヒステリシス付き（点滅防止）
        e_warn = e_score > (0.3 if self._pat_e_warning else 0.5)
        self.pattern_fit = {
            "scores": {k: round(probs[k] * 100, 1)
                       for k in PATTERN_KEYS},
            "top": [{"key": k, "label": PATTERN_LABELS[k],
                     "pct": round(p * 100)} for k, p in ranked[:2]],
            "nonePct": round(none_p * 100),
            "eWarning": bool(e_warn),
            "eDirection": "up" if f["ret"] > 0 else "down",
            "eScore": round(e_score, 2),
            "features": {k: (round(v, 2) if isinstance(v, float)
                             else v)
                         for k, v in f.items()},
            "minute": minute_floor,
        }
        self.pattern_series.append({
            "minute": minute_floor,
            "top": top_key, "top_pct": round(top_p * 100, 1),
            "none_pct": round(none_p * 100, 1),
            "e_warning": bool(e_warn),
            "scores": self.pattern_fit["scores"],
        })
        self._pattern_events(top_key, top_p, none_p, e_warn, minutes)

    def _pattern_events(self, top_key, top_p, none_p, e_warn, minutes):
        """形の変化イベントだけ実況する。時刻では区切らない。

        適合%を必ず添え、断定しない。40%未満では型名を主語にしない
        （測定: トップ40%未満は「型はまだ定まらない」が正直な表示）。
        """
        if minutes < 2 or self.state in ("見送り", "終了"):
            self._pat_prev_top = top_key
            self._pat_prev_top_pct = top_p
            self._pat_none_dominant = none_p >= 0.5
            self._pat_e_warning = e_warn
            return
        label = PATTERN_LABELS[top_key]
        top_pct = round(top_p * 100)
        none_pct = round(none_p * 100)
        active = self.is_active_fn()
        # トレンド警戒（型E）の点灯。方向で言い方を変える
        if e_warn and not self._pat_e_warning:
            direction = (self.pattern_fit or {}).get("eDirection")
            against = "売り向かわない" if direction == "up" \
                else "買い向かわない"
            text = (f"警戒。トレンド型の気配がある。{against}。"
                    "型の判別は参考値で、断定はできない。")
            if active:
                self.announce(text, "pattern_e_warn", cooldown=300)
            else:
                self._key_event("pattern_e_warn",
                                f"{self.display_name}で{text}")
        # トップ型が40%を超えた（型が定まってきたかもしれない）。
        # 35%を割るまで再発火しない（境界での点滅防止）
        if top_p < 0.35:
            self._pat_top40_armed = True
        if top_p >= 0.40 and self._pat_top40_armed:
            self._pat_top40_armed = False
            text = (f"{label}の適合が40%を超えた（{top_pct}%、"
                    f"型なし{none_pct}%）。型が定まってきたかもしれない。"
                    "でも適合%は順位付けで、断定はできない。")
            if active:
                self.announce(text, "pattern_top40", cooldown=300)
            else:
                self._key_event("pattern_top40",
                                f"{self.display_name}で{text}")
        # トップ型の入れ替わり（25%以上で意味を持つときだけ）
        elif (self._pat_prev_top is not None
              and top_key != self._pat_prev_top and top_p >= 0.25
              and active):
            self.announce(
                f"型の適合が入れ替わった。今は{label}が{top_pct}%、"
                f"型なし{none_pct}%。"
                + ("まだ断定はできない。" if top_p < 0.40
                   else "でも断定はできない。"),
                "pattern_change", cooldown=180)
        # 型なしが優勢になった
        if none_p >= 0.5 and not self._pat_none_dominant and active:
            self.announce(
                f"型なしが優勢（{none_pct}%）。型はまだ定まらない。"
                "無理に当てはめない。見送り寄りで様子を見る。",
                "pattern_none", cooldown=300)
        self._pat_prev_top = top_key
        self._pat_prev_top_pct = top_p
        self._pat_none_dominant = none_p >= 0.5
        self._pat_e_warning = e_warn

    def _composite_gate(self, sig_items):
        """複合サイン: ①側 a∧b∧d∧f、②側（鏡像）a2∧c2∧d2∧f2。

        バックテストで「3個点灯」の①確認が候補日の96-97%で
        発生し選別が効いていなかったため、同時成立を
        「入ってよい」ゲートとして分離する。2026-12-14監査を受け、
        b の参照窓を直近15分に直し、f（高値から−0.3%）を明示条件に
        加えた4条件にした。先物の垂れ e は数え上げから外した。
        """
        lit = {s["key"]: bool(s["lit"]) for s in sig_items}
        mirror = {s["key"]: bool(s["lit"])
                  for s in self.mirror_signals()}
        peak = {"a": lit.get("a", False), "b": lit.get("b", False),
                "d": lit.get("d", False), "f": lit.get("f", False)}
        peak["complete"] = all(peak.values())
        valley = {"a": mirror.get("a2", False),
                  "b": mirror.get("c2", False),
                  "d": mirror.get("d2", False),
                  "f": mirror.get("f2", False)}
        valley["complete"] = all(valley.values())
        self.composite = dict(peak, mirror=valley)
        return self.composite

    def _composite_narration(self):
        """複合サイン成立をフェーズごとに一度だけ実況する。"""
        comp = self.composite
        if (self.state in ("①接近", "①確認") and comp["complete"]
                and not self._composite_narrated["peak"]):
            self._composite_narrated["peak"] = True
            self.composite_peak_time = self.clock.now()
            self.composite_peak_price = self.main.price
            self.narrate(
                "複合サイン成立。高値更新の失敗、出来高ピークアウト、"
                "VWAP割れ、高値から−0.3%が揃った。売り検討。")
            self._key_event(
                "composite_peak",
                f"{self.display_name}で複合サイン成立。売り検討。"
                "でも大きく入らないで。")
            self.announce(self._pick([
                "転換した。下げに入った。売りシグナル点灯。"
                "でも大きく入らないで。",
                "4条件が揃った。ここが売り検討の場面。"
                "でも大きく入らないで。",
            ]), "composite_peak")
        if (self.state in ("②接近", "②確認")
                and comp["mirror"]["complete"]
                and not self._composite_narrated["valley"]):
            self._composite_narrated["valley"] = True
            self.composite_valley_time = self.clock.now()
            self.composite_valley_price = self.main.price
            self.narrate(
                "複合サイン成立。安値更新の失敗、売り圧力の後退、"
                "VWAP回復、安値から+0.3%が揃った。利確＋買い検討。")
            self._key_event(
                "composite_valley",
                f"{self.display_name}で複合サイン成立（押し目）。"
                "利確＋買い検討。でも大きく入らないで。")
            self.announce(self._pick([
                "底打ちの4条件が揃った。利確＋買い検討の場面。"
                "でも大きく入らないで。",
                "売り尽くしが確認できた。ここが買い検討。"
                "でも大きく入らないで。",
            ]), "composite_valley")

    def evaluate(self):
        cfg = self.config
        m = self.main
        minutes = self.clock.minutes_since_open()
        sig_items, aux = self.signals()
        # 先物の垂れ e は参考表示のみで数えない（2026-12-14監査）
        lit = sum(1 for s in sig_items
                  if s["lit"] and s.get("counted", True))
        if lit > self.max_signal_lit:
            self.max_signal_lit = lit
        price = m.price
        self._composite_gate(sig_items)
        self._pattern_tick(minutes)
        self._sample_signal_series(sig_items, aux, minutes)
        self._update_divergence(minutes)
        # 「終了」は引け（15:30）だけ。シナリオ想定時間帯の経過や
        # ③不発で監視を止めない（2026-12-15、11:00で突然「終了」）。
        if (minutes >= MARKET_CLOSE_MIN
                and self.state not in ("終了", "見送り")):
            self.set_state(
                "終了", "引け。監視終了。持ち越し禁止、手仕舞い確認。")
        if (minutes > cfg["endMin"] and not self._window_end_noticed
                and self.state not in ("終了", "見送り")):
            self._window_end_noticed = True
            self.scenario_window_ended = True
            end_hh = 9 + int(cfg["endMin"]) // 60
            end_mm = int(cfg["endMin"]) % 60
            self.narrate(
                f"シナリオ想定時間帯（〜{end_hh}:{end_mm:02d}）を過ぎた。"
                "監視は引け15:30まで続ける。"
                "持ち越し禁止、手仕舞い確認。")
            if self.is_active_fn():
                self.announce(
                    "シナリオの想定時間帯は過ぎた。でも監視は"
                    "引けまで続ける。持ち越し禁止、手仕舞い確認。",
                    "window_end")
        if price is None or self.state in ("シナリオ崩れ", "終了", "見送り"):
            self.mountain = {"peak": False, "valley": False}
            return sig_items, aux
        if (self.state in ("待機", "①接近", "①確認")
                and price > cfg["stopLine"]
                and aux["ref_peak_vol"] > 0
                and aux["vol60"] > 0.5 * aux["ref_peak_vol"]):
            self.set_state(
                "シナリオ崩れ",
                f"{cfg['stopLine']}円を出来高を伴って突破。"
                "売り向かい局面ではない。")
            return sig_items, aux
        if self.state == "待機":
            if price >= cfg["peak1Low"]:
                self.set_state(
                    "①接近",
                    f"{price:,.0f}円、①ゾーン"
                    f"（{cfg['peak1Low']}–{cfg['peak1High']}円）入り。")
            elif minutes > cfg["peak1ByMin"] + 15:
                self.set_state("シナリオ崩れ",
                               "想定時刻を過ぎても①ゾーンに入らない。①不発。")
        elif self.state == "①接近":
            if lit != self._last_signal_count:
                self._last_signal_count = lit
                self.narrate(f"転換シグナル {lit}/5 点灯（先物は参考）。")
            if lit >= 3:
                self.peak1_actual = m.high
                self.peak1_time = m.high_time
                self.confirm1_time = self.clock.now()
                if self.composite["complete"]:
                    detail = (
                        f"高値{m.high:,.0f}円から転換シグナル{lit}個、"
                        "複合サインも成立。売り検討。"
                        f"損切りは{cfg['stopLine']}円超え。")
                else:
                    detail = (
                        "①確認（弱）。複合サインは未成立。まだ入らない。"
                        f"高値{m.high:,.0f}円から転換シグナル{lit}個だが、"
                        "高値更新の失敗・出来高ピークアウト・VWAP割れ・"
                        "高値から−0.3%の4条件が揃うまで待つ。"
                        f"損切りは{cfg['stopLine']}円超え。")
                self.set_state("①確認", detail)
                if not self.composite["complete"]:
                    self.announce(
                        "①確認（弱）。まだ入らない。"
                        "4条件が揃うまで待つ。", "weak_peak")
        elif self.state == "①確認":
            if price <= cfg["dipHigh"] + 10:
                self.phase_low = price
                self.phase_low_time = self.clock.now()
                self.set_state(
                    "②接近",
                    f"{price:,.0f}円、押し目ゾーン"
                    f"（{cfg['dipLow']}–{cfg['dipHigh']}円）接近。")
        elif self.state == "②接近":
            mirror = self.mirror_signals()
            mlit = sum(1 for s in mirror if s["lit"])
            if mlit >= 2 and price <= cfg["dipHigh"] + 5:
                self.dip_actual = self.phase_low or m.low
                self.dip_time = self.phase_low_time or m.low_time
                self.confirm2_time = self.clock.now()
                if self.composite["mirror"]["complete"]:
                    detail = (
                        f"安値{(self.phase_low or m.low):,.0f}円、"
                        f"売り尽くしシグナル{mlit}個、"
                        "複合サインも成立。利確＋買い検討。")
                else:
                    detail = (
                        "②確認（弱）。複合サインは未成立。まだ入らない。"
                        f"安値{(self.phase_low or m.low):,.0f}円、"
                        f"売り尽くしシグナル{mlit}個だが、"
                        "安値更新の失敗・売り圧力の後退・VWAP回復・"
                        "安値から+0.3%の4条件が揃うまで待つ。")
                self.set_state("②確認", detail)
                if not self.composite["mirror"]["complete"]:
                    self.announce(
                        "②確認（弱）。まだ入らない。"
                        "4条件が揃うまで待つ。", "weak_valley")
            elif minutes > cfg["peak2ByMin"] + 15:
                self.set_state("シナリオ崩れ",
                               "押し目が深すぎる／長すぎる。③想定を外れた。")
        elif self.state == "②確認":
            if price >= cfg["peak2Low"] - 5:
                self.phase_high = price
                self.phase_high_time = self.clock.now()
                self.set_state(
                    "③接近",
                    f"{price:,.0f}円、③ゾーン"
                    f"（{cfg['peak2Low']}–{cfg['peak2High']}円）接近。"
                    "③は①より一段低い高値が鏡像の含意。")
            elif (minutes > cfg["peak2ByMin"] + 15
                    and not self._peak2_timeout_noticed):
                # ③不発でも「終了」にはしない。監視は引けまで続く。
                self._peak2_timeout_noticed = True
                self.narrate(
                    "③が来ないまま想定時刻を過ぎた。"
                    "シナリオは想定外。監視は引けまで続ける。")
        elif self.state == "③接近":
            if lit != self._last_signal_count:
                self._last_signal_count = lit
                self.narrate(f"転換シグナル {lit}/5 点灯（先物は参考）。")
            if price >= cfg["peak2Low"] and lit >= 3:
                self.peak2_actual = self.phase_high
                self.peak2_time = self.phase_high_time
                self.confirm3_time = self.clock.now()
                self.set_state(
                    "③確認",
                    f"③高値{self.phase_high:,.0f}円付近で"
                    f"転換シグナル{lit}個。利確検討。")
        elif self.state == "③確認":
            if (self.phase_high and price <= self.phase_high - 15
                    and not self.scenario_done):
                # シナリオ完了でも画面を「終了」に倒さない。
                # 監視と実況は引けまで続ける。
                self.scenario_done = True
                self.narrate(
                    "③から垂れた。シナリオ完了。監視は引けまで続ける。"
                    "持ち越し禁止、手仕舞い確認。")
        self._composite_narration()
        if self.state not in ("シナリオ崩れ", "終了"):
            self._mountain_check(sig_items)
        else:
            self.mountain = {"peak": False, "valley": False}
        return sig_items, aux

    def _sample_signal_series(self, sig_items, aux, minutes):
        """約定方向を含むシグナル時系列を15秒間隔で記録する。

        約定方向 c は歴史データで再構成できず未検証のため、
        実地の記録を貯めて後から監査できるようにする。
        """
        if (self.main.price is None or minutes < 0
                or minutes > MARKET_CLOSE_MIN):
            return
        now = self.clock.now()
        if (self._last_signal_sample is not None
                and (now - self._last_signal_sample).total_seconds() < 15):
            return
        self._last_signal_sample = now
        buy_ratio = aux.get("buy_ratio")
        self.signal_series.append({
            "time": now.isoformat(),
            "minutes": round(minutes, 2),
            "state": self.state,
            "price": self.main.price,
            "high": self.main.high,
            "low": self.main.low,
            "vwap": round(self.main.vwap, 1) if self.main.vwap else None,
            "buy_ratio": (round(buy_ratio, 4)
                          if buy_ratio is not None else None),
            "vol60": aux.get("vol60"),
            "ref_peak_vol": aux.get("ref_peak_vol"),
            "drawdown_pct": (round(aux["drawdown_pct"], 3)
                             if aux.get("drawdown_pct") is not None
                             else None),
            "fut_dd": (round(aux["fut_dd"], 3)
                       if aux.get("fut_dd") is not None else None),
            "signals": {s["key"]: bool(s["lit"]) for s in sig_items},
            "mirror_signals": {s["key"]: bool(s["lit"])
                               for s in self.mirror_signals()},
            "composite": dict(self.composite),
            "pattern_top": (self.pattern_fit or {}).get("top"),
            "pattern_none_pct": (self.pattern_fit or {}).get("nonePct"),
            "pattern_e_warning": (self.pattern_fit or {}).get("eWarning"),
        })

    def candidate_payload(self, active=True):
        sig_items, aux = self.evaluate()
        if active:
            # フル実況は表示中銘柄のみ。他銘柄は重要イベントだけ
            self._announcer_tick(aux)
        cfg = self.config
        m, p, f = self.main, self.peer, self.futures
        minutes = self.clock.minutes_since_open()
        scenario_path = self.scenario_path_points()
        return {
            "badge": self.badge,
            "sim": self.sim,
            "clock": self.clock.now().strftime("%H:%M:%S"),
            "minutesSinceOpen": round(minutes, 1),
            "state": self.state,
            "rank": self.meta.get("rank", 0),
            "factorJa": self.meta.get("factor_ja"),
            "alert": bool(self.state == "①確認"
                          or (self.composite.get("complete")
                              and self.state in ("①接近", "①確認"))
                          or (self.composite.get("mirror", {})
                              .get("complete")
                              and self.state in ("②接近", "②確認"))),
            "broken": self.state == "シナリオ崩れ",
            "config": cfg,
            "main": {
                "symbol": m.symbol,
                "name": symbol_name(
                    m.symbol, (self.scenario or {}).get("symbol_name")),
                "price": m.price,
                "bid": m.bid, "ask": m.ask,
                "high": m.high, "low": m.low,
                "vwap": round(m.vwap, 1) if m.vwap else None,
                "prevClose": (self.scenario or {}).get("prev_close"),
                "changePct": (
                    round((m.price / ((self.scenario or {})
                                      .get("prev_close")
                                      or m.open_price) - 1) * 100, 2)
                    if m.price and ((self.scenario or {})
                                    .get("prev_close")
                                    or m.open_price) else None),
                "buyRatio": (round(aux["buy_ratio"] * 100)
                             if aux["buy_ratio"] is not None else None),
                "vol60": aux["vol60"],
                "peakMinuteVol": aux["ref_peak_vol"],
                "refPeakMinuteVol": aux["ref_peak_vol"],
                "secsSinceHigh": int(aux["secs_since_high"]),
            },
            "peer": {
                "symbol": p.symbol,
                "name": symbol_name(
                    p.symbol, (self.scenario or {}).get("peer_name")),
                "price": p.price, "high": p.high,
                "changePct": (round((p.price / p.open_price - 1) * 100, 2)
                              if p.price and p.open_price else None),
            },
            "futures": ({
                "price": f.price, "high": f.high,
                "drawdownPct": (round(aux["fut_dd"], 2)
                                if aux["fut_dd"] is not None else None),
            } if self.futures_available else None),
            "signals": sig_items,
            "mirrorSignals": self.mirror_signals(),
            "narration": self.narration[-80:],
            "chart": m.chart,
            "bars": [m.bars[k] for k in sorted(m.bars)],
            "announcer": {
                "latest": self.latest_announcer,
                "lines": self.announcer_lines[-40:],
            },
            "transitions": [
                {"minutes": round(
                    (datetime.datetime.fromisoformat(t["time"])
                     - self.clock.now().replace(
                         hour=9, minute=0, second=0,
                         microsecond=0)).total_seconds() / 60.0, 2),
                 "state": t["state"], "price": t["price"]}
                for t in self.transitions],
            "scenarioPath": scenario_path,
            "markers": {
                "peak1": self.peak1_actual, "dip": self.dip_actual,
                "peak2": self.peak2_actual,
            },
            "scenario": scenario_summary(self.scenario),
            "zoneShift": self.zone_shift,
            "zoneShifted": self.zone_shifted,
            "zonesPct": self.zones_pct,
            "zonesRelative": bool(self.zones_pct),
            "zonesAnchored": self.zones_anchored,
            "patternFit": self.pattern_fit,
            "scenarioWindowEnded": self.scenario_window_ended,
            "scenarioDone": self.scenario_done,
            "mountain": self.mountain,
            "divergence": self.divergence,
            "composite": self.composite,
        }

    def apply_scenario(self, scn):
        """朝のシナリオを取り込んで設定へ反映する。

        ゾーンは2形式: 絶対水準 zones（円）と相対 zones_pct（寄り付き比%）。
        zones_pct があればそちらを優先し、寄り付き確定時に円水準へ
        換算する（ギャップの読みが外れても山の位置関係が保たれる）。
        寄り付き前の表示用に、想定寄り付きで暫定換算しておく。
        """
        self.scenario = scn
        z = scn.get("zones", {}) or {}
        zp = scn.get("zones_pct")
        self.zones_pct = zp if isinstance(zp, dict) and zp else None
        tw = scn.get("time_windows", {})
        def zone(name):
            v = z.get(name)
            return v if isinstance(v, (list, tuple)) and len(v) == 2 else None
        p1, dip, p2 = zone("peak1"), zone("dip"), zone("peak2")
        updates = {
            "symbol": scn.get("symbol"),
            "peerSymbol": scn.get("peer_symbol"),
            "openZone": z.get("open"),
            "peak1Low": p1[0] if p1 else None,
            "peak1High": p1[1] if p1 else None,
            "dipLow": dip[0] if dip else None,
            "dipHigh": dip[1] if dip else None,
            "peak2Low": p2[0] if p2 else None,
            "peak2High": p2[1] if p2 else None,
            "stopLine": z.get("stop"),
            "peak1ByMin": tw.get("peak1_by_min"),
            "peak2ByMin": tw.get("peak2_by_min"),
            "endMin": tw.get("end_min"),
            "shares": scn.get("shares_guide"),
            "lossLimit": scn.get("loss_limit"),
        }
        for k, v in updates.items():
            if v is not None and k in self.config:
                self.config[k] = v
        if self.zones_pct:
            # 暫定換算の基準: 想定寄り付き > 前日終値×(1+想定ギャップ%)
            # > 前日終値。確定換算は寄り付き実績で上書きする。
            prev = scn.get("prev_close")
            base = z.get("open")
            if not base and prev:
                base = prev * (1 + self.zones_pct.get(
                    "open_gap_pct", 0) / 100.0)
            base = base or self.config["openZone"]
            self.config["openZone"] = round(base)

            def prov(name):
                v = self.zones_pct.get(name)
                if isinstance(v, (list, tuple)) and len(v) == 2:
                    return (round(base * (1 + v[0] / 100.0)),
                            round(base * (1 + v[1] / 100.0)))
                return None, None

            (self.config["peak1Low"],
             self.config["peak1High"]) = prov("peak1")
            (self.config["dipLow"],
             self.config["dipHigh"]) = prov("dip")
            (self.config["peak2Low"],
             self.config["peak2High"]) = prov("peak2")
            if self.zones_pct.get("stop") is not None:
                self.config["stopLine"] = round(
                    base * (1 + self.zones_pct["stop"] / 100.0))
        self._base_config = dict(self.config)
        self.reset_session()
        mat = scn.get("material", {})
        if scn.get("judgement") == "見送る日":
            self.set_state("見送り", "本日は材料なし。トレードを控える日。")
            self.narrate(
                f"本日のシナリオを取り込んだ：見送る日"
                f"（材料スコア{mat.get('score', '-')}）。"
                f"{mat.get('summary_ja', '')}")
        else:
            if self.zones_pct:
                zp = self.zones_pct

                def pct_pair(name):
                    v = zp.get(name)
                    if isinstance(v, (list, tuple)) and len(v) == 2:
                        return f"{v[0]:+.1f}〜{v[1]:+.1f}%"
                    return "-"

                zone_text = (
                    f"ゾーンは寄り付き比%指定 "
                    f"①{pct_pair('peak1')} ②{pct_pair('dip')} "
                    f"③{pct_pair('peak2')} "
                    f"損切り{zp.get('stop', 0):+.1f}%超え。"
                    "寄り付き確定後に円水準へ換算する。")
            else:
                zone_text = (
                    f"①{self.config['peak1Low']}–{self.config['peak1High']}円 "
                    f"②{self.config['dipLow']}–{self.config['dipHigh']}円 "
                    f"③{self.config['peak2Low']}–{self.config['peak2High']}円 "
                    f"損切り{self.config['stopLine']}円超え")
            self.narrate(
                f"本日のシナリオを取り込んだ：{scn.get('judgement', '')} "
                f"{scn.get('pattern_label', '')} "
                f"{self.config['symbol']}"
                f"{symbol_name(self.config['symbol'], scn.get('symbol_name')) or ''} "
                f"{zone_text}"
                f"（材料スコア{mat.get('score', '-')}）。")
            if scn.get("invalidation_ja"):
                self.narrate(f"無効化条件：{scn['invalidation_ja']}")

    def record_dict(self):
        """銘柄分の答え合わせ記録（統括が束ねて保存する）。"""
        m = self.main
        def iso(t):
            return t.isoformat() if t else None
        def lag(confirm, actual):
            if confirm and actual:
                return round((confirm - actual).total_seconds())
            return None
        record = {
            "date": self.clock.now().strftime("%Y-%m-%d"),
            "sim": self.sim,
            "scenario": self.scenario,
            "final_state": self.state,
            "session": {
                "symbol": m.symbol, "open": m.open_price,
                "high": m.high, "high_time": iso(m.high_time),
                "low": m.low, "low_time": iso(m.low_time),
                "vwap": round(m.vwap, 1) if m.vwap else None,
            },
            "actuals": {
                "peak1": self.peak1_actual,
                "peak1_time": iso(self.peak1_time),
                "dip": self.dip_actual, "dip_time": iso(self.dip_time),
                "peak2": self.peak2_actual,
                "peak2_time": iso(self.peak2_time),
            },
            "judgement_lag_sec": {
                "peak1": lag(self.confirm1_time, self.peak1_time),
                "dip": lag(self.confirm2_time, self.dip_time),
                "peak2": lag(self.confirm3_time, self.peak2_time),
            },
            "max_signal_lit": self.max_signal_lit,
            "signal_series": self.signal_series,
            "pattern_series": self.pattern_series,
            "pattern_fit_final": self.pattern_fit,
            "zones_pct": self.zones_pct,
            "zones_anchored": self.zones_anchored,
            "zone_shift": self.zone_shift,
            "composite": {
                "peak": {"time": iso(self.composite_peak_time),
                         "price": self.composite_peak_price},
                "valley": {"time": iso(self.composite_valley_time),
                           "price": self.composite_valley_price},
            },
            "transitions": self.transitions,
            "narration": self.narration,
            "announcer_lines": self.announcer_lines,
            "rank": self.meta.get("rank", 0),
            "factor_ja": self.meta.get("factor_ja"),
            "symbol": self.config["symbol"],
            "name": self.display_name,
        }
        return record

    def apply_config(self, new_cfg):
        for k, v in new_cfg.items():
            if k in self.config and v is not None:
                self.config[k] = v
        # 手動設定は絶対水準。相対ゾーンの換算で上書きしない
        self.zones_pct = None
        self._base_config = dict(self.config)
        self.reset_session()
        self.narration = []
        self.narrate("設定を更新し、セッションをリセットした。")


def candidate_scenarios(scn):
    """scenario.json v2 の candidates を銘柄ごとのシナリオへ展開する。

    candidates が無ければ従来形式（トップレベル単一銘柄）から合成する。
    順位は配列順で、先頭が主役。最大3候補。
    """
    raw = scn.get("candidates")
    if not isinstance(raw, list) or not raw:
        raw = [{
            "symbol": scn.get("symbol"),
            "symbol_name": scn.get("symbol_name"),
            "peer": scn.get("peer_symbol"),
            "peer_name": scn.get("peer_name"),
            "pattern": scn.get("pattern"),
            "zones": scn.get("zones"),
            "zones_pct": scn.get("zones_pct"),
            "shares_guide": scn.get("shares_guide"),
            "invalidation_ja": scn.get("invalidation_ja"),
            "notes_ja": scn.get("narration_notes_ja"),
            "factor_ja": scn.get("factor_ja"),
            "prev_close": scn.get("prev_close"),
        }]
    out = []
    for rank, cand in enumerate(raw[:3]):
        if not isinstance(cand, dict) or not cand.get("symbol"):
            continue
        merged = {
            "date": scn.get("date"),
            "judgement": scn.get("judgement"),
            "material": scn.get("material", {}),
            "loss_limit": scn.get("loss_limit"),
            "time_windows": cand.get("time_windows")
                            or scn.get("time_windows", {}),
            "pattern": cand.get("pattern") or scn.get("pattern"),
            "pattern_label": cand.get("pattern_label")
                             or scn.get("pattern_label"),
            "symbol": cand.get("symbol"),
            "symbol_name": cand.get("symbol_name"),
            "peer_symbol": cand.get("peer") or cand.get("peer_symbol"),
            "peer_name": cand.get("peer_name"),
            "zones": cand.get("zones") or {},
            # 相対ゾーンは候補ごとの指定のみ（トップレベル継承は
            # 従来形式の合成候補が zones_pct を持つ場合に限る）
            "zones_pct": cand.get("zones_pct"),
            "shares_guide": cand.get("shares_guide"),
            "invalidation_ja": cand.get("invalidation_ja"),
            "narration_notes_ja": cand.get("notes_ja")
                                  or cand.get("narration_notes_ja"),
            "prev_close": cand.get("prev_close"),
            "factor_ja": cand.get("factor_ja"),
        }
        meta = {"rank": rank, "factor_ja": cand.get("factor_ja")}
        out.append((meta, merged))
    return out


def in_trading_session(minutes):
    """東証の取引時間内か（昼休み11:30–12:30を除く）。"""
    return (2 <= minutes < LUNCH_START_MIN
            or LUNCH_END_MIN + 2 <= minutes < MARKET_CLOSE_MIN)


def subscription_stale(entry, now, minutes):
    """購読が死んでいる（張り直すべき）か。

    取引時間内に tick-by-tick（約定・気配）が180秒以上来ていなければ
    死んでいる扱い。寄り付き直後・後場開始直後・張り直し直後は
    180秒の猶予を置く。再試行間隔は試行回数で延ばす（上限300秒）。
    2026-12-15、マツダ7261が無表示のまま放置された問題への対策。
    """
    if not entry or not in_trading_session(minutes):
        return False
    if entry.get("resubscribes", 0) >= MAX_RESUBSCRIBES:
        return False  # 上限到達。画面表示で知らせ、無限再試行しない
    last_tbt = entry.get("last_tbt_at")
    if last_tbt and (now - last_tbt).total_seconds() <= 180:
        return False
    segment_start_min = 0 if minutes < LUNCH_START_MIN else LUNCH_END_MIN
    segment_start = now.replace(hour=9, minute=0, second=0,
                                microsecond=0) + datetime.timedelta(
                                    minutes=segment_start_min)
    reference = max([t for t in (entry.get("subscribed_at"),
                                 segment_start) if t is not None])
    if (now - reference).total_seconds() <= 180:
        return False
    last_attempt = entry.get("last_attempt_at")
    if last_attempt:
        interval = min(120 * (2 ** min(entry.get("resubscribes", 0), 2)),
                       300)
        if (now - last_attempt).total_seconds() < interval:
            return False
    return True


def resubscribe_symbol(ib, contract, handler, md_handler=None):
    """1銘柄分の購読を張り直す（読み取り専用。発注系は呼ばない）。

    既存の market data / tick-by-tick を解除してから再購読し、
    handler を付け直す。解除APIの引数は ib_async の版で揺れるため、
    失敗しても再購読側は続行する。
    """
    try:
        ib.cancelMktData(contract)
    except Exception:
        pass
    for tick_type in ("AllLast", "BidAsk"):
        try:
            ib.cancelTickByTickData(contract, tick_type)
        except Exception:
            pass
    tickers = {"md": ib.reqMktData(contract, "", False, False),
               "tbt": {}}
    if md_handler is not None:
        tickers["md"].updateEvent += md_handler
    for tick_type in ("AllLast", "BidAsk"):
        t = ib.reqTickByTickData(contract, tick_type, 0, False)
        t.updateEvent += handler
        tickers["tbt"][tick_type] = t
    return tickers


class Monitor:
    """統括。候補（最大3銘柄）ごとに Engine を持ち、表示中銘柄の
    フル実況と、他銘柄の重要イベント通知を束ねる。"""

    def __init__(self, sim=False, speed=60.0):
        self.clock = Clock(sim=sim, speed=speed)
        self.sim = sim
        self.shared = SharedMarket()
        self.badge = "シミュレーション" if sim else "接続なし"
        self.scenario = None
        self.scenario_key = None
        self.narration = []        # 統括ログ（非表示銘柄の重要イベント等）
        self.key_events = []       # {time, symbol, name, kind, text}
        self.active_index = 0
        self.record_written = False
        self.bars_saved = False
        self.sub_version = 0       # IB購読集合の世代
        # 銘柄ごとの購読状態（画面表示と自動再購読の判断材料）
        self.subscriptions = {}
        self.ib_connected = False
        self.engines = [self._make_engine(0, {})]

    def _make_engine(self, rank, meta):
        meta = dict(meta, rank=rank)
        return Engine(
            sim=self.sim, clock=self.clock, shared=self.shared,
            sink=self._on_key_event, meta=meta,
            is_active_fn=lambda r=rank: self.active_index == r)

    @property
    def primary(self):
        return self.engines[0]

    @property
    def config(self):
        return self.primary.config

    @property
    def main(self):
        return self.primary.main

    @property
    def peer(self):
        return self.primary.peer

    @property
    def futures(self):
        return self.shared.futures

    @property
    def futures_available(self):
        return self.shared.futures_available

    @futures_available.setter
    def futures_available(self, v):
        self.shared.futures_available = v

    def narrate(self, text):
        t = self.clock.now().strftime("%H:%M:%S")
        self.narration.append(f"{t}　{text}")
        if len(self.narration) > 300:
            self.narration = self.narration[-300:]

    def _on_key_event(self, engine, kind, text):
        ev = {"time": self.clock.now().strftime("%H:%M:%S"),
              "symbol": engine.config["symbol"],
              "name": engine.display_name, "kind": kind, "text": text}
        self.key_events.append(ev)
        if len(self.key_events) > 200:
            self.key_events = self.key_events[-200:]
        # 表示中銘柄は自身のログで実況済み。他銘柄分だけ統括ログへ
        if not engine.is_active_fn():
            self.narrate(f"🎙 {text}")

    def set_active(self, index):
        if 0 <= index < len(self.engines):
            self.active_index = index

    def subscription_symbols(self):
        """IB購読対象（候補＋同業、重複除去）。"""
        syms = []
        for e in self.engines:
            for sym in (e.config["symbol"], e.config["peerSymbol"]):
                if sym and sym not in syms:
                    syms.append(sym)
        return syms

    # ── 購読状態（銘柄ごと。無表示の候補を放置しないため） ──────
    def _sub_entry(self, key, symbol=None, name=None):
        entry = self.subscriptions.get(key)
        if entry is None:
            entry = {"key": key, "symbol": symbol or key, "name": name,
                     "subscribed_at": None, "last_tbt_at": None,
                     "last_activity_at": None, "tick_count": 0,
                     "resubscribes": 0, "last_attempt_at": None,
                     "error": None}
            self.subscriptions[key] = entry
        if symbol:
            entry["symbol"] = symbol
        if name:
            entry["name"] = name
        return entry

    def note_subscribed(self, key, symbol=None, name=None):
        entry = self._sub_entry(key, symbol, name)
        entry["subscribed_at"] = self.clock.now()
        return entry

    def note_tick(self, key, kind="tbt"):
        entry = self._sub_entry(key)
        now = self.clock.now()
        entry["last_activity_at"] = now
        if kind == "tbt":
            entry["last_tbt_at"] = now
            entry["tick_count"] += 1
            entry["error"] = None

    def note_sub_error(self, key, message):
        entry = self._sub_entry(key)
        entry["error"] = str(message)[:200]

    def subscription_payload(self, key, symbol=None, name=None):
        entry = self._sub_entry(key, symbol, name)
        now = self.clock.now()
        minutes = self.clock.minutes_since_open()

        def ago(t):
            return (round((now - t).total_seconds())
                    if t is not None else None)

        tbt_ago = ago(entry["last_tbt_at"])
        act_ago = ago(entry["last_activity_at"])
        if self.sim:
            status = "sim"
            label = ("シミュレーション受信中" if act_ago is not None
                     else "シミュレーション待機")
        elif not self.ib_connected:
            status, label = "disconnected", "IB未接続"
        elif minutes < 0:
            status = "waiting"
            label = ("寄り付き前（購読済み）"
                     if entry["subscribed_at"] else "寄り付き前（未購読）")
        elif LUNCH_START_MIN <= minutes < LUNCH_END_MIN:
            status, label = "lunch", "昼休み"
        elif minutes >= MARKET_CLOSE_MIN:
            status, label = "closed", "引け後"
        elif tbt_ago is not None and tbt_ago <= 60:
            status, label = "receiving", "受信中"
        elif act_ago is not None and act_ago <= 60:
            status = "quote_only"
            label = "気配のみ（約定tickなし・再購読対象）"
        elif entry["resubscribes"] >= MAX_RESUBSCRIBES:
            status = "error"
            label = "データなし（再購読上限・要確認）"
        elif entry["error"] and entry["tick_count"] == 0:
            status = "error"
            label = f"データなし（{entry['error']}）"
        else:
            status, label = "no_data", "データなし（再購読待ち）"
        return {
            "symbol": entry["symbol"], "name": entry["name"],
            "status": status, "label": label,
            "lastTickAgoSec": tbt_ago,
            "lastActivityAgoSec": act_ago,
            "tickCount": entry["tick_count"],
            "resubscribes": entry["resubscribes"],
            "error": entry["error"],
        }

    def apply_scenario(self, scn):
        self.scenario = scn
        pairs = candidate_scenarios(scn)
        if not pairs:
            pairs = [({"rank": 0}, scn)]
        self.engines = [self._make_engine(rank, meta)
                        for rank, (meta, _m) in enumerate(pairs)]
        self.active_index = 0
        for engine, (_meta, merged) in zip(self.engines, pairs):
            engine.apply_scenario(merged)
        self.sub_version += 1
        if len(self.engines) > 1:
            names = "、".join(
                f"{i + 1}.{e.config['symbol']} {e.display_name}"
                + (f"（{e.meta['factor_ja']}）"
                   if e.meta.get("factor_ja") else "")
                for i, e in enumerate(self.engines))
            self.narrate(f"候補{len(self.engines)}銘柄を監視する：{names}。"
                         "主役は寄り付きの動きで決まる。")

    def apply_config(self, new_cfg):
        self.primary.apply_config(new_cfg)
        self.sub_version += 1

    def payload(self):
        cands = [e.candidate_payload(active=(i == self.active_index))
                 for i, e in enumerate(self.engines)]
        for cand, engine in zip(cands, self.engines):
            cand["subscription"] = self.subscription_payload(
                engine.config["symbol"], engine.config["symbol"],
                engine.display_name)
            peer_sym = engine.config.get("peerSymbol")
            cand["peerSubscription"] = (
                self.subscription_payload(peer_sym, peer_sym)
                if peer_sym else None)
        # トップレベルは主役候補（従来形式の互換）＋統括情報
        top = dict(cands[0])
        top["badge"] = self.badge
        top["version"] = APP_VERSION
        top["selfUpdate"] = dict(SELF_UPDATE)
        top["ibConnected"] = self.ib_connected
        top["subscriptions"] = [
            self.subscription_payload(key)
            for key in self.subscriptions]
        top["scenario"] = scenario_summary(self.scenario)
        top["candidates"] = cands
        top["activeIndex"] = self.active_index
        top["keyEvents"] = self.key_events[-40:]
        return top

    def write_record(self):
        """答え合わせ記録（銘柄別）を records/YYYY-MM-DD.json に保存。"""
        if self.record_written:
            return None
        primary = self.primary.record_dict()
        record = dict(primary)
        record["scenario"] = self.scenario
        record["candidates"] = [e.record_dict() for e in self.engines]
        record["key_events"] = self.key_events
        record["global_narration"] = self.narration
        try:
            os.makedirs(RECORDS_DIR, exist_ok=True)
            path = os.path.join(
                RECORDS_DIR,
                self.clock.now().strftime("%Y-%m-%d") + ".json")
            with open(path, "w", encoding="utf-8") as fh:
                json.dump(record, fh, ensure_ascii=False, indent=2)
            self.record_written = True
            return path
        except OSError as e:
            print(f"記録の保存に失敗: {e}")
            return None



def scenario_summary(scn):
    if not scn:
        return None
    mat = scn.get("material", {})
    return {
        "date": scn.get("date"),
        "judgement": scn.get("judgement"),
        "pattern": scn.get("pattern"),
        "patternLabel": scn.get("pattern_label"),
        "symbol": scn.get("symbol"),
        "symbolName": symbol_name(scn.get("symbol"),
                                  scn.get("symbol_name")),
        "peerSymbol": scn.get("peer_symbol"),
        "peerName": symbol_name(scn.get("peer_symbol"),
                                scn.get("peer_name")),
        "material": {
            "soxPct": mat.get("sox_pct"),
            "nasdaqPct": mat.get("nasdaq_pct"),
            "cmeGapPct": mat.get("cme_gap_pct"),
            "score": mat.get("score"),
            "summaryJa": mat.get("summary_ja"),
            "expectedRangeYen": mat.get("expected_range_yen"),
        },
        "sharesGuide": scn.get("shares_guide"),
        "lossLimit": scn.get("loss_limit"),
        "factorJa": scn.get("factor_ja"),
        "candidates": [
            {"symbol": m.get("symbol"),
             "symbolName": symbol_name(m.get("symbol"),
                                       m.get("symbol_name")),
             "factorJa": m.get("factor_ja"),
             "sharesGuide": m.get("shares_guide"),
             "invalidationJa": m.get("invalidation_ja")}
            for _meta, m in candidate_scenarios(scn)],
        "invalidationJa": scn.get("invalidation_ja"),
        "narrationNotesJa": scn.get("narration_notes_ja"),
    }


def fetch_scenario():
    """scenario.json を取得する。失敗したら None（落とさない）。"""
    url = SCENARIO_URL
    try:
        if url.startswith("file://"):
            with open(url[7:], encoding="utf-8") as fh:
                return json.load(fh)
        sep = "&" if "?" in url else "?"
        req = urllib.request.Request(
            f"{url}{sep}t={int(time.time())}",
            headers={"Cache-Control": "no-cache",
                     "User-Agent": "daytrade-monitor"})
        with urllib.request.urlopen(req, timeout=5) as resp:
            return json.loads(resp.read().decode("utf-8"))
    except Exception as e:
        print(f"シナリオ取得失敗: {e}")
        return None


def load_local_scenario():
    """ネットワーク不通時の fallback: 同梱 scenario.json を読む。"""
    try:
        with open(os.path.join(BASE_DIR, "scenario.json"),
                  encoding="utf-8") as fh:
            return json.load(fh)
    except Exception:
        return None


async def scenario_task(monitor):
    """当日のシナリオを取り込む。

    起動時＋08:00–09:30の間60秒ごと。取得失敗（ネットワーク不通等）は
    20秒間隔で再試行し続け、復旧したら自動で取り込む。未取得の間は
    窓の外でも試行を続ける。取得できない間は同梱 scenario.json が
    本日分ならそれを暫定適用する。
    """
    warned = False
    while True:
        now = monitor.clock.now()
        in_window = (datetime.time(8, 0) <= now.time()
                     <= datetime.time(9, 30))
        sleep_sec = 60
        if monitor.sim or in_window or monitor.scenario is None:
            scn = await asyncio.to_thread(fetch_scenario)
            if not scn and monitor.scenario is None:
                scn = load_local_scenario()
                if scn:
                    print("配信シナリオ取得失敗。"
                          "同梱 scenario.json を暫定使用する。")
            if scn:
                today = now.strftime("%Y-%m-%d")
                key = json.dumps(scn, sort_keys=True, ensure_ascii=False)
                if scn.get("date") == today or monitor.sim:
                    if key != monitor.scenario_key:
                        monitor.scenario_key = key
                        monitor.apply_scenario(scn)
                        if monitor.sim:
                            monitor.clock.start_sim()
                    warned = False
                elif not warned:
                    warned = True
                    monitor.narrate(
                        f"配信シナリオは{scn.get('date')}分で本日分ではない。"
                        "朝の判定の到着を待つ。")
            else:
                # ネットワーク不通の可能性。短い間隔で再試行し続ける
                sleep_sec = 20
                if not warned and not monitor.sim:
                    warned = True
                    monitor.narrate(
                        "シナリオを取得できない。接続の復旧を待ちつつ"
                        "20秒ごとに再試行する。")
        if monitor.sim and monitor.scenario is not None:
            return
        await asyncio.sleep(sleep_sec)


def _chmod_commands():
    """*.command の実行権限を自己修復する（pull有無・成否によらず）。"""
    for name in os.listdir(BASE_DIR):
        if name.endswith(".command"):
            try:
                os.chmod(os.path.join(BASE_DIR, name), 0o755)
            except OSError:
                pass


def self_update():
    """.git があれば git pull --ff-only で自己更新する（最大10秒）。"""
    _chmod_commands()
    if not os.path.isdir(os.path.join(BASE_DIR, ".git")):
        SELF_UPDATE.update(status="対象外", detail=".git なし")
        return
    try:
        env = dict(os.environ, GIT_TERMINAL_PROMPT="0")
        r = subprocess.run(
            ["git", "-C", BASE_DIR,
             "-c", "http.lowSpeedLimit=1000",
             "-c", "http.lowSpeedTime=5",
             "pull", "--ff-only"],
            capture_output=True, text=True, timeout=15, env=env)
        detail = (r.stdout or r.stderr).strip()[:200]
        print("自己更新:", detail)
        if r.returncode == 0:
            SELF_UPDATE.update(status="成功", detail=detail)
        else:
            # 失敗を握り潰さない。ログ＋画面の隅に小さく出す
            # （2026-12-15、取得失敗に気づかず古い画面が出た）
            SELF_UPDATE.update(status="失敗", detail=detail)
            print(f"自己更新に失敗（古い版で起動する）: {detail}",
                  flush=True)
    except Exception as e:
        SELF_UPDATE.update(status="失敗", detail=str(e)[:200])
        print(f"自己更新をスキップ: {e}", flush=True)
    finally:
        # git pull で .command の実行権限が落ちても自己修復する
        _chmod_commands()


SIM_PATH = [
    (0, 1450), (2, 1462), (5, 1472), (7, 1475), (9, 1468), (12, 1458),
    (16, 1449), (20, 1445), (24, 1452), (30, 1460), (40, 1466),
    (50, 1470), (55, 1470), (60, 1462), (75, 1452), (90, 1446),
]


def interp(path, x):
    if x <= path[0][0]:
        return path[0][1]
    for (x0, y0), (x1, y1) in zip(path, path[1:]):
        if x0 <= x <= x1:
            return y0 + (y1 - y0) * (x - x0) / (x1 - x0)
    return path[-1][1]


async def sim_task(monitor):
    # シナリオ取り込み前に寄り付き再錨が走らないよう待つ（最大5秒）
    for _ in range(50):
        if monitor.scenario is not None:
            break
        await asyncio.sleep(0.1)
    monitor.clock.start_sim()
    monitor.narrate(
        f"シミュレーション開始。候補{len(monitor.engines)}銘柄の"
        "鏡像シナリオを再生する。")
    # 候補ごとの位相（分）・振幅・型。2番目は遅れて浅く、
    # 3番目は損切りを上抜けてシナリオ崩れになる想定
    variants = [(0.0, 1.0, "mirror"), (7.0, 0.75, "mirror"),
                (-2.0, 1.0, "break")]
    rngs = {}
    peer_bases = {}
    fut_base = 58640.0
    fut_rng = random.Random(225)
    while True:
        minutes = monitor.clock.minutes_since_open()
        if minutes > MARKET_CLOSE_MIN:
            await asyncio.sleep(1.0)
            continue
        rel_main = 0.0
        for idx, engine in enumerate(monitor.engines):
            cfg = engine.config
            rng = rngs.setdefault(idx, random.Random(5802 + idx * 137))
            phase, amp, kind = variants[min(idx, len(variants) - 1)]
            open_p = cfg["openZone"] or 1450
            peak_mid = (cfg["peak1Low"] + cfg["peak1High"]) / 2
            scale = max(peak_mid - open_p, 1.0) * amp
            t = max(0.0, minutes - phase)
            # SIM_PATH を寄り付き=0、①山=1 に正規化して銘柄ごとに伸縮
            base = open_p + (interp(SIM_PATH, t) - 1450) / 25.0 * scale
            if kind == "break" and minutes > 6:
                base += (minutes - 6) * scale * 0.16
            slope = ((interp(SIM_PATH, t + 1) - 1450) / 25.0 * scale
                     - (base - open_p))
            if kind == "break" and minutes > 6:
                slope = abs(slope) + scale * 0.16
            if kind == "break" and minutes > 6:
                vol_factor = 2.2  # 出来高を伴う上抜け＝シナリオ崩れ
            elif t < 10:
                vol_factor = 1.6
            elif 16 < t < 26:
                vol_factor = 0.55
            else:
                vol_factor = 1.0
            tick = 0.5 if open_p < 3000 else 1.0
            for _ in range(rng.randint(1, 4)):
                noise = rng.gauss(0, scale * 0.045)
                price = round((base + noise) / tick) * tick
                if slope > scale * 0.012:
                    buy_prob = 0.68
                elif slope < -scale * 0.012:
                    buy_prob = 0.32
                else:
                    buy_prob = 0.5
                is_buy = rng.random() < buy_prob
                engine.main.on_quote(price - tick, price + tick)
                trade_price = price + tick if is_buy else price - tick
                size = int(rng.lognormvariate(6.2, 0.7) * vol_factor)
                engine.on_main_trade(trade_price, size)
            rel = (base - open_p) / open_p
            if idx == 0:
                rel_main = rel
            peer_base = peer_bases.setdefault(
                idx, round(open_p * (1.62 if idx == 0 else 0.94)))
            peer_price = round(peer_base * (1 + rel * 1.15)
                               + rng.gauss(0, peer_base * 0.001))
            engine.peer.on_quote(peer_price - 1, peer_price + 1)
            engine.peer.on_trade(monitor.clock.now(), minutes, peer_price,
                                 rng.randint(100, 900))
            if engine.config["symbol"] not in monitor.subscriptions:
                monitor.note_subscribed(engine.config["symbol"],
                                        engine.config["symbol"],
                                        engine.display_name)
            monitor.note_tick(engine.config["symbol"], "tbt")
            if engine.config.get("peerSymbol"):
                monitor.note_tick(engine.config["peerSymbol"], "tbt")
        fut_price = round(
            (fut_base * (1 + rel_main * 0.45)
             + fut_rng.gauss(0, 12)) / 5) * 5
        monitor.futures_available = True
        monitor.futures.on_quote(fut_price - 5, fut_price + 5)
        monitor.futures.on_trade(monitor.clock.now(), minutes, fut_price,
                                 fut_rng.randint(1, 20))
        await asyncio.sleep(0.1)


async def ib_task(monitor):
    """IB Gateway へ読み取り専用で接続し、気配・約定を流し込む。発注はしない。"""
    try:
        import asyncio as _asyncio
        try:
            _asyncio.get_event_loop()
        except RuntimeError:
            _asyncio.set_event_loop(_asyncio.new_event_loop())
        try:
            from ib_async import IB, Stock, Future
        except ImportError:
            from ib_insync import IB, Stock, Future
    except ImportError:
        monitor.badge = "ib_async未導入"
        monitor.narrate(
            "ib_async が入っていない。"
            "pip install -r requirements.txt を実行してほしい。")
        return
    ports = [4001, 7497, 4002, 7496]
    backoff = 5  # 再接続間隔（秒）。失敗のたびに倍化、上限30秒
    last_warn = 0.0
    while True:
        ib = IB()
        connected = False
        for port in ports:
            try:
                await ib.connectAsync("127.0.0.1", port,
                                      clientId=78, timeout=5, readonly=True)
                connected = True
                backoff = 5
                monitor.narrate(
                    f"IB Gateway に接続した（ポート{port}、読み取り専用）。")
                break
            except Exception:
                try:
                    ib.disconnect()
                except Exception:
                    pass
        if not connected:
            monitor.ib_connected = False
            monitor.badge = "接続なし"
            # 実況が再試行メッセージで埋まらないよう警告は5分に1回まで
            if time.monotonic() - last_warn >= 300:
                last_warn = time.monotonic()
                monitor.narrate(
                    "IB Gateway に接続できない。"
                    "ネットワークとGateway起動を確認しつつ再試行を続ける。")
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, 30)
            continue
        try:
            ib.reqMarketDataType(1)
            monitor.ib_connected = True
            sub_version = monitor.sub_version
            contracts = {}
            # 1銘柄の解決失敗で全候補を巻き添えにしない。失敗した銘柄は
            # 購読状態にエラーを残し、ウォッチドッグが張り直しを試みる。
            for sym in monitor.subscription_symbols():
                monitor._sub_entry(sym, sym, symbol_name(sym))
                try:
                    c = Stock(sym, "TSEJ", "JPY")
                    await ib.qualifyContractsAsync(c)
                    if not getattr(c, "conId", None):
                        raise RuntimeError("契約を解決できなかった")
                    contracts[sym] = c
                except Exception as e:
                    monitor.note_sub_error(sym, f"契約解決失敗: {e}")
                    monitor.narrate(
                        f"{sym} {symbol_name(sym) or ''} の契約解決に"
                        f"失敗した（{e}）。他銘柄は継続し、"
                        "この銘柄は自動で再試行する。")
            # IB側の購読エラー（上限・権限など）を銘柄ごとに記録する。
            # 無表示の原因が画面とログに残るようにするため。
            seen_errors = set()

            def on_ib_error(req_id, code, message, contract=None):
                sym = getattr(contract, "symbol", None)
                if not sym or code in (2104, 2106, 2158, 2107, 2108):
                    return
                monitor.note_sub_error(
                    sym, f"IBエラー{code}: {message}")
                if (sym, code) not in seen_errors:
                    seen_errors.add((sym, code))
                    monitor.narrate(
                        f"{sym} の購読でIBエラー{code}：{message}。"
                        "自動再購読を試みる。")

            try:
                ib.errorEvent += on_ib_error
            except Exception:
                pass
            try:
                details = []
                for _sym, _ex in (("N225", "OSE.JPN"),
                                  ("N225M", "OSE.JPN"),
                                  ("N225", "OSE"), ("N225M", "OSE")):
                    details = await ib.reqContractDetailsAsync(
                        Future(symbol=_sym, exchange=_ex, currency="JPY"))
                    if details:
                        break
                today = datetime.date.today().strftime("%Y%m%d")
                cands = [
                    d.contract for d in details
                    if getattr(d.contract,
                               "lastTradeDateOrContractMonth", "") >= today]
                cands.sort(key=lambda c: c.lastTradeDateOrContractMonth)
                if cands:
                    contracts["__futures__"] = cands[0]
                    monitor.futures_available = True
                    name = (cands[0].localSymbol
                            or cands[0].lastTradeDateOrContractMonth)
                    monitor.narrate(f"日経225先物 {name} を購読する。")
            except Exception as e:
                monitor.narrate(
                    f"日経225先物の解決に失敗（{e}）。先物なしで続行する。")
            seen = {}
            md_fallback_last = {}

            def targets_for(sym):
                # 同じ銘柄が複数候補の主役／同業を兼ねる場合は
                # 該当する全エンジンへ配る
                targets = []
                if sym == "__futures__":
                    targets.append((None, monitor.futures))
                else:
                    for e in monitor.engines:
                        if e.config["symbol"] == sym:
                            targets.append((e, e.main))
                        if e.config["peerSymbol"] == sym:
                            targets.append((None, e.peer))
                return targets

            def make_handlers(sym):
                def on_update(ticker):
                    targets = targets_for(sym)
                    bid = getattr(ticker, "bid", None)
                    ask = getattr(ticker, "ask", None)
                    if (bid and bid > 0) or (ask and ask > 0):
                        for _e, st in targets:
                            st.on_quote(bid, ask)
                    ticks = ticker.tickByTicks
                    idx = seen.get(id(ticker), 0)
                    new_ticks = ticks[idx:]
                    if new_ticks:
                        monitor.note_tick(sym, "tbt")
                    for tick in new_ticks:
                        price = getattr(tick, "price", None)
                        size = getattr(tick, "size", 0)
                        if price:
                            for e, st in targets:
                                if e is not None:
                                    e.on_main_trade(price, size)
                                else:
                                    st.on_trade(
                                        monitor.clock.now(),
                                        monitor.clock.minutes_since_open(),
                                        price, size)
                    seen[id(ticker)] = len(ticks)

                return on_update

            def make_md_handler(sym):
                """market data 側のフォールバック。

                旧版は tick-by-tick にしかハンドラを付けておらず、
                その購読が死ぬと価格が一切出なかった。market data の
                最終値が来ていれば、約定tickが無い間だけ出来高0で
                価格表示を維持する（VWAP・出来高は汚さない）。
                """
                def on_md(ticker):
                    bid = getattr(ticker, "bid", None)
                    ask = getattr(ticker, "ask", None)
                    last = getattr(ticker, "last", None)
                    has_quote = bool((bid and bid > 0)
                                     or (ask and ask > 0))
                    has_last = bool(last and last == last and last > 0)
                    if not has_quote and not has_last:
                        return
                    monitor.note_tick(sym, "quote")
                    targets = targets_for(sym)
                    if has_quote:
                        for _e, st in targets:
                            st.on_quote(bid, ask)
                    if not has_last:
                        return
                    entry = monitor.subscriptions.get(sym, {})
                    last_tbt = entry.get("last_tbt_at")
                    tbt_stale = (
                        last_tbt is None
                        or (monitor.clock.now() - last_tbt)
                        .total_seconds() > 60)
                    if not tbt_stale:
                        return
                    now_mono = time.monotonic()
                    if now_mono - md_fallback_last.get(sym, 0) < 5:
                        return
                    md_fallback_last[sym] = now_mono
                    for e, st in targets:
                        if e is not None:
                            e.on_main_trade(last, 0)
                        else:
                            st.on_trade(
                                monitor.clock.now(),
                                monitor.clock.minutes_since_open(),
                                last, 0)

                return on_md

            def subscribe(key, contract):
                md_ticker = ib.reqMktData(contract, "", False, False)
                md_ticker.updateEvent += make_md_handler(key)
                tickers = {"md": md_ticker, "tbt": {}}
                handler = make_handlers(key)
                for tick_type in ("AllLast", "BidAsk"):
                    t = ib.reqTickByTickData(contract, tick_type, 0, False)
                    t.updateEvent += handler
                    tickers["tbt"][tick_type] = t
                monitor.note_subscribed(
                    key, key if key != "__futures__" else "N225",
                    symbol_name(key))
                return tickers

            tickers_by_key = {}
            for key, contract in contracts.items():
                try:
                    tickers_by_key[key] = subscribe(key, contract)
                except Exception as e:
                    monitor.note_sub_error(key, f"購読失敗: {e}")
                    monitor.narrate(
                        f"{key} の購読に失敗した（{e}）。"
                        "自動再購読を試みる。")
            tickers = [t for group in tickers_by_key.values()
                       for t in [group["md"], *group["tbt"].values()]]
            await asyncio.sleep(3)
            md_types = [t.marketDataType for t in tickers
                        if t.marketDataType]
            if md_types and max(md_types) >= 3:
                monitor.badge = "遅延データ"
                monitor.narrate(
                    "遅延データを受信している。判定の鮮度に注意。"
                    "購読状況を確認してほしい。")
            elif md_types:
                monitor.badge = "リアルタイム"
            else:
                monitor.badge = "接続中（データ待ち）"
            while ib.isConnected():
                if monitor.sub_version != sub_version:
                    monitor.narrate(
                        "候補銘柄が変わった。購読を張り替える。")
                    break
                # 購読ウォッチドッグ: 取引時間内にtickが来ない銘柄は
                # その銘柄だけ張り直す（無表示のまま放置しない）。
                now = monitor.clock.now()
                minutes = monitor.clock.minutes_since_open()
                watch_syms = monitor.subscription_symbols()
                if "__futures__" in contracts:
                    watch_syms = watch_syms + ["__futures__"]
                for sym in watch_syms:
                    entry = monitor._sub_entry(
                        sym, sym if sym != "__futures__" else "N225",
                        symbol_name(sym))
                    if not subscription_stale(entry, now, minutes):
                        continue
                    entry["last_attempt_at"] = now
                    entry["resubscribes"] += 1
                    label = entry["symbol"] + (
                        f" {symbol_name(sym)}" if symbol_name(sym) else "")
                    monitor.narrate(
                        f"{label} のデータが"
                        "来ていない。購読を張り直す"
                        f"（{entry['resubscribes']}回目）。")
                    try:
                        contract = contracts.get(sym)
                        if contract is None:
                            contract = Stock(sym, "TSEJ", "JPY")
                            await ib.qualifyContractsAsync(contract)
                            if not getattr(contract, "conId", None):
                                raise RuntimeError(
                                    "契約を解決できなかった")
                            contracts[sym] = contract
                            tickers_by_key[sym] = subscribe(sym, contract)
                        else:
                            tickers_by_key[sym] = resubscribe_symbol(
                                ib, contract, make_handlers(sym),
                                make_md_handler(sym))
                            monitor.note_subscribed(
                                sym,
                                sym if sym != "__futures__" else "N225",
                                symbol_name(sym))
                    except Exception as e:
                        monitor.note_sub_error(sym, f"再購読失敗: {e}")
                        monitor.narrate(
                            f"{sym} の再購読に失敗した（{e}）。"
                            "間隔を空けて再試行する。")
                # 大引後: 候補銘柄の1分足をIBから収集して保存（答え合わせ用）
                if (now.time() >= datetime.time(15, 32)
                        and not monitor.bars_saved):
                    monitor.bars_saved = True
                    bars_all = {}
                    for e in monitor.engines:
                        sym = e.config["symbol"]
                        contract = contracts.get(sym)
                        if contract is None:
                            continue
                        try:
                            bars = await ib.reqHistoricalDataAsync(
                                contract, "", "1 D", "1 min",
                                "TRADES", True)
                            bars_all[sym] = [
                                {"time": str(b.date), "open": b.open,
                                 "high": b.high, "low": b.low,
                                 "close": b.close, "volume": b.volume}
                                for b in bars]
                        except Exception as e2:
                            monitor.narrate(
                                f"{sym} の分足収集に失敗した（{e2}）。")
                    if bars_all:
                        try:
                            os.makedirs(RECORDS_DIR, exist_ok=True)
                            path = os.path.join(
                                RECORDS_DIR, "bars-" + now.strftime(
                                    "%Y-%m-%d") + ".json")
                            with open(path, "w", encoding="utf-8") as fh:
                                json.dump(bars_all, fh,
                                          ensure_ascii=False)
                            monitor.narrate(
                                "候補銘柄の1分足を保存した："
                                + "、".join(
                                    f"{k} {len(v)}本"
                                    for k, v in bars_all.items()))
                        except OSError as e2:
                            monitor.narrate(f"分足の保存に失敗した（{e2}）。")
                await asyncio.sleep(5)
            monitor.ib_connected = False
            monitor.badge = "接続なし"
            monitor.narrate("IB Gateway との接続が切れた。再接続を試みる。")
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, 30)
        except Exception as e:
            monitor.ib_connected = False
            monitor.badge = "接続なし"
            if time.monotonic() - last_warn >= 300:
                last_warn = time.monotonic()
                monitor.narrate(
                    f"IB接続でエラー（{e}）。再試行を続ける。")
            try:
                ib.disconnect()
            except Exception:
                pass
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, 30)


CLIENTS = set()
MONITOR = None


async def ws_handler(websocket):
    CLIENTS.add(websocket)
    try:
        async for message in websocket:
            try:
                data = json.loads(message)
            except (ValueError, TypeError):
                continue
            if data.get("type") == "active" and MONITOR is not None:
                try:
                    MONITOR.set_active(int(data.get("index", 0)))
                except (TypeError, ValueError):
                    pass
            if data.get("type") == "config" and MONITOR is not None:
                MONITOR.apply_config(data.get("config", {}))
                if MONITOR.sim:
                    MONITOR.clock.start_sim()
                    MONITOR.narrate("シミュレーションを最初から再生する。")
    except Exception:
        pass
    finally:
        CLIENTS.discard(websocket)


async def broadcast_task(monitor):
    while True:
        if not monitor.sim:
            t = monitor.clock.now().time()
            if t >= datetime.time(15, 35) and not monitor.record_written:
                path = monitor.write_record()
                if path:
                    monitor.narrate(f"答え合わせ記録を保存した：{path}")
            if AUTO_MODE and t >= datetime.time(15, 45):
                monitor.write_record()
                print("15:40 自動終了")
                os._exit(0)
        payload = json.dumps(monitor.payload(), ensure_ascii=False)
        dead = []
        for ws in list(CLIENTS):
            try:
                await ws.send(payload)
            except Exception:
                dead.append(ws)
        for ws in dead:
            CLIENTS.discard(ws)
        await asyncio.sleep(0.5)


def _port_listeners(port):
    """port を LISTEN している pid 一覧（lsof が無ければ空）。"""
    try:
        r = subprocess.run(
            ["lsof", "-ti", f"tcp:{port}", "-sTCP:LISTEN"],
            capture_output=True, text=True, timeout=5)
    except Exception:
        return []
    pids = []
    for tok in r.stdout.split():
        try:
            pids.append(int(tok))
        except ValueError:
            pass
    return pids


def _is_own_server_process(pid):
    """pid が本アプリ（daytrade-monitor の server.py）かを確認する。

    ポートを掴んでいる無関係なプロセスは決して殺さない。
    """
    try:
        r = subprocess.run(
            ["ps", "-p", str(pid), "-o", "command="],
            capture_output=True, text=True, timeout=5)
    except Exception:
        return False
    cmd = r.stdout.strip()
    if "server.py" not in cmd:
        return False
    if "daytrade" in cmd:
        return True
    # 手動起動（.venv/bin/python server.py）はコマンドラインに
    # アプリ名が出ないことがあるため、作業ディレクトリでも確認する
    try:
        r = subprocess.run(
            ["lsof", "-a", "-p", str(pid), "-d", "cwd", "-Fn"],
            capture_output=True, text=True, timeout=5)
    except Exception:
        return False
    for line in r.stdout.splitlines():
        if line.startswith("n"):
            cwd = line[1:].rstrip("/")
            return cwd.endswith(("daytrade-monitor",
                                 "daytrade-monitor-app"))
    return False


def clear_stale_server():
    """残留した旧サーバーが新UIを塞がないよう、起動前に片付ける。

    2026-12-15、自己更新の取得失敗＋旧プロセス残留で古い画面が
    表示された。launchd 経由でも手動起動でも効くよう、サーバー
    自身が起動時に、自アプリと確認できた残留プロセスだけを
    終了させ、ポートが空くまで待ってから bind する。
    """
    own = os.getpid()
    stale = []
    for port in (HTTP_PORT, WS_PORT):
        for pid in _port_listeners(port):
            if pid != own and pid not in stale:
                if _is_own_server_process(pid):
                    stale.append(pid)
                else:
                    print(f"ポート{port}は別プロセス（pid {pid}）が"
                          "使用中。本アプリではないため触らない。",
                          flush=True)
    if not stale:
        return
    print(f"旧サーバープロセス {stale} を終了して引き継ぐ。",
          flush=True)
    for pid in stale:
        try:
            os.kill(pid, signal.SIGTERM)
        except OSError:
            pass
    deadline = time.monotonic() + 5
    while time.monotonic() < deadline:
        if not any(_port_listeners(p) for p in (HTTP_PORT, WS_PORT)):
            return
        time.sleep(0.2)
    # SIGTERM で終わらなければ、自アプリと再確認できたものだけ強制終了
    for pid in stale:
        if _is_own_server_process(pid):
            try:
                os.kill(pid, signal.SIGKILL)
            except OSError:
                pass
    deadline = time.monotonic() + 3
    while time.monotonic() < deadline:
        if not any(_port_listeners(p) for p in (HTTP_PORT, WS_PORT)):
            return
        time.sleep(0.2)
    print("警告: ポートがまだ空いていない。bind で失敗する可能性がある。",
          flush=True)


def start_http_server():
    class Handler(SimpleHTTPRequestHandler):
        def __init__(self, *args, **kwargs):
            super().__init__(*args, directory=STATIC_DIR, **kwargs)

        def end_headers(self):
            # 古い index.html がブラウザキャッシュから出て新UIを
            # 塞がないよう、常に再取得させる
            self.send_header("Cache-Control",
                             "no-store, no-cache, must-revalidate")
            self.send_header("Pragma", "no-cache")
            self.send_header("Expires", "0")
            super().end_headers()

        def log_message(self, *args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", HTTP_PORT), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server


async def main_async(args):
    global MONITOR
    if AUTO_MODE and not args.sim:
        now = datetime.datetime.now(JST)
        if now.weekday() >= 5:
            print("週末のため起動しない。")
            return
        if now.time() >= datetime.time(15, 40):
            print("15:40を過ぎているため起動しない。")
            return
    await asyncio.to_thread(self_update)
    await asyncio.to_thread(clear_stale_server)
    MONITOR = Monitor(sim=args.sim, speed=args.speed)
    start_http_server()
    print(f"バージョン: {APP_VERSION}", flush=True)
    print(f"表示: http://127.0.0.1:{HTTP_PORT}  (WebSocket: {WS_PORT})")
    print("シミュレーション" if args.sim
          else "IB Gateway ライブ接続（読み取り専用）")
    tasks = [asyncio.create_task(broadcast_task(MONITOR)),
             asyncio.create_task(scenario_task(MONITOR))]
    if args.sim:
        tasks.append(asyncio.create_task(sim_task(MONITOR)))
    else:
        tasks.append(asyncio.create_task(ib_task(MONITOR)))
    async with ws_serve(ws_handler, "127.0.0.1", WS_PORT):
        await asyncio.gather(*tasks)


def main():
    parser = argparse.ArgumentParser(
        description="デイトレ実況モニター（読み取り専用）")
    parser.add_argument("--sim", action="store_true",
                        help="シミュレーション再生（市場が閉まっていてもUI確認できる）")
    parser.add_argument("--speed", type=float, default=60.0,
                        help="シミュレーション速度（既定60倍）")
    args = parser.parse_args()

    def _shutdown(signum, frame):
        if MONITOR is not None:
            MONITOR.write_record()
        print("\n終了しました。", flush=True)
        os._exit(0)

    signal.signal(signal.SIGTERM, _shutdown)
    signal.signal(signal.SIGINT, _shutdown)
    try:
        asyncio.run(main_async(args))
    except KeyboardInterrupt:
        if MONITOR is not None:
            MONITOR.write_record()
        print("\n終了しました。", flush=True)


if __name__ == "__main__":
    main()
