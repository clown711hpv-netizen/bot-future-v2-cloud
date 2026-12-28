# -*- coding: utf-8 -*-
"""thu_okx_song.py – chạy thử adapter OKX với dữ liệu THẬT (không giao dịch, không ghi state)."""
import os
import sys
import time

os.environ["BOT_DATA"] = "okx"
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import data  # noqa: E402

t0 = time.time()
print("nguồn", data.NGUON, "lệch", data.lech_ms(), "ms; server", data.gio_server_ms())
ds, vol = data.danh_sach_coin(10000, 8e7)
print("coin ≥80M (OKX, xấp xỉ):", len(ds), [(s, round(vol[s] / 1e6)) for s in ds])
g = data.gia_futures()
print("giá BTC", g.get("BTCUSDT"), "1000PEPE", g.get("1000PEPEUSDT"), "n", len(g))
gs = data.gia_spot()
print("spot BTC", gs.get("BTCUSDT"), "PEPE", gs.get("PEPEUSDT"), data.ban_do_spot("1000PEPEUSDT", set(gs)))
pr = data.premium_index()
print("prem BTC", pr.get("BTCUSDT"), "n", len(pr))
tk = data.ticker_24h()
print("tk BTC", {k: tk["BTCUSDT"][k] for k in ("quoteVolume", "priceChangePercent")})
for k, n in (("15m", 400), ("1h", 500), ("4h", 300), ("1d", 200), ("1m", 999)):
    a = time.time()
    b = data.nen_gan_day("1000PEPEUSDT", k, n, giu_nen_chay=(k in ("1h", "1m")))
    tang = all(b[i][0] < b[i + 1][0] for i in range(len(b) - 1))
    print(k, len(b), "tăng dần", tang, "cuối", b[-1], f"{time.time() - a:.2f}s")
a = time.time()
b = data.nen_gan_day("1000PEPEUSDT", "15m", 400)
print("15m lần 2 (cache)", len(b), f"{time.time() - a:.3f}s")
print("OI", data.open_interest("BTCUSDT"), data.oi_lich_su("BTCUSDT", "5m", 289)[-2:], len(data.oi_lich_su("BTCUSDT", "5m", 289)))
now = data.gio_server_ms()
f = data.lich_su_funding("BTCUSDT", now - 24 * 3600_000, now)
print("funding 24h", f)
a = time.time()
tr = data.giao_dich_khoang("SOLUSDT", now - 120_000, now - 60_000)
print("trades SOL 1 phút", None if tr is None else len(tr), tr[:2] if tr else tr, f"{time.time() - a:.2f}s")
print("không có trên OKX:", [s for s in ["BIGTIMEUSDT", "MANTRAUSDT", "EVAAUSDT", "MMTUSDT", "LISTAUSDT", "ZECUSDT", "HYPEUSDT"]
                             if not data.nen_gan_day(s, "1h", 3)])
print("request", data._trong_so, f"tổng {time.time() - t0:.1f}s")
