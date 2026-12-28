# -*- coding: utf-8 -*-
"""test_data_okx.py – kiểm adapter OKX KHÔNG cần mạng (giả lập phản hồi OKX). In ĐẠT/TRƯỢT từng mục, exit 1 nếu trượt.
Kiểm: định dạng nến kiểu Binance, thứ tự (OKX mới→cũ → tăng dần), cờ confirm / nến đang chạy, khối lượng coin vs USDT,
hệ số 1000PEPE, ánh xạ tên, ticker 24h (quote volume), funding, trades chi tiết, danh sách coin, cache (không gọi thừa)."""
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import data_okx as D  # noqa: E402

KQ = []


def kiem(ten, ok, ct=""):
    KQ.append(bool(ok))
    print(("ĐẠT  " if ok else "TRƯỢT ") + ten + (f" ({ct})" if ct else ""))


M1, M15 = 60_000, 900_000
NOW = [1_798_400_000_000 + 7 * M15 + 5_000]          # 5 s sau khi nến 15m thứ 7 đóng
GOI = []


def candles(inst, bar, n_dong, dur, conf_cuoi_dong="1", limit=300, after=None):
    """Nến kiểu OKX MỚI → CŨ: n_dong nến đã đóng + 1 nến đang chạy (confirm 0)."""
    moc = NOW[0] // dur * dur
    rows = []
    for k in range(n_dong, -1, -1):
        t = moc - k * dur
        o = 100 + k
        conf = "0" if t == moc else ("1" if t < moc - dur else conf_cuoi_dong)
        rows.append([str(t), str(o), str(o + 2), str(o - 1), str(o + 1), "50", "5", str(500.0 * (o + 1)), conf])
    rows = rows[::-1]                                     # mới → cũ
    if after is not None:
        rows = [r for r in rows if int(r[0]) < int(after)]
    return rows[:limit]


CONF = {"v": "1"}


def fake_get(path, params=None, **kw):
    params = params or {}
    GOI.append((path, dict(params)))
    if path == "/api/v5/market/candles":
        dur = {"1m": M1, "15m": M15}[params["bar"]]
        if params["instId"] == "NOPE-USDT-SWAP":
            raise LookupError("OKX code 51001 Instrument ID doesn't exist")
        return candles(params["instId"], params["bar"], 1200, dur, CONF["v"], int(params["limit"]), params.get("after"))
    if path == "/api/v5/market/tickers":
        if params["instType"] == "SWAP":
            return [{"instId": "BTC-USDT-SWAP", "last": "50000", "open24h": "40000", "volCcy24h": "2000"},
                    {"instId": "PEPE-USDT-SWAP", "last": "0.000004", "open24h": "0.000005", "volCcy24h": "3e13"},
                    {"instId": "BB-USDT-SWAP", "last": "1", "open24h": "1", "volCcy24h": "1e9"},
                    {"instId": "AAPL-USDT-SWAP", "last": "200", "open24h": "200", "volCcy24h": "1e9"},
                    {"instId": "USDC-USDT-SWAP", "last": "1", "open24h": "1", "volCcy24h": "1e9"},
                    {"instId": "BTC-USD-SWAP", "last": "50000", "open24h": "40000", "volCcy24h": "1"}]
        return [{"instId": "BTC-USDT", "last": "50010"}, {"instId": "PEPE-USDT", "last": "0.0000041"},
                {"instId": "ETH-BTC", "last": "0.03"}]
    if path == "/api/v5/public/instruments":
        base = {"settleCcy": "USDT", "ctType": "linear", "state": "live", "instCategory": "1", "ctVal": "1",
                "ctMult": "1", "lotSz": "1"}
        return [dict(base, instId="BTC-USDT-SWAP", ctVal="0.01"), dict(base, instId="PEPE-USDT-SWAP", ctVal="10000000"),
                dict(base, instId="BB-USDT-SWAP"), dict(base, instId="AAPL-USDT-SWAP", instCategory="3"),
                dict(base, instId="USDC-USDT-SWAP")]
    if path == "/api/v5/public/funding-rate":
        return [{"instId": "BTC-USDT-SWAP", "fundingRate": "0.0001", "fundingTime": "1798416000000"},
                {"instId": "PEPE-USDT-SWAP", "fundingRate": "-0.0002", "fundingTime": "1798416000000"},
                {"instId": "BTC-USD-SWAP", "fundingRate": "0.5", "fundingTime": "1"}]
    if path == "/api/v5/public/mark-price":
        return [{"instId": "BTC-USDT-SWAP", "markPx": "49990"}, {"instId": "PEPE-USDT-SWAP", "markPx": "0.000004"}]
    if path == "/api/v5/public/funding-rate-history":
        after = int(params["after"])
        ds = [{"fundingTime": str(t), "realizedRate": str(t / 1e16)} for t in (300, 200, 100) if t < after]
        return ds
    if path == "/api/v5/market/history-trades":
        # 250 giao dịch ts 1000..1249 (tradeId = ts), trả mới → cũ, 100/trang
        tat = [{"tradeId": str(i), "ts": str(i), "px": "0.000004"} for i in range(1249, 999, -1)]
        if params["type"] == 2:
            tat = [x for x in tat if int(x["ts"]) < int(params["after"])]
        else:
            tat = [x for x in tat if int(x["tradeId"]) < int(params["after"])]
        return tat[:100]
    raise AssertionError("đường dẫn lạ " + path)


def reset():
    D._RAM.clear(); D._TK.clear(); D._INST[:] = [0.0, None]; D._PREM[:] = [0.0, None]; D.KHONG_CO.clear()
    GOI.clear()


def main():
    D._get = fake_get
    D.gio_server_ms = lambda: NOW[0]
    D._lay_gio = lambda: None
    D.BANG.clear(); D.BANG.update({"PEPE": ("1000PEPEUSDT", 1000.0)})
    D.NGUOC.clear(); D.NGUOC.update({"1000PEPEUSDT": ("PEPE", 1000.0)})
    D.LOAI.clear(); D.LOAI.update({"BB"})
    # 1) ánh xạ tên
    kiem("tên: BTCUSDT → BTC-USDT-SWAP hệ số 1", D.sang_okx("BTCUSDT") == ("BTC-USDT-SWAP", 1.0))
    kiem("tên: 1000PEPEUSDT → PEPE-USDT-SWAP hệ số 1000", D.sang_okx("1000PEPEUSDT") == ("PEPE-USDT-SWAP", 1000.0))
    kiem("tên ngược: PEPE-USDT-SWAP → 1000PEPEUSDT; BTC-USDT-SWAP → BTCUSDT",
         D.tu_okx("PEPE-USDT-SWAP") == ("1000PEPEUSDT", 1000.0) and D.tu_okx("BTC-USDT-SWAP") == ("BTCUSDT", 1.0))
    kiem("tên: BB (trùng tên khác coin) bị loại", D.tu_okx("BB-USDT-SWAP")[0] is None)
    # 2) chuyển 1 dòng nến
    b, c = D.chuyen_nen(["1000", "0.000004", "0.000005", "0.000003", "0.0000045", "7", "7e7", "315", "1"], 1000.0)
    kiem("nến: 7 phần tử [open_ms,o,h,l,c,v,qv] kiểu Binance", len(b) == 7 and isinstance(b[0], int), str(b))
    kiem("nến: giá × hệ số 1000 (0.000004 → 0.004)", abs(b[1] - 0.004) < 1e-15 and abs(b[4] - 0.0045) < 1e-15)
    kiem("nến: khối lượng coin = volCcy ÷ hệ số (7e7 → 70000), USDT = volCcyQuote (315)", b[5] == 70000.0 and b[6] == 315.0)
    kiem("nến: confirm '1' → True", c is True and D.chuyen_nen(["1", "1", "1", "1", "1", "1", "1", "1", "0"], 1)[1] is False)
    # 3) nen_gan_day: thứ tự, đã đóng, nến đang chạy, cache
    reset()
    ds = D.nen_gan_day("BTCUSDT", "15m", 400)
    kiem("nen_gan_day 15m: 400 nến, tăng dần", len(ds) == 400 and all(ds[i][0] < ds[i + 1][0] for i in range(399)))
    moc = NOW[0] // M15 * M15
    kiem("nen_gan_day: bỏ nến đang chạy, nến cuối = nến vừa đóng", ds[-1][0] == moc - M15, f"{ds[-1][0]} vs {moc - M15}")
    kiem("nen_gan_day: số 2 request (300 + 101, OKX ≤300/lần)", len(GOI) == 2, str(len(GOI)))
    n = len(GOI)
    ds2 = D.nen_gan_day("BTCUSDT", "15m", 400)
    kiem("cache: gọi lại khi chưa có nến mới → 0 request", len(GOI) == n and ds2 == ds)
    ds3 = D.nen_gan_day("BTCUSDT", "15m", 400, giu_nen_chay=True)
    kiem("giu_nen_chay: thêm nến đang chạy (401 nến, cuối = mốc hiện tại), 1 request nhỏ",
         len(ds3) == 401 and ds3[-1][0] == moc and len(GOI) == n + 1 and GOI[-1][1]["limit"] <= 4, str(GOI[-1]))
    NOW[0] += M15                                         # nến mới đóng
    n = len(GOI)
    ds4 = D.nen_gan_day("BTCUSDT", "15m", 400)
    kiem("nến mới đóng → chỉ tải phần thiếu (1 request limit nhỏ), cửa sổ trượt 1 nến",
         len(GOI) == n + 1 and GOI[-1][1]["limit"] <= 5 and ds4[-1][0] == moc and ds4[0][0] == ds[1][0], str(GOI[-1]))
    # nến đã đóng theo giờ nhưng OKX chưa confirm → vẫn trả (như Binance: đóng theo giờ server), lần sau tải lại
    reset()
    CONF["v"] = "0"
    ds = D.nen_gan_day("BTCUSDT", "15m", 10)
    kiem("nến đã đóng theo giờ server nhưng confirm=0 → vẫn tính là đã đóng", ds[-1][0] == NOW[0] // M15 * M15 - M15)
    n = len(GOI)
    CONF["v"] = "1"
    D.nen_gan_day("BTCUSDT", "15m", 10)
    kiem("… và KHÔNG giữ cache: lần sau tải lại tới khi confirm=1", len(GOI) == n + 1)
    n = len(GOI)
    D.nen_gan_day("BTCUSDT", "15m", 10)
    kiem("… sau khi confirm=1 → dùng cache (0 request)", len(GOI) == n)
    reset()
    ds = D.nen_gan_day("1000PEPEUSDT", "1m", 999, giu_nen_chay=True)
    kiem("1m 999 nến + nến đang chạy (SB) = 1000, tăng dần, liền mạch",
         len(ds) == 1000 and all(ds[i + 1][0] - ds[i][0] == M1 for i in range(999)))
    kiem("1m: 4 request (OKX ≤300/lần)", len(GOI) == 4, str(len(GOI)))
    kiem("coin không có trên OKX → [] (không lỗi) và nhớ vào KHONG_CO",
         D.nen_gan_day("NOPEUSDT", "15m", 10) == [] and "NOPEUSDT" in D.KHONG_CO)
    # 4) giá / ticker / premium
    reset()
    g = D.gia_futures()
    kiem("gia_futures: BTCUSDT 50000, 1000PEPEUSDT = 0.000004×1000 = 0.004, bỏ BB/USD-SWAP",
         g.get("BTCUSDT") == 50000 and abs(g.get("1000PEPEUSDT", 0) - 0.004) < 1e-15 and "BBUSDT" not in g and len(g) == 4,
         str(g))
    tk = D.ticker_24h()
    kiem("ticker_24h: quoteVolume = volCcy24h × last (BTC 2000 × 50000 = 1e8)", float(tk["BTCUSDT"]["quoteVolume"]) == 1e8)
    kiem("ticker_24h: priceChangePercent = last/open24h − 1 (BTC +25%, PEPE −20%)",
         float(tk["BTCUSDT"]["priceChangePercent"]) == 25.0 and float(tk["1000PEPEUSDT"]["priceChangePercent"]) == -20.0)
    kiem("ticker_24h: volume coin ÷ hệ số (PEPE 3e13 → 3e10)", float(tk["1000PEPEUSDT"]["volume"]) == 3e10)
    n = len(GOI)
    D.gia_futures(); D.ticker_24h()
    kiem("tickers cache 3 s: gọi lại trong vòng → 0 request", len(GOI) == n)
    gs = D.gia_spot()
    kiem("gia_spot (OKX SPOT): BTCUSDT 50010, PEPEUSDT; bỏ cặp không USDT; ban_do_spot 1000PEPE → (PEPEUSDT, 1000)",
         gs.get("BTCUSDT") == 50010 and "PEPEUSDT" in gs and "ETHBTC" not in gs
         and D.ban_do_spot("1000PEPEUSDT", set(gs)) == ("PEPEUSDT", 1000))
    pr = D.premium_index()
    kiem("premium_index: funding/next_funding/mark kiểu Binance, chỉ USDT-SWAP",
         pr["BTCUSDT"] == {"mark": 49990.0, "funding": 0.0001, "next_funding": 1798416000000}
         and abs(pr["1000PEPEUSDT"]["mark"] - 0.004) < 1e-15 and len(pr) == 2 and bool(pr), str(pr))
    # 5) funding lịch sử
    f = D.lich_su_funding("BTCUSDT", 150, 1000)
    kiem("lich_su_funding: tăng dần, lọc trong khoảng [150, 1000]", [t for t, _ in f] == [200, 300], str(f))
    # 6) trades chi tiết thay aggTrades
    tr = D.giao_dich_khoang("1000PEPEUSDT", 1010, 1240)
    kiem("giao_dich_khoang: đủ 230 giao dịch [1010,1240), tăng dần, giá × hệ số",
         tr is not None and len(tr) == 230 and tr[0] == (1010, 0.004) and tr[-1][0] == 1239
         and all(tr[i][0] <= tr[i + 1][0] for i in range(len(tr) - 1)))
    kiem("giao_dich_khoang: quá số trang cho phép → None (coi như không có chi tiết)",
         D.giao_dich_khoang("1000PEPEUSDT", 1000, 1240, toi_da_trang=1) is None)
    # 7) danh sách coin
    reset()
    ds, vol = D.danh_sach_coin(10000, 0)
    kiem("danh_sach_coin: chỉ BTCUSDT + 1000PEPEUSDT (bỏ cổ phiếu token hoá, stablecoin, BB trùng tên), xếp theo vol",
         ds == ["1000PEPEUSDT", "BTCUSDT"], str(ds))
    print(f"KẾT QUẢ test_data_okx: {sum(KQ)}/{len(KQ)} ĐẠT" + ("" if all(KQ) else " – CÓ TRƯỢT"))
    return all(KQ)


if __name__ == "__main__":
    sys.exit(0 if main() else 1)
