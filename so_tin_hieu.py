# -*- coding: utf-8 -*-
"""so_tin_hieu.py – (MÁY LOCAL) CHẤM tín hiệu SB + DK trên dữ liệu OKX và Binance cho CÙNG các mốc nến (không giao dịch).

  DK: top20 của params.json, mọi nến 15m đóng trong N ngày gần nhất (cửa sổ như trader: 498×15m, 498×1h, 298×4h).
  SB: vũ trụ = coin vol 24h ≥ vol_min (80 triệu) TẠI MỖI SÀN (danh_sach_coin), mốc 15m trong khung 01–12h VN
      N ngày gần nhất; khung như trader (400×15m, 500×1h, 300×4h, 200×1d) nhưng H1 CHỈ nến đã đóng (lịch sử không có
      nến đang chạy); gap C1 = |đóng 15m futures − đóng 15m spot×hệ số| / spot (live dùng giá sống); funding = lịch sử.
Kết quả: so_tin_hieu_out.txt / .json trong thư mục này.
Lệnh: python so_tin_hieu.py [so_ngay=3]
"""
import json
import os
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
os.environ.pop("BOT_DATA", None)
import data as DB          # noqa: E402  Binance (bản gốc)
import data_okx as DO      # noqa: E402
import rules as R          # noqa: E402

R.CUA_SO_SB = (1.0, 12.0)
R.SANG_TRUOT = True
M15, H, D = R.M15, R.H, R.D
DUR = {"15m": M15, "1h": H, "4h": 4 * H, "1d": D}


def tai(nguon, sym, khung, tu, den, spot=False):
    if nguon == "B":
        return DB._tai_nen(spot, sym, khung, tu, den)
    return [b for b in DO.nen(sym, khung, bat_dau_ms=tu, spot=spot) if b[0] < den]


def cua_so(bars, dur, T, n):
    q = [b for b in bars if b[0] + dur <= T]
    return q[-n:]


def main():
    so_ngay = float(sys.argv[1]) if len(sys.argv) > 1 else 3
    params = json.load(open(os.path.join(HERE, "params.json"), encoding="utf-8"))
    limits = json.load(open(os.path.join(HERE, "limits.json"), encoding="utf-8"))
    now = DO.gio_server_ms()
    den = now // M15 * M15
    tu_T = den - int(so_ngay * D)
    out = {"tao_luc_ms": now, "so_ngay": so_ngay}
    lines = []
    t0 = time.time()
    # ------------------------------------------------------------------ DK
    p = dict(params["setups"]["DK"]["params"]); p["size"] = tuple(p["size"])
    top20 = params["top20"]
    kq = {"B": {}, "O": {}}
    thieu = {"B": [], "O": []}
    for sym in top20:
        for ng in ("B", "O"):
            try:
                b15 = tai(ng, sym, "15m", tu_T - 500 * M15, den + M15)
                b1h = tai(ng, sym, "1h", tu_T - 500 * H, den + H)
                b4h = tai(ng, sym, "4h", tu_T - 300 * 4 * H, den + 4 * H)
            except Exception as e:
                b15 = []
                print("LOI", ng, sym, e)
            if not b15:
                thieu[ng].append(sym)
                continue
            for T in range(tu_T, den + 1, M15):
                f = R.tin_hieu_DK(T, cua_so(b15, M15, T, 498), cua_so(b1h, H, T, 498), cua_so(b4h, 4 * H, T, 298), p)
                if f:
                    kq[ng][(sym, T)] = (f["side"], not f["chan"])
        print(f"DK {sym} xong {time.time() - t0:.0f}s", flush=True)
    chung = sorted(set(top20) - set(thieu["B"]) - set(thieu["O"]))

    def tom(kqB, kqO, syms, ten):
        cb = {k for k in kqB if k[0] in syms}
        co = {k for k in kqO if k[0] in syms}
        okb = {k for k in cb if kqB[k][1]}
        oko = {k for k in co if kqO[k][1]}
        cau_chung = cb & co
        cung_huong = {k for k in cau_chung if kqB[k][0] == kqO[k][0]}
        return {"ten": ten, "cau_truc_binance": len(cb), "cau_truc_okx": len(co), "cau_truc_trung": len(cau_chung),
                "cau_truc_cung_huong": len(cung_huong), "dat_binance": len(okb), "dat_okx": len(oko),
                "dat_trung": len(okb & oko), "chi_binance": sorted(f"{s} {time.strftime('%d/%m %H:%M', time.gmtime((T + R.VN) / 1000))}"
                                                                 for s, T in okb - oko),
                "chi_okx": sorted(f"{s} {time.strftime('%d/%m %H:%M', time.gmtime((T + R.VN) / 1000))}" for s, T in oko - okb)}
    out["DK"] = tom(kq["B"], kq["O"], set(chung), "DK")
    out["DK"].update(so_coin_top20=len(top20), khong_co_binance=thieu["B"], khong_co_okx=thieu["O"], so_moc=len(range(tu_T, den + 1, M15)))
    # ------------------------------------------------------------------ SB
    ps = dict(params["setups"]["SB"]["params"]); ps["size"] = tuple(ps["size"])
    vmin = float(ps.get("vol_min", 8e7))
    uB, volB = DB.danh_sach_coin(10000, vmin)
    uO, volO = DO.danh_sach_coin(10000, vmin)
    out["vu_tru_SB"] = {"vol_min": vmin, "binance": len(uB), "okx": len(uO), "trung": len(set(uB) & set(uO)),
                        "chi_binance": sorted(set(uB) - set(uO)), "chi_okx": sorted(set(uO) - set(uB)),
                        "binance_ds": uB, "okx_ds": uO}
    spotB = set(DB.gia_spot())
    spotO = set(DO.gia_spot())
    Ts = [T for T in range(tu_T, den + 1, M15) if 1.0 - 1e-9 <= R.gio_vn(T) <= 12.0 + 1e-9]
    ctxs = {}
    kqs = {"B": {}, "O": {}}

    def dung_ctx(ng, sym):
        k = {}
        raw = {}
        for kh, n in (("15m", 400), ("1h", 500), ("4h", 300), ("1d", 200)):
            raw[kh] = tai(ng, sym, kh, Ts[0] - (n + 5) * DUR[kh], den + DUR[kh])
        ss, hs = (DB if ng == "B" else DO).ban_do_spot(sym, spotB if ng == "B" else spotO)
        sp = {}
        if ss:
            for b in tai(ng, ss, "15m", Ts[0] - 2 * M15, den + M15, spot=True):
                sp[b[0]] = b[4]
        fund = (DB if ng == "B" else DO).lich_su_funding(sym, Ts[0] - 3 * D, den + H)
        return raw, sp, hs, fund

    for ng, uni in (("B", uB), ("O", uO)):
        btc_raw = dung_ctx(ng, "BTCUSDT")
        for sym in uni:
            try:
                raw, sp, hs, fund = btc_raw if sym == "BTCUSDT" else dung_ctx(ng, sym)
            except Exception as e:
                print("LOI SB", ng, sym, e)
                continue
            for T in Ts:
                def kh(rw, n_):
                    return {x: R.Khung(cua_so(rw[x], DUR[x], T, n_[x]), x) for x in rw}
                n_ = {"15m": 400, "1h": 500, "4h": 300, "1d": 200}
                if (ng, T) not in ctxs:
                    ctxs[(ng, T)] = R.BoiCanh("BTCUSDT", kh(btc_raw[0], n_), funding=btc_raw[3])
                bt = ctxs[(ng, T)]
                ctx = bt if sym == "BTCUSDT" else R.BoiCanh(sym, kh(raw, n_), funding=fund, btc=bt)
                c15 = [b for b in raw["15m"] if b[0] == T - M15]
                s15 = sp.get(T - M15)
                if c15 and s15:
                    s = s15 * hs
                    ctx.live["gap"] = abs(c15[0][4] - s) / s
                else:
                    ctx.live["gap"] = None
                r = R.tin_hieu("SB", ctx, T, ps, limits)
                if r:
                    kqs[ng][(sym, T)] = (-1, r[2], "|".join(r[3]))
            print(f"SB {ng} {sym} xong {time.time() - t0:.0f}s", flush=True)
    out["SB_vu_tru_rieng"] = tom(kqs["B"], kqs["O"], set(uB) | set(uO), "SB mỗi sàn vũ trụ riêng")
    out["SB_vu_tru_chung"] = tom(kqs["B"], kqs["O"], set(uB) & set(uO), "SB coin có ở cả 2 vũ trụ")
    out["SB_so_moc"] = len(Ts)
    # lý do chặn khác nhau trên coin chung
    lech_ma = []
    for k in set(kqs["B"]) & set(kqs["O"]):
        if kqs["B"][k][2] != kqs["O"][k][2]:
            lech_ma.append((k[0], time.strftime('%d/%m %H:%M', time.gmtime((k[1] + R.VN) / 1000)), kqs["B"][k][2], kqs["O"][k][2]))
    out["SB_ma_chan_lech"] = sorted(lech_ma)[:60]
    out["SB_ma_chan_lech_n"] = len(lech_ma)
    out["thoi_gian_s"] = round(time.time() - t0)
    out["okx_request"] = DO._trong_so["okx_req_tong"]
    with open(os.path.join(HERE, "so_tin_hieu_out.json"), "w", encoding="utf-8") as f:
        json.dump(out, f, ensure_ascii=False, indent=1)
    for k in ("DK", "vu_tru_SB", "SB_vu_tru_rieng", "SB_vu_tru_chung"):
        v = {a: b for a, b in out[k].items() if a not in ("binance_ds", "okx_ds")}
        lines.append(f"{k}: {json.dumps(v, ensure_ascii=False)}")
    lines.append(f"SB mốc/coin: {out['SB_so_moc']}; mã chặn lệch trên cấu trúc trùng: {out['SB_ma_chan_lech_n']} – {out['SB_ma_chan_lech'][:15]}")
    lines.append(f"thời gian {out['thoi_gian_s']}s, request OKX {out['okx_request']}")
    with open(os.path.join(HERE, "so_tin_hieu_out.txt"), "w", encoding="utf-8") as f:
        f.write("\n".join(lines) + "\n")
    print("\n".join(lines))


if __name__ == "__main__":
    main()
