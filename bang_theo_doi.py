# -*- coding: utf-8 -*-
"""bang_theo_doi.py – BẢNG THEO DÕI TẤT CẢ BOT (30/12/2026, Tuấn Anh).

Một file DÙNG CHUNG cho 2 repo (bản sao giống hệt nhau):
  - clown711hpv-netizen/bot-future-v2-cloud  (report.py gọi khi có tin vào/ra lệnh SB/DK/…)
  - clown711hpv-netizen/bot-ct2-cloud         (ct2_cloud.py gọi khi CT2 vào/đóng lệnh)
Mỗi repo đọc state/trades của repo kia qua raw.githubusercontent.com (repo công khai, timeout ngắn);
lỗi đọc → dòng 'CT2: chưa đọc được' / 'Future: chưa đọc được', KHÔNG chặn tin.

Định dạng = report.bang_trang_thai cũ: Bot | Chốt | Mở | Tổng | Lệnh | Thắng | Thua | MDD, dòng 'ShortSáng R TB/lệnh',
lệnh đang mở (lãi/lỗ tạm theo giá OKX hiện tại), các ví, Tổng hệ thống. Số liệu tính TỪ MỐC RESET VỐN
(state['reset_von'] của mỗi repo; lịch sử cũ vẫn nằm nguyên trong trades.csv / trades_live_ct2.csv).
Chỉ dùng thư viện chuẩn.
"""
import csv
import io
import json
import time
import urllib.request

RAW = "https://raw.githubusercontent.com/clown711hpv-netizen"
RAW_CT2 = RAW + "/bot-ct2-cloud/main/"
RAW_FUT = RAW + "/bot-future-v2-cloud/main/"
CT2_V0 = 500.0

TEN = {"SB": "ShortSáng", "L6": "LongSập", "SEMA": "ShortEMA", "S2DINH": "Short2Đỉnh",
       "SPK": "ShortPK", "SRAU": "ShortRâu", "L2DAY": "Long2Đáy", "LPK": "LongPK", "LEMA": "LongEMA", "SB2": "ShortSáng2",
       "DK": "DuKích", "DKN": "DKNhanh", "L6B": "LongSập2"}
NG = {"LongSập": "LSập", "ShortSáng": "SSáng", "ShortSáng2": "SSáng2", "ShortEMA": "SEMA",
      "DuKích": "DK", "DKNhanh": "DKN", "LongSập2": "LSập2"}


# ───────────────────────── đọc raw (repo kia) ─────────────────────────
def lay_raw(url, timeout=6):
    req = urllib.request.Request(url + ("&" if "?" in url else "?") + f"t={int(time.time())}",
                                 headers={"User-Agent": "bot-bang", "Cache-Control": "no-cache"})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return r.read().decode("utf-8")


def raw_json(goc, ten, timeout=6):
    return json.loads(lay_raw(goc + ten, timeout))


def raw_csv(goc, ten, timeout=6):
    return list(csv.DictReader(io.StringIO(lay_raw(goc + ten, timeout))))


def doc_ct2_raw(timeout=6):
    """(state, trades) CT2 từ repo bot-ct2-cloud hoặc None nếu lỗi."""
    try:
        return raw_json(RAW_CT2, "state_ct2.json", timeout), raw_csv(RAW_CT2, "trades_live_ct2.csv", timeout)
    except Exception:
        return None


def doc_future_raw(timeout=6):
    """dict đầu vào phần future từ repo bot-future-v2-cloud hoặc None nếu lỗi state/trades."""
    try:
        d = {"state": raw_json(RAW_FUT, "state.json", timeout), "trades": raw_csv(RAW_FUT, "trades.csv", timeout)}
    except Exception:
        return None
    for k, ten, f in (("bat_tay", "bat_tay.json", raw_json), ("params", "params.json", raw_json),
                      ("limits", "limits.json", raw_json), ("sb_dong", "sb_dong_lenh.csv", raw_csv)):
        try:
            d[k] = f(RAW_FUT, ten, timeout)
        except Exception:
            d[k] = None
    return d


def gia_okx(timeout=6):
    """Giá OKX USDT-SWAP hiện tại theo tên Binance {SYMUSDT: giá} (1000PEPE… nhân hệ số theo okx_ten_binance.json
    của repo future; đọc lỗi → quy tắc mặc định BASE-USDT-SWAP ↔ BASEUSDT). Lỗi mạng → {}."""
    try:
        d = json.loads(lay_raw("https://www.okx.com/api/v5/market/tickers?instType=SWAP", timeout))["data"]
    except Exception:
        return {}
    try:
        bang = raw_json(RAW_FUT, "okx_ten_binance.json", timeout).get("bang", {})
    except Exception:
        bang = {}
    out = {}
    for x in d:
        inst = x.get("instId", "")
        if not inst.endswith("-USDT-SWAP") or not x.get("last"):
            continue
        b = inst.split("-")[0]
        ten, f = bang.get(b, (b + "USDT", 1))
        out[ten] = float(x["last"]) * f if f != 1 else float(x["last"])
    return out


# ───────────────────────── mốc reset ─────────────────────────
def moc_future(state):
    return ((state or {}).get("reset_von") or {}).get("tu_vn") or ""


def moc_ct2(st2):
    return ((st2 or {}).get("reset_von") or {}).get("tu_utc") or ""


def loc_future(trades, moc, cot="thoi_gian_vn"):
    return [r for r in trades if not moc or (r.get(cot) or "") >= moc]


def loc_ct2(tr2, moc):
    return [r for r in tr2 if not moc or (r.get("t_out") or "") >= moc]


# ───────────────────────── khung bảng (chép report.py) ─────────────────────────
def box_gop(phan):
    """Bảng gộp nhiều phần. phan = list (loai, dữ liệu): ("hang"/"tieu", tuple ô)
    | ("dai", (trái, phải)) dòng trải ngang cả bảng | ("ke", None) đường kẻ ngang."""
    n = max(len(r) for k, r in phan if k in ("hang", "tieu"))
    phan = [(k, tuple(r) + ("",) * (n - len(r))) if k in ("hang", "tieu") else (k, r) for k, r in phan]
    cot = [r for k, r in phan if k in ("hang", "tieu")]
    w = [max(len(str(r[i])) for r in cot) for i in range(n)]
    tong = sum(w) + n - 1
    for k, r in phan:
        if k == "dai":
            thieu = len(r[0]) + len(r[1]) + 1 - tong
            if thieu > 0:
                w[0] += thieu
                tong += thieu
    line = lambda l, m, r: l + m.join("─" * x for x in w) + r
    out = [line("┌", "┬", "┐")]
    for k, r in phan:
        if k == "ke":
            out.append(line("├", "┼", "┤"))
        elif k == "dai":
            out.append("│" + r[0] + r[1].rjust(tong - len(r[0])) + "│")
        else:
            out.append("│" + "│".join(str(x).ljust(w[i]) if i == 0 else str(x).rjust(w[i]) for i, x in enumerate(r)) + "│")
    out.append(line("└", "┴", "┘"))
    return chr(10).join(out)


def thong_ke(dong):
    pnl = [float(r["pnl_usd"]) for r in dong if r["su_kien"] == "DONG" and r["pnl_usd"]]
    win = [x for x in pnl if x > 0]
    loss = [x for x in pnl if x <= 0]
    n = len(pnl)
    return {"n": n, "wr": len(win) / n * 100 if n else 0, "aw": sum(win) / len(win) if win else 0,
            "al": sum(loss) / len(loss) if loss else 0, "exp": sum(pnl) / n if n else 0, "tong": sum(pnl)}


def pnl_mo_future(p, g, limits):
    """= engine.pnl_usd(pos, g, 'MO', limits): lãi tạm sau phí 2 chiều + funding."""
    fee = (limits or {}).get("fee_pct_per_side", 0.05) / 100.0
    ret = p["side"] * (g - p["entry"]) / p["entry"]
    return p.get("realized", 0.0) + p["notional"] * ret - fee * p["notional"] * (1 + g / p["entry"]) - p.get("funding", 0.0)


def ct2_mo(st, gia):
    """Lãi/lỗ lệnh CT2 đang mở (chưa trừ phí ra) + funding đã nhận (như report.ct2_mo)."""
    return sum(p["side"] * (gia.get(s, p["entry"]) - p["entry"]) * p["qty"] + p.get("fund", 0)
               for s, p in st.get("pos", {}).items())


def _mdd(pnl):
    cum = dinh = mdd = 0.0
    for x in pnl:
        cum += x
        dinh = max(dinh, cum)
        mdd = max(mdd, dinh - cum)
    return mdd


# ───────────────────────── bảng ─────────────────────────
def dung_bang(fut, ct2, gia, bot_chay=True, dung=False, gio_ms=None, pnl_mo=None):
    """fut: dict {state, trades, bat_tay, params, limits, sb_dong} hoặc None (chưa đọc được);
    ct2: (state, trades) hoặc None (chưa đọc được) hoặc False (ẩn/không dùng); gia: {SYMUSDT: giá OKX};
    pnl_mo: hàm (pos, giá) → lãi tạm lệnh future (mặc định công thức engine.pnl_usd). Trả chuỗi trong ```."""
    gio_ms = gio_ms or time.time() * 1000
    state = (fut or {}).get("state") or {}
    trades_all = (fut or {}).get("trades") or []
    bt = (fut or {}).get("bat_tay") or {}
    lim = (fut or {}).get("limits") or {}
    an = set(bt.get("an_bang", []))
    moc = moc_future(state)
    trades = loc_future(trades_all, moc)
    pm = pnl_mo or (lambda p, g: pnl_mo_future(p, g, lim))
    bo_chung = bool(lim.get("bo_vi_chung")) or bool(state.get("bo_vi_chung"))
    phan = [("tieu", ("Bot", "Chốt", "Mở", "Tổng", "Lệnh", "Thắng", "Thua", "MDD")), ("ke", None)]
    hang = []
    mo = {}
    vt = state.get("vi_the", [])
    if fut is not None:
        ds = set(bt.get("setups", []))
        for k, c in ((fut.get("params") or {}).get("setups") or {}).items():
            if c.get("enabled"):
                ds.add(k)
        ds |= {r["setup"] for r in trades_all}
        ds -= an
        for p in vt:
            g = gia.get(p["sym"])
            if g:
                mo[p["setup"]] = mo.get(p["setup"], 0) + pm(p, g)
        v0 = state.get("von_dau", 100.0)
        vd = state.get("vi_dau", {})
        for s in ds:
            pnl = [float(r["pnl_usd"]) for r in trades if r["setup"] == s and r["su_kien"] == "DONG" and r["pnl_usd"]]
            vs = vd.get(s, v0) if (s in vd and s != "chung") else v0
            hang.append((TEN.get(s, s), sum(pnl), sum(1 for x in pnl if x > 0), len(pnl),
                         _mdd(pnl) / vs * 100 if vs else 0.0, mo.get(s, 0.0)))
    if ct2:
        st2, tr2 = ct2
        tr2 = loc_ct2(tr2, moc_ct2(st2))
        pnl = [float(x["net"]) for x in tr2]
        m2 = ct2_mo(st2, gia)
        hang.append(("CT2.0", sum(pnl), sum(1 for x in pnl if x > 0), len(pnl), _mdd(pnl) / CT2_V0 * 100, m2))
    hang.sort(key=lambda r: (-(r[1] + r[5]), r[0]))
    for t, chot, w, n, mdd, m in hang:
        phan.append(("hang", (t, f"{chot:+.2f}", f"{m:+.2f}", f"{chot + m:+.2f}", str(n), str(w), str(n - w), f"{mdd:.1f}%")))
    if fut is None:
        phan.append(("dai", (" Future (SB/DK): chưa đọc được", " ")))
    if ct2 is None:
        phan.append(("dai", (" CT2: chưa đọc được", " ")))
    # ShortSáng R TB/lệnh (từ mốc reset)
    if fut is not None and "SB" not in an:
        rr = [float(x["pnl_R"]) for x in loc_future(fut.get("sb_dong") or [], moc, "t_ra") if (x.get("pnl_R") or "").strip()]
        phan.append(("dai", (" ShortSáng R TB/lệnh", (f"{sum(rr) / len(rr):+.3f}R ({len(rr)} lệnh)" if rr else "–") + " ")))
    # lệnh đang mở
    pos2 = ct2[0].get("pos", {}) if ct2 else {}
    if vt or pos2:
        phan += [("ke", None), ("dai", (f" LỆNH ĐANG MỞ ({len(vt) + len(pos2)})", "")),
                 ("tieu", ("Coin", "Bot", "Vào", "Nay", "Lãi$", "%giá", "Fund", "Mở")), ("ke", None)]
        for p in vt:
            g = gia.get(p["sym"])
            ll = pm(p, g) if g else None
            ch = (g / p["entry"] - 1) * 100 * p["side"] if g else 0.0
            ten = TEN.get(p["setup"], p["setup"])
            phut = int((gio_ms - p.get("t_open", 0)) / 60000)
            phan.append(("hang", (p["sym"].replace("USDT", ""), NG.get(ten, ten), f"{p['entry']:.5g}",
                                  f"{g:.5g}" if g else "?", f"{ll:+.2f}" if ll is not None else "?", f"{ch:+.2f}%",
                                  f"{-p.get('funding', 0):+.2f}", f"{phut // 60}h{phut % 60:02d}")))
        for s, p in pos2.items():
            g = gia.get(s)
            ll = p["side"] * (g - p["entry"]) * p["qty"] if g else None
            ch = (g / p["entry"] - 1) * 100 * p["side"] if g else 0.0
            phut = int((time.time() * 1000 - p.get("t_in", 0)) / 60000)
            phan.append(("hang", (s.replace("USDT", ""), "CT2", f"{p['entry']:.5g}", f"{g:.5g}" if g else "?",
                                  f"{ll:+.2f}" if ll is not None else "?", f"{ch:+.2f}%",
                                  f"{p.get('fund', 0):+.2f}", f"{phut // 60}h{phut % 60:02d}")))
    # các ví + tổng
    rows = []
    tong = tong0 = tong_mo = 0.0
    vi = state.get("vi")
    if fut is not None and vi:
        vd, vmo = state.get("vi_dau", {}), state.get("vi_mo", {})
        v0 = state.get("von_dau", 100.0)
        v = state.get("von", v0)
        if not bo_chung:
            rows += [("Vốn chung", f"{v:.2f}$"), ("Chung + lệnh mở", f"{state.get('von_mo', v):.2f}$"),
                     ("Lãi/lỗ chung", f"{v - v0:+.2f}$")]
            tong, tong0, tong_mo = v, vd.get("chung", v0), vmo.get("chung", v)
        ds_vi = [x for x in ["SB", "DK", "DKN"] if x in vi] + sorted(k for k in vi if k not in ("chung", "SB", "DK", "DKN"))
        for k in [x for x in ds_vi if x not in an]:
            rows.append((f"Ví {TEN.get(k, k)}", f"{vi.get(k, 0):.2f}$ ({vi.get(k, 0) - vd.get(k, 500.0):+.2f})"))
            if any(p.get("setup") == k for p in vt) and k in vmo:
                rows.append((f"{TEN.get(k, k)} + lệnh mở", f"{vmo[k]:.2f}$"))
            tong += vi.get(k, 0)
            tong0 += vd.get(k, 500.0)
            tong_mo += vmo.get(k, vi.get(k, 0))
    elif fut is not None:
        v0 = state.get("von_dau", 100.0)
        v = state.get("von", v0)
        rows += [("Vốn đã chốt", f"{v:.2f}$"), ("Vốn + lệnh mở", f"{state.get('von_mo', v):.2f}$"), ("Lãi/lỗ", f"{v - v0:+.2f}$")]
        tong, tong0, tong_mo = v, v0, state.get("von_mo", v)
    if ct2:
        st2 = ct2[0]
        cash2 = float(st2.get("cash", CT2_V0))
        rows.append(("Ví CT2.0", f"{cash2:.2f}$ ({cash2 - CT2_V0:+.2f})"))
        m2 = ct2_mo(st2, gia) if st2.get("pos") else 0.0
        if st2.get("pos"):
            rows.append(("CT2.0 + lệnh mở", f"{cash2 + m2:.2f}$"))
        if st2.get("killed"):
            rows.append(("CT2.0", "⛔ KILL SWITCH – dừng"))
        tong += cash2
        tong0 += CT2_V0
        tong_mo += cash2 + m2
    if rows:
        rows += [("Tổng hệ thống", f"{tong:.2f}$ ({tong - tong0:+.2f})"), ("Tổng + lệnh mở", f"{tong_mo:.2f}$")]
    if fut is not None:
        mx = lim.get("max_trades_per_day", "?")
        if bo_chung:
            rows.append(("Hôm nay (C16)", f"{state.get('dem_ngay', 0)}/{mx} lệnh"))
        else:
            rows.append(("Hôm nay", f"{state.get('lo_ngay', 0):+.2f}$ ({state.get('dem_ngay', 0)}/{mx})"))
        for k in ("DK", "DKN"):
            if k not in an and vi and k in vi:
                rows.append((f"Hôm nay {TEN[k]}", f"{state.get('lo_ngay_dk_theo', {}).get(k, 0):+.2f}$ "
                                                   f"({state.get('dem_ngay_dk_theo', {}).get(k, 0)} lệnh)"))
        for k in sorted(k for k in (vi or {}) if k not in ("chung", "DK", "DKN") and k not in an):
            dv = state.get("dem_ngay_vi", {})
            rows.append((f"Hôm nay {TEN.get(k, k)}", f"{state.get('lo_ngay_vi', {}).get(k, 0):+.2f}$"
                         + (f" ({dv[k]} lệnh)" if k in dv else (" (0 lệnh)" if k == "L6B" else ""))))
        st = thong_ke(trades)
        rows += [("Lệnh đã đóng", str(st["n"])), ("Tỷ lệ thắng", f"{st['wr']:.0f}%"),
                 ("TB thắng", f"{st['aw']:+.2f}$"), ("TB thua", f"{st['al']:+.2f}$"),
                 ("Kỳ vọng/lệnh", f"{st['exp']:+.3f}$" + (" ⚠" if st["n"] and st["exp"] < 0 else "")),
                 ("Bot", "DỪNG MỞ (DUNG.txt)" if dung else ("đang chạy" if bot_chay else "KHÔNG CHẠY"))]
        if state.get("nghi"):
            rows.append(("Nghỉ", "C17 sau cắt lỗ"))
        if moc:
            rows.append(("Tính từ", f"reset 500$ {moc[:16]}"))
    phan += [("ke", None)] + [("dai", (" " + a, b + " ")) for a, b in rows]
    return "\n".join(["```", box_gop(phan), "```"])
