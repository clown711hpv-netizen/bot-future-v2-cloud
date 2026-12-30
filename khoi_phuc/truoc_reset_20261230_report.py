# -*- coding: utf-8 -*-
"""report.py – báo cáo cho cron Telegram (no_agent). In ra:
  - cảnh báo lệnh MỚI mở/đóng kể từ lần chạy trước (bộ đếm report_seen.json cạnh bot),
  - cảnh báo dòng log mới có 'LOI', cảnh báo trader.log đứng yên > 10 phút,
  - bảng trạng thái (đóng khung ┌─┬┐, trong ```, rộng ≤ 34 ký tự) khi có tin mới hoặc --table.
Không có gì mới → KHÔNG in gì (cron im lặng).

Chạy:  python -X utf8 -B report.py [--table]
"""
import argparse
import csv
import json
import os
import time

THU_MUC = os.path.dirname(os.path.abspath(__file__))
F_STATE = os.path.join(THU_MUC, "state.json")
F_TRADES = os.path.join(THU_MUC, "trades.csv")
F_LOG = os.path.join(THU_MUC, "trader.log")
F_SEEN = os.path.join(THU_MUC, "report_seen.json")
F_DUNG = os.path.join(THU_MUC, "DUNG.txt")
F_SB_DONG = os.path.join(THU_MUC, "sb_dong_lenh.csv")   # 15/12/2026 SBb1: R từng lệnh ShortSáng
RONG_TOI_DA = 34
PHUT_DUNG_YEN = 10
# Tên dễ hiểu (≤9 ký tự để bảng vừa màn hình điện thoại)
TEN = {"SB": "ShortSáng", "L6": "LongSập", "SEMA": "ShortEMA", "S2DINH": "Short2Đỉnh",
       "SPK": "ShortPK", "SRAU": "ShortRâu", "L2DAY": "Long2Đáy", "LPK": "LongPK", "LEMA": "LongEMA", "SB2": "ShortSáng2",
       "DK": "DuKích", "DKN": "DKNhanh", "L6B": "LongSập2"}



def _gio_sv():
    """Giờ server Binance (ms) như trader.py (giờ máy − lệch đo từ header Date); lỗi → giờ máy."""
    try:
        import data
        if not data._LECH:
            data.gia_futures()
        return data.gio_server_ms()
    except Exception:
        return time.time() * 1000

def doc_json(p, mac_dinh):
    for _ in range(20):
        try:
            with open(p, encoding="utf-8") as f:
                return json.load(f)
        except FileNotFoundError:
            return mac_dinh
        except (PermissionError, json.JSONDecodeError):
            time.sleep(0.15)
    return mac_dinh


def ghi_json(p, obj):
    tmp = f"{p}.{os.getpid()}.tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(obj, f, ensure_ascii=False)
    for _ in range(20):
        try:
            os.replace(tmp, p)
            return
        except PermissionError:
            time.sleep(0.15)


def box(rows, header=None):
    """Bảng khung đơn. rows: list các tuple chuỗi. Tự cắt cột cho vừa RONG_TOI_DA."""
    allr = ([header] if header else []) + rows
    n = len(allr[0])
    w = [max(len(str(r[i])) for r in allr) for i in range(n)]
    while sum(w) + 3 * n + 1 > RONG_TOI_DA:     # cắt cột rộng nhất
        j = w.index(max(w))
        w[j] -= 1
    cat = lambda s, k: (s if len(s) <= k else s[:k - 1] + "…")
    line = lambda l, m, r: l + m.join("─" * (x + 2) for x in w) + r
    out = [line("┌", "┬", "┐")]
    for k, r in enumerate(allr):
        cells = []
        for i, x in enumerate(r):
            x = cat(str(x), w[i])
            cells.append(" " + (x.ljust(w[i]) if i == 0 else x.rjust(w[i])) + " ")
        out.append("│" + "│".join(cells) + "│")
        if header and k == 0:
            out.append(line("├", "┼", "┤"))
    out.append(line("└", "┴", "┘"))
    return "\n".join(out)


def doc_trades():
    if not os.path.exists(F_TRADES):
        return []
    with open(F_TRADES, encoding="utf-8", newline="") as f:
        return list(csv.DictReader(f))


def thong_ke(dong):
    pnl = [float(r["pnl_usd"]) for r in dong if r["su_kien"] == "DONG" and r["pnl_usd"]]
    win = [x for x in pnl if x > 0]
    loss = [x for x in pnl if x <= 0]
    n = len(pnl)
    return {"n": n, "wr": len(win) / n * 100 if n else 0, "aw": sum(win) / len(win) if win else 0,
            "al": sum(loss) / len(loss) if loss else 0, "exp": sum(pnl) / n if n else 0, "tong": sum(pnl)}


def box_gon(rows, header):
    """Bảng khung gọn (không đệm khoảng trắng) – kiểu bảng ARENA cũ."""
    allr = [header] + rows
    w = [max(len(str(r[i])) for r in allr) for i in range(len(header))]
    line = lambda l, m, r: l + m.join("─" * x for x in w) + r
    out = [line("┌", "┬", "┐")]
    for k, r in enumerate(allr):
        out.append("│" + "│".join(str(x).ljust(w[i]) if i == 0 else str(x).rjust(w[i])
                                   for i, x in enumerate(r)) + "│")
        if k == 0:
            out.append(line("├", "┼", "┤"))
    out.append(line("└", "┴", "┘"))
    return "\n".join(out)


def box_gop(phan):
    """Bảng gộp nhiều phần. phan = list (loai, dữ liệu): ("hang"/"tieu", tuple 6 ô)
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


# 12/12/2026: bot CT-2.0 (thư mục ../bot-ct2, chạy riêng, ví 500$) hiện chung bảng
CT2_DIR = os.path.join(os.path.dirname(THU_MUC), "bot-ct2")
CT2_V0 = 500.0


# 28/12/2026: CT2 đã chuyển lên GitHub Actions (repo clown711hpv-netizen/bot-ct2-cloud, tự báo Telegram vào/ra).
# File local ../bot-ct2 đã đóng băng → ẩn ở đây để không báo trùng. Quay về local: đặt CT2_TREN_GITHUB = False.
CT2_TREN_GITHUB = True
# 28/12/2026: bot-future-v2 (ShortSáng + DuKích) đã chuyển lên GitHub Actions (repo clown711hpv-netizen/bot-future-v2-cloud,
# tự báo Telegram vào/ra). Bản local đã dừng, file đóng băng → report local IM LẶNG (không báo trùng).
# Quay về local: đặt FUTURE_TREN_GITHUB = False (xem tu_dieu_chinh_nhat_ky.md 28/12/2026).
FUTURE_TREN_GITHUB = False


def ct2_doc():
    """(state, trades) của bot CT2 hoặc None nếu chưa có."""
    if CT2_TREN_GITHUB:
        return None
    f = os.path.join(CT2_DIR, "state_ct2.json")
    if not os.path.exists(f):
        return None
    st = doc_json(f, {})
    tr = []
    ft = os.path.join(CT2_DIR, "trades_live_ct2.csv")
    if os.path.exists(ft):
        with open(ft, encoding="utf-8", newline="") as fh:
            tr = list(csv.DictReader(fh))
    return st, tr


def ct2_mo(st, gia):
    """Lãi/lỗ lệnh CT2 đang mở (chưa trừ phí ra) + funding đã nhận."""
    return sum(p["side"] * (gia.get(s, p["entry"]) - p["entry"]) * p["qty"] + p.get("fund", 0)
               for s, p in st.get("pos", {}).items())


def an_bang():
    """01/12/2026 Tuấn Anh: setup bị bỏ khỏi bảng Telegram (bat_tay.json → an_bang)."""
    try:
        return set(doc_json(os.path.join(THU_MUC, "bat_tay.json"), {}).get("an_bang", []))
    except Exception:
        return set()


def bang_bot(state, trades, gop=False):
    """Mỗi setup đang chạy giấy 1 dòng: Lãi đã chốt | thắng/tổng | MDD % vốn đầu | lãi/lỗ lệnh đang mở."""
    v0 = state.get("von_dau", 100.0)
    ds = set()
    try:
        ds |= set(doc_json(os.path.join(THU_MUC, "bat_tay.json"), {}).get("setups", []))
        for k, c in doc_json(os.path.join(THU_MUC, "params.json"), {}).get("setups", {}).items():
            if c.get("enabled"):
                ds.add(k)
    except Exception:
        pass
    ds |= {r["setup"] for r in trades}
    ds -= an_bang()
    mo = {}
    vt = state.get("vi_the", [])
    if vt:
        try:
            import data, engine as E
            lim = doc_json(os.path.join(THU_MUC, "limits.json"), {})
            gia = data.gia_futures()
            for p in vt:
                mo[p["setup"]] = mo.get(p["setup"], 0) + E.pnl_usd(p, gia.get(p["sym"], p["entry"]), "MO", lim)
        except Exception:
            pass
    rows = []
    vd = state.get("vi_dau", {})
    for s in ds:
        pnl = [float(r["pnl_usd"]) for r in trades if r["setup"] == s and r["su_kien"] == "DONG" and r["pnl_usd"]]
        cum = dinh = mdd = 0.0
        for x in pnl:
            cum += x
            dinh = max(dinh, cum)
            mdd = max(mdd, dinh - cum)
        vs = vd.get(s, v0) if (s in vd and s != "chung") else v0  # MDD bot có ví riêng (DK/DKN/L6…) theo vốn ví (500$)
        rows.append((TEN.get(s, s), sum(pnl), f"{sum(1 for x in pnl if x > 0)}/{len(pnl)}", f"{mdd / vs * 100:.1f}%",
                     f"{mo.get(s, 0):+.2f}", s))
    c2 = ct2_doc()
    if c2 and "CT2" not in an_bang():
        st2, tr2 = c2
        pnl = [float(x["net"]) for x in tr2]
        cum = dinh = mdd = 0.0
        for x in pnl:
            cum += x; dinh = max(dinh, cum); mdd = max(mdd, dinh - cum)
        try:
            import data
            g2 = data.gia_futures() if st2.get("pos") else {}
        except Exception:
            g2 = {}
        mo["CT2"] = ct2_mo(st2, g2)
        rows.append(("CT2.0", sum(pnl), f"{sum(1 for x in pnl if x > 0)}/{len(pnl)}", f"{mdd / CT2_V0 * 100:.1f}%",
                     f"{mo['CT2']:+.2f}", "CT2"))
    rows.sort(key=lambda r: (-(r[1] + mo.get(r[5], 0)) if gop else -r[1], r[0]))
    if gop:   # Bot | Chốt | Mở | Tổng lời/lỗ | Lệnh | Thắng | Thua | MDD  (14/12 Tuấn Anh: tách cột thắng)
        out = []
        for r in rows:
            w, n = (int(x) for x in r[2].split("/"))
            out.append((r[0], f"{r[1]:+.2f}", r[4], f"{r[1] + float(r[4]):+.2f}", str(n), str(w), str(n - w), r[3]))
        return out
    rows = [(r[0], f"{r[1]:+.2f}") + r[2:5] for r in rows]
    return box_gon(rows, ("Bot", "Lãi", "Thắng", "MDD", "Mở"))


def sb_r_tb(p=None):
    """15/12/2026 SBb1 (Tuấn Anh): số chính đánh giá ShortSáng = R TRUNG BÌNH MỖI LỆNH = trung bình cột pnl_R của
    sb_dong_lenh.csv (mỗi lệnh 1 phiếu; KHÔNG dùng tổng $ / tổng rủi ro). Trả (r_tb, số lệnh) hoặc None nếu chưa có."""
    try:
        with open(p or F_SB_DONG, encoding="utf-8", newline="") as f:
            r = [float(x["pnl_R"]) for x in csv.DictReader(f) if (x.get("pnl_R") or "").strip()]
    except Exception:
        return None
    return (sum(r) / len(r), len(r)) if r else None


def bang_trang_thai(state, trades, bot_chay):
    st = thong_ke(trades)
    v0 = state.get("von_dau", 100.0)
    v = state.get("von", v0)
    vm = state.get("von_mo", v)
    tt = "DỪNG MỞ (DUNG.txt)" if os.path.exists(F_DUNG) else ("đang chạy" if bot_chay else "KHÔNG CHẠY")
    vi = state.get("vi")
    if vi:     # 01/12/2026: ví chung + ví riêng DuKích / DKNhanh
        vd, vmo = state.get("vi_dau", {}), state.get("vi_mo", {})
        rows = [("Vốn chung", f"{v:.2f}$"), ("Chung + lệnh mở", f"{vm:.2f}$"), ("Lãi/lỗ chung", f"{v - v0:+.2f}$")]
        them = sorted(k for k in vi if k not in ("chung", "DK", "DKN"))      # ví riêng thêm (vd L6 = LongSập)
        for k in [x for x in ["DK", "DKN"] + them if x not in an_bang()]:
            rows.append((f"Ví {TEN.get(k, k)}", f"{vi.get(k, 0):.2f}$ ({vi.get(k, 0) - vd.get(k, 500.0):+.2f})"))
            if any(p.get("setup") == k for p in state.get("vi_the", [])) and k in vmo:
                rows.append((f"{TEN.get(k, k)} + lệnh mở", f"{vmo[k]:.2f}$"))
        tong = sum(vi.values())
        tong0 = sum(vd.values()) if vd else tong
        tong_mo = state.get('von_mo_tong', tong)
        c2 = ct2_doc()
        if c2 and "CT2" not in an_bang():
            st2 = c2[0]
            cash2 = float(st2.get("cash", CT2_V0))
            rows.append(("Ví CT2.0", f"{cash2:.2f}$ ({cash2 - CT2_V0:+.2f})"))
            if st2.get("pos"):
                try:
                    import data
                    m2 = ct2_mo(st2, data.gia_futures())
                except Exception:
                    m2 = 0.0
                rows.append(("CT2.0 + lệnh mở", f"{cash2 + m2:.2f}$"))
            else:
                m2 = 0.0
            if st2.get("killed"):
                rows.append(("CT2.0", "⛔ KILL SWITCH – dừng"))
            tong += cash2; tong0 += CT2_V0; tong_mo += cash2 + m2
        rows += [("Tổng hệ thống", f"{tong:.2f}$ ({tong - tong0:+.2f})"),
                 ("Tổng + lệnh mở", f"{tong_mo:.2f}$")]
    else:
        rows = [("Vốn đã chốt", f"{v:.2f}$"), ("Vốn + lệnh mở", f"{vm:.2f}$"), ("Lãi/lỗ", f"{v - v0:+.2f}$")]
    rows += [
            ("Hôm nay", f"{state.get('lo_ngay', 0):+.2f}$ ({state.get('dem_ngay', 0)}/{doc_json(os.path.join(THU_MUC, 'limits.json'), {}).get('max_trades_per_day', '?')})"),
            ("Hôm nay DuKích", f"{state.get('lo_ngay_dk_theo', {}).get('DK', 0):+.2f}$ ({state.get('dem_ngay_dk_theo', {}).get('DK', 0)} lệnh)"),
            (f"Hôm nay DKNhanh", f"{state.get('lo_ngay_dk_theo', {}).get('DKN', 0):+.2f}$ ({state.get('dem_ngay_dk_theo', {}).get('DKN', 0)} lệnh)")]
    rows = [r for r in rows if not (("DuKích" in r[0] and "DK" in an_bang()) or ("DKNhanh" in r[0] and "DKN" in an_bang()))]
    for k in sorted(k for k in (vi or {}) if k not in ("chung", "DK", "DKN") and k not in an_bang()):
        dv = state.get("dem_ngay_vi", {})          # 05/12/2026: L6B đếm lệnh riêng (không tính vào x/30 chung)
        rows.append((f"Hôm nay {TEN.get(k, k)}", f"{state.get('lo_ngay_vi', {}).get(k, 0):+.2f}$"
                     + (f" ({dv[k]} lệnh)" if k in dv else (" (0 lệnh)" if k == "L6B" else ""))))
    rows += [
            ("Lệnh đã đóng", str(st["n"])), ("Tỷ lệ thắng", f"{st['wr']:.0f}%"),
            ("TB thắng", f"{st['aw']:+.2f}$"), ("TB thua", f"{st['al']:+.2f}$"),
            ("Kỳ vọng/lệnh", f"{st['exp']:+.3f}$" + (" ⚠" if st["n"] and st["exp"] < 0 else "")),
            ("Bot", tt)]
    if state.get("nghi"):
        rows.append(("Nghỉ", "C17 sau cắt lỗ"))
    NG = {"LongSập": "LSập", "ShortSáng": "SSáng", "ShortSáng2": "SSáng2", "ShortEMA": "SEMA",
          "DuKích": "DK", "DKNhanh": "DKN", "LongSập2": "LSập2"}
    phan = [("tieu", ("Bot", "Chốt", "Mở", "Tổng", "Lệnh", "Thắng", "Thua", "MDD")), ("ke", None)]
    phan += [("hang", r) for r in bang_bot(state, trades, gop=True)]
    if "SB" not in an_bang():                  # 15/12/2026 SBb1: dòng riêng R TB/lệnh ShortSáng (giữ bảng gọn)
        x = sb_r_tb()
        phan += [("dai", (" ShortSáng R TB/lệnh", (f"{x[0]:+.3f}R ({x[1]} lệnh)" if x else "–") + " "))]
    vt = state.get("vi_the", [])
    c2 = ct2_doc()
    pos2 = c2[0].get("pos", {}) if (c2 and "CT2" not in an_bang()) else {}
    if vt or pos2:
        try:
            import data, engine as E
            lim = doc_json(os.path.join(THU_MUC, "limits.json"), {})
            gia = data.gia_futures()
        except Exception:
            gia, E = {}, None
        phan += [("ke", None), ("dai", (f" LỆNH ĐANG MỞ ({len(vt) + len(pos2)})", "")),
                 ("tieu", ("Coin", "Bot", "Vào", "Nay", "Lãi$", "%giá", "Fund", "Mở")), ("ke", None)]
        for p in vt:
            g = gia.get(p["sym"])
            ll = E.pnl_usd(p, g, "MO", lim) if (g and E) else None
            ch = (g / p["entry"] - 1) * 100 * p["side"] if g else 0.0
            ten = TEN.get(p["setup"], p["setup"])
            phut = int((_gio_sv() - p.get("t_open", 0)) / 60000)      # t_open là giờ server (01/12/2026)
            phan.append(("hang", (p["sym"].replace("USDT", ""),
                                  NG.get(ten, ten), f"{p['entry']:.5g}", f"{g:.5g}" if g else "?",
                                  f"{ll:+.2f}" if ll is not None else "?", f"{ch:+.2f}%",
                                  f"{-p.get('funding', 0):+.2f}", f"{phut // 60}h{phut % 60:02d}")))
        for s, p in pos2.items():
            g = gia.get(s)
            ll = p["side"] * (g - p["entry"]) * p["qty"] if g else None
            ch = (g / p["entry"] - 1) * 100 * p["side"] if g else 0.0
            phut = int((time.time() * 1000 - p.get("t_in", 0)) / 60000)
            phan.append(("hang", (s.replace("USDT", ""), "CT2", f"{p['entry']:.5g}", f"{g:.5g}" if g else "?",
                                  f"{ll:+.2f}" if ll is not None else "?", f"{ch:+.2f}%",
                                  f"{p.get('fund', 0):+.2f}", f"{phut // 60}h{phut % 60:02d}")))
    phan += [("ke", None)] + [("dai", (" " + a, b + " ")) for a, b in rows]
    out = ["```", box_gop(phan), "```"]
    return "\n".join(out)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--table", action="store_true")
    a = ap.parse_args()
    if FUTURE_TREN_GITHUB:
        if a.table:
            print("bot-future-v2 đang chạy trên GitHub Actions (repo clown711hpv-netizen/bot-future-v2-cloud) – "
                  "bảng local đã đóng băng, xem state.json trong repo.")
        return
    seen = doc_json(F_SEEN, {"trades": 0, "log_pos": 0, "canh_bao_dung": False})
    trades = doc_trades()
    state = doc_json(F_STATE, {})
    tin = []
    # 1) lệnh mới
    moi = trades[seen.get("trades", 0):] if len(trades) >= seen.get("trades", 0) else trades
    for r in moi:
        huong = r["huong"]
        coin = r["sym"].replace("USDT", "")
        if r["su_kien"] == "MO":
            tin.append(f"🟢 MỞ {huong} {coin} ({TEN.get(r['setup'], r['setup'])}) @{r['gia']} SL {r['sl']} TP {r['tp']} · "
                       f"ký quỹ {r['ky_quy']}$ x{r['don_bay']}")
        else:
            pnl = float(r["pnl_usd"] or 0)
            vi = r.get("vi")
            nhan = f"ví {TEN.get(vi, vi)}" if vi and vi != "chung" else ("vốn chung" if vi == "chung" else "vốn")
            tin.append(f"{'✅' if pnl > 0 else '❌'} ĐÓNG {huong} {coin} ({TEN.get(r['setup'], r['setup'])}) {r['ly_do']} @{r['gia']} "
                       f"{pnl:+.2f}$ · {nhan} {float(r['von_sau']):.2f}$")
    seen["trades"] = len(trades)
    # 12/12/2026: sự kiện bot CT2 (vào / đóng lệnh) → báo + gửi bảng
    c2 = ct2_doc()
    if c2:
        st2, tr2 = c2
        pos_cu = set(seen.get("ct2_pos", []))
        for s, p in st2.get("pos", {}).items():
            if s not in pos_cu:
                tin.append(f"🟢 MỞ {'LONG' if p['side'] > 0 else 'SHORT'} {s.replace('USDT', '')} (CT2.0) @{p['entry']:.6g} "
                           f"SL {p['stop']:.6g} · KL {p['qty'] * p['entry']:.0f}$ · rủi ro {p['risk0']:.2f}$")
        n2 = seen.get("ct2_trades", 0)
        for x in (tr2[n2:] if len(tr2) >= n2 else tr2):
            net = float(x["net"])
            tin.append(f"{'✅' if net > 0 else '❌'} ĐÓNG {x['side']} {x['sym'].replace('USDT', '')} (CT2.0) {x['reason']} "
                       f"@{x['px_out']} {net:+.2f}$ · ví CT2.0 {float(st2.get('cash', 0)):.2f}$")
        seen["ct2_pos"] = sorted(st2.get("pos", {}))
        seen["ct2_trades"] = len(tr2)
    # 2) log mới có LOI + 3) log đứng yên
    bot_chay = False
    if os.path.exists(F_LOG):
        size = os.path.getsize(F_LOG)
        pos = seen.get("log_pos", 0)
        if pos > size:
            pos = 0
        with open(F_LOG, "rb") as f:
            f.seek(pos)
            moi_log = f.read().decode("utf-8", "replace").splitlines()
        seen["log_pos"] = size
        loi = [x for x in moi_log if " LOI " in x or x.split(" ", 2)[-1].startswith("LOI")]
        # 24/12/2026 Tuấn Anh: CHỈ báo khi vào/ra lệnh (+ báo 13:00) → không gửi cảnh báo LỖI/đứng yên lên Telegram
        # (cron 13:00 tự kiểm lỗi vận hành). Bản cũ: old/report_20261224_1100_chiVaoRa.py
        phut = (time.time() - max(os.path.getmtime(F_LOG),
                                  os.path.getmtime(F_STATE) if os.path.exists(F_STATE) else 0)) / 60
        bot_chay = phut <= PHUT_DUNG_YEN
        seen["canh_bao_dung"] = not bot_chay
    bay_gio = time.time()
    dinh_ky = False   # 24/12/2026: bỏ bảng định kỳ 10 phút
    if tin or a.table or dinh_ky:
        seen["bang_luc"] = bay_gio
    ghi_json(F_SEEN, seen)
    if tin or a.table or dinh_ky:
        if tin:
            print("\n".join(tin))
        print(bang_trang_thai(state, trades, bot_chay))


if __name__ == "__main__":
    main()
