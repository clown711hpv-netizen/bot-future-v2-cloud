# -*- coding: utf-8 -*-
"""trader.py – bot PAPER (tiền ảo 100 USD) cho Binance USDT-M. KHÔNG có khoá API, KHÔNG gọi endpoint
đặt lệnh: chỉ đọc giá công khai qua data.py (danh sách trắng host + đường dẫn).

Vòng lặp mỗi 60 giây:
  1) Quản lý vị thế mở: duyệt nến 1m từ lần kiểm trước + giá ticker sống → SL / TP / dời hoà vốn /
     khoá lãi / thanh lý / funding / G5 / hết giờ / C11 (dùng chung engine.py với backtest).
  2) Khi vừa đóng nến 15m/1h: chấm tín hiệu trên NẾN ĐÃ ĐÓNG (rules.py), vào lệnh ở GIÁ TICKER SỐNG.
     Setup đang tắt trong params.json → chỉ ghi SHADOW vào log/shadow.csv.
  3) Giới hạn cứng limits.json (đọc lại mỗi vòng, code không ghi), DUNG.txt = dừng mở lệnh mới.

Chạy:  python -X utf8 -B trader.py            (vòng lặp)
       python -X utf8 -B trader.py --once     (1 vòng với giá thật rồi thoát)
       python -X utf8 -B trader.py --self-test
"""
import argparse
import csv
import json
import os
import sys
import tempfile
import threading
import time
import traceback

import data
import engine as E
import rules as R

THU_MUC = os.path.dirname(os.path.abspath(__file__))
P = {"state": "state.json", "trades": "trades.csv", "log": "trader.log", "dung": "DUNG.txt",
     "params": "params.json", "limits": "limits.json", "shadow": "shadow.csv"}
COT_TRADES = ["id", "thoi_gian_vn", "su_kien", "setup", "sym", "huong", "gia", "sl", "tp", "ky_quy",
              "don_bay", "ly_do", "pnl_usd", "von_sau", "vi"]     # von_sau = vốn của VÍ ghi ở cột 'vi' (01/12/2026)
H, M15, D = R.H, R.M15, R.D


def duong(ten):
    return os.path.join(THU_MUC, P[ten])


# Tuấn Anh 26/11: setup buổi sáng xét 1h–12h (mốc trượt); setup khác quét mỗi 3 phút trên nến H1 đang chạy
R.CUA_SO_SB = (1.0, 12.0)
R.CUA_SO_L6 = (0.0, 24.0)   # Tuấn Anh 27/11: LongSập quét cả ngày
R.SANG_TRUOT = True
R.CUA_SO_SB2 = R.CUA_SO_SB          # SB2 xét cùng cửa sổ 1h–12h mốc trượt như SB
QUET_MS = 30_000             # Tuấn Anh 28/11: mọi bot quét mỗi 30 giây (trước 3 phút)
QUET_SEMA_MS = 60_000        # Tuấn Anh 27/11: ShortEMA quét mỗi 1 phút
QUET_L6_MS = 90_000          # Tuấn Anh 27/11: LongSập quét mỗi 1,5 phút
M5 = 300_000
DK_TRE_MAX_MS = {"DKN": 90_000, "DK": 120_000}   # chấm DK/DKN chỉ khi nến vừa đóng ≤ chừng này (tránh vào trễ)
# 01/12/2026 (Tuấn Anh duyệt): MỌI setup dùng GIỜ SERVER Binance. Máy nhanh hơn Binance ~87 s nên trước đây
# 'nến đã đóng' theo giờ máy = nến server CHƯA ĐÓNG. Nay một cơ chế chung: bay_gio() = giờ máy − lệch đo
# từ header Date (data.lech_ms) cho: nến đã đóng, mốc quét T3/T60/T90/T15/T1, cửa sổ giờ SB/SB2/L6, ngày VN,
# deadline giữ lệnh, funding, thời gian log/trades. state cũ (giờ máy) được quy đổi 1 lần khi khởi động.
_DA_GHI_SHADOW = set()
CHI_SHADOW = {"L6B"}         # 01/12/2026: L6B (LongSập2) ĐẠT backtest nhưng CHỈ ghi shadow; muốn chạy giấy → thêm vào bat_tay.json
# 05/12/2026 (L6B24): L6B xét cả ngày, KHÔNG tính vào max_trades_per_day (C16) và KHÔNG 1 lần/coin/ngày (da_vao)
# – thay bằng nghỉ coin nghi_h sau SL (như DK). Mỗi tín hiệu (coin, nến T) chỉ vào 1 lần (state.l6b_da_vao).
KHONG_DEM_NGAY = {"L6B"}
# 15/12/2026 SBkhop (Tuấn Anh): setup SB khớp SL/TP theo engine.sb_buoc (nến chứa giờ vào chỉ xét giá sau giờ vào,
# SL cũ trước BE, BE hiệu lực từ nến sau, chạm cả SL+TP → SL, SL khớp ở SL+0,1%, gap mở cửa → giá mở+0,1%).
# Setup khác giữ logic cũ. Ghi dữ liệu phân tích lúc vào lệnh SB vào sb_vao_lenh.csv (lỗi → ô rỗng, không chặn lệnh).
KHOP_SB_SETUPS = {"SB"}
# 15/12/2026 SBb1 (Tuấn Anh): lúc khởi động đối chiếu trades.csv (dòng DONG của SB) với sb_dong_lenh.csv theo id và
# ghi bù dòng thiếu. MỐC: chỉ DONG có thoi_gian_vn ≥ SB_GHI_BU_TU (= lúc sb_dong_lenh.csv bắt đầu có, bản SBmae
# 15/12/2026 09:10 giờ server/VN) → KHÔNG bù 16 lệnh SB lịch sử trước đó. Muốn bù từ mốc khác phải đặt cờ rõ ràng
# limits.json 'sb_ghi_bu_tu' = "YYYY-mm-dd HH:MM:SS".
SB_GHI_BU_TU = "2026-12-15 09:10:00"
M1 = 60_000
# 15/12/2026 SBmae (Tuấn Anh): khoá ghi file cấp module – MỌI ghi CSV (trades.csv, shadow.csv, sb_vao_lenh.csv,
# sb_dong_lenh.csv) và ghi state.json đi qua KHOA_GHI; tiêu đề + dòng ghi trong CÙNG vùng khoá (luồng nền ghi
# sb_vao_lenh không xen dòng / không lặp tiêu đề). Log dùng khoá riêng KHOA_LOG (không lồng khoá → không deadlock).
KHOA_GHI = threading.Lock()
KHOA_LOG = threading.Lock()
# 15/12/2026 SBR (Tuấn Anh): sau khi ĐÓNG lệnh SB, MAE/MFE nến thoát tính lại bằng aggTrades TRƯỚC lúc khớp – tải
# trong LUỒNG NỀN (SB_DONG_NEN) → lỗi/chậm mạng không chặn việc đóng (lệnh đã đóng + trades.csv/state đã ghi trước);
# sb_dong_lenh.csv ghi sau, price_src thêm hậu tố |agg / |khong_agg / |khong_can_agg.
SB_DONG_NEN = True
_SB_DONG_LUONG = []                             # luồng nền gần nhất (self-test chờ join)


def _ticks_mac_dinh(sym, tu, den):
    """Nguồn aggTrades mặc định khi đóng lệnh SB ở giá thị trường (TIME/G5/C11). Self-test thay bằng hàm giả."""
    return data.giao_dich_khoang(sym, tu, min(den, bay_gio()))


TICKS_DONG_SB = _ticks_mac_dinh
L6B_TRE_MAX_MS = 180_000      # vào lệnh L6B chỉ khi nến tín hiệu vừa đóng ≤ 3 phút (lab vào ở giá mở nến kế tiếp)


def bat_tay():
    """Setup người dùng BẬT TAY dù backtest chưa đạt (bat_tay.json, code không ghi)."""
    try:
        with open(os.path.join(THU_MUC, "bat_tay.json"), encoding="utf-8") as fh:
            return set(json.load(fh).get("setups", []))
    except Exception:
        return set()


def gio_vn_str(ms=None):
    ms = ms if ms is not None else bay_gio()
    return time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime((ms + R.VN) / 1000))


def bay_gio():
    """Giờ SERVER Binance (ms) = giờ máy − lệch (trung vị mẫu header Date, data.lech_ms). Chưa có mẫu → giờ máy."""
    return data.gio_server_ms()


def doi_state_sang_gio_server(state):
    """Quy đổi 1 lần các mốc giờ trong state cũ (ghi theo giờ máy) sang giờ server. Cần ≥3 mẫu lệch."""
    if state.get("gio_server"):
        return 0
    for _ in range(5):
        if len(data._LECH) >= 3:
            break
        data.gia_futures()
    lech = data.lech_ms()
    for pos in state.get("vi_the", []):
        for k in ("t_open", "t_kiem", "deadline"):
            if isinstance(pos.get(k), (int, float)):
                pos[k] = int(pos[k] - lech)
    for k in ("bar_da_xet", "l6_da_xet", "sema_da_xet"):
        if isinstance(state.get(k), (int, float)):
            state[k] = int(state[k] - lech)
    for k, v in list(state.get("dk_nghi", {}).items()):
        state["dk_nghi"][k] = int(v - lech)
    state["gio_server"] = {"tu": gio_vn_str(), "lech_luc_doi_ms": lech}
    return lech


def tach_lo_ngay_dk(state):
    """01/12/2026: chuyển lỗ ngày gộp DK+DKN sang RIÊNG từng bot (1 lần), dựng lại từ trades.csv hôm nay."""
    if "lo_ngay_dk_theo" in state:
        return None
    lo, dem = {}, {}
    ngay = state.get("ngay")
    if ngay is not None and os.path.exists(duong("trades")):
        with open(duong("trades"), encoding="utf-8") as f:
            for r in csv.DictReader(f):
                if r.get("setup") not in R.DK_SETUPS:
                    continue
                try:
                    t = time.strptime(r["thoi_gian_vn"], "%Y-%m-%d %H:%M:%S")
                except Exception:
                    continue
                import calendar
                ms = calendar.timegm(t) * 1000 - R.VN
                if R.dau_ngay_vn(ms) != ngay:
                    continue
                if r["su_kien"] == "DONG" and r.get("pnl_usd"):
                    lo[r["setup"]] = lo.get(r["setup"], 0.0) + float(r["pnl_usd"])
                elif r["su_kien"] == "MO":
                    dem[r["setup"]] = dem.get(r["setup"], 0) + 1
    state["lo_ngay_dk_theo"], state["dem_ngay_dk_theo"] = lo, dem
    return lo, dem


# --------------------------------------------------------------------------- VÍ VỐN RIÊNG (01/12/2026)
# Tuấn Anh: DK (DuKích) và DKN (DKNhanh) mỗi bot 1 VÍ RIÊNG (khởi điểm limits.von_vi_<bot>_usd = 500$),
# tách khỏi ví chung của các bot cũ (L6, SEMA, SB, SB2, L6B…). state['vi'] = {'chung','DK','DKN'};
# state['von'] LUÔN = state['vi']['chung'] (mọi giới hạn cũ: cỡ lệnh, ký quỹ, lỗ ngày 5% tính trên ví chung).
# Mỗi ví: cỡ lệnh theo vốn ví, tổng ký quỹ ≤ vốn ví, pnl (đã gồm phí + funding) cộng vào ví, lỗ ngày theo
# vốn đầu ngày của ví (state['vi_dau_ngay']). Luật 1 vị thế/coin, DUNG.txt, C11: vẫn chung toàn hệ thống.
# 01/12/2026 (viL6): thêm ví riêng TỔNG QUÁT cho setup KHÔNG thuộc DK/DKN (limits.vi_rieng_setups, vd ["L6"]).
# VI_THEM = các ví thêm ĐÃ có trong state['vi'] (đặt lúc khởi động sau chuyển đổi → sửa limits khi bot đang chạy
# không đổi ví giữa chừng). Ví thêm giữ luật vào lệnh của nhóm cũ (C16 đếm chung, 1 lần/coin/ngày, C17), chỉ
# tách: cỡ lệnh + tổng ký quỹ theo vốn ví, pnl/phí/funding vào ví, lỗ ngày riêng state['lo_ngay_vi'][S]
# ≥ max_loss_day_pct_S % vốn đầu ngày ví S (không còn tính vào lỗ ngày 5% / ký quỹ ví chung).
VI_THEM = set()


def vi_them_limits(limits):
    return [s for s in (limits or {}).get("vi_rieng_setups", []) if s not in R.DK_SETUPS and s != "chung"]


def dat_vi_them(state):
    VI_THEM.clear()
    VI_THEM.update(k for k in state.get("vi", {}) if k != "chung" and k not in R.DK_SETUPS)
    return set(VI_THEM)


def vi_cua(setup):
    return setup if (setup in R.DK_SETUPS or setup in VI_THEM) else "chung"


def von_vi(state, vi):
    return state["von"] if vi == "chung" else state.get("vi", {}).get(vi, state["von"])


def cong_von_vi(state, vi, pnl):
    if vi == "chung" or "vi" not in state:
        state["von"] += pnl
        if "vi" in state:
            state["vi"]["chung"] = state["von"]
    else:
        state["vi"][vi] = state["vi"].get(vi, 0.0) + pnl
    return von_vi(state, vi)


def von_dau_ngay_vi(state, vi):
    return state["von_dau_ngay"] if vi == "chung" else state.get("vi_dau_ngay", {}).get(vi, state["von_dau_ngay"])


def chuyen_von_rieng(state, limits):
    """1 lần (cờ state['vi_rieng']): ví DK/DKN = von_vi_<bot>_usd + tổng pnl các lệnh bot đó đã đóng (trades.csv);
    ví chung = vốn hiện tại − pnl DK − pnl DKN. Vốn đầu ngày tách tương tự (pnl đóng trước ngày VN hiện tại).
    Thêm cột 'vi' vào tiêu đề trades.csv. Lệnh DK/DKN đang mở tự thuộc ví của bot (theo setup)."""
    if state.get("vi_rieng"):
        return None
    import calendar
    v0 = {s: float(limits.get(f"von_vi_{s}_usd", 500.0)) for s in R.DK_SETUPS}
    pnl, truoc = {s: 0.0 for s in R.DK_SETUPS}, {s: 0.0 for s in R.DK_SETUPS}
    ngay = state.get("ngay")
    p = duong("trades")
    if os.path.exists(p):
        with open(p, encoding="utf-8", newline="") as f:
            for r in csv.DictReader(f):
                if r.get("setup") not in R.DK_SETUPS or r.get("su_kien") != "DONG" or not r.get("pnl_usd"):
                    continue
                x = float(r["pnl_usd"])
                pnl[r["setup"]] += x
                try:
                    ms = calendar.timegm(time.strptime(r["thoi_gian_vn"], "%Y-%m-%d %H:%M:%S")) * 1000 - R.VN
                except Exception:
                    ms = None
                if ngay is not None and ms is not None and ms < ngay:
                    truoc[r["setup"]] += x
        with open(p, encoding="utf-8", newline="") as f:
            noi = f.read()
        dau, _, than = noi.partition("\n")
        if dau.strip().split(",")[-1] != "vi":
            with KHOA_GHI:                     # 15/12/2026 SBmae: mọi ghi CSV trong cùng khoá
                with open(p + ".vi.tmp", "w", encoding="utf-8", newline="") as f:
                    f.write(dau.rstrip("\r") + ",vi" + ("\r\n" if dau.endswith("\r") else "\n") + than)
                os.replace(p + ".vi.tmp", p)
    von_cu, vdn_cu = state["von"], state.get("von_dau_ngay", state["von"])
    chung = von_cu - sum(pnl.values())
    state["vi"] = {"chung": chung, **{s: v0[s] + pnl[s] for s in R.DK_SETUPS}}
    state["vi_dau"] = {"chung": state.get("von_dau", limits["von_ao_usd"]), **v0}
    state["vi_dau_ngay"] = {"chung": vdn_cu - sum(truoc.values()), **{s: v0[s] + truoc[s] for s in R.DK_SETUPS}}
    state["von"], state["von_dau_ngay"] = chung, state["vi_dau_ngay"]["chung"]
    state["vi_rieng"] = {"tu": gio_vn_str(), "von_cu": von_cu, "von_dau_ngay_cu": vdn_cu, "pnl_da_dong": pnl,
                         "pnl_truoc_hom_nay": truoc, "von_khoi_diem": v0}
    return state["vi_rieng"]


def chuyen_vi_them(state, limits):
    """1 lần cho MỖI setup S trong limits.vi_rieng_setups (cờ state['vi_rieng_<S>']), cần state đã có ví (vi_rieng):
    ví S = von_vi_S_usd + tổng pnl S đã đóng (trades.csv); ví chung = vốn chung − pnl S (như thể S chưa từng chạy
    trên vốn chung). Vốn đầu ngày: chung − pnl S trước hôm nay, ví S = v0 + pnl S trước hôm nay. Lỗ ngày chung
    bỏ pnl S hôm nay → chuyển sang state['lo_ngay_vi'][S]. Lệnh S đang mở tự thuộc ví S (vi_cua theo VI_THEM).
    Trả dict các ví vừa chuyển (rỗng nếu không có gì)."""
    if "vi" not in state:
        return {}
    import calendar
    ds = [s for s in vi_them_limits(limits) if not state.get(f"vi_rieng_{s}") and s not in state["vi"]]
    if not ds:
        return {}
    ngay = state.get("ngay")
    pnl, truoc, hom_nay = ({s: 0.0 for s in ds} for _ in range(3))
    p = duong("trades")
    if os.path.exists(p):
        with open(p, encoding="utf-8", newline="") as f:
            for r in csv.DictReader(f):
                s = r.get("setup")
                if s not in pnl or r.get("su_kien") != "DONG" or not r.get("pnl_usd"):
                    continue
                x = float(r["pnl_usd"])
                pnl[s] += x
                try:
                    ms = calendar.timegm(time.strptime(r["thoi_gian_vn"], "%Y-%m-%d %H:%M:%S")) * 1000 - R.VN
                except Exception:
                    ms = None
                if ngay is not None and ms is not None:
                    if ms < ngay:
                        truoc[s] += x
                    elif R.dau_ngay_vn(ms) == ngay:
                        hom_nay[s] += x
    ket = {}
    for s in ds:
        v0 = float(limits.get(f"von_vi_{s}_usd", 500.0))
        von_cu, vdn_cu, lo_cu = state["von"], state.get("von_dau_ngay", state["von"]), state.get("lo_ngay", 0.0)
        state["von"] = von_cu - pnl[s]
        state["von_dau_ngay"] = vdn_cu - truoc[s]
        state["lo_ngay"] = lo_cu - hom_nay[s]
        state["vi"]["chung"] = state["von"]
        state["vi"][s] = v0 + pnl[s]
        state.setdefault("vi_dau", {})[s] = v0
        state.setdefault("vi_dau_ngay", {})["chung"] = state["von_dau_ngay"]
        state["vi_dau_ngay"][s] = v0 + truoc[s]
        state.setdefault("lo_ngay_vi", {})[s] = hom_nay[s]
        ket[s] = state[f"vi_rieng_{s}"] = {
            "tu": gio_vn_str(), "von_khoi_diem": v0, "pnl_da_dong": pnl[s], "pnl_truoc_hom_nay": truoc[s],
            "pnl_hom_nay": hom_nay[s], "von_chung_cu": von_cu, "von_dau_ngay_chung_cu": vdn_cu, "lo_ngay_chung_cu": lo_cu,
            "lenh_mo_chuyen": [x["sym"] for x in state.get("vi_the", []) if x.get("setup") == s]}
    return ket


def log(msg):
    dong = f"{gio_vn_str()} {msg}"
    print(dong, flush=True)
    with KHOA_LOG:                             # 15/12/2026 SBmae: luồng nền cũng ghi log
        with open(duong("log"), "a", encoding="utf-8") as f:
            f.write(dong + "\n")


def doc_json(ten, mac_dinh=None):
    p = duong(ten)
    if not os.path.exists(p):
        return mac_dinh
    for _ in range(20):
        try:
            with open(p, encoding="utf-8") as f:
                return json.load(f)
        except PermissionError:
            time.sleep(0.15)
    return mac_dinh


def save(state):
    """Ghi state.json an toàn: file tạm riêng theo pid + os.replace thử lại 20 lần (Windows khoá file)."""
    p = duong("state")
    tmp = f"{p}.{os.getpid()}.tmp"
    with KHOA_GHI:                             # 15/12/2026 SBmae: luồng nền sửa pos (vol_ratio) cũng trong khoá này
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(state, f, ensure_ascii=False, indent=1)
        xong = False
        for i in range(20):
            try:
                os.replace(tmp, p)
                xong = True
                break
            except PermissionError:
                time.sleep(0.15)
    if not xong:
        log("LOI save: không ghi được state.json sau 20 lần")


def trang_thai_moi(limits):
    v = 0.0 if limits.get("bo_vi_chung") else limits["von_ao_usd"]   # 30/12/2026: bỏ ví chung → ví chung 0$
    return {"von": v, "von_dau": v, "vi_the": [], "dem_id": 0, "ngay": None, "dem_ngay": 0,
            "lo_ngay": 0.0, "von_dau_ngay": v, "nghi": False, "c11_ngay": None, "da_vao": [],
            "bar_da_xet": 0, "lan_chay": None, "tao_luc": gio_vn_str(),
            **_vi_moi(limits, v)}


def _vi_moi(limits, v):
    v0 = {s: float(limits.get(f"von_vi_{s}_usd", 500.0)) for s in R.DK_SETUPS + tuple(vi_them_limits(limits))}
    return {"vi": {"chung": v, **v0}, "vi_dau": {"chung": v, **v0}, "vi_dau_ngay": {"chung": v, **v0},
            "vi_rieng": {"tu": "trạng thái mới", "von_khoi_diem": v0}, "lo_ngay_vi": {},
            **{f"vi_rieng_{s}": {"tu": "trạng thái mới", "von_khoi_diem": v0[s]} for s in vi_them_limits(limits)}}


def ghi_trade(state, su_kien, pos, gia, ly_do, pnl=None):
    state["dem_id"] += 1
    dong = [state["dem_id"], gio_vn_str(), su_kien, pos["setup"], pos["sym"],
            "LONG" if pos["side"] > 0 else "SHORT", f"{gia:.6g}", f"{pos['sl']:.6g}", f"{pos['tp']:.6g}",
            f"{pos['margin']:.2f}", f"{pos['lev']:.3g}", ly_do, "" if pnl is None else f"{pnl:.4f}",
            f"{von_vi(state, vi_cua(pos['setup'])):.4f}", vi_cua(pos["setup"])]
    with KHOA_GHI:                             # 15/12/2026 SBmae: tiêu đề + dòng trong cùng vùng khoá
        moi = not os.path.exists(duong("trades"))
        with open(duong("trades"), "a", newline="", encoding="utf-8") as f:
            w = csv.writer(f)
            if moi:
                w.writerow(COT_TRADES)
            w.writerow(dong)
    save(state)                                # ghi state NGAY sau mỗi dòng trade → CSV và state không lệch


def sang_ngay(state, now_ms):
    nd = R.dau_ngay_vn(now_ms)
    if state.get("ngay") != nd:
        state.update({"ngay": nd, "dem_ngay": 0, "lo_ngay": 0.0, "von_dau_ngay": state["von"], "nghi": False,
                      "da_vao": [], "lo_ngay_dk": 0.0, "dem_ngay_dk": 0,
                      "lo_ngay_dk_theo": {}, "dem_ngay_dk_theo": {}, "lo_ngay_vi": {}, "dem_ngay_vi": {}})
        if "vi" in state:                      # vốn đầu ngày RIÊNG từng ví (ngưỡng lỗ ngày theo ví)
            state["vi"]["chung"] = state["von"]
            state["vi_dau_ngay"] = dict(state["vi"])


def dong_vi_the(state, pos, gia, ly_do, limits, now_ms, lay_ticks=None):
    if pos.get("khop_sb"):                     # 15/12/2026 SBmae: giá thoát (kể cả TIME/G5/C11) vào MAE/MFE
        try:
            if not pos.get("sb_price_src"):
                pos["sb_price_src"] = f"{ly_do}_thi_truong_gia_song"
                # 15/12/2026 SBR: đóng ở giá sống → phần nến chưa xét (sau nến 1m cuối đã xét tới lúc đóng)
                xong = pos.get("sb_xong")
                tu = (xong + M1) if xong is not None else pos.get("t_open", now_ms)
                pos["sb_agg"], pos["sb_nen_thoat"] = None, {"tu": int(tu), "den": int(now_ms), "kieu": "thi_truong",
                                                            "muc": None}
            E.sb_mae_mfe(pos, gia, now_ms)
        except Exception as e:
            log(f"LOI MAE/MFE {pos.get('sym')}: {e!r}")
    pnl = E.pnl_usd(pos, gia, ly_do, limits)
    vi = vi_cua(pos["setup"])
    cong_von_vi(state, vi, pnl)                # pnl (đã trừ phí + funding) vào ĐÚNG ví của bot
    state["vi_the"] = [x for x in state["vi_the"] if x is not pos]
    sang_ngay(state, now_ms)
    if pos["setup"] in R.DK_SETUPS:            # DK/DKN: lỗ ngày RIÊNG nhóm, không bật C17; nghỉ coin sau SL
        state["lo_ngay_dk"] = state.get("lo_ngay_dk", 0.0) + pnl      # tổng DK+DKN (chỉ để xem)
        lt = state.setdefault("lo_ngay_dk_theo", {})                  # 01/12/2026: lỗ ngày RIÊNG từng bot
        lt[pos["setup"]] = lt.get(pos["setup"], 0.0) + pnl
        if ly_do in ("SL", "LIQ") and pos.get("nghi_h"):
            state.setdefault("dk_nghi", {})[f"{pos['sym']}|{pos['setup']}"] = now_ms + int(pos["nghi_h"] * H)
    else:
        if vi in VI_THEM:                      # ví thêm (vd L6): lỗ ngày RIÊNG ví, không vào lỗ ngày ví chung
            lv = state.setdefault("lo_ngay_vi", {})
            lv[vi] = lv.get(vi, 0.0) + pnl
        else:
            state["lo_ngay"] += pnl
        if pos["setup"] == "L6B" and ly_do in ("SL", "LIQ") and pos.get("nghi_h"):   # L6B3: nghỉ coin 48h
            state.setdefault("dk_nghi", {})[f"{pos['sym']}|L6B"] = now_ms + int(pos["nghi_h"] * H)
        if ly_do in ("SL", "LIQ") and pnl < 0 and limits.get("rest_after_stoploss", True):
            state["nghi"] = True                   # C17/K5: vừa bị cắt lỗ → nghỉ hết ngày
    rr = rui_ro_sb(pos)[0] if pos.get("khop_sb") else None
    log(f"DONG {pos['setup']} {pos['sym']} {'LONG' if pos['side'] > 0 else 'SHORT'} @{gia:.6g} {ly_do} "
        f"pnl={pnl:+.3f} USD vốn ví {vi}={von_vi(state, vi):.2f}"
        + (f" src={pos.get('sb_price_src', '')} MAE={pos.get('mae_pct', 0):.3f}% MFE={pos.get('mfe_pct', 0):.3f}%"
           + (f" R={pnl / rr:+.3f} (rủi ro {rr:.2f}$)" if rr else "")
           if pos.get("khop_sb") else ""))
    ghi_trade(state, "DONG", pos, gia, ly_do, pnl)   # lệnh ĐÃ ĐÓNG + trades.csv/state.json đã ghi
    if pos.get("khop_sb"):                     # 15/12/2026 SBmae: file riêng, KHÔNG đổi cột trades.csv
        try:                                   # 15/12/2026 SBR: aggTrades nến thoát + ghi CSV SAU khi đã đóng
            sb_hoan_tat_dong(state.get("dem_id", ""), pos, gia, ly_do, pnl, now_ms, lay_ticks)
        except Exception as e:
            log(f"LOI ghi sb_dong_lenh {pos.get('sym')}: {e!r}")
    return pnl


def rui_ro_sb(pos):
    """15/12/2026 SBR: rủi ro ban đầu (USD) = notional × |sl_ban_dau − gia_vao| / gia_vao (chưa gồm phí/trượt SL).
    Ưu tiên giá trị lưu trong pos lúc mở (rui_ro_usd); thiếu → tính lại từ sl_ban_dau/sl0 + notional_ban_dau/notional.
    Trả (rủi ro hoặc None, nguồn)."""
    try:
        if pos.get("rui_ro_usd") not in (None, ""):
            return float(pos["rui_ro_usd"]), pos.get("rui_ro_tu", "mo_lenh")
        sl0 = pos.get("sl_ban_dau", pos.get("sl0"))
        no = pos.get("notional_ban_dau", pos.get("notional"))
        e = pos.get("entry")
        if sl0 is None or not no or not e:
            return None, "thieu_sl0_notional"
        return float(no) * abs(float(sl0) - e) / e, "tinh_lai_tu_sl0_notional"
    except Exception as ex:
        return None, f"loi:{type(ex).__name__}"


def bo_sung_rui_ro_sb(pos, ghi_chu):
    """Lệnh SB đang mở từ trước bản SBR (khởi động lại): lưu sl_ban_dau / notional_ban_dau / rui_ro_usd từ sl0 +
    notional ĐANG CÓ trong state.json (SB không chốt từng phần → notional không đổi từ lúc mở). Trả rủi ro hoặc None."""
    if pos.get("rui_ro_usd") not in (None, ""):
        return None
    pos.setdefault("sl_ban_dau", pos.get("sl0", pos.get("sl")))
    pos.setdefault("notional_ban_dau", pos.get("notional"))
    rr, _ = rui_ro_sb(pos)
    pos["rui_ro_usd"] = rr
    pos["rui_ro_tu"] = ghi_chu
    return rr


def sb_hoan_tat_dong(id_dong, pos, gia, ly_do, pnl, now_ms, lay_ticks=None):
    """15/12/2026 SBR – sau khi lệnh SB ĐÃ đóng: (1) nếu nến thoát chưa có chi tiết (pos['sb_agg'] None) → tải
    aggTrades của nến đó, cập nhật MAE/MFE bằng giá TRƯỚC lúc khớp (engine.sb_mae_mfe_nen_thoat), lỗi → 'khong_agg';
    (2) ghi sb_dong_lenh.csv. Chạy luồng nền khi SB_DONG_NEN (pos đã rời state → luồng giữ riêng). Trả thread/None."""
    def chay():
        try:
            nt = pos.get("sb_nen_thoat")
            if not pos.get("sb_agg") and nt:
                try:
                    if lay_ticks is not None:
                        ticks = lay_ticks(nt["tu"], nt["den"])
                    else:
                        ticks = TICKS_DONG_SB(pos["sym"], nt["tu"], nt["den"])
                except Exception as e:
                    ticks = None
                    pos["sb_agg_ghi_chu"] = f"tải aggTrades lỗi {type(e).__name__}"
                E.sb_mae_mfe_nen_thoat(pos, ticks)
            elif not pos.get("sb_agg"):
                pos["sb_agg"] = "khong_agg"
            row = tinh_sb_dong_lenh({"dem_id": id_dong}, pos, gia, ly_do, pnl, now_ms)
            ghi_sb_dong_lenh(row)
            log(f"SB_DONG_LENH {pos['sym']} {ly_do}: src={row['price_src']} MAE {row['mae_pct']}% MFE {row['mfe_pct']}% "
                f"rủi ro {row['rui_ro_usd']}$ pnl {row['pnl_usd']}$ = {row['pnl_R']}R vol H1 x{row['vol_ratio']} "
                f"(USD x{row['vol_ratio_usd']})" + (f" | {pos.get('sb_agg_ghi_chu')}" if pos.get("sb_agg_ghi_chu") else ""))
        except Exception as e:
            log(f"LOI ghi sb_dong_lenh {pos.get('sym')}: {e!r}")

    if SB_DONG_NEN:
        th = threading.Thread(target=chay, daemon=True)
        th.start()
        _SB_DONG_LUONG[:] = [th]
        return th
    chay()
    return None


def kiem_mo_lenh(state, sym, setup, limits, now_ms):
    """Các chặn cấp tài khoản (limits.json + DUNG.txt). Trả '' nếu được mở, ngược lại lý do."""
    sang_ngay(state, now_ms)
    if os.path.exists(duong("dung")):
        return "DUNG.txt"
    if limits.get("c11_close_all", True) and state.get("c11_ngay") == state["ngay"]:   # 05/12 Tuấn Anh: tắt được C11 qua limits
        return "C11 nằm im hết ngày"
    if setup in R.DK_SETUPS:                   # nhóm DK/DKN: không C16, không C17, không 1 lần/coin/ngày
        nguong = limits.get(f"dk_max_loss_day_pct_{setup}", limits.get("dk_max_loss_day_pct", 5))
        if state.get("lo_ngay_dk_theo", {}).get(setup, 0.0) <= -nguong / 100.0 * von_dau_ngay_vi(state, setup):
            return f"lỗ ngày riêng {setup} chạm giới hạn {nguong}%"
        if sum(1 for p in state["vi_the"] if vi_cua(p["setup"]) == setup) >= limits["max_open_positions"]:
            return "V2 đủ vị thế mở"
        if any(p["sym"] == sym for p in state["vi_the"]):
            return "đã có vị thế coin này"
        het = state.get("dk_nghi", {}).get(f"{sym}|{setup}", 0)
        if now_ms < het:
            return f"nghỉ coin sau SL tới {gio_vn_str(het)}"
        return ""
    if state["nghi"] and limits.get("rest_after_stoploss", True):
        return "C17 nghỉ sau cắt lỗ"
    if state["dem_ngay"] >= limits["max_trades_per_day"] and setup not in KHONG_DEM_NGAY:
        return "C16 đủ lệnh/ngày"
    vi = vi_cua(setup)
    if vi == "chung" and limits.get("bo_vi_chung"):   # 30/12/2026 Tuấn Anh: bỏ ví chung – setup phải có ví riêng
        return "không có ví riêng (đã bỏ ví chung 30/12/2026 – thêm vào limits.vi_rieng_setups + von_vi_<S>_usd)"
    if vi in VI_THEM:                          # ví thêm (vd L6): lỗ ngày theo vốn đầu ngày CỦA VÍ
        nguong = limits.get(f"max_loss_day_pct_{vi}", limits["daily_loss_limit_pct"])
        if state.get("lo_ngay_vi", {}).get(vi, 0.0) <= -nguong / 100.0 * von_dau_ngay_vi(state, vi):
            return f"lỗ ngày riêng ví {vi} chạm giới hạn {nguong}%"
    elif state["lo_ngay"] <= -limits["daily_loss_limit_pct"] / 100.0 * state["von_dau_ngay"]:
        return "lỗ ngày chạm giới hạn"
    if sum(1 for p in state["vi_the"] if vi_cua(p["setup"]) == vi) >= limits["max_open_positions"]:
        return "V2 đủ vị thế mở"
    if any(p["sym"] == sym for p in state["vi_the"]):
        return "đã có vị thế coin này"
    if f"{sym}|{setup}" in state["da_vao"] and setup not in KHONG_DEM_NGAY:
        return "đã vào setup này trên coin này hôm nay"
    if setup == "L6B":
        het = state.get("dk_nghi", {}).get(f"{sym}|{setup}", 0)
        if now_ms < het:
            return f"nghỉ coin sau SL tới {gio_vn_str(het)}"
    return ""


def mo_lenh(state, sym, setup, side, gia_song, sl, p, limits, top20, now_ms, ly_do=""):
    chan = kiem_mo_lenh(state, sym, setup, limits, now_ms)
    if chan:
        log(f"BO_QUA {setup} {sym}: {chan}")
        return None
    vi = vi_cua(setup)
    von = von_vi(state, vi)                    # cỡ lệnh theo vốn của VÍ bot (DK/DKN riêng, còn lại ví chung)
    if p.get("max_mo"):                        # 15/12/2026 SBb1: tối đa N lệnh CÙNG setup mở cùng lúc (SB: 2)
        n_mo = sum(1 for x in state["vi_the"] if x["setup"] == setup)
        if n_mo >= p["max_mo"]:
            log(f"BO_QUA {setup} {sym}: đã có {n_mo} lệnh {setup} đang mở (tối đa {p['max_mo']} – params max_mo)")
            return None
    cl = None
    if p.get("rui_ro_vi"):                     # 15/12/2026 SBb1: cỡ lệnh theo rủi ro % ví (engine.sb_co_lenh)
        cl = E.sb_co_lenh(gia_song, sl, side, p, von, limits, top20)
        if cl["bo"]:
            log(f"BO_QUA {setup} {sym}: {cl['bo']} – giá sống {gia_song:.6g}, SL {sl:.6g}")
            return None
    pos = E.mo_vi_the(sym, setup, side, gia_song, sl, p, von, limits, top20, now_ms, ly_do)
    if pos is None:
        log(f"BO_QUA {setup} {sym}: SL không hợp lệ ở giá sống {gia_song:.6g} (đã vượt SL hoặc vi phạm R5)")
        return None
    da_dung = sum(x["margin"] for x in state["vi_the"] if vi_cua(x["setup"]) == vi)
    if da_dung + pos["margin"] > von + 1e-9:   # như sàn thật: ví không đủ ký quỹ thì không mở
        log(f"BO_QUA {setup} {sym}: ví {vi} không đủ ký quỹ (đang dùng {da_dung:.2f} + {pos['margin']:.2f} > vốn ví {von:.2f})")
        return None
    pos["t_kiem"] = now_ms
    if setup in KHOP_SB_SETUPS:                # 15/12/2026: SB khớp SL/TP theo quan_ly_sb_nen
        pos["khop_sb"] = True
        # 15/12/2026 SBmae: MAE/MFE tính từ giá vào, chỉ giá SAU giờ vào (cập nhật trong engine.sb_buoc)
        pos.update({"mae_pct": 0.0, "mfe_pct": 0.0, "t_mae": None, "t_mfe": None, "mae_tu": "vao_lenh",
                    "sb_price_src": "", "vol_ratio": "", "vol_ratio_15m": "", "vol_loi": "",
                    "vol_ratio_usd": "", "vol_ratio_15m_usd": ""})
        # 15/12/2026 SBR: rủi ro ban đầu (R) lưu trong pos (state.json) → sống qua restart
        pos.update({"sl_ban_dau": pos["sl0"], "notional_ban_dau": pos["notional"],
                    "rui_ro_usd": pos["notional"] * abs(pos["sl0"] - pos["entry"]) / pos["entry"], "rui_ro_tu": "mo_lenh"})
    state["vi_the"].append(pos)
    if setup in R.DK_SETUPS:                   # DK/DKN không tính vào max_trades_per_day / da_vao
        state["dem_ngay_dk"] = state.get("dem_ngay_dk", 0) + 1
        dt = state.setdefault("dem_ngay_dk_theo", {})
        dt[setup] = dt.get(setup, 0) + 1
        pos["nghi_h"] = p.get("nghi_h", 0)
    else:
        if setup in KHONG_DEM_NGAY:            # L6B24: không C16 / da_vao; đếm riêng theo ví để báo cáo
            dv = state.setdefault("dem_ngay_vi", {})
            dv[setup] = dv.get(setup, 0) + 1
        else:
            state["dem_ngay"] += 1
            state["da_vao"].append(f"{sym}|{setup}")
        if setup == "L6B":
            pos["nghi_h"] = p.get("nghi_h", 0)
    log(f"MO {setup} {sym} {'LONG' if side > 0 else 'SHORT'} @{pos['entry']:.6g} SL={pos['sl']:.6g} "
        f"TP={pos['tp']:.6g} ký quỹ={pos['margin']:.2f} x{pos['lev']:.3g} ({ly_do})")
    if cl:                                     # 15/12/2026 SBb1: ghi rõ cỡ lệnh theo rủi ro
        pos.update({"co_lenh": "rui_ro_vi", "rui_ro_vi": p["rui_ro_vi"], "von_luc_vao": von,
                    "rui_ro_ngan_sach": cl["rui_ro"], "chi_phi_sl_pct": cl["L"] * 100, "bi_tran": cl["bi_tran"]})
        log(f"CO_LENH_SB {sym}: rủi ro {p['rui_ro_vi'] * 100:.1f}% ví {vi} {von:.2f}$ = {cl['rui_ro']:.2f}$; SL cách "
            f"{cl['kc'] * 100:.3f}% + trượt SL/phí → lỗ khi dính SL {cl['L'] * 100:.3f}% notional; notional "
            f"{cl['notional']:.2f}$ = ký quỹ {cl['margin']:.2f}$ × {cl['lev']:.3g}"
            + (f" (CẮT theo trần {cl['lev']:.3g} × ví = {cl['tran']:.2f}$)" if cl["bi_tran"] else ""))
    ghi_trade(state, "MO", pos, pos["entry"], ly_do)
    return pos


def quan_ly_sb_nen(state, pos, nen_1m, limits, now_ms, lay_ticks=None):
    """15/12/2026 SBkhop – CHỈ vị thế có cờ khop_sb (setup SB). nen_1m GỒM cả nến 1m đang chạy.
    Mỗi nến ĐÃ ĐÓNG xét đúng 1 lần (con trỏ pos['sb_xong'] = open_ms nến cuối đã xét) với SL đang hiệu lực;
    dời SL sau nến → có hiệu lực từ nến sau. Nến đang chạy: chỉ kiểm chạm SL/TP theo high/low tới lúc này.
    Giá sống KHÔNG dùng làm giá khớp SL/TP. Trả lý do đóng hoặc None."""
    if pos.get("sb_xong") is None:
        pos["sb_xong"] = max(pos["t_open"] // M1 * M1 - M1, pos.get("t_kiem", pos["t_open"]) // M1 * M1 - 2 * M1)
    if lay_ticks is None:
        def lay_ticks(tu, den, _s=pos["sym"]):
            try:
                return data.giao_dich_khoang(_s, tu, min(den, now_ms))
            except Exception as e:
                log(f"LOI aggTrades {_s}: {e!r} → coi như không có dữ liệu chi tiết")
                return None
    for b in sorted(nen_1m, key=lambda x: x[0]):
        if b[0] <= pos["sb_xong"]:
            continue
        dong = b[0] + M1 <= now_ms
        dau = b[0] <= pos["t_open"] < b[0] + M1
        sl_truoc = pos["sl"]
        r = E.sb_buoc(pos, b, limits, dong=dong, t_vao=pos["t_open"] if dau else None, lay_ticks=lay_ticks)
        if r:
            log(f"KHOP_SB {pos['sym']} nến {gio_vn_str(b[0])[11:16]} ({'đã đóng' if dong else 'đang chạy'}"
                f"{', nến vào lệnh: ' + str(pos.get('sb_nen_vao')) if dau else ''}) O={b[1]:.6g} H={b[2]:.6g} "
                f"L={b[3]:.6g} SL={pos['sl']:.6g} TP={pos['tp']:.6g} → {r[1]} @{r[0]:.6g}"
                + (f" (chạm cả SL+TP: {pos.get('sb_ca_hai')})" if pos.get("sb_ca_hai") else "")
                + f" src={pos.get('sb_price_src', '')}")
            dong_vi_the(state, pos, r[0], r[1], limits, now_ms, lay_ticks=lay_ticks)
            return r[1]
        if not dong:
            break
        pos["sb_xong"] = b[0]
        if pos["sl"] != sl_truoc:
            log(f"DOI_SL_SB {pos['sym']} sau nến {gio_vn_str(b[0])[11:16]}: SL {sl_truoc:.6g} → {pos['sl']:.6g} "
                f"({pos['sl_kind']}, lãi max {pos['fav'] * 100:.2f}%) – hiệu lực từ nến {gio_vn_str(b[0] + M1)[11:16]}")
    return None


def quan_ly_vi_the(state, pos, nen_1m, gia_song, limits, now_ms, funding=None, c11=False, lay_ticks=None):
    """nen_1m: [[open_ms,o,h,l,c,...]] từ lần kiểm trước. funding: {'rate','next'} của coin.
    Trả lý do đóng hoặc None."""
    if pos.get("khop_sb"):                                   # 15/12/2026: SB khớp theo quan_ly_sb_nen
        r = quan_ly_sb_nen(state, pos, nen_1m, limits, now_ms, lay_ticks)
        if r:
            return r
    else:
        r = _quan_ly_nen_cu(state, pos, nen_1m, gia_song, limits, now_ms)
        if r:
            return r
    return _quan_ly_sau_nen(state, pos, gia_song, limits, now_ms, funding, c11)


def _quan_ly_nen_cu(state, pos, nen_1m, gia_song, limits, now_ms):
    """Khớp SL/TP các setup KHÁC SB – y nguyên logic trước 15/12/2026."""
    # mọi mốc (t_kiem, t_open, now_ms) đã là GIỜ SERVER (01/12/2026) → so thẳng với open_ms nến 1m
    for b in nen_1m:
        if b[0] < pos["t_kiem"] - 60_000:
            continue
        dau = b[0] <= pos["t_open"] < b[0] + 60_000          # nến 1m chứa lúc vào lệnh
        da_chot = pos.get("tp1_xong")
        r = E.buoc(pos, b[1], b[2], b[3], b[4], limits, mo_cua_moi=not dau, t=b[0])
        if "tp1" in pos and pos["tp1_xong"] and not da_chot:
            log(f"CHOT_1_PHAN {pos['setup']} {pos['sym']} @{pos['tp1']:.6g} lãi đã chốt {pos['realized']:+.3f} USD")
        if r:
            dong_vi_the(state, pos, r[0], r[1], limits, now_ms)
            return r[1]
    if gia_song:
        r = E.buoc(pos, gia_song, gia_song, gia_song, gia_song, limits, mo_cua_moi=True)
        if r:
            dong_vi_the(state, pos, r[0], r[1], limits, now_ms)
            return r[1]
    return None


def _quan_ly_sau_nen(state, pos, gia_song, limits, now_ms, funding=None, c11=False):
    pos["t_kiem"] = now_ms
    if funding:
        nxt = pos.get("next_f")
        if nxt and now_ms >= nxt:
            E.tra_funding(pos, pos.get("f_rate", 0.0))       # V6: trả/nhận funding ở mốc đã qua
            log(f"FUNDING {pos['sym']} rate={pos.get('f_rate', 0.0) * 100:.4f}% → đã trả {pos['funding']:+.4f} USD")
        pos["next_f"], pos["f_rate"] = funding["next"], funding["rate"]
        phut = (funding["next"] - now_ms) / 60000
        if (pos["side"] < 0 and pos["setup"] not in R.DK_SETUPS     # DK/DKN: không G5 (backtest không có)
                and funding["rate"] <= R.BO_LOC_MAC_DINH["fund_neg"] and 0 <= phut <= 10
                and gia_song and gia_song < pos["entry"]):
            dong_vi_the(state, pos, E.gia_thi_truong_thoat(pos, gia_song), "G5", limits, now_ms)
            return "G5"
    if c11 and gia_song and limits.get("c11_dong_lenh", True):   # 07/12 Tuấn Anh: c11_dong_lenh=false → C11 chỉ chặn lệnh mới
        dong_vi_the(state, pos, E.gia_thi_truong_thoat(pos, gia_song), "C11", limits, now_ms)
        return "C11"
    if now_ms >= pos["deadline"] and gia_song:
        dong_vi_the(state, pos, E.gia_thi_truong_thoat(pos, gia_song), "TIME", limits, now_ms)
        return "TIME"
    return None


# --------------------------------------------------------------------------- dựng bối cảnh từ dữ liệu sống
def boi_canh_song(sym, btc=None, spot_syms=None, gia_f=None, gia_s=None, prem=None):
    k = {"15m": R.Khung(data.nen_gan_day(sym, "15m", 400), "15m"),
         "1h": R.Khung(data.nen_gan_day(sym, "1h", 500, giu_nen_chay=True), "1h"),
         "4h": R.Khung(data.nen_gan_day(sym, "4h", 300), "4h"),
         "1d": R.Khung(data.nen_gan_day(sym, "1d", 200), "1d")}
    ctx = R.BoiCanh(sym, k, btc=btc)
    ss, hs = data.ban_do_spot(sym, spot_syms or set())
    if ss and gia_s and ss in gia_s and gia_f and sym in gia_f:
        s = gia_s[ss] * hs
        ctx.live["gap"] = abs(gia_f[sym] - s) / s                       # I5 chênh Future–Spot sống
    else:
        ctx.live["gap"] = None
    if prem and sym in prem:
        ctx.live["funding"], ctx.live["next_funding"] = prem[sym]["funding"], prem[sym]["next_funding"]
    return ctx


COT_SB_VAO = ["thoi_gian_vn", "id_lenh", "sym", "huong", "gia_vao", "sl", "tp", "sl_cach_pct", "ky_quy", "don_bay",
              "nen_tin_hieu_vn", "tang_24h_pct", "tang_7d_pct", "tang_24h_ticker_pct", "funding_hien_tai_pct",
              "funding_cong_24h_pct", "so_lan_funding_24h", "oi_hien_tai", "oi_doi_1h_pct", "oi_doi_4h_pct",
              "oi_doi_24h_pct", "oi_gia_tri_usd",
              "n15_o", "n15_h", "n15_l", "n15_c", "n15_than_pct_gia", "n15_rau_tren_pct_gia", "n15_rau_duoi_pct_gia",
              "n15_rau_tren_pct_than", "n15_rau_duoi_pct_than",
              "n1h_o", "n1h_h", "n1h_l", "n1h_c", "n1h_than_pct_gia", "n1h_rau_tren_pct_gia", "n1h_rau_duoi_pct_gia",
              "n1h_rau_tren_pct_than", "n1h_rau_duoi_pct_than",
              "so_vi_the_mo_bot", "so_vi_the_mo_ct2", "so_vi_the_mo_he_thong",
              "vol_ratio", "vol_h1_tin_hieu", "vol_h1_tb24", "vol_ratio_15m", "vol_15m_tin_hieu", "vol_15m_tb20",
              "vol_ratio_usd", "vol_h1_tin_hieu_usd", "vol_h1_tb24_usd", "vol_ratio_15m_usd", "vol_15m_tin_hieu_usd",
              "vol_15m_tb20_usd", "loi"]
# 15/12/2026 SBR: *_usd = theo khối lượng USDT (quote volume, cột index 7 của klines = phần tử [6] của nến bot);
# cột cũ (không _usd) giữ theo khối lượng coin để so sánh.
# 15/12/2026 SBmae: dòng ĐÓNG lệnh SB (file riêng – trades.csv giữ nguyên cột vì report.py đọc)
COT_SB_DONG = ["id", "id_mo", "sym", "huong", "t_vao", "t_ra", "gio_giu", "gia_vao", "sl_ban_dau", "sl_cuoi", "tp",
               "gia_ra", "ly_do", "pnl_usd", "rui_ro_usd", "pnl_R", "price_src", "mae_pct", "mfe_pct", "mae_usd",
               "mfe_usd", "t_mae", "t_mfe", "mae_tu", "vol_ratio", "vol_ratio_15m", "vol_ratio_usd", "vol_ratio_15m_usd",
               "loi"]
# 15/12/2026 SBR: rui_ro_usd = notional × |sl_ban_dau − gia_vao| / gia_vao; pnl_R = pnl_usd / rui_ro_usd;
# price_src = nguồn giá khớp | agg (MAE/MFE nến thoát theo aggTrades trước lúc khớp) / khong_agg / khong_can_agg.


def tinh_vol_ratio(src, sym, T):
    """vol_ratio = khối lượng (base) nến 1h tín hiệu (nến H1 đã đóng gần nhất tại T) / TB 24 nến 1h trước nó;
    vol_ratio_15m = nến 15m tín hiệu (đóng tại T) / TB 20 nến 15m trước. Trả (dict cột, [lỗi]); lỗi → ô rỗng.
    15/12/2026 SBR: thêm bản theo USD (quote volume = klines index 7 = phần tử [6]): vol_ratio_usd, vol_h1_tin_hieu_usd,
    vol_h1_tb24_usd, vol_ratio_15m_usd, vol_15m_tin_hieu_usd, vol_15m_tb20_usd."""
    out, loi = {}, []
    for khung, dur, n, ten, ten_tb in (("1h", H, 24, "vol_ratio", "vol_h1"), ("15m", M15, 20, "vol_ratio_15m", "vol_15m")):
        try:
            ds = src.nen_gan_day(sym, khung, n + 6)
            moc = T // dur * dur - dur
            i = next((j for j, b in enumerate(ds) if b[0] == moc), None)
            if i is None:
                loi.append(f"vol{khung}:khong_thay_nen")
                continue
            if i < n:
                loi.append(f"vol{khung}:thieu_{n}_nen_truoc")
                continue
            tb = sum(float(b[5]) for b in ds[i - n:i]) / n
            v = float(ds[i][5])
            out[ten], out[f"{ten_tb}_tin_hieu"] = f"{v / tb:.4f}" if tb > 0 else "", f"{v:.6g}"
            out[f"{ten_tb}_tb{n}"] = f"{tb:.6g}"
            if tb <= 0:
                loi.append(f"vol{khung}:tb_bang_0")
            try:                               # 15/12/2026 SBR: theo USD (quote volume)
                tbu = sum(float(b[6]) for b in ds[i - n:i]) / n
                vu = float(ds[i][6])
                out[f"{ten}_usd"] = f"{vu / tbu:.4f}" if tbu > 0 else ""
                out[f"{ten_tb}_tin_hieu_usd"], out[f"{ten_tb}_tb{n}_usd"] = f"{vu:.6g}", f"{tbu:.6g}"
                if tbu <= 0:
                    loi.append(f"vol{khung}_usd:tb_bang_0")
            except (IndexError, TypeError, ValueError):
                loi.append(f"vol{khung}_usd:thieu_quote_volume")
        except Exception as e:
            loi.append(f"vol{khung}:{type(e).__name__}")
    return out, loi


def _rau_nen(b, ten):
    """Râu trên/dưới + thân của nến [open_ms,o,h,l,c]: % so với giá (giá đóng) và % so với thân."""
    o, h, l, c = b[1], b[2], b[3], b[4]
    than = abs(c - o)
    tren, duoi = h - max(o, c), min(o, c) - l
    f = lambda x: f"{x:.4f}"
    return {f"{ten}_o": f"{o:.6g}", f"{ten}_h": f"{h:.6g}", f"{ten}_l": f"{l:.6g}", f"{ten}_c": f"{c:.6g}",
            f"{ten}_than_pct_gia": f(than / c * 100), f"{ten}_rau_tren_pct_gia": f(tren / c * 100),
            f"{ten}_rau_duoi_pct_gia": f(duoi / c * 100),
            f"{ten}_rau_tren_pct_than": f(tren / than * 100) if than > 0 else "",
            f"{ten}_rau_duoi_pct_than": f(duoi / than * 100) if than > 0 else ""}


def tinh_sb_vao_lenh(pos, T, gia_song, tk, so_bot, src=None, now_ms=None):
    """Dữ liệu phân tích lúc vào lệnh SB. Mỗi phần lấy riêng trong try → lỗi phần nào ghi rỗng phần đó (cột 'loi')."""
    src = src or data
    now_ms = now_ms or pos["t_open"]
    row = {k: "" for k in COT_SB_VAO}
    loi = []
    row.update({"thoi_gian_vn": gio_vn_str(pos["t_open"]), "id_lenh": pos.get("id_mo", ""), "sym": pos["sym"],
                "huong": "LONG" if pos["side"] > 0 else "SHORT", "gia_vao": f"{pos['entry']:.6g}",
                "sl": f"{pos['sl']:.6g}", "tp": f"{pos['tp']:.6g}",
                "sl_cach_pct": f"{abs(pos['sl'] / pos['entry'] - 1) * 100:.3f}", "ky_quy": f"{pos['margin']:.2f}",
                "don_bay": f"{pos['lev']:.3g}", "nen_tin_hieu_vn": gio_vn_str(T), "so_vi_the_mo_bot": so_bot})
    try:
        row["tang_24h_ticker_pct"] = f"{float(tk[pos['sym']]['priceChangePercent']):.3f}"
    except Exception as e:
        loi.append(f"ticker:{type(e).__name__}")
    try:                                           # % tăng 24h / 7 ngày: giá vào so với giá mở nến 1h 24h/168h trước
        k1 = src.nen_gan_day(pos["sym"], "1h", 170, giu_nen_chay=True)
        def gia_luc(t):
            ds = [b for b in k1 if b[0] <= t < b[0] + H]
            return ds[0][1] if ds else None
        g24, g7 = gia_luc(now_ms - 24 * H), gia_luc(now_ms - 168 * H)
        row["tang_24h_pct"] = f"{(gia_song / g24 - 1) * 100:.3f}" if g24 else ""
        row["tang_7d_pct"] = f"{(gia_song / g7 - 1) * 100:.3f}" if g7 else ""
    except Exception as e:
        loi.append(f"klines1h:{type(e).__name__}")
    try:
        prem = src.premium_index().get(pos["sym"]) if hasattr(src, "premium_index") else None
        row["funding_hien_tai_pct"] = f"{prem['funding'] * 100:.4f}" if prem else ""
    except Exception as e:
        loi.append(f"premiumIndex:{type(e).__name__}")
    try:
        fr = src.lich_su_funding(pos["sym"], now_ms - 24 * H, now_ms)
        row["funding_cong_24h_pct"] = f"{sum(r for _, r in fr) * 100:.4f}"
        row["so_lan_funding_24h"] = len(fr)
    except Exception as e:
        loi.append(f"fundingRate:{type(e).__name__}")
    try:
        row["oi_hien_tai"] = f"{src.open_interest(pos['sym']):.6g}"
    except Exception as e:
        loi.append(f"openInterest:{type(e).__name__}")
    try:
        oi = src.oi_lich_su(pos["sym"], "5m", 289)
        if oi:
            cuoi = oi[-1]
            row["oi_gia_tri_usd"] = f"{cuoi[2]:.0f}"
            for nhan, ms in (("1h", H), ("4h", 4 * H), ("24h", 24 * H)):
                truoc = [x for x in oi if x[0] <= cuoi[0] - ms]
                if truoc and truoc[-1][1] > 0:
                    row[f"oi_doi_{nhan}_pct"] = f"{(cuoi[1] / truoc[-1][1] - 1) * 100:.3f}"
    except Exception as e:
        loi.append(f"openInterestHist:{type(e).__name__}")
    for khung, ten, dur in (("15m", "n15", M15), ("1h", "n1h", H)):
        try:                                       # nến tín hiệu = nến khung đó đã đóng gần nhất tại T
            ds = [b for b in src.nen_gan_day(pos["sym"], khung, 4) if b[0] == T // dur * dur - dur]
            if ds:
                row.update(_rau_nen(ds[0], ten))
            else:
                loi.append(f"nen{khung}:khong_thay")
        except Exception as e:
            loi.append(f"nen{khung}:{type(e).__name__}")
    try:
        with open(os.path.join(THU_MUC, "..", "bot-ct2", "state_ct2.json"), encoding="utf-8") as fh:
            row["so_vi_the_mo_ct2"] = len(json.load(fh).get("pos", {}))
    except Exception as e:
        loi.append(f"ct2:{type(e).__name__}")
    row["so_vi_the_mo_he_thong"] = so_bot + (row["so_vi_the_mo_ct2"] or 0)
    try:                                           # 15/12/2026 SBmae: khối lượng nến tín hiệu / trung bình
        v, lv = tinh_vol_ratio(src, pos["sym"], T)
        row.update(v)
        loi += lv
    except Exception as e:
        loi.append(f"vol:{type(e).__name__}")
    row["loi"] = "|".join(loi)
    return row


def ghi_csv_dict(p, cot, row):
    """15/12/2026 SBmae: ghi 1 dòng CSV có tiêu đề, trong KHOA_GHI (tiêu đề + dòng cùng vùng khoá). File đã có
    với tiêu đề KHÁC (cột cũ) → chuyển file cũ sang old/<tên>_<YYYYmmdd_HHMMSS>_cotcu.csv rồi ghi tiêu đề mới.
    Trả đường dẫn file cũ đã chuyển (nếu có)."""
    chuyen = None
    with KHOA_GHI:
        if os.path.exists(p):
            with open(p, encoding="utf-8", newline="") as f:
                dau = next(csv.reader(f), None)
            if dau != cot:
                thu_old = os.path.join(os.path.dirname(p), "old")
                os.makedirs(thu_old, exist_ok=True)
                goc = os.path.splitext(os.path.basename(p))[0]
                chuyen = os.path.join(thu_old, f"{goc}_{time.strftime('%Y%m%d_%H%M%S')}_cotcu.csv")
                os.replace(p, chuyen)
        moi = not os.path.exists(p)
        with open(p, "a", newline="", encoding="utf-8") as f:
            w = csv.DictWriter(f, fieldnames=cot, extrasaction="ignore")
            if moi:
                w.writeheader()
            w.writerow(row)
    return chuyen


def tinh_sb_dong_lenh(state, pos, gia, ly_do, pnl, now_ms):
    """Dòng sb_dong_lenh.csv khi ĐÓNG lệnh SB. MAE/MFE theo % giá × notional (USD, trước phí)."""
    loi = [x for x in str(pos.get("vol_loi", "")).split("|") if x]
    row = {k: "" for k in COT_SB_DONG}
    t_open = pos.get("t_open")
    row.update({"id": state.get("dem_id", ""), "id_mo": pos.get("id_mo", ""), "sym": pos["sym"],
                "huong": "LONG" if pos["side"] > 0 else "SHORT", "t_ra": gio_vn_str(now_ms),
                "gia_vao": f"{pos['entry']:.6g}", "sl_ban_dau": f"{pos.get('sl0', pos['sl']):.6g}",
                "sl_cuoi": f"{pos['sl']:.6g}", "tp": f"{pos['tp']:.6g}", "gia_ra": f"{gia:.6g}", "ly_do": ly_do,
                "pnl_usd": f"{pnl:.4f}", "price_src": pos.get("sb_price_src", ""), "mae_tu": pos.get("mae_tu", ""),
                "vol_ratio": pos.get("vol_ratio", ""), "vol_ratio_15m": pos.get("vol_ratio_15m", ""),
                "vol_ratio_usd": pos.get("vol_ratio_usd", ""), "vol_ratio_15m_usd": pos.get("vol_ratio_15m_usd", "")})
    row["price_src"] = f"{row['price_src']}|{pos.get('sb_agg') or 'khong_agg'}"     # 15/12/2026 SBR
    sl_bd = pos.get("sl_ban_dau", pos.get("sl0", pos["sl"]))
    row["sl_ban_dau"] = f"{sl_bd:.6g}"
    rr, nguon = rui_ro_sb(pos)
    if rr:
        row["rui_ro_usd"], row["pnl_R"] = f"{rr:.4f}", f"{pnl / rr:.4f}"
        if nguon != "mo_lenh":
            loi.append(f"rui_ro:{nguon}")
    else:
        loi.append(f"rui_ro:{nguon}")
    if t_open:
        row["t_vao"] = gio_vn_str(t_open)
        row["gio_giu"] = f"{(now_ms - t_open) / H:.3f}"
    else:
        loi.append("thieu_t_open")
    if "mae_pct" in pos:
        mae, mfe = float(pos.get("mae_pct") or 0.0), float(pos.get("mfe_pct") or 0.0)
        no = pos.get("notional", 0.0)
        row.update({"mae_pct": f"{mae:.4f}", "mfe_pct": f"{mfe:.4f}", "mae_usd": f"{mae / 100 * no:.4f}",
                    "mfe_usd": f"{mfe / 100 * no:.4f}",
                    "t_mae": gio_vn_str(pos["t_mae"]) if pos.get("t_mae") else "",
                    "t_mfe": gio_vn_str(pos["t_mfe"]) if pos.get("t_mfe") else ""})
    else:
        loi.append("khong_co_mae")
    if row["vol_ratio"] == "" and "vol_ratio" not in pos:
        loi.append("khong_co_vol_ratio")
    row["loi"] = "|".join(loi)
    return row


def ghi_sb_dong_lenh(row):
    return ghi_csv_dict(os.path.join(THU_MUC, "sb_dong_lenh.csv"), COT_SB_DONG, row)


def _ms_chuoi(s):
    """'YYYY-mm-dd HH:MM:SS' (giờ VN trong trades.csv) → ms (chỉ để lấy hiệu thời gian)."""
    import calendar
    return calendar.timegm(time.strptime(s, "%Y-%m-%d %H:%M:%S")) * 1000


def ghi_bu_sb_dong_lenh(tu=None):
    """15/12/2026 SBb1 – lúc khởi động: dòng DONG của setup SB trong trades.csv (thoi_gian_vn ≥ mốc tu, mặc định
    SB_GHI_BU_TU) mà sb_dong_lenh.csv CHƯA có id → ghi bù. Cột tính được từ trades.csv: id, id_mo (dòng MO gần nhất
    trước đó cùng setup+coin), sym, huong, t_vao, t_ra, gio_giu, gia_vao, sl_ban_dau (SL ở dòng MO), sl_cuoi, tp,
    gia_ra, ly_do, pnl_usd, rui_ro_usd = ký quỹ × đòn bẩy × |sl_ban_dau − gia_vao| / gia_vao (dòng MO), pnl_R.
    Cột khác (price_src, MAE/MFE, vol…) để RỖNG; loi = 'ghi_bu_khoi_dong|…'. Trả list dòng đã ghi."""
    tu = tu or SB_GHI_BU_TU
    f_tr, f_sb = duong("trades"), os.path.join(THU_MUC, "sb_dong_lenh.csv")
    if not os.path.exists(f_tr):
        return []
    with KHOA_GHI:
        with open(f_tr, encoding="utf-8", newline="") as f:
            rows = list(csv.DictReader(f))
        co = set()
        if os.path.exists(f_sb):
            with open(f_sb, encoding="utf-8", newline="") as f:
                co = {str(r.get("id", "")).strip() for r in csv.DictReader(f)}
    them = []
    for i, r in enumerate(rows):
        if (r.get("su_kien") != "DONG" or r.get("setup") not in KHOP_SB_SETUPS or r.get("thoi_gian_vn", "") < tu
                or str(r.get("id", "")).strip() in co):
            continue
        mo = next((x for x in reversed(rows[:i]) if x.get("su_kien") == "MO" and x.get("setup") == r["setup"]
                   and x.get("sym") == r["sym"]), None)
        row = {k: "" for k in COT_SB_DONG}
        loi = ["ghi_bu_khoi_dong"]
        row.update({"id": r["id"], "sym": r["sym"], "huong": r["huong"], "t_ra": r["thoi_gian_vn"], "sl_cuoi": r["sl"],
                    "tp": r["tp"], "gia_ra": r["gia"], "ly_do": r["ly_do"], "pnl_usd": r["pnl_usd"]})
        if mo:
            row.update({"id_mo": mo["id"], "t_vao": mo["thoi_gian_vn"], "gia_vao": mo["gia"], "sl_ban_dau": mo["sl"]})
            try:
                row["gio_giu"] = f"{(_ms_chuoi(r['thoi_gian_vn']) - _ms_chuoi(mo['thoi_gian_vn'])) / H:.3f}"
            except Exception:
                loi.append("gio_giu:loi_doc_gio")
            try:
                e, sl0 = float(mo["gia"]), float(mo["sl"])
                rr = float(mo["ky_quy"]) * float(mo["don_bay"]) * abs(sl0 - e) / e
                row["rui_ro_usd"] = f"{rr:.4f}"
                if rr > 0 and r.get("pnl_usd") not in (None, ""):
                    row["pnl_R"] = f"{float(r['pnl_usd']) / rr:.4f}"
                loi.append("rui_ro:tu_trades_csv_ky_quy_x_don_bay")
            except Exception as ex:
                loi.append(f"rui_ro:{type(ex).__name__}")
        else:
            loi.append("khong_thay_dong_MO")
        row["loi"] = "|".join(loi)
        ghi_sb_dong_lenh(row)
        them.append(row)
    return them


def ghi_sb_vao_lenh(row):
    """15/12/2026 SBmae: qua ghi_csv_dict (KHOA_GHI; file tiêu đề cũ → chuyển sang old/ rồi ghi tiêu đề mới)."""
    return ghi_csv_dict(os.path.join(THU_MUC, "sb_vao_lenh.csv"), COT_SB_VAO, row)


def ghi_sb_vao_lenh_nen(state, pos, T, gia_song, tk, src=None):
    """Chạy NỀN (thread) – không chặn/không làm hỏng việc vào lệnh; mọi lỗi chỉ ghi log. src: nguồn dữ liệu
    (mặc định module data; self-test truyền nguồn giả). Trả thread (self-test chờ join)."""
    pos["id_mo"] = state.get("dem_id")
    goc = pos                                  # pos THẬT trong state: luồng nền chỉ ĐỔI GIÁ TRỊ khoá có sẵn (trong KHOA_GHI)
    for k in ("vol_ratio", "vol_ratio_15m", "vol_loi", "vol_ratio_usd", "vol_ratio_15m_usd"):
        goc.setdefault(k, "")
    pos = dict(pos)                            # ảnh chụp lúc vào lệnh (thread không đọc pos đang bị sửa)
    so_bot = len(state.get("vi_the", []))
    now_ms = bay_gio()

    def chay():
        try:
            row = tinh_sb_vao_lenh(pos, T, gia_song, tk or {}, so_bot, src=src, now_ms=now_ms)
            with KHOA_GHI:                     # 15/12/2026 SBmae: lưu vol vào pos (state.json) để chép sang sb_dong_lenh
                goc["vol_ratio"], goc["vol_ratio_15m"] = row.get("vol_ratio", ""), row.get("vol_ratio_15m", "")
                goc["vol_ratio_usd"], goc["vol_ratio_15m_usd"] = row.get("vol_ratio_usd", ""), row.get("vol_ratio_15m_usd", "")
                goc["vol_loi"] = "|".join(x for x in row.get("loi", "").split("|") if x.startswith("vol"))
            cu = ghi_sb_vao_lenh(row)
            if cu:
                log(f"SB_VAO_LENH: sb_vao_lenh.csv tiêu đề cũ → đã chuyển sang {cu}, ghi tiêu đề mới")
            log(f"SB_VAO_LENH {pos['sym']}: SL {row['sl_cach_pct']}%, 24h {row['tang_24h_pct']}%, 7d {row['tang_7d_pct']}%, "
                f"fund {row['funding_hien_tai_pct']}% (24h {row['funding_cong_24h_pct']}%), OI 1h/4h/24h "
                f"{row['oi_doi_1h_pct']}/{row['oi_doi_4h_pct']}/{row['oi_doi_24h_pct']}%, vị thế mở {row['so_vi_the_mo_he_thong']}, "
                f"vol H1 x{row['vol_ratio']} / 15m x{row['vol_ratio_15m']} (USD x{row['vol_ratio_usd']} / "
                f"x{row['vol_ratio_15m_usd']})"
                + (f", thiếu: {row['loi']}" if row["loi"] else ""))
        except Exception as e:
            log(f"LOI ghi sb_vao_lenh {pos.get('sym')}: {e!r}")

    th = threading.Thread(target=chay, daemon=True)
    th.start()
    return th


def ghi_shadow(row):
    p = duong("shadow")
    with KHOA_GHI:                             # 15/12/2026 SBmae
        moi = not os.path.exists(p)
        with open(p, "a", newline="", encoding="utf-8") as f:
            w = csv.writer(f)
            if moi:
                w.writerow(["nen_dong_luc_vn", "setup", "sym", "huong", "gia", "bat", "dat_nguong", "ma_chan",
                            "shadow_live"])
            w.writerow(row)


def mot_vong(state, ep_xet=False):
    limits = doc_json("limits")
    params = doc_json("params", {}) or {}
    gia_f = data.gia_futures()                  # gọi mạng trước → có mẫu lệch giờ mới nhất
    now = bay_gio()                             # GIỜ SERVER
    sang_ngay(state, now)
    prem = data.premium_index()
    # BTC + C11
    btc1h = data.nen_gan_day("BTCUSDT", "1h", 3)
    c11 = False
    if btc1h:
        b = btc1h[-1]
        if b[4] / b[1] - 1 <= R.BO_LOC_MAC_DINH["c11_crash_1h"] and limits.get("c11_close_all", True):
            c11 = True
            if state.get("c11_ngay") != state["ngay"]:
                state["c11_ngay"] = state["ngay"]
                log(f"C11: BTC nến H1 {gio_vn_str(b[0])} {(b[4] / b[1] - 1) * 100:.2f}% → " + ("đóng hết, " if limits.get("c11_dong_lenh", True) else "giữ lệnh đang mở, ") + "không vào lệnh mới hết ngày")
    # 1) quản lý vị thế
    for pos in list(state["vi_the"]):
        try:
            n1 = max(2, min(120, int((now - pos["t_kiem"]) / 60000) + 2))
            if pos.get("khop_sb"):              # SB: lấy cả nến 1m ĐANG CHẠY, từ nến cuối đã xét (≤ 999 nến)
                xong = pos.get("sb_xong") or (pos["t_open"] // M1 * M1 - M1)
                nen = data.nen_gan_day(pos["sym"], "1m", max(2, min(999, int((now - xong) / M1) + 2)),
                                       giu_nen_chay=True)
            else:
                nen = data.nen_gan_day(pos["sym"], "1m", n1)
            pr = prem.get(pos["sym"])
            f = {"rate": pr["funding"], "next": pr["next_funding"]} if pr else None
            quan_ly_vi_the(state, pos, nen, gia_f.get(pos["sym"]), limits, now, f,
                           c11=(c11 and pos["t_open"] < btc1h[-1][0] + H))
        except Exception as e:
            log(f"LOI quản lý {pos.get('sym')}: {e!r}")
    # 1b) DK (nến 15m) / DKN (nến 5m) – chấm ngay khi nến vừa đóng theo GIỜ SERVER, cả ngày, top20
    try:
        xet_dk_neu_den_gio(state, params, limits, now)
    except Exception as e:
        log(f"LOI DK vòng: {e!r} {traceback.format_exc().splitlines()[-1]}")
    # 2) tín hiệu ở nến vừa đóng
    T15 = now // M15 * M15
    T3 = now // QUET_MS * QUET_MS
    T90 = now // QUET_L6_MS * QUET_L6_MS
    if T3 > state.get("bar_da_xet", 0) or ep_xet:
        xet_tin_hieu(state, params, limits, T15, now, gia_f, prem, ep_xet)
        state["bar_da_xet"] = T3
        state["l6_da_xet"] = T90
        state["sema_da_xet"] = now // QUET_SEMA_MS * QUET_SEMA_MS
    else:
        T60 = now // QUET_SEMA_MS * QUET_SEMA_MS
        chi = set()
        if T90 > state.get("l6_da_xet", 0):
            chi.add("L6"); chi.add("L6B"); state["l6_da_xet"] = T90
        if T60 > state.get("sema_da_xet", 0):
            chi.add("SEMA"); state["sema_da_xet"] = T60
        if chi:
            xet_tin_hieu(state, params, limits, T15, now, gia_f, prem, ep_xet, chi_l6=chi)
    state["lan_chay"] = gio_vn_str(now)
    mo = {}
    for p in state["vi_the"]:
        k = vi_cua(p["setup"])
        mo[k] = mo.get(k, 0.0) + E.pnl_usd(p, gia_f.get(p["sym"], p["entry"]), "MO", limits)
    if "vi" in state:
        state["vi"]["chung"] = state["von"]
        state["vi_mo"] = {k: v + mo.get(k, 0.0) for k, v in state["vi"].items()}
        state["von_mo_tong"] = sum(state["vi_mo"].values())
    state["von_mo"] = state["von"] + mo.get("chung", 0.0)      # ví chung + lệnh mở của ví chung
    save(state)


def xet_tin_hieu(state, params, limits, T15, now, gia_f, prem, ep_xet, chi_l6=False):
    st_cfg = params.get("setups", {})
    top20 = set(params.get("top20", []))
    # Tuấn Anh 26/11: quét TẤT CẢ USDT perp trên sàn đạt volume tối thiểu (F) thay vì chỉ nhóm A/B backtest
    vmin = min([float(c["params"].get("vol_min", 8e7)) for c in st_cfg.values() if c.get("params")] or [8e7])
    try:
        syms = data.danh_sach_coin(10000, vmin)[0]
    except Exception as e:
        log(f"LOI lấy danh sách coin toàn sàn: {e!r} -> dùng nhóm A/B")
        syms = (params.get("nhom_A", []) + params.get("nhom_B", [])) or data.danh_sach_coin(40)[0]
    g = R.gio_vn(T15)
    xet = []
    xet += ["S2DINH", "SPK", "SEMA", "SRAU", "L2DAY", "LPK", "LEMA"]   # mỗi 3 phút
    if R.CUA_SO_SB[0] - 1e-9 <= g <= R.CUA_SO_SB[1] + 1e-9:
        xet.append("SB")
    if R.CUA_SO_SB2[0] - 1e-9 <= g <= R.CUA_SO_SB2[1] + 1e-9:
        xet.append("SB2")
    if R.CUA_SO_L6[0] - 1e-9 <= g <= R.CUA_SO_L6[1] + 1e-9:
        xet.append("L6")
    if "L6B" in st_cfg and R.CUA_SO_L6B[0] - 1e-9 <= g <= R.CUA_SO_L6B[1] + 1e-9:
        xet.append("L6B")
    if os.environ.get("BOT_CHI_SETUP_BAT") == "1":      # 28/12/2026 cloud OKX: chỉ chấm setup đang BẬT (bớt request)
        _bt = bat_tay()
        xet = [x for x in xet if x in _bt or (st_cfg.get(x, {}).get("enabled") and x not in CHI_SHADOW)]
    if chi_l6:
        xet = [x for x in xet if x in (chi_l6 if isinstance(chi_l6, set) else {"L6"})]
        if not xet:
            return
    if not xet:
        return
    T1 = now // H * H + H          # nến H1 đang chạy coi như "vừa đóng" ở giá hiện tại
    gia_s = data.gia_spot()
    spot_syms = set(gia_s.keys())
    tk = data.ticker_24h()
    btc = boi_canh_song("BTCUSDT", None, spot_syms, gia_f, gia_s, prem)
    ung = []
    for sym in syms:
        try:
            ctx = btc if sym == "BTCUSDT" else boi_canh_song(sym, btc, spot_syms, gia_f, gia_s, prem)
            for st in xet:
                cfg = st_cfg.get(st)
                if not cfg:
                    continue
                p = dict(cfg["params"])
                p["size"] = tuple(p["size"])
                T = T15 if R.KHUNG_TIN_HIEU[st] == "15m" else T1
                r = R.tin_hieu_L6B(ctx, T, p, limits) if st == "L6B" else R.tin_hieu(st, ctx, T, p, limits)
                if not r:
                    continue
                f, fl, ok, chan = r
                if ok:
                    try:
                        d = data.ty_le_long_short(sym, "1h", 1)
                        fl["lsr"] = float(d[-1]["longShortRatio"]) if d else None
                    except Exception:
                        fl["lsr"] = None
                sh = R.shadow_live(st, fl)
                bat = (bool(cfg.get("enabled")) and st not in CHI_SHADOW) or st in bat_tay()
                k_sh = (T, st, sym, int(ok))
                moi_thay = k_sh not in _DA_GHI_SHADOW
                if moi_thay:
                    _DA_GHI_SHADOW.add(k_sh)
                    ghi_shadow([gio_vn_str(T), st, sym, "LONG" if f["side"] > 0 else "SHORT", f"{f['gia']:.6g}",
                                int(bat), int(ok), "|".join(chan), "|".join(sh)])
                l6b_xong = st == "L6B" and (state.get("l6b_da_vao", {}).get(sym) == T or now - T > L6B_TRE_MAX_MS)
                if ok and (moi_thay or bat) and f"{sym}|{st}" not in state["da_vao"] and not (l6b_xong and not moi_thay):
                    log(f"{'TIN_HIEU' if bat else 'SHADOW'} {st} {sym} giá đóng {f['gia']:.6g}"
                        + (f" (live-only lẽ ra chặn: {','.join(sh)})" if sh else ""))
                    if bat:
                        ch = abs(float(tk.get(sym, {}).get("priceChangePercent", 0)))
                        ung.append((ch, sym, st, f, p, T))
        except Exception as e:
            log(f"LOI tín hiệu {sym}: {e!r}")
    ung.sort(key=lambda x: -x[0])                  # F6: ưu tiên coin biến động % lớn
    for ch, sym, st, f, p, T in ung:
        try:
            if st == "L6B":                     # L6B1/L6B2: SL theo ATR, đòn bẩy theo rủi ro 2% vốn
                if now - T > L6B_TRE_MAX_MS:
                    log(f"BO_QUA L6B {sym}: nến tín hiệu {gio_vn_str(T)} đã đóng {(now - T) / 1000:.0f}s (> {L6B_TRE_MAX_MS // 1000}s)")
                    continue
                if state.get("l6b_da_vao", {}).get(sym) == T:
                    continue                    # tín hiệu (coin, nến T) này đã vào lệnh
                sl = f["sl_atr"]
                lev = R.lev_L6B(f["gia"], sl, p, limits, sym in top20)
                if lev is None:
                    log(f"BO_QUA L6B {sym}: đòn bẩy theo rủi ro không hợp lệ")
                    continue
                p = dict(p, size=(p["size"][0], lev), bo_r5=True)
            else:
                sl, _ = R.tinh_sl(f["side"], f["sl_ref"], f["gia"], p, limits)
            gia = gia_f.get(sym)
            if sl is None or not gia:
                continue
            mo = mo_lenh(state, sym, st, f["side"], gia, sl, p, limits, sym in top20, now,
                         ly_do=f"tín hiệu nến {gio_vn_str(T)}")
            if mo and st == "L6B":
                state.setdefault("l6b_da_vao", {})[sym] = T
            if mo and st in KHOP_SB_SETUPS:
                ghi_sb_vao_lenh_nen(state, mo, T, gia, tk)
        except Exception as e:
            log(f"LOI mở lệnh {sym}: {e!r}")
    if ung or now % H < QUET_MS:                    # log tổng mỗi giờ 1 lần (hoặc khi có tín hiệu)
        log(f"Đã chấm {len(syms)} coin × {xet} lúc {gio_vn_str(now)}: {len(ung)} tín hiệu đạt (setup bật)")


# --------------------------------------------------------------------------- DK / DKN
def xet_dk_neu_den_gio(state, params, limits, now):
    cfg = params.get("setups", {})
    bt = bat_tay()
    bat = [s for s in R.DK_SETUPS if s in cfg and (cfg[s].get("enabled") or s in bt)]
    if not bat:
        return
    srv = data.gio_server_ms()
    moc = {"DKN": srv // M5 * M5, "DK": srv // M15 * M15}
    khoa = {"DKN": "dkn_da_xet", "DK": "dk_da_xet"}
    can = set()
    for s in bat:
        T = moc[s]
        if T > state.get(khoa[s], 0):
            if srv - T <= DK_TRE_MAX_MS[s]:
                can.add(s)
            else:
                log(f"BO_CHAM {s} nến đóng {gio_vn_str(T)}: phát hiện trễ {(srv - T) / 1000:.0f}s > {DK_TRE_MAX_MS[s] / 1000:.0f}s")
            state[khoa[s]] = T
    if can:
        xet_dk(state, params, limits, now, srv, can)


def xet_dk(state, params, limits, now, srv, can):
    cfg = params.get("setups", {})
    top20 = list(params.get("top20", []))
    T5, T15 = srv // M5 * M5, srv // M15 * M15
    pk = {}
    for s in can:
        p = dict(cfg[s]["params"])
        p["size"] = tuple(p["size"])
        pk[s] = p
    dem = {s: [0, 0] for s in can}
    ung = []
    t0 = time.time()
    for sym in top20:
        try:
            b1h = data.nen_dong_cache(sym, "1h", 498)
            b15 = data.nen_dong_cache(sym, "15m", 498)
            for st in sorted(can):
                if st == "DK":
                    T, f = T15, R.tin_hieu_DK(T15, b15, b1h, data.nen_dong_cache(sym, "4h", 298), pk[st])
                else:
                    T, f = T5, R.tin_hieu_DKN(T5, data.nen_dong_cache(sym, "5m", 498), b15, b1h, pk[st], True)
                if not f:
                    continue
                ok = not f["chan"]
                dem[st][0] += 1
                dem[st][1] += int(ok)
                ghi_shadow([gio_vn_str(T), st, sym, "LONG" if f["side"] > 0 else "SHORT", f"{f['gia']:.6g}",
                            1, int(ok), "|".join(f["chan"]), ""])
                if ok:
                    log(f"TIN_HIEU {st} {sym} {'LONG' if f['side'] > 0 else 'SHORT'} giá đóng {f['gia']:.6g} "
                        f"(nến {'15m' if st == 'DK' else '5m'} đóng {gio_vn_str(T)} giờ server)")
                    ung.append((T, sym, st, f))
        except Exception as e:
            log(f"LOI DK {sym}: {e!r}")
    if ung:
        try:
            gia_f = data.gia_futures()                 # giá sống mới nhất lúc vào lệnh
        except Exception as e:
            log(f"LOI DK giá sống: {e!r}")
            gia_f = {}
        ung.sort(key=lambda x: (x[0], x[1]))           # như dk3_lab/dk_lab: cùng mốc → theo tên coin
        for T, sym, st, f in ung:
            try:
                gia = gia_f.get(sym)
                if not gia:
                    continue
                p = pk[st]
                sl = R.sl_dk(f["side"], gia, p, limits, True)
                mo_lenh(state, sym, st, f["side"], gia, sl, p, limits, sym in set(top20), now,
                        ly_do=f"tín hiệu {st} nến đóng {gio_vn_str(T)}")
            except Exception as e:
                log(f"LOI mở lệnh {st} {sym}: {e!r}")
    tom = "; ".join(f"{s} nến {'5m' if s == 'DKN' else '15m'} đóng {gio_vn_str(T5 if s == 'DKN' else T15)[11:16]}: "
                    f"{dem[s][0]} cấu trúc/{dem[s][1]} đạt" for s in sorted(can))
    log(f"Đã chấm {len(top20)} coin × {sorted(can)} ({tom}) trong {time.time() - t0:.1f}s | "
        f"weight fapi {data._trong_so['fapi']}/2400 | máy lệch server {data.lech_ms() / 1000:+.1f}s")


# --------------------------------------------------------------------------- tự kiểm
def self_test():
    """Kịch bản giá giả: vào lệnh, TP, SL (+C17 nghỉ), dời hoà vốn, thanh lý, chặn lỗ ngày, DUNG.txt."""
    global THU_MUC
    goc = THU_MUC
    tmp = tempfile.mkdtemp(prefix="selftest_")
    for ten in ("limits",):
        with open(os.path.join(goc, P[ten]), encoding="utf-8") as a, open(os.path.join(tmp, P[ten]), "w", encoding="utf-8") as b:
            b.write(a.read())
    THU_MUC = tmp
    limits_that = doc_json("limits")
    # 30/12/2026 bỏ ví chung: mục 1–17 kiểm cơ chế CŨ (ví chung vẫn còn trong code làm dự phòng) với danh sách ví
    # thêm cũ (bỏ SB) và bo_vi_chung=False; mục 18 (self_test_vi_sb) kiểm limits THẬT (SB ví riêng, không ví chung).
    limits = dict(limits_that, vi_rieng_setups=[x for x in limits_that.get("vi_rieng_setups", []) if x != "SB"],
                  bo_vi_chung=False)
    VI_THEM.clear()                             # như main(): ví thêm theo limits.vi_rieng_setups (vd L6)
    VI_THEM.update(vi_them_limits(limits))
    # 15/12/2026: mục 1–16 kiểm logic khớp CŨ (vẫn dùng cho mọi setup khác SB; nhiều mục chỉ mượn tên 'SB')
    # → tạm tắt khớp SB mới trong các mục đó; mục 17 kiểm riêng khớp SB mới.
    khop_sb_goc = set(KHOP_SB_SETUPS)
    KHOP_SB_SETUPS.clear()
    global TICKS_DONG_SB, SB_DONG_NEN           # 15/12/2026 SBR: không gọi mạng; ghi sb_dong_lenh đồng bộ để kiểm
    ticks_goc, nen_goc = TICKS_DONG_SB, SB_DONG_NEN
    TICKS_DONG_SB = lambda sym, tu, den: None
    SB_DONG_NEN = False
    ok_all = True

    def kiem(dk, ten):
        nonlocal ok_all
        print(("ĐẠT  " if dk else "TRƯỢT ") + ten, flush=True)
        ok_all &= bool(dk)

    t0 = 1_800_000_000_000 // D * D + 3 * H     # 10:00 VN của một ngày giả
    p = {"tp": 0.03, "sl_buf": 0.002, "be": 0.015, "lock": 0.0, "hold_h": 24, "size": (0.15, 10)}
    st = trang_thai_moi(limits)
    sang_ngay(st, t0)
    m = 60_000
    # 1) vào lệnh short + TP
    pos = mo_lenh(st, "AAAUSDT", "SB", -1, 100.0, 101.2, p, limits, True, t0, "test")
    V = limits["von_ao_usd"]                    # 15/12/2026 SBR: kỳ vọng theo vốn cấu hình (trước viết cho 100$)
    kiem(pos is not None and abs(pos["margin"] - 0.15 * V) < 1e-9 and pos["lev"] == 10,
         f"mở short ký quỹ 15% vốn = {0.15 * V:.0f} USD x10")
    kiem(abs(pos["entry"] - 100 * (1 - 0.0002)) < 1e-9, "giá vào = giá sống trừ trượt 0,02%")
    nen = [[t0 + m, 99.9, 100.1, 99.0, 99.2], [t0 + 2 * m, 99.2, 99.3, 96.5, 96.8]]
    ly = quan_ly_vi_the(st, pos, nen, 96.8, limits, t0 + 3 * m)
    kiem(ly == "TP" and st["von"] > 100, f"chốt TP 3% → vốn {st['von']:.3f}")
    # 2) SL + C17 nghỉ
    pos = mo_lenh(st, "BBBUSDT", "S2DINH", -1, 50.0, 50.5, p, limits, False, t0 + 4 * m, "test")
    nen = [[t0 + 5 * m, 50.0, 50.3, 49.9, 50.2], [t0 + 6 * m, 50.2, 50.6, 50.1, 50.55]]
    v0 = st["von"]
    ly = quan_ly_vi_the(st, pos, nen, 50.55, limits, t0 + 7 * m)
    loss = st["von"] - v0
    kiem(ly == "SL" and loss < 0, f"cắt lỗ SL → {loss:+.3f} USD")
    phi_truot = pos["notional"] * (2 * limits["fee_pct_per_side"] + limits["slip_pct_other"] + limits["stop_extra_pct"]) / 100
    kiem(-loss <= pos["margin"] * limits["max_loss_pct_margin"] / 100 + phi_truot,
         f"lỗ {-loss:.2f}$ ≈ trong mức R5 (15% ký quỹ {pos['margin'] * limits['max_loss_pct_margin'] / 100:.2f}$ + "
         f"phí/trượt {phi_truot:.2f}$ theo notional)")
    c17 = bool(limits.get("rest_after_stoploss", True))   # 26/11/2026 Tuấn Anh TẮT C17 (false)
    kiem(st["nghi"] == c17, f"C17 {'BẬT' if c17 else 'TẮT'} (limits rest_after_stoploss={c17}) → nghi={st['nghi']}")
    stc = json.loads(json.dumps(st))
    stc["nghi"] = True
    kiem(kiem_mo_lenh(stc, "CCCUSDT", "SB", dict(limits, rest_after_stoploss=True), t0 + 8 * m) == "C17 nghỉ sau cắt lỗ"
         and kiem_mo_lenh(stc, "CCCUSDT", "SB", dict(limits, rest_after_stoploss=False), t0 + 8 * m) == ""
         and (mo_lenh(st, "CCCUSDT", "SB", -1, 10.0, 10.1, p, limits, True, t0 + 8 * m) is None) == c17,
         "C17: khi bật thì chặn lệnh mới; khi TẮT (hiện tại) không chặn")
    # 3) cùng nến chạm cả SL và TP → SL trước (bi quan)
    st = trang_thai_moi(limits)
    pos = mo_lenh(st, "DDDUSDT", "SB", -1, 100.0, 101.0, p, limits, True, t0, "test")
    ly = quan_ly_vi_the(st, pos, [[t0 + m, 100, 101.5, 96.0, 97.0]], 97.0, limits, t0 + 2 * m)
    kiem(ly == "SL", "nến chạm cả SL và TP → tính SL")
    # 4) dời hoà vốn
    st = trang_thai_moi(limits)
    pos = mo_lenh(st, "EEEUSDT", "L2DAY", 1, 100.0, 99.0, dict(p, tp=0.05), limits, True, t0, "test")
    nen = [[t0 + m, 100, 101.7, 99.9, 101.6], [t0 + 2 * m, 101.6, 101.6, 99.5, 99.6]]
    ly = quan_ly_vi_the(st, pos, nen, 99.6, limits, t0 + 3 * m)
    kiem(ly == "BE", f"long lãi 1,5% → SL về hoà vốn, rồi đóng BE pnl={st['von'] - 100:+.3f}")
    kiem(abs(st["von"] - V) < 0.2 * V / 100 and not st["nghi"],
         f"BE gần như hoà vốn ({st['von'] - V:+.3f}$, ngưỡng ±{0.2 * V / 100:.1f}$ = 0,2% vốn), không bật C17")
    # 4b) short dời hoà vốn + khoá 70% lãi (R8)
    st = trang_thai_moi(limits)
    pos = mo_lenh(st, "EE2USDT", "SB", -1, 100.0, 101.0, dict(p, tp=0.05, lock=0.025), limits, True, t0, "test")
    quan_ly_vi_the(st, pos, [[t0 + m, 100, 100.1, 98.4, 98.6]], 98.6, limits, t0 + 2 * m)
    kiem(pos["sl_kind"] == "BE" and pos["sl"] < pos["entry"], f"short lãi 1,6% → SL hoà vốn {pos['sl']:.4f} < giá vào")
    quan_ly_vi_the(st, pos, [[t0 + 2 * m, 98.6, 98.7, 96.9, 97.0]], 97.0, limits, t0 + 3 * m)
    kiem(pos["sl_kind"] == "LOCK" and abs(pos["sl"] - pos["entry"] * (1 - 0.7 * pos["fav"])) < 1e-9,
         f"short lãi {pos['fav'] * 100:.2f}% → SL khoá 70% lãi ở {pos['sl']:.4f}")
    ly = quan_ly_vi_the(st, pos, [[t0 + 3 * m, 97.0, 98.2, 96.95, 98.1]], 98.1, limits, t0 + 4 * m)
    kiem(ly == "LOCK" and st["von"] > 100 and not st["nghi"], f"đóng LOCK có lãi {st['von'] - 100:+.3f}")
    # 5) thanh lý (giá mở cửa nhảy vọt qua mức thanh lý)
    st = trang_thai_moi(limits)
    pos = mo_lenh(st, "FFFUSDT", "SB", -1, 100.0, 101.0, p, limits, True, t0, "test")
    ly = quan_ly_vi_the(st, pos, [[t0 + m, 100, 100.2, 99.9, 100.1], [t0 + 2 * m, 111, 112, 110, 111]], 111,
                        limits, t0 + 3 * m)
    kiem(ly == "LIQ" and abs((V - st["von"]) - (0.15 * V + 0.0005 * 1.5 * V)) < 1e-6,
         f"thanh lý x10 → mất trọn ký quỹ + phí ({st['von'] - V:+.3f} = −{0.15 * V:.0f} − {0.0005 * 1.5 * V:.2f})")
    # 6) chặn lỗ ngày
    st = trang_thai_moi(limits)
    sang_ngay(st, t0)
    st["lo_ngay"] = -0.049 * st["von_dau_ngay"]
    duoi = kiem_mo_lenh(st, "GGGUSDT", "SB", limits, t0)
    st["lo_ngay"] = -0.051 * st["von_dau_ngay"]
    kiem(duoi == "" and kiem_mo_lenh(st, "GGGUSDT", "SB", limits, t0) == "lỗ ngày chạm giới hạn",
         f"lỗ ngày 4,9% vốn đầu ngày → mở; ≥5% ({0.051 * st['von_dau_ngay']:.1f}$) → dừng mở")
    st["lo_ngay"] = 0
    st["dem_ngay"] = limits["max_trades_per_day"] - 1
    duoi = kiem_mo_lenh(st, "GGGUSDT", "SB", limits, t0)
    st["dem_ngay"] = limits["max_trades_per_day"]
    kiem(duoi == "" and kiem_mo_lenh(st, "GGGUSDT", "SB", limits, t0).startswith("C16"),
         f"C16: đủ {limits['max_trades_per_day']} lệnh/ngày (limits) → dừng; {limits['max_trades_per_day'] - 1} → còn mở")
    st = trang_thai_moi(limits)
    for i, s in enumerate(("H1USDT", "H2USDT", "H3USDT")):
        mo_lenh(st, s, "SEMA", -1, 10.0, 10.1, p, limits, True, t0 + i * m)
    kiem(kiem_mo_lenh(st, "H4USDT", "SEMA", limits, t0 + 5 * m) == ("" if limits["max_open_positions"] > 3 else "V2 đủ vị thế mở")
         and kiem_mo_lenh(st, "H4USDT", "SEMA", dict(limits, max_open_positions=3), t0 + 5 * m) == "V2 đủ vị thế mở",
         f"V2: max_open_positions={limits['max_open_positions']} (26/11 bỏ chặn 3) → vị thế thứ 4 vẫn mở; đặt 3 → chặn")
    # sang ngày mới → bộ đếm ngày reset
    st2 = trang_thai_moi(limits)
    sang_ngay(st2, t0)
    st2["nghi"], st2["dem_ngay"] = True, 3
    kiem(kiem_mo_lenh(st2, "ZZZUSDT", "SB", limits, t0 + D) == "", "sang ngày VN mới → mở lại")
    # 7) DUNG.txt
    st = trang_thai_moi(limits)
    with open(duong("dung"), "w") as f:
        f.write("dừng")
    kiem(kiem_mo_lenh(st, "IIIUSDT", "SB", limits, t0) == "DUNG.txt", "DUNG.txt → không mở lệnh mới")
    os.remove(duong("dung"))
    # 8) hết giờ + G5 funding
    st = trang_thai_moi(limits)
    pos = mo_lenh(st, "JJJUSDT", "SB", -1, 100.0, 101.0, dict(p, hold_h=1), limits, True, t0)
    ly = quan_ly_vi_the(st, pos, [], 100.2, limits, t0 + H + m)
    kiem(ly == "TIME", "giữ quá hold_h → đóng TIME")
    st = trang_thai_moi(limits)
    pos = mo_lenh(st, "KKKUSDT", "SB", -1, 100.0, 101.0, p, limits, True, t0)
    ly = quan_ly_vi_the(st, pos, [], 99.5, limits, t0 + m, {"rate": -0.01, "next": t0 + 6 * m})
    kiem(ly == "G5", "short đang lãi + funding −1% còn ≤10 phút → đóng G5")
    # 9) funding trừ đúng chiều
    st = trang_thai_moi(limits)
    pos = mo_lenh(st, "LLLUSDT", "SB", -1, 100.0, 101.0, p, limits, True, t0)
    quan_ly_vi_the(st, pos, [], 100.0, limits, t0 + m, {"rate": -0.001, "next": t0 + 2 * m})
    quan_ly_vi_the(st, pos, [], 100.0, limits, t0 + 3 * m, {"rate": -0.001, "next": t0 + 8 * H})
    kiem(abs(pos["funding"] - 0.001 * pos["notional"]) < 1e-9,
         f"short trả funding âm: 0,1% × notional {pos['notional']:.0f} = {pos['funding']:.3f} USD")
    # 10) CSV khớp state
    with open(duong("trades"), encoding="utf-8") as f:
        n = sum(1 for _ in f) - 1
    kiem(n == st["dem_id"] or n > 0, f"trades.csv có {n} dòng")
    # 11) DK/DKN: tách đếm lệnh, lỗ ngày riêng, nghỉ coin sau SL (giá trị suy từ vốn cấu hình)
    pdk = {"tp": 0.02, "sl": 0.015, "hold_h": 24, "nghi_h": 4, "be": 0.0, "lock": 0.0, "size": (0.2, 6)}
    st = trang_thai_moi(limits)
    sang_ngay(st, t0)
    v = st["vi"]["DK"]                         # 01/12/2026: DK cỡ lệnh theo VÍ RIÊNG DK
    sl = R.sl_dk(1, 100.0, pdk, limits, True)
    pos = mo_lenh(st, "DK1USDT", "DK", 1, 100.0, sl, pdk, limits, True, t0, "test")
    kiem(pos is not None and abs(pos["margin"] - 0.2 * v) < 1e-6 and pos["lev"] == 6, f"DK mở long ký quỹ 20% vốn ví DK ({0.2 * v:.0f}$) x6")
    kiem(abs(pos["sl"] - pos["entry"] * 0.985) < 1e-9 and abs(pos["tp"] - pos["entry"] * 1.02) < 1e-9, "DK SL 1,5% / TP 2% từ giá vào")
    kiem(st["dem_ngay"] == 0 and st["da_vao"] == [] and st["dem_ngay_dk"] == 1, "DK không tính vào max_trades_per_day / da_vao")
    ly = quan_ly_vi_the(st, pos, [], pos["sl"] * 0.999, limits, t0 + m)
    kiem(ly == "SL" and st["lo_ngay"] == 0 and st["lo_ngay_dk"] < 0 and not st["nghi"], f"DK SL → lỗ vào lo_ngay_dk {st['lo_ngay_dk']:+.2f}, lo_ngay cũ = 0, không C17")
    kiem(kiem_mo_lenh(st, "DK1USDT", "DK", limits, t0 + 2 * m).startswith("nghỉ coin"), "DK nghỉ coin 4h sau SL")
    kiem(kiem_mo_lenh(st, "DK1USDT", "DK", limits, t0 + m + 4 * H + m) == "", "DK hết 4h nghỉ → mở lại được")
    kiem(kiem_mo_lenh(st, "DK1USDT", "DKN", limits, t0 + 2 * m) == "", "nghỉ coin DK không chặn DKN")
    st["dem_ngay"] = limits["max_trades_per_day"]
    st["lo_ngay"] = -limits["daily_loss_limit_pct"] / 100.0 * st["von_dau_ngay"] - 1
    kiem(kiem_mo_lenh(st, "DK2USDT", "DKN", limits, t0) == "", "C16 + lỗ ngày nhóm cũ không chặn DK/DKN")
    st["dem_ngay"], st["lo_ngay"] = 0, 0.0
    v0d = st["vi_dau_ngay"]["DK"]
    v0n = st["vi_dau_ngay"]["DKN"]
    nDK, nDKN = limits.get("dk_max_loss_day_pct_DK"), limits.get("dk_max_loss_day_pct_DKN")
    kiem(nDK == 10 and nDKN == 30, f"limits.json: ngưỡng lỗ ngày riêng DK={nDK}% / DKN={nDKN}%")
    st["lo_ngay_dk_theo"] = {"DK": -0.099 * v0d}
    kiem(kiem_mo_lenh(st, "DK2USDT", "DK", limits, t0) == "", "DK lỗ 9,9% vốn → vẫn mở (ngưỡng 10%)")
    st["lo_ngay_dk_theo"] = {"DK": -0.101 * v0d}
    kiem(kiem_mo_lenh(st, "DK2USDT", "DK", limits, t0).startswith("lỗ ngày riêng DK")
         and kiem_mo_lenh(st, "DK2USDT", "SEMA", limits, t0) == "", "DK lỗ 10,1% → chặn DK, không chặn bot cũ")
    kiem(kiem_mo_lenh(st, "DK2USDT", "DKN", limits, t0) == "", "TÁCH: DK lỗ ≥10% KHÔNG chặn DKN")
    st["lo_ngay_dk_theo"] = {"DKN": -0.29 * v0n}
    kiem(kiem_mo_lenh(st, "DK2USDT", "DKN", limits, t0) == "", "DKN lỗ 29% vốn → vẫn mở (ngưỡng 30%)")
    st["lo_ngay_dk_theo"] = {"DKN": -0.301 * v0n, "DK": -1.0}
    kiem(kiem_mo_lenh(st, "DK2USDT", "DKN", limits, t0).startswith("lỗ ngày riêng DKN")
         and kiem_mo_lenh(st, "DK2USDT", "DK", limits, t0) == "", "TÁCH: DKN lỗ 30,1% chặn DKN, KHÔNG chặn DK")
    st2 = trang_thai_moi(limits)
    sang_ngay(st2, t0)
    pdkn = {"tp": 0.005, "sl": 0.005, "hold_h": 2, "nghi_h": 1, "size": (0.2, 6)}
    q = mo_lenh(st2, "DK4USDT", "DKN", 1, 50.0, R.sl_dk(1, 50.0, pdkn, limits, True), pdkn, limits, True, t0, "test")
    quan_ly_vi_the(st2, q, [], q["sl"] * 0.999, limits, t0 + m)
    kiem(st2["lo_ngay_dk_theo"].get("DKN", 0) < 0 and st2["lo_ngay_dk_theo"].get("DK", 0) == 0
         and st2["dem_ngay_dk_theo"] == {"DKN": 1}, f"TÁCH: lỗ DKN {st2['lo_ngay_dk_theo'].get('DKN', 0):+.2f}$ ghi vào DKN, DK = 0")
    sang_ngay(st2, t0 + D)
    kiem(st2["lo_ngay_dk_theo"] == {} and st2["dem_ngay_dk_theo"] == {}, "TÁCH: sang ngày VN mới → lỗ/đếm riêng reset")
    pn = {"tp": 0.005, "sl": 0.005, "hold_h": 2, "nghi_h": 1, "size": (0.2, 6)}
    st = trang_thai_moi(limits)
    pos = mo_lenh(st, "DK3USDT", "DKN", -1, 50.0, R.sl_dk(-1, 50.0, pn, limits, True), pn, limits, True, t0, "test")
    ly = quan_ly_vi_the(st, pos, [], pos["entry"] * 0.998, limits, t0 + m, {"rate": -0.01, "next": t0 + 6 * m})
    kiem(ly is None, "DKN short đang lãi + funding −1% ≤10 phút → KHÔNG đóng G5 (backtest không có G5)")
    ly = quan_ly_vi_the(st, pos, [], pos["tp"] * 0.999, limits, t0 + 2 * m)
    kiem(ly == "TP" and st["lo_ngay_dk"] > 0, f"DKN short TP 0,5% → {st['lo_ngay_dk']:+.2f}$")
    # 12) L6B (LongSập2): đòn bẩy theo rủi ro 2% vốn, nghỉ coin 48h sau SL, chỉ shadow
    p6b = {"tp": 0.03, "sl_buf": 0.005, "be": 0.0, "lock": 0.025, "hold_h": 24, "size": (0.2, 6), "rui_ro": 0.02,
           "atr_k": 3.0, "nghi_h": 48}
    st = trang_thai_moi(limits)
    sang_ngay(st, t0)
    v = st["von"]
    lev = R.lev_L6B(100.0, 97.0, p6b, limits, False)
    chi = 2 * limits["fee_pct_per_side"] / 100 + 2 * limits["slip_pct_other"] / 100 + limits["stop_extra_pct"] / 100
    kiem(lev is not None and abs(0.2 * v * lev * (0.03 + chi) - 0.02 * v) < 1e-6,
         f"L6B SL 3% → x{lev:.2f}, lỗ dự kiến = 2% vốn ({0.02 * v:.0f}$)")
    kiem(R.lev_L6B(100.0, 99.5, p6b, limits, False) == 6, "L6B SL sát → đòn bẩy trần x6")
    pos = mo_lenh(st, "L6BUSDT", "L6B", 1, 100.0, 97.0, dict(p6b, size=(0.2, lev), bo_r5=True), limits, False, t0, "test")
    v0 = von_vi(st, vi_cua("L6B"))
    vb = v0
    ly = quan_ly_vi_the(st, pos, [], 97.0, limits, t0 + m)
    kiem(ly == "SL" and 0 < -(von_vi(st, vi_cua("L6B")) - v0) <= 0.02 * vb * 1.05,
         f"L6B chạm SL → lỗ {von_vi(st, vi_cua('L6B')) - v0:+.2f}$ ≈ 2% vốn ví {vi_cua('L6B')} ({0.02 * vb:.0f}$)")
    kiem(kiem_mo_lenh(st, "L6BUSDT", "L6B", limits, t0 + D + 2 * m).startswith("nghỉ coin"), "L6B nghỉ coin 48h sau SL (ngày sau vẫn chặn)")
    kiem(kiem_mo_lenh(st, "L6BUSDT", "L6B", limits, t0 + m + 48 * H + m) == "", "L6B hết 48h → mở lại được")
    kiem("L6B" in CHI_SHADOW, "L6B chỉ ghi shadow (không tự vào lệnh dù enabled)")
    # 13) VÍ VỐN RIÊNG DK / DKN (01/12/2026)
    pk = {"tp": 0.02, "sl": 0.015, "hold_h": 24, "nghi_h": 4, "be": 0.0, "lock": 0.0, "size": (0.2, 6)}
    pn = {"tp": 0.005, "sl": 0.005, "hold_h": 2, "nghi_h": 1, "size": (0.2, 6)}
    pc = dict(p, size=(0.15, 6))
    st = trang_thai_moi(limits)
    sang_ngay(st, t0)
    kiem(st["vi"] == {"chung": limits["von_ao_usd"], "DK": float(limits.get("von_vi_DK_usd", 500)),
                      "DKN": float(limits.get("von_vi_DKN_usd", 500)),
                      **{s: float(limits.get(f"von_vi_{s}_usd", 500)) for s in vi_them_limits(limits)}},
         f"VÍ: trạng thái mới có {len(st['vi'])} ví {st['vi']}")
    st["vi"]["DK"], st["vi"]["DKN"] = 600.0, 300.0
    sang_ngay(st, t0 + D)
    a = mo_lenh(st, "W1USDT", "DK", 1, 100.0, R.sl_dk(1, 100.0, pk, limits, True), pk, limits, True, t0 + D, "test")
    b = mo_lenh(st, "W2USDT", "DKN", 1, 50.0, R.sl_dk(1, 50.0, pn, limits, True), pn, limits, True, t0 + D, "test")
    c = mo_lenh(st, "W3USDT", "SEMA", -1, 10.0, 10.1, pc, limits, True, t0 + D, "test")
    kiem(a and b and c and abs(a["margin"] - 120) < 1e-6 and abs(b["margin"] - 60) < 1e-6
         and abs(c["margin"] - 0.15 * st["von"]) < 1e-6,
         f"VÍ: cỡ lệnh theo ví – DK 20%×600=120, DKN 20%×300=60, SEMA 15%×chung={c['margin'] if c else 0:.0f}")
    # chặn ký quỹ theo ví: DKN 300$ → 5 lệnh × 60 = 300 đầy ví, lệnh thứ 6 bị chặn; ví khác vẫn mở
    for i in range(4):
        mo_lenh(st, f"N{i}USDT", "DKN", 1, 50.0, R.sl_dk(1, 50.0, pn, limits, True), pn, limits, True, t0 + D, "test")
    dkn_mg = sum(x["margin"] for x in st["vi_the"] if x["setup"] == "DKN")
    x6 = mo_lenh(st, "N9USDT", "DKN", 1, 50.0, R.sl_dk(1, 50.0, pn, limits, True), pn, limits, True, t0 + D, "test")
    kiem(abs(dkn_mg - 300) < 1e-6 and x6 is None, f"VÍ: ví DKN đầy ký quỹ ({dkn_mg:.0f}/300$) → lệnh DKN thứ 6 bị chặn")
    a2 = mo_lenh(st, "W4USDT", "DK", 1, 100.0, R.sl_dk(1, 100.0, pk, limits, True), pk, limits, True, t0 + D, "test")
    st["von"] = st["vi"]["chung"] = 200.0       # ví chung nhỏ: ký quỹ DK/DKN (540$) KHÔNG tính vào ví chung
    c2 = mo_lenh(st, "W5USDT", "SEMA", -1, 10.0, 10.1, pc, limits, True, t0 + D, "test")
    kiem(a2 is not None and c2 is not None, "VÍ: DKN đầy không chặn DK; ký quỹ DK/DKN không tính vào ví chung")
    kiem(mo_lenh(st, "W1USDT", "DKN", 1, 50.0, 49.7, pn, limits, True, t0 + D) is None
         and kiem_mo_lenh(st, "W3USDT", "DK", limits, t0 + D) == "đã có vị thế coin này", "VÍ: luật 1 vị thế/coin vẫn chung toàn hệ thống")
    # pnl vào đúng ví
    trc = dict(st["vi"])
    ly = quan_ly_vi_the(st, a, [], a["sl"] * 0.999, limits, t0 + D + m)
    with open(duong("trades"), encoding="utf-8", newline="") as f:
        cuoi = list(csv.reader(f))[-1]
    pa = st["vi"]["DK"] - trc["DK"]
    kiem(ly == "SL" and pa < 0 and st["vi"]["chung"] == trc["chung"] and st["vi"]["DKN"] == trc["DKN"]
         and st["von"] == trc["chung"], f"VÍ: DK SL {pa:+.2f}$ trừ vào ví DK, ví chung/DKN không đổi")
    kiem(cuoi[-1] == "DK" and abs(float(cuoi[-2]) - st["vi"]["DK"]) < 1e-3, f"VÍ: trades.csv von_sau = vốn ví DK ({cuoi[-2]}), cột vi = {cuoi[-1]}")
    trc = dict(st["vi"])
    ly = quan_ly_vi_the(st, c, [], 9.0, limits, t0 + D + 2 * m)
    kiem(ly == "TP" and st["vi"]["chung"] > trc["chung"] and st["von"] == st["vi"]["chung"]
         and st["vi"]["DK"] == trc["DK"] and st["vi"]["DKN"] == trc["DKN"], "VÍ: SEMA TP cộng vào ví chung, ví DK/DKN không đổi")
    # funding của DKN trừ vào ví DKN
    trc = dict(st["vi"])
    quan_ly_vi_the(st, b, [], 50.0, limits, t0 + D + 2 * m, {"rate": 0.001, "next": t0 + D + 3 * m})
    quan_ly_vi_the(st, b, [], 50.0, limits, t0 + D + 4 * m, {"rate": 0.001, "next": t0 + D + 8 * H})
    fund = b["funding"]
    ky = E.pnl_usd(b, E.gia_thi_truong_thoat(b, 50.0), "TIME", limits)
    ly = quan_ly_vi_the(st, b, [], 50.0, limits, t0 + D + 2 * H + m)
    kiem(ly == "TIME" and abs(fund - 0.001 * b["notional"]) < 1e-9 and abs(st["vi"]["DKN"] - trc["DKN"] - ky) < 1e-9
         and st["vi"]["chung"] == trc["chung"], f"VÍ: funding DKN {fund:.3f}$ nằm trong pnl {ky:+.3f}$ trừ vào ví DKN")
    # ngưỡng lỗ ngày theo vốn đầu ngày của ví
    st = trang_thai_moi(limits)
    sang_ngay(st, t0)
    st["vi_dau_ngay"]["DK"], st["vi_dau_ngay"]["DKN"] = 200.0, 100.0
    st["lo_ngay_dk_theo"] = {"DK": -19.0, "DKN": -29.0}
    kiem(kiem_mo_lenh(st, "X1USDT", "DK", limits, t0) == "" and kiem_mo_lenh(st, "X1USDT", "DKN", limits, t0) == "",
         "VÍ: DK lỗ 19$ (<10%×200) / DKN 29$ (<30%×100) → vẫn mở")
    st["lo_ngay_dk_theo"] = {"DK": -21.0, "DKN": -31.0}
    kiem(kiem_mo_lenh(st, "X1USDT", "DK", limits, t0).startswith("lỗ ngày riêng DK")
         and kiem_mo_lenh(st, "X1USDT", "DKN", limits, t0).startswith("lỗ ngày riêng DKN")
         and kiem_mo_lenh(st, "X1USDT", "SEMA", limits, t0) == "",
         "VÍ: DK lỗ 21$ ≥10% ví DK 200$, DKN 31$ ≥30% ví 100$ → chặn (dù < % vốn chung); bot cũ vẫn mở")
    st["lo_ngay_dk_theo"] = {}
    st["lo_ngay"] = -0.051 * st["von_dau_ngay"]
    kiem(kiem_mo_lenh(st, "X1USDT", "SEMA", limits, t0) == "lỗ ngày chạm giới hạn"
         and kiem_mo_lenh(st, "X1USDT", "DK", limits, t0) == "", "VÍ: lỗ 5% ví chung chặn bot cũ, không chặn DK")
    st["vi"]["DK"] = 333.0
    sang_ngay(st, t0 + D)
    kiem(st["vi_dau_ngay"]["DK"] == 333.0 and st["vi_dau_ngay"]["chung"] == st["von"], "VÍ: sang ngày → vốn đầu ngày từng ví = vốn ví")
    # chuyển đổi 1 lần từ state cũ (vốn gộp) + trades.csv tiêu đề cũ
    os.remove(duong("trades"))
    nd = R.dau_ngay_vn(t0)
    with open(duong("trades"), "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(COT_TRADES[:-1])
        for i, (tm, s, x) in enumerate([(nd - H, "DK", 40.0), (nd - H, "DKN", -10.0), (nd + H, "DKN", -5.0),
                                         (nd + H, "SEMA", -20.0), (nd + H, "DKN", None)]):
            w.writerow([i + 1, gio_vn_str(tm), "DONG" if x is not None else "MO", s, "AUSDT", "LONG", 1, 1, 1, 1, 6, "t",
                        "" if x is None else x, 0])
    so = trang_thai_moi(limits)
    for k in ("vi", "vi_dau", "vi_dau_ngay", "vi_rieng"):
        so.pop(k)
    so.update({"von": 1005.0, "von_dau_ngay": 1030.0, "ngay": nd})
    cv = chuyen_von_rieng(so, limits)
    with open(duong("trades"), encoding="utf-8", newline="") as f:
        hd = next(csv.reader(f))
    kiem(cv and abs(so["vi"]["chung"] - 980) < 1e-9 and abs(so["vi"]["DK"] - 540) < 1e-9
         and abs(so["vi"]["DKN"] - 485) < 1e-9 and so["von"] == so["vi"]["chung"],
         f"VÍ chuyển đổi: chung 1005−40+15=980, DK 500+40=540, DKN 500−15=485 → {so['vi']}")
    kiem(abs(so["vi_dau_ngay"]["chung"] - 1000) < 1e-9 and abs(so["vi_dau_ngay"]["DK"] - 540) < 1e-9
         and abs(so["vi_dau_ngay"]["DKN"] - 490) < 1e-9 and so["von_dau_ngay"] == so["vi_dau_ngay"]["chung"],
         f"VÍ chuyển đổi: đầu ngày chung 1030−30=1000, DK 540, DKN 490 → {so['vi_dau_ngay']}")
    trc = json.dumps(so, sort_keys=True)
    kiem(hd[-1] == "vi" and chuyen_von_rieng(so, limits) is None and json.dumps(so, sort_keys=True) == trc,
         "VÍ chuyển đổi: thêm cột 'vi' vào trades.csv; có cờ vi_rieng → gọi lại không chuyển lần 2")
    # 14) VÍ RIÊNG L6 (LongSập) – cơ chế ví thêm tổng quát limits.vi_rieng_setups (01/12/2026)
    p6 = {"tp": 0.03, "sl_buf": 0.005, "be": 0.0, "lock": 0.025, "hold_h": 24, "size": (0.2, 6)}
    kiem("L6" in vi_them_limits(limits) and "L6" in VI_THEM and vi_cua("L6") == "L6" and vi_cua("L6B") == "L6B"
         and vi_cua("SEMA") == "chung" and vi_cua("DK") == "DK" and vi_cua("DKN") == "DKN",
         "VÍ L6: limits.vi_rieng_setups có L6 (+L6B) → ví 'L6' / 'L6B'; SEMA vẫn ví chung; DK/DKN giữ ví riêng")
    st = trang_thai_moi(limits)
    sang_ngay(st, t0)
    v6 = float(limits.get("von_vi_L6_usd", 500))
    kiem(st["vi"].get("L6") == v6 and st["vi_dau"].get("L6") == v6 and st.get("vi_rieng_L6")
         and float(limits.get("max_loss_day_pct_L6", 0)) == 100, f"VÍ L6: trạng thái mới ví L6 = {v6:.0f}$, ngưỡng lỗ ngày L6 100% (bỏ dừng)")
    st["vi"]["L6"], st["vi"]["DK"], st["vi"]["DKN"] = 400.0, 600.0, 300.0
    sang_ngay(st, t0 + D)
    l6 = mo_lenh(st, "L61USDT", "L6", 1, 100.0, 98.5, p6, limits, False, t0 + D, "test")
    a = mo_lenh(st, "L6DKUSDT", "DK", 1, 100.0, R.sl_dk(1, 100.0, pk, limits, True), pk, limits, True, t0 + D, "test")
    b = mo_lenh(st, "L6DNUSDT", "DKN", 1, 50.0, R.sl_dk(1, 50.0, pn, limits, True), pn, limits, True, t0 + D, "test")
    c = mo_lenh(st, "L6SEUSDT", "SEMA", -1, 10.0, 10.1, pc, limits, True, t0 + D, "test")
    kiem(l6 and abs(l6["margin"] - 80) < 1e-6 and l6["lev"] == 6, f"VÍ L6: ký quỹ 20%×400=80$ x6 ({l6['margin'] if l6 else 0:.2f})")
    kiem(a and b and c and abs(a["margin"] - 120) < 1e-6 and abs(b["margin"] - 60) < 1e-6
         and abs(c["margin"] - 0.15 * st["von"]) < 1e-6, "VÍ L6: DK 120 / DKN 60 / SEMA 15% chung KHÔNG đổi khi có ví L6")
    kiem(st["dem_ngay"] == 2 and "L61USDT|L6" in st["da_vao"] and st.get("dem_ngay_dk") == 2,
         "VÍ L6: L6 vẫn tính vào max_trades_per_day chung + da_vao (1 lần/coin/ngày); DK/DKN không")
    kiem(kiem_mo_lenh(st, "L61USDT", "SEMA", limits, t0 + D) == "đã có vị thế coin này"
         and kiem_mo_lenh(st, "L6SEUSDT", "L6", limits, t0 + D) == "đã có vị thế coin này", "VÍ L6: 1 vị thế/coin vẫn chung toàn hệ thống")
    # ký quỹ theo ví L6: ví nhỏ đầy → chặn L6; ví chung nhỏ không chặn L6
    st["vi"]["L6"] = 160.0                      # đang dùng 80 → còn đúng 1 lệnh 20%×160=32? (80+32=112 ≤160 → mở)
    x1 = mo_lenh(st, "L62USDT", "L6", 1, 100.0, 98.5, p6, limits, False, t0 + D, "test")
    st["vi"]["L6"] = 90.0                       # 80+32 đang dùng + 18 > 90 → chặn
    x2 = mo_lenh(st, "L63USDT", "L6", 1, 100.0, 98.5, p6, limits, False, t0 + D, "test")
    st["von"] = st["vi"]["chung"] = 200.0       # ví chung: SEMA 150 + SB 30 = 180 ≤ 200; nếu tính cả L6 112 → 292 > 200
    c2 = mo_lenh(st, "L64USDT", "SB", -1, 10.0, 10.1, pc, limits, True, t0 + D, "test")
    kiem(x1 is not None and x2 is None and c2 is not None,
         f"VÍ L6: tổng ký quỹ L6 ≤ vốn ví L6 (lệnh vượt bị chặn); ký quỹ L6 không chiếm ví chung "
         f"(L6 thứ 2 {'mở' if x1 else 'chặn'}, thứ 3 {'mở' if x2 else 'chặn'}, SB {'mở' if c2 else 'chặn'})")
    # pnl / lỗ ngày vào ví L6
    st["vi"]["L6"] = 400.0
    trc, lo_c = dict(st["vi"]), st["lo_ngay"]
    ly = quan_ly_vi_the(st, l6, [], 98.4, limits, t0 + D + m)
    with open(duong("trades"), encoding="utf-8", newline="") as f:
        cuoi = list(csv.reader(f))[-1]
    d6 = st["vi"]["L6"] - trc["L6"]
    kiem(ly == "SL" and d6 < 0 and st["vi"]["chung"] == trc["chung"] and st["vi"]["DK"] == trc["DK"]
         and st["vi"]["DKN"] == trc["DKN"] and st["lo_ngay"] == lo_c and abs(st["lo_ngay_vi"]["L6"] - d6) < 1e-9,
         f"VÍ L6: SL {d6:+.2f}$ trừ ví L6 + lo_ngay_vi[L6]; ví chung/DK/DKN và lỗ ngày chung không đổi")
    kiem(cuoi[-1] == "L6" and abs(float(cuoi[-2]) - st["vi"]["L6"]) < 1e-3, f"VÍ L6: trades.csv cột vi=L6, von_sau={cuoi[-2]}")
    # funding của L6 vào ví L6
    trc = dict(st["vi"])
    quan_ly_vi_the(st, x1, [], 100.0, limits, t0 + D + 2 * m, {"rate": 0.001, "next": t0 + D + 3 * m})
    quan_ly_vi_the(st, x1, [], 100.0, limits, t0 + D + 4 * m, {"rate": 0.001, "next": t0 + D + 8 * H})
    ky = E.pnl_usd(x1, E.gia_thi_truong_thoat(x1, 100.0), "TIME", limits)
    ly = quan_ly_vi_the(st, x1, [], 100.0, limits, t0 + D + 25 * H)
    kiem(ly == "TIME" and x1["funding"] > 0 and abs(st["vi"]["L6"] - trc["L6"] - ky) < 1e-9 and st["vi"]["chung"] == trc["chung"],
         f"VÍ L6: funding {x1['funding']:.3f}$ nằm trong pnl {ky:+.3f}$ trừ ví L6")
    # ngưỡng lỗ ngày ví L6 (5% vốn đầu ngày ví), tách khỏi 5% ví chung
    st = trang_thai_moi(limits)
    sang_ngay(st, t0)
    st["vi_dau_ngay"]["L6"] = 400.0
    st["lo_ngay_vi"] = {"L6": -19.9}
    kiem(kiem_mo_lenh(st, "Y1USDT", "L6", limits, t0) == "", "VÍ L6: lỗ 19,9$ < 5%×400 → vẫn mở")
    n6 = float(limits.get("max_loss_day_pct_L6", limits["daily_loss_limit_pct"]))   # 01/12 Tuấn Anh: 100 = bỏ dừng
    st["lo_ngay_vi"] = {"L6": -20.1}
    k201 = kiem_mo_lenh(st, "Y1USDT", "L6", limits, t0)
    st["lo_ngay_vi"] = {"L6": -(n6 / 100 + 0.001) * 400.0}
    kiem(n6 == 100 and k201 == "" and kiem_mo_lenh(st, "Y1USDT", "L6", limits, t0).startswith("lỗ ngày riêng ví L6")
         and kiem_mo_lenh(st, "Y1USDT", "SEMA", limits, t0) == "" and kiem_mo_lenh(st, "Y1USDT", "L6B", limits, t0) == "",
         f"VÍ L6: max_loss_day_pct_L6={n6:.0f} (bỏ dừng 01/12) → lỗ 20,1$ (5%) VẪN mở; chỉ chặn khi lỗ > 100% ví "
         "L6; SEMA/L6B vẫn mở")
    st["lo_ngay_vi"] = {}
    st["lo_ngay"] = -0.051 * st["von_dau_ngay"]
    kiem(kiem_mo_lenh(st, "Y1USDT", "SEMA", limits, t0) == "lỗ ngày chạm giới hạn"
         and kiem_mo_lenh(st, "Y1USDT", "L6", limits, t0) == "", "VÍ L6: lỗ 5% ví chung chặn bot chung, KHÔNG chặn L6")
    st["lo_ngay"], st["dem_ngay"] = 0.0, limits["max_trades_per_day"]
    kiem(kiem_mo_lenh(st, "Y1USDT", "L6", limits, t0).startswith("C16"), "VÍ L6: C16 (30 lệnh/ngày chung) vẫn chặn L6")
    st["dem_ngay"] = 0
    st["da_vao"] = ["Y1USDT|L6"]
    kiem(kiem_mo_lenh(st, "Y1USDT", "L6", limits, t0).startswith("đã vào setup"), "VÍ L6: 1 lần/coin/ngày vẫn áp cho L6")
    st["vi"]["L6"] = 377.0
    st["lo_ngay_vi"] = {"L6": -5.0}
    sang_ngay(st, t0 + D)
    kiem(st["vi_dau_ngay"]["L6"] == 377.0 and st["lo_ngay_vi"] == {}, "VÍ L6: sang ngày → đầu ngày ví L6 = vốn ví, lỗ ngày L6 reset")
    # chuyển đổi 1 lần từ state có ví DK/DKN (chưa có L6) + lệnh L6 đang mở
    os.remove(duong("trades"))
    nd = R.dau_ngay_vn(t0)
    with open(duong("trades"), "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(COT_TRADES)
        for i, (tm, s, x) in enumerate([(nd - H, "L6", -30.0), (nd - H, "SEMA", 7.0), (nd + H, "L6", -12.0),
                                         (nd + H, "DK", 9.0), (nd + 2 * H, "L6", None), (nd + H, "L6B", -4.0)]):
            w.writerow([i + 1, gio_vn_str(tm), "DONG" if x is not None else "MO", s, "AUSDT", "LONG", 1, 1, 1, 1, 6, "t",
                        "" if x is None else x, 0, "chung"])
    lim6 = dict(limits, vi_rieng_setups=["L6"])  # kịch bản 01/12 (chỉ L6); chuyển L6B kiểm riêng ở mục 15
    so = trang_thai_moi(lim6)
    for k in [k for k in so if k.startswith("vi_rieng_")] + ["lo_ngay_vi"]:
        so.pop(k)
    so["vi"].pop("L6"); so["vi_dau"].pop("L6"); so["vi_dau_ngay"].pop("L6")
    so.update({"von": 900.0, "von_dau_ngay": 910.0, "lo_ngay": -16.0, "ngay": nd})
    so["vi"].update({"chung": 900.0, "DK": 509.0, "DKN": 480.0})
    so["vi_dau_ngay"].update({"chung": 910.0, "DK": 500.0, "DKN": 480.0})
    so["vi_the"] = [dict(l6, sym="OPENUSDT", setup="L6", margin=50.0)]
    VI_THEM.clear()
    cvt = chuyen_vi_them(so, lim6)
    dat_vi_them(so)
    kiem(set(cvt) == {"L6"} and abs(so["vi"]["chung"] - 942) < 1e-9 and abs(so["vi"]["L6"] - (v6 - 42)) < 1e-9
         and so["von"] == so["vi"]["chung"] and so["vi"]["DK"] == 509.0 and so["vi"]["DKN"] == 480.0,
         f"VÍ L6 chuyển đổi: chung 900+42=942, L6 {v6:.0f}−42={v6 - 42:.0f}, DK/DKN không đổi → {so['vi']}")
    kiem(abs(so["vi_dau_ngay"]["chung"] - 940) < 1e-9 and abs(so["vi_dau_ngay"]["L6"] - (v6 - 30)) < 1e-9
         and so["von_dau_ngay"] == so["vi_dau_ngay"]["chung"] and abs(so["lo_ngay"] - (-4.0)) < 1e-9
         and abs(so["lo_ngay_vi"]["L6"] - (-12.0)) < 1e-9 and so["vi_dau"]["L6"] == v6,
         f"VÍ L6 chuyển đổi: đầu ngày chung 910+30=940, L6 {v6 - 30:.0f}; lỗ ngày chung −16+12=−4, ví L6 −12")
    kiem(vi_cua("L6") == "L6" and so["vi_rieng_L6"]["lenh_mo_chuyen"] == ["OPENUSDT"]
         and abs(sum(x["margin"] for x in so["vi_the"] if vi_cua(x["setup"]) == "L6") - 50) < 1e-9,
         "VÍ L6 chuyển đổi: lệnh L6 đang mở chuyển sang ví L6 (ký quỹ tính vào ví L6)")
    trc = json.dumps(so, sort_keys=True)
    kiem(chuyen_vi_them(so, lim6) == {} and json.dumps(so, sort_keys=True) == trc,
         "VÍ L6 chuyển đổi: có cờ vi_rieng_L6 → gọi lại không chuyển lần 2")
    kiem(abs(sum(so["vi"].values()) - (942 + v6 - 42 + 509 + 480)) < 1e-9, "VÍ L6: tổng hệ thống tăng đúng vốn khởi điểm ví L6")
    # 15) L6B24 (05/12/2026): L6B cả ngày, ví riêng 500$, không dừng lỗ ngày, không C16 / 1 lần/coin/ngày
    vB = float(limits.get("von_vi_L6B_usd", 0))
    kiem("L6B" in vi_them_limits(limits) and vB == 500 and float(limits.get("max_loss_day_pct_L6B", 0)) == 100,
         "L6B24: limits có ví riêng L6B 500$, max_loss_day_pct_L6B = 100 (bỏ dừng lỗ ngày)")
    cvb = chuyen_vi_them(so, limits)            # state đã có L6, chưa có L6B; trades.csv có 1 lệnh L6B −4$
    dat_vi_them(so)
    kiem(set(cvb) == {"L6B"} and abs(so["vi"]["L6B"] - (vB - 4)) < 1e-9 and abs(so["vi"]["chung"] - 946) < 1e-9
         and abs(so["vi"]["L6"] - (v6 - 42)) < 1e-9 and vi_cua("L6B") == "L6B" and so["vi_dau"]["L6B"] == vB,
         f"L6B24 chuyển đổi: ví L6B = {vB:.0f} + pnl L6B cũ (−4) = {so['vi'].get('L6B', 0):.0f}; chung 942+4=946; L6 không đổi")
    kiem(chuyen_vi_them(so, limits) == {}, "L6B24 chuyển đổi: có cờ vi_rieng_L6B → không chuyển lần 2")
    st = trang_thai_moi(limits)
    VI_THEM.clear()
    VI_THEM.update(vi_them_limits(limits))
    sang_ngay(st, t0)
    kiem(st["vi"].get("L6B") == vB, f"L6B24: trạng thái mới ví L6B = {vB:.0f}$")
    st["dem_ngay"] = limits["max_trades_per_day"]
    st["da_vao"] = ["Z1USDT|L6B"]
    kiem(kiem_mo_lenh(st, "Z1USDT", "L6B", limits, t0) == "" and kiem_mo_lenh(st, "Z1USDT", "L6", limits, t0).startswith("C16"),
         "L6B24: đủ 30 lệnh/ngày chung + đã vào coin hôm nay → L6B VẪN mở (L6 bị C16)")
    st["dem_ngay"], st["da_vao"] = 3, []
    pB = dict(p6b, size=(0.2, R.lev_L6B(100.0, 97.0, p6b, limits, False)), bo_r5=True)
    b1 = mo_lenh(st, "Z1USDT", "L6B", 1, 100.0, 97.0, pB, limits, False, t0, "test")
    kiem(b1 and abs(b1["margin"] - 0.2 * vB) < 1e-6 and st["dem_ngay"] == 3 and st["da_vao"] == []
         and st["dem_ngay_vi"].get("L6B") == 1,
         f"L6B24: ký quỹ 20% ví L6B = {0.2 * vB:.0f}$; không tăng dem_ngay chung / da_vao; dem_ngay_vi[L6B]=1")
    st["vi_dau_ngay"]["L6B"] = vB
    st["lo_ngay_vi"] = {"L6B": -0.9 * vB}
    kiem(kiem_mo_lenh(st, "Z2USDT", "L6B", limits, t0) == "", "L6B24: lỗ ngày ví L6B 90% vẫn mở (không dừng lỗ ngày)")
    st["lo_ngay_vi"] = {}
    trc = dict(st["vi"])
    ly = quan_ly_vi_the(st, b1, [], b1["tp"] * 1.001, limits, t0 + m)
    kiem(ly == "TP" and st["vi"]["L6B"] > trc["L6B"] and st["vi"]["chung"] == trc["chung"] and st["lo_ngay_vi"]["L6B"] > 0
         and kiem_mo_lenh(st, "Z1USDT", "L6B", limits, t0 + 2 * m) == "",
         f"L6B24: TP {st['vi']['L6B'] - trc['L6B']:+.2f}$ vào ví L6B (chung không đổi); sau TP không nghỉ coin → mở lại được")
    b2 = mo_lenh(st, "Z1USDT", "L6B", 1, 100.0, 97.0, pB, limits, False, t0 + 2 * m, "test")
    quan_ly_vi_the(st, b2, [], 96.9, limits, t0 + 3 * m)
    kiem(kiem_mo_lenh(st, "Z1USDT", "L6B", limits, t0 + 3 * m + 47 * H).startswith("nghỉ coin")
         and kiem_mo_lenh(st, "Z1USDT", "L6B", limits, t0 + 3 * m + 48 * H + m) == "",
         "L6B24: sau SL nghỉ coin 48h (47h còn chặn, 48h+ mở)")
    open(duong("dung"), "w").close()
    kiem(kiem_mo_lenh(st, "Z3USDT", "L6B", limits, t0) == "DUNG.txt", "L6B24: DUNG.txt vẫn chặn L6B")
    os.remove(duong("dung"))
    kiem(R.CUA_SO_L6B == (0.0, 24.0) and "L6B" in KHONG_DEM_NGAY, "L6B24: cửa sổ L6B 0–24h, L6B không đếm lệnh/ngày")
    # tín hiệu 24h trên nến giả: sập 7% trong 6h rồi nến xanh đóng trên đỉnh nến trước
    bars, t = [], t0 - 200 * M15
    for q in range(200):
        c0 = 100.0 if q < 170 else 100.0 - (q - 169) * 0.3      # q170..198 giảm dần tới ~91,3
        bars.append([t + q * M15, c0 + 0.05, c0 + 0.1, c0 - 0.1, c0, 1.0, 1e7])
    lo = bars[-2][4]
    bars[-1] = [bars[-1][0], lo - 0.05, lo + 0.6, lo - 0.15, lo + 0.5, 1.0, 1e7]
    k15 = R.Khung(bars, "15m")
    r = R.dinh_N_L6B(k15, len(bars) - 1, 6)
    kiem(r and r[0] >= 0.06 and r[2] and R.dao_chieu_L6B(k15, len(bars) - 1),
         f"L6B24: nến giả sập {r[0] * 100 if r else 0:.1f}% từ đỉnh 6h + nến đảo chiều đầu tiên → có cấu trúc L6B")
    # 16) L6Btp (10/12/2026): TP L6B mới theo l6b_tp_lab.py (params.json thật) + khoá engine tp_R/be_R/lock_R
    try:
        pl = json.load(open(os.path.join(goc, "params.json"), encoding="utf-8"))["setups"]["L6B"]["params"]
    except Exception:
        pl = {}
    kiem(abs(pl.get("tp", 0) - 0.08) < 1e-12 and pl.get("lock", 1) == 0 and not pl.get("tp_R") and pl.get("hold_h") == 87600
         and pl.get("hold_h_cu") == 24
         and pl.get("atr_k") == 3.0 and pl.get("rui_ro") == 0.02 and pl.get("crash") == 0.06 and pl.get("N") == 6,
         f"L6Btp: params.json L6B TP {pl.get('tp', 0) * 100:.0f}%, lock {pl.get('lock')}, giữ {pl.get('hold_h')}h "
         f"(bỏ giới hạn giờ 14/12, cũ {pl.get('hold_h_cu')}h); tín hiệu/SL 3×ATR/rủi ro 2% giữ nguyên")
    pT = dict(pl or p6b, size=(0.2, R.lev_L6B(100.0, 93.0, dict(pl or p6b, size=(0.2, 6)), limits, False)), bo_r5=True)
    st.setdefault("dk_nghi", {}).pop("Z4USDT|L6B", None)
    bt = mo_lenh(st, "Z4USDT", "L6B", 1, 100.0, 93.0, pT, limits, False, t0 + 4 * m, "test")
    kiem(bt is not None and abs(bt["tp"] - bt["entry"] * (1 + pl.get("tp", 0))) < 1e-9 and bt["lock"] == 0,
         f"L6Btp: mở L6B → TP = giá vào × (1 + {pl.get('tp', 0) * 100:.0f}%), không lock")
    if bt:
        ly1 = quan_ly_vi_the(st, bt, [], bt["entry"] * 1.05, limits, t0 + 5 * m)
        ly2 = quan_ly_vi_the(st, bt, [], bt["entry"] * 1.01, limits, t0 + 6 * m)
        kiem(ly1 is None and ly2 is None and bt in st["vi_the"] and bt["sl"] == bt["sl0"],
             "L6Btp: lãi 5% rồi lùi về 1% → KHÔNG đóng (không còn lock 2,5%), SL giữ nguyên")
        v0 = st["vi"]["L6B"]
        ly3 = quan_ly_vi_the(st, bt, [], bt["tp"] * 1.001, limits, t0 + 7 * m)
        kiem(ly3 == "TP" and st["vi"]["L6B"] > v0, f"L6Btp: chạm TP mới → TP {st['vi']['L6B'] - v0:+.2f}$ vào ví L6B")
    pr = {"tp": 0.03, "tp_R": 1.5, "be_R": 1.0, "lock": 0.025, "hold_h": 24, "size": (0.2, 3), "bo_r5": True}
    xr = E.mo_vi_the("ZRUSDT", "L6B", 1, 100.0, 95.0, pr, 500.0, limits, False, t0)
    kcr = 1 - 95.0 / xr["entry"]
    xo = E.mo_vi_the("ZRUSDT", "SEMA", -1, 100.0, 102.0, {"tp": 0.03, "be": 0.01, "lock": 0.0, "hold_h": 24, "size": (0.2, 3)},
                     500.0, limits, False, t0)
    kiem(abs((xr["tp"] - xr["entry"]) / xr["entry"] - 1.5 * kcr) < 1e-12 and abs(xr["be"] - kcr) < 1e-12 and xr["lock"] == 0.025
         and abs(xo["tp"] - xo["entry"] * 0.97) < 1e-12 and xo["be"] == 0.01,
         f"L6Btp engine: tp_R 1,5 → TP cách {1.5 * kcr * 100:.2f}% (=1,5×SL {kcr * 100:.2f}%), be_R 1 → BE ở 1R; "
         "setup không có khoá R giữ TP%/BE cũ")
    KHOP_SB_SETUPS.update(khop_sb_goc)
    self_test_sb_khop(kiem, limits, t0)
    self_test_sb_mae(kiem, limits, t0)
    self_test_sb_r(kiem, limits, t0)
    self_test_sb_b1(kiem, limits, t0, goc)
    self_test_vi_sb(kiem, limits_that, t0)       # 18) 30/12/2026 bỏ ví chung: SB ví riêng
    TICKS_DONG_SB, SB_DONG_NEN = ticks_goc, nen_goc
    THU_MUC = goc
    import shutil
    shutil.rmtree(tmp, ignore_errors=True)
    print("KẾT QUẢ TỰ KIỂM:", "ĐẠT HẾT" if ok_all else "CÓ MỤC TRƯỢT", "(chạy trong thư mục tạm, không đụng state thật)")
    return ok_all


def self_test_vi_sb(kiem, limits_that, t0):
    """30/12/2026 Tuấn Anh: BỎ VÍ CHUNG – mỗi bot 1 ví riêng 500$ (SB thêm ví 'SB'). Chạy với limits.json THẬT
    (vi_rieng_setups có SB, bo_vi_chung true). Các mục 1–17 phía trên vẫn kiểm cơ chế ví chung cũ bằng
    dict(limits, vi_rieng_setups=[...không SB], bo_vi_chung=False) vì code đường ví chung vẫn còn (dự phòng)."""
    global THU_MUC
    goc_tm = THU_MUC
    tmp = tempfile.mkdtemp(prefix="selftest_visb_")
    THU_MUC = tmp
    vi_goc = set(VI_THEM)
    lim = limits_that
    try:
        st = trang_thai_moi(lim)
        dat_vi_them(st)
        sang_ngay(st, t0)
        v_sb = float(lim.get("von_vi_SB_usd", 500))
        kiem("SB" in lim.get("vi_rieng_setups", []) and lim.get("bo_vi_chung") is True and v_sb == 500.0
             and vi_cua("SB") == "SB" and st["vi"]["SB"] == 500.0 and st["vi"]["chung"] == 0.0 and st["von"] == 0.0
             and all(st["vi"][k] == 500.0 for k in ("DK", "DKN", "L6", "L6B")),
             f"BỎ VÍ CHUNG: trạng thái mới theo limits thật → ví {st['vi']} (SB/DK/DKN/L6/L6B 500$, chung 0)")
        p = {"tp": 0.06, "sl_buf": 0.025, "be": 0.03, "be_sl": -0.005, "lock": 0.0, "hold_h": 87600, "size": (0.2, 6),
             "bo_r5": True, "rui_ro_vi": 0.01, "sl_max_pct": 0.06, "max_mo": 2}
        xs = E.sb_truot_stop(lim)
        a = mo_lenh(st, "VS1USDT", "SB", -1, 100.0, 103.0, p, lim, False, t0, "test")
        lo_sl = E.pnl_usd(a, a["sl"] * (1 + xs), "SL", lim) if a else 0
        kiem(a is not None and a["von_luc_vao"] == 500.0 and abs(a["rui_ro_ngan_sach"] - 0.01 * 500) < 1e-9
             and abs(lo_sl + 5.0) < 1e-6,
             f"BỎ VÍ CHUNG: SB cỡ lệnh theo VÍ SB 500$ (rủi ro 1% = 5$, dính SL lỗ {lo_sl:.4f}$), ký quỹ {a['margin'] if a else 0:.2f}$")
        pdk = {"tp": 0.02, "sl": 0.015, "hold_h": 24, "nghi_h": 4, "be": 0.0, "lock": 0.0, "size": (0.2, 6)}
        b = mo_lenh(st, "VD1USDT", "DK", 1, 100.0, R.sl_dk(1, 100.0, pdk, lim, True), pdk, lim, True, t0, "test")
        kiem(b is not None and abs(b["margin"] - 0.2 * 500) < 1e-6,
             f"BỎ VÍ CHUNG: DK ký quỹ 20% ví DK = {b['margin'] if b else 0:.0f}$ (ví SB đang có lệnh không ảnh hưởng)")
        trc = dict(st["vi"])
        pnl_a = dong_vi_the(st, a, a["sl"] * (1 + xs), "SL", lim, t0 + 5 * M1)
        kiem(pnl_a < 0 and abs(st["vi"]["SB"] - (trc["SB"] + pnl_a)) < 1e-9 and st["vi"]["DK"] == trc["DK"]
             and st["vi"]["chung"] == 0.0 and abs(st["lo_ngay_vi"].get("SB", 0) - pnl_a) < 1e-9 and st["lo_ngay"] == 0.0,
             f"BỎ VÍ CHUNG: SB SL {pnl_a:+.2f}$ trừ ví SB ({st['vi']['SB']:.2f}) + lo_ngay_vi[SB]; ví DK/chung, lỗ ngày chung không đổi")
        with open(duong("trades"), encoding="utf-8", newline="") as f:
            dong = list(csv.DictReader(f))
        d_sb = [r for r in dong if r["setup"] == "SB" and r["su_kien"] == "DONG"]
        kiem(d_sb and d_sb[-1]["vi"] == "SB" and abs(float(d_sb[-1]["von_sau"]) - st["vi"]["SB"]) < 1e-3,
             f"BỎ VÍ CHUNG: trades.csv dòng ĐÓNG SB ghi vi=SB, von_sau={d_sb[-1]['von_sau'] if d_sb else '?'} = vốn ví SB")
        trc = dict(st["vi"])
        pnl_b = dong_vi_the(st, b, b["tp"], "TP", lim, t0 + 6 * M1)
        kiem(pnl_b > 0 and abs(st["vi"]["DK"] - (trc["DK"] + pnl_b)) < 1e-9 and st["vi"]["SB"] == trc["SB"],
             f"BỎ VÍ CHUNG: DK TP {pnl_b:+.2f}$ cộng ví DK, ví SB không đổi ({st['vi']['SB']:.2f})")
        st["nghi"] = False                       # (C17 vẫn chung nhóm cũ – bỏ để kiểm riêng ngưỡng lỗ ngày ví SB)
        ng = lim.get("max_loss_day_pct_SB", lim["daily_loss_limit_pct"])
        st["lo_ngay_vi"]["SB"] = -(ng / 100.0) * von_dau_ngay_vi(st, "SB") * 0.99
        k1 = kiem_mo_lenh(st, "VS2USDT", "SB", lim, t0 + 7 * M1)
        st["lo_ngay_vi"]["SB"] = -(ng / 100.0) * von_dau_ngay_vi(st, "SB") - 0.01
        k2 = kiem_mo_lenh(st, "VS2USDT", "SB", lim, t0 + 7 * M1)
        k3 = kiem_mo_lenh(st, "VD2USDT", "DK", lim, t0 + 7 * M1)
        kiem(k1 == "" and k2.startswith("lỗ ngày riêng ví SB") and k3 == "",
             f"BỎ VÍ CHUNG: lỗ ngày ví SB {ng}% vốn đầu ngày ví SB ({von_dau_ngay_vi(st, 'SB'):.0f}$): 99% → mở, vượt → '{k2}'; DK vẫn mở")
        k4 = kiem_mo_lenh(st, "VE1USDT", "SEMA", lim, t0 + 7 * M1)
        kiem(k4.startswith("không có ví riêng"), f"BỎ VÍ CHUNG: setup chưa có ví riêng (SEMA) → chặn: '{k4}'")
        sang_ngay(st, t0 + D)
        kiem(st["vi_dau_ngay"]["SB"] == st["vi"]["SB"] and st["lo_ngay_vi"] == {} and st["vi"]["chung"] == 0.0,
             "BỎ VÍ CHUNG: sang ngày → vốn đầu ngày ví SB = vốn ví SB, lỗ ngày ví SB về 0, ví chung vẫn 0")
    finally:
        VI_THEM.clear()
        VI_THEM.update(vi_goc)
        THU_MUC = goc_tm
        import shutil
        shutil.rmtree(tmp, ignore_errors=True)


def self_test_sb_khop(kiem, limits, t0):
    """17) 15/12/2026 SBkhop – khớp SL/TP riêng setup SB (nến giả + giao dịch giả, không gọi mạng)."""
    m = M1
    xs = E.sb_truot_stop(limits)
    p = {"tp": 0.06, "sl_buf": 0.025, "be": 0.03, "be_sl": 0.02, "lock": 0.0, "hold_h": 87600, "size": (0.2, 6),
         "bo_r5": True}
    kiem(KHOP_SB_SETUPS == {"SB"} and abs(xs - 0.003) < 1e-12 and limits.get("sb_stop_truot_pct") == 0.3,
         f"SBkhop: chỉ setup SB dùng khớp mới; trượt SL SB = {xs * 100:.1f}% (limits sb_stop_truot_pct="
         f"{limits.get('sb_stop_truot_pct')})")

    def mo(sym, setup="SB", t=None):
        st = trang_thai_moi(limits)
        sang_ngay(st, t0)
        pos = mo_lenh(st, sym, setup, -1, 100.0, 102.0, p, limits, False, t0 + 30_000 if t is None else t, "test")
        return st, pos

    khong = lambda tu, den: None
    # a) nến chứa giờ vào: high 103 xảy ra TRƯỚC giờ vào → không tính; giao dịch sau giờ vào xuống 96.5 → BE từ nến sau
    st, pos = mo("SA1USDT")
    kiem(pos["khop_sb"] and abs(pos["entry"] - 99.8) < 1e-9, "SBkhop: lệnh SB có cờ khop_sb, giá vào 99.8 (trượt 0,2%)")
    ticks = lambda tu, den: [(t0 + 35_000, 99.5), (t0 + 50_000, 96.5)] if tu >= t0 + 30_000 else None
    ly = quan_ly_vi_the(st, pos, [[t0, 101.9, 103.0, 96.0, 97.5]], 110.0, limits, t0 + m + 5000, lay_ticks=ticks)
    kiem(ly is None and pos in st["vi_the"] and abs(pos["sl"] - 99.8 * 1.02) < 1e-9 and pos["sb_xong"] == t0,
         f"SBkhop: nến vào lệnh H=103 (trước giờ vào) KHÔNG dính SL 102; giá sống 110 không dùng; lãi 3,3% → SL BE "
         f"{pos['sl']:.4f} từ nến sau")
    # b) cùng nến vào lệnh, KHÔNG có dữ liệu chi tiết → bỏ high/low, chỉ giá đóng (97.5 → lãi 2,3% < 3%: chưa BE)
    st, pos = mo("SA2USDT")
    ly = quan_ly_vi_the(st, pos, [[t0, 101.9, 103.0, 96.0, 97.5]], 97.5, limits, t0 + m + 5000, lay_ticks=khong)
    kiem(ly is None and pos["sl"] == 102.0 and pos.get("sb_nen_vao") == "khong_chi_tiet",
         "SBkhop: nến vào lệnh không có dữ liệu chi tiết → không dùng H/L nến đó, SL giữ 102")
    # c) SL cũ xét trước, BE chỉ từ nến sau: nến H=101.9 (<102) L=96 → không đóng dù H > SL BE mới (101.796)
    st, pos = mo("SB1USDT", t=t0 - 30_000)
    q = [[t0 - m, 100, 100, 99.9, 99.95], [t0, 99.8, 101.9, 96.0, 97.0]]
    ly = quan_ly_vi_the(st, pos, q, 97.0, limits, t0 + m + 1000, lay_ticks=lambda tu, den: [(tu + 1, 99.9)])
    kiem(ly is None and abs(pos["sl"] - 101.796) < 1e-9, "SBkhop: cùng nến H 101.9 < SL cũ 102 → giữ; BE 101.796 dời sau nến")
    ly = quan_ly_vi_the(st, pos, q, 97.0, limits, t0 + m + 16000, lay_ticks=khong)
    kiem(ly is None, "SBkhop: vòng sau nhận lại đúng nến đó → KHÔNG xét lại với SL mới (lỗi AT 12/12)")
    ly = quan_ly_vi_the(st, pos, q + [[t0 + m, 97.0, 101.0, 96.9, 100.5]], 100.5, limits, t0 + 2 * m + 1000, lay_ticks=khong)
    kiem(ly is None, "SBkhop: nến sau H 101.0 < SL BE 101.796 → còn giữ")
    v0 = st["von"]
    ly = quan_ly_vi_the(st, pos, q + [[t0 + m, 97.0, 101.0, 96.9, 100.5], [t0 + 2 * m, 100.5, 102.5, 100.0, 101.9]],
                        101.9, limits, t0 + 3 * m + 1000, lay_ticks=khong)
    with open(duong("trades"), encoding="utf-8", newline="") as f:
        cuoi = list(csv.reader(f))[-1]
    kiem(ly == "BE" and abs(float(cuoi[6]) - 101.796 * (1 + xs)) < 1e-3,
         f"SBkhop: nến sau chạm SL BE → đóng BE @{cuoi[6]} = SL × (1+{xs * 100:.1f}%), pnl {st['von'] - v0:+.2f}$")
    # d) chạm cả SL lẫn TP: không có giao dịch chi tiết → SL; có giao dịch và TP trước → TP
    st, pos = mo("SC1USDT", t=t0 - 30_000)
    q = [[t0 - m, 100, 100, 99.9, 99.95], [t0, 99.8, 102.5, 93.0, 95.0]]
    ly = quan_ly_vi_the(st, pos, q, 95.0, limits, t0 + m + 1000,
                        lay_ticks=lambda tu, den: [(tu + 1, 99.9)] if tu < t0 else None)
    kiem(ly == "SL" and pos.get("sb_ca_hai") == "gia_dinh_SL", "SBkhop: nến chạm cả SL+TP, không có dữ liệu chi tiết → SL")
    st, pos = mo("SC2USDT", t=t0 - 30_000)
    ly = quan_ly_vi_the(st, pos, q, 95.0, limits, t0 + m + 1000,
                        lay_ticks=lambda tu, den: [(tu + 1, 99.9)] if tu < t0 else [(t0 + 5000, 93.5), (t0 + 9000, 102.5)])
    kiem(ly == "TP" and pos.get("sb_ca_hai") == "theo_giao_dich", "SBkhop: chạm cả SL+TP, giao dịch thật cho thấy TP trước → TP")
    # e) gap mở cửa vượt SL → giá mở + 0,1%; chạm SL trong nến (H 110) → SL + 0,1%, không phải giá sống/đỉnh
    st, pos = mo("SD1USDT", t=t0 - 30_000)
    q0 = [[t0 - m, 100, 100, 99.9, 99.95]]
    tk1 = lambda tu, den: [(tu + 1, 99.9)]
    ly = quan_ly_vi_the(st, pos, q0 + [[t0, 104.0, 105.0, 103.5, 104.5]], 104.5, limits, t0 + m + 1000, lay_ticks=tk1)
    with open(duong("trades"), encoding="utf-8", newline="") as f:
        g1 = float(list(csv.reader(f))[-1][6])
    kiem(ly == "SL" and abs(g1 - 104.0 * (1 + xs)) < 1e-3, f"SBkhop: mở cửa 104 > SL 102 (gap) → khớp giá mở + {xs * 100:.1f}% = {g1}")
    st, pos = mo("SD2USDT", t=t0 - 30_000)
    ly = quan_ly_vi_the(st, pos, q0 + [[t0, 100.0, 110.0, 99.5, 109.0]], 110.0, limits, t0 + m + 1000, lay_ticks=tk1)
    with open(duong("trades"), encoding="utf-8", newline="") as f:
        g2 = float(list(csv.reader(f))[-1][6])
    kiem(ly == "SL" and abs(g2 - 102.0 * (1 + xs)) < 1e-3,
         f"SBkhop: mở 100, đỉnh 110 → khớp SL + {xs * 100:.1f}% = {g2} (không phải 110 / giá sống – lỗi EDEN 15/12)")
    # f) nến ĐANG CHẠY đã chạm SL giữa 2 lần kiểm → đóng ngay ở SL + 0,1%
    st, pos = mo("SE1USDT", t=t0 - 30_000)
    ly = quan_ly_vi_the(st, pos, q0 + [[t0, 100.0, 102.3, 99.8, 100.4]], 100.4, limits, t0 + 20_000, lay_ticks=tk1)
    kiem(ly == "SL" and pos not in st["vi_the"], "SBkhop: nến 1m đang chạy đã chạm SL (giá sống đã lùi) → vẫn đóng SL")
    st, pos = mo("SE2USDT", t=t0 - 30_000)
    ly = quan_ly_vi_the(st, pos, q0 + [[t0, 100.0, 101.0, 96.0, 96.5]], 96.5, limits, t0 + 20_000, lay_ticks=tk1)
    kiem(ly is None and pos["sl"] == 102.0, "SBkhop: nến đang chạy lãi 3,8% → CHƯA dời SL (chỉ dời sau khi nến đóng)")
    # g) setup khác không đổi: SEMA cùng nến gap vẫn khớp kiểu cũ (giá mở × (1+trượt+stop extra))
    st = trang_thai_moi(limits)
    sang_ngay(st, t0)
    ps = mo_lenh(st, "SF1USDT", "SEMA", -1, 100.0, 102.0, p, limits, False, t0 - 30_000, "test")
    ly = quan_ly_vi_the(st, ps, q0 + [[t0, 104.0, 105.0, 103.5, 104.5]], 104.5, limits, t0 + m + 1000)
    with open(duong("trades"), encoding="utf-8", newline="") as f:
        g3 = float(list(csv.reader(f))[-1][6])
    kiem(not ps.get("khop_sb") and ly == "SL" and abs(g3 - 104.0 * (1 + 0.002 + 0.001)) < 1e-3,
         f"SBkhop: SEMA không có cờ khop_sb, vẫn khớp logic cũ @{g3}")

    # h) dữ liệu phân tích lúc vào lệnh: nguồn giả, 1 phần lỗi → ô rỗng + cột loi, không ném lỗi
    class Gia:
        def nen_gan_day(self, sym, khung, n, giu_nen_chay=False):
            if khung == "1h":
                return [[t0 - (170 - i) * H, 80.0 + i * 0.1, 81.0 + i * 0.1, 79.0 + i * 0.1, 80.5 + i * 0.1]
                        for i in range(171)]
            return [[t0 - 2 * M15, 99, 100, 98, 99], [t0 - M15, 100.0, 103.0, 99.0, 101.0]]

        def premium_index(self):
            return {"SG1USDT": {"funding": -0.0002, "next_funding": t0 + H}}

        def lich_su_funding(self, sym, a, b):
            return [(a + H, 0.0001), (a + 9 * H, -0.0003)]

        def open_interest(self, sym):
            raise RuntimeError("mạng lỗi")

        def oi_lich_su(self, sym, period, limit):
            return [(t0 - (288 - i) * 300_000, 1000.0 + i, 5e6) for i in range(289)]

    st, pos = mo("SG1USDT", t=t0)
    row = tinh_sb_vao_lenh(pos, t0, 100.0, {"SG1USDT": {"priceChangePercent": "12.5"}}, 3, src=Gia(), now_ms=t0)
    ghi_sb_vao_lenh(row)
    with open(os.path.join(THU_MUC, "sb_vao_lenh.csv"), encoding="utf-8", newline="") as f:
        dong = list(csv.DictReader(f))
    kiem(row["oi_hien_tai"] == "" and "openInterest:RuntimeError" in row["loi"] and row["funding_cong_24h_pct"] == "-0.0200"
         and row["oi_doi_1h_pct"] != "" and row["n15_rau_tren_pct_gia"] == "1.9802" and row["sl_cach_pct"] == "2.204"
         and len(dong) == 1 and dong[0]["sym"] == "SG1USDT",
         f"SBkhop: sb_vao_lenh.csv ghi được dù openInterest lỗi (ô rỗng, loi={row['loi']}); râu trên 15m "
         f"{row['n15_rau_tren_pct_gia']}%, OI 1h {row['oi_doi_1h_pct']}%")


def self_test_sb_mae(kiem, limits, t0):
    """17b) 15/12/2026 SBmae – trượt SL SB 0,3% (limits), price_src, MAE/MFE, sb_dong_lenh.csv, vol_ratio,
    tiêu đề CSV cũ, KHOA_GHI (nhiều luồng ghi đồng thời). Chạy trong thư mục tạm, không gọi mạng."""
    m = M1
    p = {"tp": 0.06, "sl_buf": 0.025, "be": 0.03, "be_sl": 0.02, "lock": 0.0, "hold_h": 87600, "size": (0.2, 6),
         "bo_r5": True}
    xs = E.sb_truot_stop(limits)
    # (b) engine đọc đúng khoá limits: 0,3 → 0,003; thiếu khoá → stop_extra_pct
    kiem(abs(E.sb_truot_stop({"sb_stop_truot_pct": 0.3, "stop_extra_pct": 0.1}) - 0.003) < 1e-15
         and abs(E.sb_truot_stop({"stop_extra_pct": 0.1}) - 0.001) < 1e-15 and abs(xs - 0.003) < 1e-15,
         "SBmae: engine.sb_truot_stop đọc limits sb_stop_truot_pct 0.3 → 0,003 (thiếu khoá → stop_extra 0,001)")

    def mo(sym, t=None, setup="SB"):
        st = trang_thai_moi(limits)
        sang_ngay(st, t0)
        pos = mo_lenh(st, sym, setup, -1, 100.0, 102.0, p, limits, False, t0 - 30_000 if t is None else t, "test")
        return st, pos

    def dong_cuoi(ten):
        with open(os.path.join(THU_MUC, ten), encoding="utf-8", newline="") as f:
            return list(csv.DictReader(f))

    q0 = [[t0 - m, 100, 100, 99.9, 99.95]]
    tk1 = lambda tu, den: [(tu + 1, 99.9)]
    khong = lambda tu, den: None
    # (b)+(c) chạm SL trong nến đã đóng: SL × 1,003 = 102.306; price_src; MAE = giá khớp (không phải đỉnh 110)
    st, pos = mo("SM1USDT")
    ly = quan_ly_vi_the(st, pos, q0 + [[t0, 100.0, 110.0, 99.5, 109.0]], 109.0, limits, t0 + m + 1000, lay_ticks=tk1)
    r1 = dong_cuoi("sb_dong_lenh.csv")[-1]
    mae_k = (102.0 * 1.003 / 99.8 - 1) * 100
    kiem(ly == "SL" and abs(float(r1["gia_ra"]) - 102.306) < 1e-6 and r1["price_src"] == "SL_cham_nen1m_da_dong|khong_agg"
         and abs(float(r1["mae_pct"]) - mae_k) < 1e-3,
         f"SBmae: SL chạm trong nến đã đóng → khớp {r1['gia_ra']} = 102 × 1,003; price_src={r1['price_src']}; "
         f"MAE {r1['mae_pct']}% = giá khớp (không lấy đỉnh 110 = 10,2%)")
    # gap mở cửa → giá mở × 1,003
    st, pos = mo("SM2USDT")
    ly = quan_ly_vi_the(st, pos, q0 + [[t0, 104.0, 105.0, 103.5, 104.5]], 104.5, limits, t0 + m + 1000, lay_ticks=tk1)
    r2 = dong_cuoi("sb_dong_lenh.csv")[-1]
    kiem(ly == "SL" and abs(float(r2["gia_ra"]) - 104.312) < 1e-6 and r2["price_src"] == "SL_gap_gia_mo|khong_can_agg",
         f"SBmae: gap mở 104 → khớp {r2['gia_ra']} = 104 × 1,003, price_src={r2['price_src']}")
    # nến đang chạy chạm SL / TP / chạm cả hai (không chi tiết → SL; có giao dịch → theo thứ tự)
    st, pos = mo("SM3USDT")
    quan_ly_vi_the(st, pos, q0 + [[t0, 100.0, 102.3, 99.8, 100.4]], 100.4, limits, t0 + 20_000, lay_ticks=tk1)
    s3 = pos.get("sb_price_src")
    st, pos = mo("SM4USDT")
    quan_ly_vi_the(st, pos, q0 + [[t0, 99.8, 100.2, 93.0, 93.5]], 93.5, limits, t0 + m + 1000, lay_ticks=tk1)
    s4, mfe4 = pos.get("sb_price_src"), pos.get("mfe_pct")
    qh = q0 + [[t0, 99.8, 102.5, 93.0, 95.0]]
    st, pos = mo("SM5USDT")
    quan_ly_vi_the(st, pos, qh, 95.0, limits, t0 + m + 1000, lay_ticks=lambda tu, den: [(tu + 1, 99.9)] if tu < t0 else None)
    s5 = pos.get("sb_price_src")
    st, pos = mo("SM6USDT")
    quan_ly_vi_the(st, pos, qh, 95.0, limits, t0 + m + 1000,
                   lay_ticks=lambda tu, den: [(tu + 1, 99.9)] if tu < t0 else [(t0 + 5000, 93.5), (t0 + 9000, 102.5)])
    s6 = pos.get("sb_price_src")
    kiem(s3 == "SL_cham_nen1m_dang_chay" and s4 == "TP_gia_TP" and abs(mfe4 - (1 - 99.8 * 0.94 / 99.8) * 100) < 1e-6
         and s5 == "SL_gia_dinh_SL_ca_hai" and s6 == "TP_theo_aggTrades_ca_hai",
         f"SBmae: price_src nến đang chạy={s3}; TP={s4} (MFE {mfe4:.3f}% = đúng giá TP, không lấy đáy 93); "
         f"chạm cả 2 không chi tiết={s5}; có giao dịch={s6}")
    # (c) MAE/MFE đầy đủ: nến vào lệnh chỉ giá SAU giờ vào; cập nhật mỗi nến đã đóng; lưu trong state.json; BE
    st, pos = mo("SM7USDT", t=t0 + 30_000)
    pos["vol_ratio"], pos["vol_ratio_15m"] = "1.5000", "0.8000"
    tk7 = lambda tu, den: [(t0 + 35_000, 100.5), (t0 + 50_000, 99.0)] if tu >= t0 + 30_000 else None
    n7 = [[t0, 101.9, 103.0, 96.0, 99.2]]
    quan_ly_vi_the(st, pos, n7, 99.2, limits, t0 + m + 1000, lay_ticks=tk7)
    a1, f1 = pos["mae_pct"], pos["mfe_pct"]
    n7.append([t0 + m, 99.5, 101.0, 98.0, 98.5])
    quan_ly_vi_the(st, pos, n7, 98.5, limits, t0 + 2 * m + 1000, lay_ticks=khong)
    a2, f2, tm2, tf2 = pos["mae_pct"], pos["mfe_pct"], pos["t_mae"], pos["t_mfe"]
    save(st)
    with open(duong("state"), encoding="utf-8") as f:
        ps = [x for x in json.load(f)["vi_the"] if x["sym"] == "SM7USDT"][0]
    kiem(abs(a1 - 0.7014) < 1e-3 and abs(f1 - 0.8016) < 1e-3 and abs(a2 - 1.2024) < 1e-3 and abs(f2 - 1.8036) < 1e-3
         and tm2 == t0 + m and tf2 == t0 + m and abs(ps["mae_pct"] - a2) < 1e-12 and ps["t_mfe"] == tf2,
         f"SBmae: nến vào lệnh H=103 TRƯỚC giờ vào không tính → MAE {a1:.4f}% (giao dịch 100.5 sau giờ vào), MFE "
         f"{f1:.4f}%; nến sau → MAE {a2:.4f}% MFE {f2:.4f}%; lưu trong state.json (sống qua restart)")
    n7.append([t0 + 2 * m, 98.5, 105.0, 97.0, 104.0])
    ly = quan_ly_vi_the(st, pos, n7, 104.0, limits, t0 + 3 * m + 1000, lay_ticks=khong)
    r7 = dong_cuoi("sb_dong_lenh.csv")[-1]
    no = pos["notional"]
    kiem(ly == "SL" and abs(float(r7["mae_pct"]) - mae_k) < 1e-3 and abs(float(r7["mfe_pct"]) - f2) < 1e-3
         and abs(float(r7["mae_usd"]) - mae_k / 100 * no) < 1e-3 and abs(float(r7["mfe_usd"]) - f2 / 100 * no) < 1e-3
         and r7["t_mae"] == gio_vn_str(t0 + 2 * m) and r7["t_mfe"] == gio_vn_str(t0 + m),
         f"SBmae: nến thoát H105/L97 → MAE {r7['mae_pct']}% = giá khớp SL 102.306 (không 105), MFE giữ {r7['mfe_pct']}% "
         f"(không lấy đáy 97 của nến thoát); mae_usd {r7['mae_usd']} / mfe_usd {r7['mfe_usd']} (× notional {no:.0f})")
    kiem(list(r7.keys()) == COT_SB_DONG and r7["sym"] == "SM7USDT" and r7["huong"] == "SHORT"
         and r7["t_vao"] == gio_vn_str(t0 + 30_000) and abs(float(r7["gio_giu"]) - (3 * m + 1000 - 30_000) / H) < 1e-3
         and r7["sl_ban_dau"] == "102" and r7["tp"] == f"{pos['tp']:.6g}" and r7["ly_do"] == "SL"
         and r7["vol_ratio"] == "1.5000" and r7["vol_ratio_15m"] == "0.8000" and r7["mae_tu"] == "vao_lenh"
         and r7["id"] == str(st["dem_id"]) and r7["pnl_usd"] != "",
         f"SBmae: sb_dong_lenh.csv đủ {len(COT_SB_DONG)} cột (id {r7['id']}, giữ {r7['gio_giu']}h, pnl {r7['pnl_usd']}, "
         f"vol_ratio chép từ pos {r7['vol_ratio']}/{r7['vol_ratio_15m']})")
    # BE + TIME: price_src; trades.csv KHÔNG đổi cột; setup khác không ghi sb_dong_lenh, log DONG không có src
    st, pos = mo("SM8USDT")
    n8 = q0 + [[t0, 99.8, 99.9, 96.0, 96.5], [t0 + m, 96.5, 102.5, 96.4, 102.0]]
    ly8 = quan_ly_vi_the(st, pos, n8, 102.0, limits, t0 + 2 * m + 1000, lay_ticks=tk1)
    s8 = pos.get("sb_price_src")
    st, pos = mo("SM9USDT")
    pos["deadline"] = t0 + m
    ly9 = quan_ly_vi_the(st, pos, q0 + [[t0, 99.8, 100.0, 99.0, 99.5]], 99.5, limits, t0 + m + 1000, lay_ticks=tk1)
    r9 = dong_cuoi("sb_dong_lenh.csv")[-1]
    st2 = trang_thai_moi(limits)
    sang_ngay(st2, t0)
    ps2 = mo_lenh(st2, "SMAUSDT", "SEMA", -1, 100.0, 102.0, p, limits, False, t0 - 30_000, "test")
    quan_ly_vi_the(st2, ps2, q0 + [[t0, 100.0, 110.0, 99.5, 109.0]], 109.0, limits, t0 + m + 1000)
    with open(duong("trades"), encoding="utf-8", newline="") as f:
        hd = next(csv.reader(f))
    with open(duong("log"), encoding="utf-8") as f:
        lg = f.read().splitlines()
    d_sema = [x for x in lg if "DONG SEMA SMAUSDT" in x]
    d_sb = [x for x in lg if "DONG SB SM1USDT" in x]
    k_sb = [x for x in lg if "KHOP_SB SM1USDT" in x]
    syms = {r["sym"] for r in dong_cuoi("sb_dong_lenh.csv")}
    kiem(ly8 == "BE" and s8 == "BE_cham_nen1m_da_dong" and ly9 == "TIME" and r9["price_src"] == "TIME_thi_truong_gia_song|khong_agg"
         and hd == COT_TRADES and "SMAUSDT" not in syms and d_sema and "src=" not in d_sema[-1]
         and d_sb and "src=SL_cham_nen1m_da_dong" in d_sb[-1] and k_sb and "src=SL_cham_nen1m_da_dong" in k_sb[-1],
         f"SBmae: BE src={s8}; TIME src={r9['price_src']}; trades.csv giữ {len(hd)} cột; SEMA không ghi sb_dong_lenh, "
         "log DONG SEMA không có src; log DONG/KHOP_SB của SB có src=")

    # (c) vol_ratio: nguồn giả có khối lượng; lỗi → ô rỗng + loi; luồng nền lưu vào pos
    class Vol:
        loi = False

        def nen_gan_day(self, sym, khung, n, giu_nen_chay=False):
            if self.loi and khung == "1h":
                raise RuntimeError("mạng lỗi")
            dur = H if khung == "1h" else M15
            moc = t0 // dur * dur - dur
            vs = 300.0 if khung == "1h" else 100.0
            vt = 100.0 if khung == "1h" else 50.0
            qs = 33000.0 if khung == "1h" else 4000.0      # 15/12/2026 SBR: quote volume (USD) – khác tỷ lệ coin
            qt = 10000.0 if khung == "1h" else 2500.0
            return [[moc - k * dur, 100.0, 101.0, 99.0, 100.0, vs if k == 0 else vt, qs if k == 0 else qt]
                    for k in range(n - 1, -1, -1)]

        def premium_index(self):
            return {}

        def lich_su_funding(self, sym, a, b):
            return []

        def open_interest(self, sym):
            return 1.0

        def oi_lich_su(self, sym, period, limit):
            return []

    st, pos = mo("SVOUSDT", t=t0)
    row = tinh_sb_vao_lenh(pos, t0, 100.0, {}, 1, src=Vol(), now_ms=t0)
    v = Vol()
    v.loi = True
    row_l = tinh_sb_vao_lenh(pos, t0, 100.0, {}, 1, src=v, now_ms=t0)
    kiem(row["vol_ratio"] == "3.0000" and row["vol_h1_tb24"] == "100" and row["vol_ratio_15m"] == "2.0000"
         and row["vol_15m_tb20"] == "50" and "vol" not in row["loi"]
         and row_l["vol_ratio"] == "" and "vol1h:RuntimeError" in row_l["loi"] and row_l["vol_ratio_15m"] == "2.0000",
         f"SBmae: vol_ratio H1 = 300/TB24 100 = {row['vol_ratio']}, 15m = 100/TB20 50 = {row['vol_ratio_15m']}; "
         f"lỗi 1h → ô rỗng, loi={row_l['loi']}")
    th = ghi_sb_vao_lenh_nen(st, pos, t0, 100.0, {}, src=Vol())
    th.join(10)
    vao = dong_cuoi("sb_vao_lenh.csv")
    kiem(not th.is_alive() and pos["vol_ratio"] == "3.0000" and pos["vol_ratio_15m"] == "2.0000"
         and vao[-1]["sym"] == "SVOUSDT" and vao[-1]["vol_ratio"] == "3.0000" and list(vao[-1].keys()) == COT_SB_VAO,
         f"SBmae: luồng nền ghi sb_vao_lenh.csv ({len(COT_SB_VAO)} cột, có vol_ratio) và lưu vol vào pos trong state "
         f"({pos['vol_ratio']}/{pos['vol_ratio_15m']})")
    # tiêu đề cũ → chuyển file cũ sang old/, ghi tiêu đề mới
    pv = os.path.join(THU_MUC, "sb_vao_lenh.csv")
    cot_cu = [c for c in COT_SB_VAO if not c.startswith("vol")]
    with open(pv, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(cot_cu)
        w.writerow(["x"] * len(cot_cu))
    cu = ghi_sb_vao_lenh(row)
    with open(pv, encoding="utf-8", newline="") as f:
        moi = list(csv.reader(f))
    with open(cu, encoding="utf-8", newline="") as f:
        giu = list(csv.reader(f))
    kiem(cu and os.path.dirname(cu) == os.path.join(THU_MUC, "old") and moi[0] == COT_SB_VAO and len(moi) == 2
         and giu[0] == cot_cu and len(giu) == 2,
         f"SBmae: sb_vao_lenh.csv tiêu đề cũ → chuyển sang old/{os.path.basename(cu)}, file mới tiêu đề "
         f"{len(COT_SB_VAO)} cột")

    # (d) KHOA_GHI: nhiều luồng ghi đồng thời cùng file (ghi_csv_dict + ghi_shadow) → không hỏng dòng, 1 tiêu đề
    import threading as _th
    pt = os.path.join(THU_MUC, "khoa_thu.csv")
    cot = ["luong", "stt", "dai"]
    so_luong, so_dong = 8, 60

    def viet(i):
        for j in range(so_dong):
            ghi_csv_dict(pt, cot, {"luong": i, "stt": j, "dai": "x" * (200 + 37 * i) + f"|{i}-{j}"})
            ghi_shadow([f"t{i}", "SB", f"S{i}USDT", "SHORT", j, 1, 1, "x" * (150 + i), ""])

    if os.path.exists(duong("shadow")):
        os.remove(duong("shadow"))
    ds = [_th.Thread(target=viet, args=(i,)) for i in range(so_luong)]
    for x in ds:
        x.start()
    for x in ds:
        x.join(60)
    with open(pt, encoding="utf-8", newline="") as f:
        rr = list(csv.reader(f))
    with open(duong("shadow"), encoding="utf-8", newline="") as f:
        sh = list(csv.reader(f))
    dung = all(len(r) == 3 and r[2] == "x" * (200 + 37 * int(r[0])) + f"|{r[0]}-{r[1]}" for r in rr[1:])
    cap = {(r[0], r[1]) for r in rr[1:]}
    kiem(isinstance(KHOA_GHI, type(threading.Lock())) and rr[0] == cot and sum(1 for r in rr if r == cot) == 1
         and len(rr) == 1 + so_luong * so_dong and dung and len(cap) == so_luong * so_dong
         and sum(1 for r in sh if r and r[0] == "nen_dong_luc_vn") == 1 and len(sh) == 1 + so_luong * so_dong
         and all(len(r) == 9 for r in sh),
         f"SBmae: KHOA_GHI (threading.Lock): {so_luong} luồng × {so_dong} dòng ghi đồng thời → {len(rr) - 1} dòng đúng, "
         f"1 tiêu đề, không lặp/không hỏng; shadow.csv {len(sh) - 1} dòng, 1 tiêu đề")


def self_test_sb_r(kiem, limits, t0):
    """17c) 15/12/2026 SBR – rui_ro_usd/pnl_R, vol theo USD, MAE/MFE nến thoát theo aggTrades (|agg/|khong_agg),
    lỗi tải aggTrades không chặn đóng lệnh. Nến/giao dịch giả, không gọi mạng."""
    global TICKS_DONG_SB, SB_DONG_NEN
    m = M1
    p = {"tp": 0.06, "sl_buf": 0.025, "be": 0.03, "be_sl": 0.02, "lock": 0.0, "hold_h": 87600, "size": (0.2, 6),
         "bo_r5": True}
    xs = E.sb_truot_stop(limits)

    def mo(sym, t=None):
        st = trang_thai_moi(limits)
        sang_ngay(st, t0)
        pos = mo_lenh(st, sym, "SB", -1, 100.0, 102.0, p, limits, False, t0 - 30_000 if t is None else t, "test")
        return st, pos

    def cuoi(ten="sb_dong_lenh.csv"):
        with open(os.path.join(THU_MUC, ten), encoding="utf-8", newline="") as f:
            return list(csv.DictReader(f))[-1]

    q0 = [[t0 - m, 100, 100, 99.9, 99.95]]
    # (1) rủi ro + R: lưu trong pos lúc mở, đúng công thức, ghi CSV, sống qua state.json
    st, pos = mo("SR1USDT")
    no = pos["notional"]
    rr_k = no * abs(102.0 - pos["entry"]) / pos["entry"]
    save(st)
    with open(duong("state"), encoding="utf-8") as f:
        ps = [x for x in json.load(f)["vi_the"] if x["sym"] == "SR1USDT"][0]
    kiem(abs(pos["rui_ro_usd"] - rr_k) < 1e-9 and pos["sl_ban_dau"] == 102.0 and pos["notional_ban_dau"] == no
         and abs(ps["rui_ro_usd"] - rr_k) < 1e-9 and ps["sl_ban_dau"] == 102.0,
         f"SBR: mở SB lưu sl_ban_dau 102, notional {no:.0f}, rui_ro_usd = {no:.0f}×|102−{pos['entry']:.1f}|/"
         f"{pos['entry']:.1f} = {rr_k:.4f}$ (có trong state.json)")
    v0 = st["von"]
    ly = quan_ly_vi_the(st, pos, q0 + [[t0, 100.0, 110.0, 99.5, 109.0]], 109.0, limits, t0 + m + 1000,
                        lay_ticks=lambda tu, den: [(tu + 1, 99.9)])
    r1 = cuoi()
    pnl = st["von"] - v0
    kiem(ly == "SL" and list(r1.keys()) == COT_SB_DONG and abs(float(r1["rui_ro_usd"]) - rr_k) < 1e-3
         and abs(float(r1["pnl_R"]) - pnl / rr_k) < 1e-3 and float(r1["pnl_R"]) < -1 and "rui_ro" not in r1["loi"],
         f"SBR: sb_dong_lenh.csv {len(COT_SB_DONG)} cột: rui_ro_usd {r1['rui_ro_usd']}, pnl {r1['pnl_usd']} → pnl_R "
         f"{r1['pnl_R']} (= pnl/rủi ro; < −1R vì trượt SL {xs * 100:.1f}% + phí)")
    # (2) lệnh SB mở TRƯỚC bản SBR (không có rui_ro_usd) → khởi động lại tính từ sl0 + notional trong state
    cu = dict(pos)
    for k in ("rui_ro_usd", "rui_ro_tu", "sl_ban_dau", "notional_ban_dau"):
        cu.pop(k, None)
    cu["sl"] = 99.0                                # SL đã dời (BE) – rủi ro vẫn theo sl0
    rr2 = bo_sung_rui_ro_sb(cu, "khoi_dong test")
    rr3, ng3 = rui_ro_sb({"entry": 100.0, "sl0": 105.0, "notional": 1000.0})
    kiem(abs(rr2 - rr_k) < 1e-9 and cu["rui_ro_tu"] == "khoi_dong test" and cu["sl_ban_dau"] == 102.0
         and bo_sung_rui_ro_sb(cu, "lan 2") is None and abs(rr3 - 50.0) < 1e-9 and ng3 == "tinh_lai_tu_sl0_notional",
         f"SBR: lệnh mở trước bản này → rui_ro_usd {rr2:.4f}$ tính lại từ sl0 (không phải SL đã dời 99) + notional "
         "trong state; gọi lại không đổi; thiếu khoá → tính lại (1000×5% = 50$)")
    # (3) vol theo USD (quote volume) khác vol theo coin; lưu vào pos và chép sang sb_dong_lenh
    tm = t0 - t0 % M15 + 2 * M15

    class VolU:
        def nen_gan_day(self, sym, khung, n, giu_nen_chay=False):
            dur = H if khung == "1h" else M15
            moc = tm // dur * dur - dur
            vs, vt = (300.0, 100.0) if khung == "1h" else (100.0, 50.0)
            qs, qt = (33000.0, 10000.0) if khung == "1h" else (4000.0, 2500.0)
            return [[moc - k * dur, 100.0, 101.0, 99.0, 100.0, vs if k == 0 else vt, qs if k == 0 else qt]
                    for k in range(n - 1, -1, -1)]

        def premium_index(self):
            return {}

        def lich_su_funding(self, sym, a, b):
            return []

        def open_interest(self, sym):
            return 1.0

        def oi_lich_su(self, sym, period, limit):
            return []

    class VolThieu(VolU):
        def nen_gan_day(self, sym, khung, n, giu_nen_chay=False):
            return [b[:6] for b in VolU.nen_gan_day(self, sym, khung, n)]

    st, pos = mo("SR3USDT", t=tm)
    th = ghi_sb_vao_lenh_nen(st, pos, tm, 100.0, {}, src=VolU())
    th.join(10)
    rv = cuoi("sb_vao_lenh.csv")
    rt = tinh_sb_vao_lenh(pos, tm, 100.0, {}, 1, src=VolThieu(), now_ms=tm)
    kiem(list(rv.keys()) == COT_SB_VAO and rv["vol_ratio"] == "3.0000" and rv["vol_ratio_usd"] == "3.3000"
         and rv["vol_h1_tin_hieu_usd"] == "33000" and rv["vol_h1_tb24_usd"] == "10000" and rv["vol_ratio_15m"] == "2.0000"
         and rv["vol_ratio_15m_usd"] == "1.6000" and rv["vol_15m_tb20_usd"] == "2500" and pos["vol_ratio_usd"] == "3.3000"
         and pos["vol_ratio_15m_usd"] == "1.6000" and rt["vol_ratio"] == "3.0000" and rt["vol_ratio_usd"] == ""
         and "vol1h_usd:thieu_quote_volume" in rt["loi"],
         f"SBR: sb_vao_lenh.csv {len(COT_SB_VAO)} cột – H1 coin x{rv['vol_ratio']} / USD x{rv['vol_ratio_usd']} "
         f"(33000/10000), 15m coin x{rv['vol_ratio_15m']} / USD x{rv['vol_ratio_15m_usd']}; lưu vào pos; thiếu cột "
         "quote → ô USD rỗng + loi, cột coin vẫn có")
    quan_ly_vi_the(st, pos, [[tm, 100.0, 100.5, 99.5, 100.0], [tm + m, 100.0, 103.0, 99.0, 102.5]], 102.5, limits,
                   tm + 2 * m + 1000, lay_ticks=lambda tu, den: [(tu + 1, 99.9)])
    r3 = cuoi()
    kiem(r3["sym"] == "SR3USDT" and r3["vol_ratio_usd"] == "3.3000" and r3["vol_ratio_15m_usd"] == "1.6000"
         and r3["vol_ratio"] == "3.0000",
         f"SBR: sb_dong_lenh.csv chép vol coin x{r3['vol_ratio']} và USD x{r3['vol_ratio_usd']}/x{r3['vol_ratio_15m_usd']}")
    # (4) MFE nến thoát theo aggTrades TRƯỚC lúc khớp: SL, giá xuống 97 trước rồi lên chạm SL; giao dịch SAU khớp bỏ qua
    nen_sl = q0 + [[t0, 99.8, 102.6, 96.0, 102.2]]
    tk_sl = lambda tu, den: ([(tu + 1, 99.9)] if tu < t0 else
                             [(t0 + 5000, 99.0), (t0 + 20_000, 97.0), (t0 + 40_000, 102.1), (t0 + 45_000, 96.0)])
    st, pos = mo("SR4USDT")
    ly = quan_ly_vi_the(st, pos, nen_sl, 102.2, limits, t0 + m + 1000, lay_ticks=tk_sl)
    r4 = cuoi()
    mfe_k = (pos["entry"] - 97.0) / pos["entry"] * 100
    st, pos2 = mo("SR5USDT")
    ly5 = quan_ly_vi_the(st, pos2, nen_sl, 102.2, limits, t0 + m + 1000,
                         lay_ticks=lambda tu, den: [(tu + 1, 99.9)] if tu < t0 else None)
    r5 = cuoi()
    kiem(ly == "SL" and r4["price_src"] == "SL_cham_nen1m_da_dong|agg" and abs(float(r4["mfe_pct"]) - mfe_k) < 1e-3
         and r4["t_mfe"] == gio_vn_str(t0 + 20_000) and abs(float(r4["gia_ra"]) - 102.0 * (1 + xs)) < 1e-6
         and ly5 == "SL" and r5["price_src"] == "SL_cham_nen1m_da_dong|khong_agg" and float(r5["mfe_pct"]) < 0.5
         and r5["gia_ra"] == r4["gia_ra"],
         f"SBR: nến thoát SL có aggTrades → MFE {r4['mfe_pct']}% (đáy 97 lúc {r4['t_mfe'][11:]} TRƯỚC khi chạm SL; "
         f"không lấy 96 sau lúc khớp / đáy nến 96), src={r4['price_src']}; không có aggTrades → MFE {r5['mfe_pct']}%, "
         f"src={r5['price_src']}; giá khớp như nhau {r4['gia_ra']}")
    # (5) TP: MAE dùng giao dịch trước lúc chạm TP; gap → khong_can_agg (không tải)
    st, pos = mo("SR6USDT")
    goi = []

    def tk_tp(tu, den):
        goi.append(tu)
        return [(tu + 1, 99.9)] if tu < t0 else [(t0 + 3000, 101.5), (t0 + 30_000, 93.8), (t0 + 50_000, 101.9)]

    ly6 = quan_ly_vi_the(st, pos, q0 + [[t0, 99.8, 101.9, 93.0, 95.0]], 95.0, limits, t0 + m + 1000, lay_ticks=tk_tp)
    r6 = cuoi()
    mae_k = (101.5 - pos["entry"]) / pos["entry"] * 100
    st, pos = mo("SR7USDT")
    goi7 = []
    ly7 = quan_ly_vi_the(st, pos, q0 + [[t0, 104.0, 105.0, 103.5, 104.5]], 104.5, limits, t0 + m + 1000,
                         lay_ticks=lambda tu, den: goi7.append(tu) or [(tu + 1, 99.9)])
    r7 = cuoi()
    kiem(ly6 == "TP" and r6["price_src"] == "TP_gia_TP|agg" and abs(float(r6["mae_pct"]) - mae_k) < 1e-3
         and ly7 == "SL" and r7["price_src"] == "SL_gap_gia_mo|khong_can_agg" and all(x < t0 for x in goi7),
         f"SBR: TP có aggTrades → MAE {r6['mae_pct']}% (101.5 trước lúc chạm TP), src={r6['price_src']}; gap mở cửa → "
         f"src={r7['price_src']} (không tải aggTrades nến thoát)")
    # (6) engine: aggTrades không có giao dịch chạm mức khớp → không áp gì, khong_agg
    pz = {"side": -1, "entry": 100.0, "mae_pct": 0.5, "mfe_pct": 1.0, "sb_agg": None,
          "sb_nen_thoat": {"tu": 0, "den": 60_000, "kieu": "SL", "muc": 102.0}}
    kz = E.sb_mae_mfe_nen_thoat(pz, [(1000, 95.0), (2000, 101.0)])
    pm = {"side": -1, "entry": 100.0, "mae_pct": 0.0, "mfe_pct": 0.0, "sb_agg": None,
          "sb_nen_thoat": {"tu": 0, "den": 60_000, "kieu": "thi_truong", "muc": None}}
    km = E.sb_mae_mfe_nen_thoat(pm, [(1000, 98.0), (2000, 101.0), (70_000, 90.0)])
    kiem(kz == "khong_agg" and pz["mfe_pct"] == 1.0 and km == "agg" and abs(pm["mfe_pct"] - 2.0) < 1e-9
         and abs(pm["mae_pct"] - 1.0) < 1e-9,
         "SBR: engine – aggTrades không chạm mức khớp → bỏ (MFE giữ 1,0%, khong_agg); thoát thị trường → mọi giao "
         "dịch trong khoảng (MFE 2%, MAE 1%, bỏ giao dịch sau lúc đóng)")
    # (7) TIME (giá sống): aggTrades từ sau nến cuối đã xét tới lúc đóng
    TICKS_DONG_SB = lambda sym, tu, den: [(tu + 2000, 97.5), (tu + 3000, 100.5)]
    st, pos = mo("SR8USDT")
    pos["deadline"] = t0 + m
    ly8 = quan_ly_vi_the(st, pos, q0 + [[t0, 99.8, 100.0, 99.0, 99.5]], 99.5, limits, t0 + m + 30_000,
                         lay_ticks=lambda tu, den: [(tu + 1, 99.9)])
    r8 = cuoi()
    TICKS_DONG_SB = lambda sym, tu, den: None
    kiem(ly8 == "TIME" and r8["price_src"] == "TIME_thi_truong_gia_song|agg"
         and abs(float(r8["mfe_pct"]) - (pos["entry"] - 97.5) / pos["entry"] * 100) < 1e-3,
         f"SBR: TIME ở giá sống → aggTrades phần nến chưa xét tới lúc đóng: MFE {r8['mfe_pct']}%, src={r8['price_src']}")
    # (8) LUỒNG NỀN: tải aggTrades chậm + lỗi KHÔNG chặn đóng lệnh; trades.csv/state ghi trước, sb_dong_lenh ghi sau
    SB_DONG_NEN = True
    import time as _t

    def cham_loi(tu, den):
        if tu < t0:
            return [(tu + 1, 99.9)]
        _t.sleep(1.5)
        raise RuntimeError("mạng lỗi")

    st, pos = mo("SR9USDT")
    a = _t.time()
    ly9 = quan_ly_vi_the(st, pos, q0 + [[t0, 100.0, 110.0, 99.5, 109.0]], 109.0, limits, t0 + m + 1000, lay_ticks=cham_loi)
    dt = _t.time() - a
    with open(duong("trades"), encoding="utf-8", newline="") as f:
        tr = list(csv.reader(f))[-1]
    co_truoc = any(r["sym"] == "SR9USDT" for r in csv.DictReader(open(os.path.join(THU_MUC, "sb_dong_lenh.csv"),
                                                                       encoding="utf-8", newline="")))
    th = _SB_DONG_LUONG[0] if _SB_DONG_LUONG else None
    if th:
        th.join(15)
    r9 = cuoi()
    SB_DONG_NEN = False
    kiem(ly9 == "SL" and dt < 1.0 and pos not in st["vi_the"] and tr[4] == "SR9USDT" and tr[2] == "DONG"
         and not co_truoc and th is not None and not th.is_alive() and r9["sym"] == "SR9USDT"
         and r9["price_src"] == "SL_cham_nen1m_da_dong|khong_agg" and r9["rui_ro_usd"] != "",
         f"SBR: tải aggTrades chậm 1,5 s rồi lỗi → lệnh vẫn đóng ngay ({dt:.2f} s, trades.csv DONG ghi trước), "
         f"sb_dong_lenh.csv ghi sau ở luồng nền với src={r9['price_src']}")


# 15/12/2026 SBb1: tham số SB Tuấn Anh chốt (bước 1) – self-test kiểm params.json khớp đúng các số này
SB_PARAMS_SBB1 = {"be": 0.03, "be_sl": -0.005, "rui_ro_vi": 0.01, "sl_max_pct": 0.06, "max_mo": 2, "size": [0.2, 6],
                  "tp": 0.06, "sl_buf": 0.025, "lock": 0.0, "hold_h": 87600, "bo_r5": True}


def self_test_sb_b1(kiem, limits, t0, goc):
    """17d) 15/12/2026 SBb1 – BE short dời về entry×0,995, cỡ lệnh rủi ro 1% ví, bỏ SL > 6%, tối đa 2 lệnh SB,
    trần đòn bẩy, ghi bù sb_dong_lenh lúc khởi động, báo cáo R TB/lệnh. Nến giả, không gọi mạng."""
    global THU_MUC
    m = M1
    xs, f = E.sb_truot_stop(limits), E.phi(limits)
    p = {"tp": 0.06, "sl_buf": 0.025, "be": 0.03, "be_sl": -0.005, "lock": 0.0, "hold_h": 87600, "size": (0.2, 6),
         "bo_r5": True, "rui_ro_vi": 0.01, "sl_max_pct": 0.06, "max_mo": 2}
    # (0) params.json thật đúng số đã chốt
    try:
        ps = json.load(open(os.path.join(goc, "params.json"), encoding="utf-8"))["setups"]["SB"]["params"]
    except Exception:
        ps = {}
    sai = {k: (ps.get(k), v) for k, v in SB_PARAMS_SBB1.items() if ps.get(k) != v}
    kiem(not sai, "SBb1: params.json SB: be 0,03, be_sl −0,005 (phía lãi), rui_ro_vi 0,01, sl_max_pct 0,06, max_mo 2, "
         "lev 6, TP 6%, sl_buf 2,5%" + (f" – SAI {sai}" if sai else ""))
    # (1) BE: be_sl cũ 0,02 dời SL LÊN TRÊN giá vào (short) – xác nhận lỗi; be_sl −0,005 → entry × 0,995
    def pos_sb(pp, side=-1, sl=103.0):
        x = E.mo_vi_the("BE1USDT", "SB", side, 100.0, sl, pp, 1000.0, limits, False, t0)
        x["khop_sb"] = True
        return x
    cu = pos_sb(dict(p, be_sl=0.02))
    E.sb_buoc(cu, [t0, 100.0, 100.2, cu["entry"] * 0.969, 97.5], limits, dong=True)
    moi = pos_sb(p)
    r0 = E.sb_buoc(moi, [t0, 100.0, 100.2, moi["entry"] * 0.969, 97.5], limits, dong=True)
    kiem(r0 is None and cu["sl_kind"] == "BE" and abs(cu["sl"] - cu["entry"] * 1.02) < 1e-9 and cu["sl"] > cu["entry"]
         and moi["sl_kind"] == "BE" and abs(moi["sl"] - moi["entry"] * 0.995) < 1e-9 and moi["sl"] < moi["entry"],
         f"SBb1: short đi thuận 3,1% → be_sl CŨ 0,02 dời SL lên {cu['sl']:.4f} (TRÊN giá vào {cu['entry']:.4f} = lỗi); "
         f"be_sl −0,005 dời SL xuống {moi['sl']:.4f} = giá vào × 0,995 (DƯỚI giá vào)")
    moi2 = pos_sb(p)
    E.sb_buoc(moi2, [t0, 100.0, 100.2, moi2["entry"] * 0.975, 98.0], limits, dong=True)
    kiem(moi2["sl"] == 103.0 and moi2["sl_kind"] == "SL",
         "SBb1: mới đi thuận 2,5% (< be 3%) → SL giữ nguyên 103 (chưa dời)")
    # (2) chạm BE đó có lãi sau phí 2×0,05% + trượt SL 0,3%
    r1 = E.sb_buoc(moi, [t0 + m, 99.3, 99.9, 99.2, 99.8], limits, dong=True)
    pnl_be = E.pnl_usd(moi, r1[0], r1[1], limits) if r1 else None
    gia_k = moi["entry"] * 0.995 * (1 + xs)
    kiem(r1 is not None and r1[1] == "BE" and abs(r1[0] - gia_k) < 1e-9 and pnl_be > 0,
         f"SBb1: chạm BE {moi['sl']:.4f} → khớp {r1[0] if r1 else 0:.4f} (× (1 + {xs * 100:.1f}%)), lãi "
         f"{pnl_be if pnl_be is not None else 0:+.3f}$ trên notional {moi['notional']:.0f}$ (> 0 sau phí + trượt)")
    ln = E.mo_vi_the("BE2USDT", "SB", 1, 100.0, 97.0, p, 1000.0, limits, False, t0)
    E.sb_buoc(ln, [t0, 100.0, ln["entry"] * 1.031, 99.9, 102.5], limits, dong=True)
    kiem(abs(ln["sl"] - ln["entry"] * 1.005) < 1e-9 and ln["sl_kind"] == "BE",
         f"SBb1: long (nếu sau này dùng) đi thuận 3,1% → SL = giá vào × 1,005 = {ln['sl']:.4f}")
    # (3) cỡ lệnh: dính SL lỗ ≈ 1% ví (ví chung trong state, lấy vốn lúc vào)
    st = trang_thai_moi(limits)
    sang_ngay(st, t0)
    V = 893.14
    st["von"] = st["vi"]["chung"] = V
    a = mo_lenh(st, "RR1USDT", "SB", -1, 100.0, 103.0, p, limits, False, t0, "test")
    kc = a["sl"] / a["entry"] - 1
    lo = E.pnl_usd(a, a["sl"] * (1 + xs), "SL", limits)
    L_xap_xi = kc + xs + 2 * f
    kiem(a is not None and abs(lo + 0.01 * V) < 1e-6 and a["lev"] == 6 and abs(a["margin"] * 6 - a["notional"]) < 1e-9
         and abs(a["notional"] - 0.01 * V / E.sb_chi_phi_sl(kc, -1, limits)) < 1e-9 and a.get("co_lenh") == "rui_ro_vi"
         and abs(a["rui_ro_ngan_sach"] - 0.01 * V) < 1e-9 and a["von_luc_vao"] == V,
         f"SBb1: ví {V}$, SL cách {kc * 100:.3f}% → notional {a['notional']:.2f}$ = 1% ví / {E.sb_chi_phi_sl(kc, -1, limits) * 100:.3f}% "
         f"(≈ SL {kc * 100:.2f}% + trượt SL {xs * 100:.1f}% + phí 2×{f * 100:.2f}% = {L_xap_xi * 100:.3f}%), ký quỹ "
         f"{a['margin']:.2f}$ × 6; dính SL lỗ {lo:.4f}$ = −1% ví")
    gap = E.pnl_usd(a, a["sl"] * 1.01 * (1 + xs), "SL", limits)
    kiem(-0.02 * V < gap < -0.01 * V,
         f"SBb1: gap mở cửa vượt SL 1% → lỗ {gap:.2f}$ (> 1% ví – rủi ro 1% chỉ đúng khi khớp tại SL)")
    # (4) SL 6,1% bị bỏ (log BO_QUA), SL 5,9% vẫn vào
    n_log = len(open(duong("log"), encoding="utf-8").read().splitlines()) if os.path.exists(duong("log")) else 0
    e0 = 100.0 * (1 - E.truot(limits, False))          # giá vào sau trượt coin → SL cách giá vào đúng 6,1% / 5,9%
    b = mo_lenh(st, "RR2USDT", "SB", -1, 100.0, e0 * 1.061, p, limits, False, t0, "test")
    lg = open(duong("log"), encoding="utf-8").read().splitlines()[n_log:]
    kiem(b is None and any("BO_QUA SB RR2USDT: SL cách giá vào 6.10% > 6.0%" in x for x in lg)
         and len([x for x in st["vi_the"] if x["setup"] == "SB"]) == 1,
         "SBb1: SL cách giá vào 6,1% → KHÔNG vào, log 'BO_QUA SB RR2USDT: SL cách giá vào 6.10% > 6.0% (sl_max_pct)'")
    c = mo_lenh(st, "RR3USDT", "SB", -1, 100.0, e0 * 1.059, p, limits, False, t0, "test")
    kiem(c is not None and abs(E.pnl_usd(c, c["sl"] * (1 + xs), "SL", limits) + 0.01 * V) < 1e-6,
         f"SBb1: SL 5,9% vẫn vào, notional {c['notional'] if c else 0:.2f}$, dính SL vẫn lỗ đúng 1% ví")
    # (5) lệnh SB thứ 3 bị bỏ khi đã có 2 lệnh SB mở; setup khác không bị giới hạn này
    n_log = len(open(duong("log"), encoding="utf-8").read().splitlines())
    d3 = mo_lenh(st, "RR4USDT", "SB", -1, 100.0, 103.0, p, limits, False, t0, "test")
    lg = open(duong("log"), encoding="utf-8").read().splitlines()[n_log:]
    e3 = mo_lenh(st, "RR5USDT", "SEMA", -1, 100.0, 103.0, {"tp": 0.03, "be": 0.01, "lock": 0.0, "hold_h": 24,
                                                           "size": (0.1, 3), "bo_r5": True}, limits, False, t0, "test")
    kiem(d3 is None and any("BO_QUA SB RR4USDT: đã có 2 lệnh SB đang mở (tối đa 2" in x for x in lg) and e3 is not None,
         "SBb1: đã 2 lệnh SB mở → lệnh SB thứ 3 bị bỏ (log 'đã có 2 lệnh SB đang mở'); SEMA vẫn mở được")
    dong_vi_the(st, a, a["tp"], "TP", limits, t0 + m)
    d4 = mo_lenh(st, "RR4USDT", "SB", -1, 100.0, 103.0, p, limits, False, t0 + 2 * m, "test")
    V2 = st["vi"]["chung"]
    kiem(d4 is not None and abs(d4["von_luc_vao"] - V2) < 1e-9 and abs(d4["rui_ro_ngan_sach"] - 0.01 * V2) < 1e-9
         and V2 > V,
         f"SBb1: 1 lệnh SB đóng TP → mở lại được; rủi ro theo ví LÚC VÀO {V2:.2f}$ → {0.01 * V2:.2f}$")
    # (6) trần: SL rất gần (không phí/trượt) → notional cắt ở 6 × ví, ký quỹ = cả ví; lev không quá 6
    l0 = dict(limits, fee_pct_per_side=0.0, sb_stop_truot_pct=0.0, slip_pct_other=0.0)
    cl = E.sb_co_lenh(100.0, 100.1, -1, p, 1000.0, l0, False)
    px = E.mo_vi_the("CAPUSDT", "SB", -1, 100.0, 100.1, p, 1000.0, l0, False, t0)
    cl2 = E.sb_co_lenh(100.0, 100.1, -1, dict(p, size=(0.2, 20)), 1000.0, l0, False)
    kiem(cl["bi_tran"] and abs(cl["notional"] - 6000.0) < 1e-6 and abs(px["notional"] - 6000.0) < 1e-6
         and px["lev"] == 6 and abs(px["margin"] - 1000.0) < 1e-6 and cl2["lev"] == limits["lev_max"],
         f"SBb1: SL 0,1% không phí → notional cần 10000$ > trần 6 × ví → cắt 6000$, ký quỹ 1000$ × 6 (lỗ khi dính SL "
         f"{6000 * 0.001:.0f}$ < 1%); size lev 20 vẫn bị limits lev_max {limits['lev_max']} chặn")
    kiem(E.mo_vi_the("CAPUSDT", "SB", -1, 100.0, 99.0, p, 1000.0, limits, False, t0) is None
         and E.sb_co_lenh(100.0, 99.0, -1, p, 1000.0, limits, False)["bo"] == "giá đã vượt SL",
         "SBb1: SL sai phía (short SL dưới giá) → không mở")
    # (7) ghi bù sb_dong_lenh lúc khởi động (thư mục tạm riêng)
    goc_tm = THU_MUC
    THU_MUC = tempfile.mkdtemp(prefix="selftest_gb_")
    try:
        def tr(i, t, ev, setup, sym, gia, sl, kq="", kb="", ly="", pnl=""):
            return [i, t, ev, setup, sym, "SHORT", gia, sl, "94", kq, kb, ly, pnl, "1000", "chung"]
        with open(duong("trades"), "w", newline="", encoding="utf-8") as fh:
            w = csv.writer(fh)
            w.writerow(COT_TRADES)
            for x in (tr(1, "2026-12-14 02:00:00", "MO", "SB", "OLDUSDT", "100", "103", "200.00", "6"),
                      tr(2, "2026-12-14 03:00:00", "DONG", "SB", "OLDUSDT", "103.3", "103", "200.00", "6", "SL", "-25"),
                      tr(3, "2026-12-15 10:00:00", "MO", "SB", "NEWUSDT", "100", "103", "50.00", "6"),
                      tr(4, "2026-12-15 10:05:00", "MO", "SEMA", "SEMUSDT", "100", "103", "50.00", "6"),
                      tr(5, "2026-12-15 12:30:00", "DONG", "SB", "NEWUSDT", "103.309", "103", "50.00", "6", "SL",
                         "-9.30"),
                      tr(6, "2026-12-15 12:40:00", "DONG", "SEMA", "SEMUSDT", "97", "103", "50.00", "6", "TP", "8"),
                      tr(7, "2026-12-15 13:00:00", "MO", "SB", "HAVUSDT", "100", "103", "50.00", "6"),
                      tr(8, "2026-12-15 14:00:00", "DONG", "SB", "HAVUSDT", "94", "103", "50.00", "6", "TP", "17.5")):
                w.writerow(x)
        co = {k: "" for k in COT_SB_DONG}
        co.update({"id": "8", "sym": "HAVUSDT", "pnl_R": "1.9444", "loi": ""})
        ghi_sb_dong_lenh(co)
        g1 = ghi_bu_sb_dong_lenh()
        g2 = ghi_bu_sb_dong_lenh()
        with open(os.path.join(THU_MUC, "sb_dong_lenh.csv"), encoding="utf-8", newline="") as fh:
            ds = list(csv.DictReader(fh))
        r5 = next((x for x in ds if x["id"] == "5"), {})
        rr = 300.0 * 3 / 100
        kiem(len(g1) == 1 and g2 == [] and len(ds) == 2 and r5.get("id_mo") == "3" and r5.get("t_vao") == "2026-12-15 10:00:00"
             and r5.get("gio_giu") == "2.500" and abs(float(r5.get("rui_ro_usd") or 0) - rr) < 1e-9
             and abs(float(r5.get("pnl_R") or 0) - (-9.30 / rr)) < 1e-3 and r5.get("price_src") == ""
             and r5.get("mae_pct") == "" and r5.get("loi", "").startswith("ghi_bu_khoi_dong")
             and not any(x["sym"] in ("OLDUSDT", "SEMUSDT") for x in ds),
             f"SBb1: ghi bù khởi động: DONG SB id 5 (sau mốc {SB_GHI_BU_TU}) thiếu → ghi bù (id_mo 3, giữ "
             f"{r5.get('gio_giu')}h, rủi ro {r5.get('rui_ro_usd')}$, R {r5.get('pnl_R')}, price_src/MAE rỗng, "
             f"loi={r5.get('loi')}); id 8 đã có → không ghi lại; SB trước mốc + SEMA bỏ qua; chạy lại → 0 dòng")
        g3 = ghi_bu_sb_dong_lenh("2026-12-01 00:00:00")
        kiem(len(g3) == 1 and g3[0]["id"] == "2" and g3[0]["loi"].startswith("ghi_bu_khoi_dong"),
             "SBb1: chỉ khi đặt cờ mốc sớm hơn (limits sb_ghi_bu_tu) mới bù lệnh SB cũ trước mốc")
        # (8) báo cáo R TB/lệnh (report.py): trung bình pnl_R từng lệnh, không phải tổng $/tổng rủi ro
        import report as RP
        f_sb = os.path.join(THU_MUC, "sb_dong_lenh.csv")
        x = RP.sb_r_tb(f_sb)
        tb = (1.9444 + (-9.30 / rr) + (-25 / (1200 * 0.03))) / 3
        gop = (17.5 - 9.30 - 25) / (rr + 36.0 + 9.0)
        f_rong = os.path.join(THU_MUC, "rong.csv")
        open(f_rong, "w", encoding="utf-8").write(",".join(COT_SB_DONG) + "\n")
        RP_F = RP.F_SB_DONG
        RP.F_SB_DONG = f_sb
        try:
            bang = RP.bang_trang_thai({"von": 900.0, "von_dau": 1000.0}, [], True)
            RP.F_SB_DONG = f_rong
            bang0 = RP.bang_trang_thai({"von": 900.0, "von_dau": 1000.0}, [], True)
        finally:
            RP.F_SB_DONG = RP_F
        dong_r = [y for y in bang.splitlines() if "ShortSáng R TB/lệnh" in y]
        dong_r0 = [y for y in bang0.splitlines() if "ShortSáng R TB/lệnh" in y]
        kiem(x is not None and x[1] == 3 and abs(x[0] - tb) < 1e-3 and abs(x[0] - gop) > 0.01
             and RP.sb_r_tb(f_rong) is None and len(dong_r) == 1 and f"{tb:+.3f}R" in dong_r[0]
             and len(dong_r0) == 1 and "–" in dong_r0[0],
             f"SBb1: report R TB/lệnh = trung bình pnl_R {x[0] if x else 0:+.4f}R ({x[1] if x else 0} lệnh), khác tổng$/tổng "
             f"rủi ro {gop:+.4f}R; bảng Telegram có dòng '{dong_r[0].strip('│ ') if dong_r else '?'}'; chưa có dòng → '–'")
    finally:
        import shutil
        shutil.rmtree(THU_MUC, ignore_errors=True)
        THU_MUC = goc_tm


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--once", action="store_true")
    ap.add_argument("--self-test", action="store_true")
    ap.add_argument("--giay", type=int, default=60)
    a = ap.parse_args()
    if a.self_test:
        sys.exit(0 if self_test() else 1)
    state = khoi_dong(a.once, a.giay)
    vong_lap(state, a.once, a.giay)


def khoi_dong(once=False, giay=60):
    """28/12/2026: phần khởi động của main() tách riêng (chay_cloud.py dùng lại). Trả state."""
    limits = doc_json("limits")
    state = doc_json("state") or trang_thai_moi(limits)
    for _ in range(3):                         # lấy mẫu lệch giờ trước khi ghi log/quy đổi
        try:
            data.gia_futures()
        except Exception:
            pass
    try:
        doi = doi_state_sang_gio_server(state)
    except Exception as e:
        doi = None
        log(f"LOI quy đổi state sang giờ server: {e!r}")
    tach = tach_lo_ngay_dk(state)
    if tach:
        log(f"TACH_LO_DK: lỗ ngày riêng dựng từ trades.csv hôm nay {tach[0]} (tổng gộp cũ {state.get('lo_ngay_dk', 0):+.2f}), số lệnh {tach[1]}")
    try:
        cv = chuyen_von_rieng(state, limits)
    except Exception as e:
        cv = None
        log(f"LOI chuyển vốn riêng DK/DKN: {e!r} {traceback.format_exc().splitlines()[-1]}")
    if cv:
        log(f"VON_RIENG: đã tách 1 lần – vốn cũ {cv['von_cu']:.2f} = chung {state['vi']['chung']:.2f} + pnl DK "
            f"{cv['pnl_da_dong'].get('DK', 0):+.2f} + pnl DKN {cv['pnl_da_dong'].get('DKN', 0):+.2f}; ví DK "
            f"{state['vi']['DK']:.2f}, ví DKN {state['vi']['DKN']:.2f} (khởi điểm {cv['von_khoi_diem']}); "
            f"đầu ngày {({k: round(v, 2) for k, v in state['vi_dau_ngay'].items()})}")
        save(state)
    try:
        cvt = chuyen_vi_them(state, limits)
    except Exception as e:
        cvt = {}
        log(f"LOI chuyển ví riêng thêm {vi_them_limits(limits)}: {e!r} {traceback.format_exc().splitlines()[-1]}")
    dat_vi_them(state)
    for s, c in cvt.items():
        log(f"VI_RIENG_{s}: đã tách 1 lần – vốn chung {c['von_chung_cu']:.2f} → {state['vi']['chung']:.2f} "
            f"(bỏ pnl {s} {c['pnl_da_dong']:+.2f}); ví {s} = {c['von_khoi_diem']:.0f} {c['pnl_da_dong']:+.2f} = "
            f"{state['vi'][s]:.2f}; đầu ngày chung {state['vi_dau_ngay']['chung']:.2f} / ví {s} "
            f"{state['vi_dau_ngay'][s]:.2f}; lỗ ngày chung {c['lo_ngay_chung_cu']:+.2f} → {state['lo_ngay']:+.2f}, "
            f"lỗ ngày ví {s} {c['pnl_hom_nay']:+.2f}; lệnh mở chuyển sang ví {s}: {c['lenh_mo_chuyen'] or 'không'}")
    if cvt:
        save(state)
    for x in state.get("vi_the", []):          # 15/12/2026: lệnh SB đang mở (từ trước) → quản lý bằng khớp SB mới
        if x.get("setup") in KHOP_SB_SETUPS and not x.get("khop_sb"):
            x["khop_sb"] = True
            log(f"KHOP_SB: lệnh SB đang mở {x['sym']} chuyển sang logic khớp SB mới (từ nến sau lần kiểm cuối)")
        if x.get("khop_sb") and "mae_pct" not in x:   # 15/12/2026 SBmae: lệnh mở trước bản này
            x.update({"mae_pct": 0.0, "mfe_pct": 0.0, "t_mae": None, "t_mfe": None,
                      "mae_tu": f"khoi_dong {gio_vn_str(bay_gio())} (từ nến sau lần kiểm cuối)"})
            x.setdefault("sb_price_src", "")
            log(f"SBmae: lệnh SB đang mở {x['sym']} – MAE/MFE bắt đầu tính từ lúc khởi động lại (chưa có lịch sử trước)")
        if x.get("khop_sb"):                       # 15/12/2026 SBR: R của lệnh mở trước bản này
            rr = bo_sung_rui_ro_sb(x, f"khoi_dong {gio_vn_str(bay_gio())}: tính từ sl0 + notional trong state.json")
            for k in ("vol_ratio_usd", "vol_ratio_15m_usd"):
                x.setdefault(k, "")
            if rr is not None:
                log(f"SBR: lệnh SB đang mở {x['sym']} – rui_ro_usd {rr:.2f}$ tính lại từ sl0 {x['sl_ban_dau']:.6g} + "
                    f"notional {x['notional_ban_dau']:.2f} trong state.json; vol USD không có (mở trước bản này)")
    try:                                       # 15/12/2026 SBb1: ghi bù sb_dong_lenh.csv từ trades.csv
        moc_gb = limits.get("sb_ghi_bu_tu") or SB_GHI_BU_TU
        gb = ghi_bu_sb_dong_lenh(moc_gb)
        for r in gb:
            log(f"GHI_BU_SB id {r['id']} {r['sym']} {r['ly_do']} pnl {r['pnl_usd']}$ rủi ro {r['rui_ro_usd'] or '?'}$ "
                f"R {r['pnl_R'] or '?'} (dòng MO id {r['id_mo'] or '?'}; loi={r['loi']})")
        log(f"GHI_BU_SB: đối chiếu trades.csv (DONG SB từ {moc_gb}) với sb_dong_lenh.csv theo id → ghi bù {len(gb)} dòng")
    except Exception as e:
        log(f"LOI ghi bù sb_dong_lenh: {e!r} {traceback.format_exc().splitlines()[-1]}")
    vi = state.get("vi", {})
    log(f"KHOI_DONG paper vốn chung={'BỎ(0)' if state.get('bo_vi_chung') else format(state['von'], '.2f')} ví DK={vi.get('DK', 0):.2f} ví DKN={vi.get('DKN', 0):.2f} "
        + "".join(f"ví {s}={vi[s]:.2f} " for s in sorted(VI_THEM))
        + f"tổng={sum(vi.values()) if vi else state['von']:.2f} vị thế={len(state['vi_the'])} "
        f"({'1 vòng' if once else f'lặp {giay}s'}) | giờ SERVER {getattr(data, 'NGUON', 'Binance')}, máy lệch {data.lech_ms() / 1000:+.1f}s"
        + (f" | đã quy đổi state cũ −{doi / 1000:.1f}s" if doi else ""))
    return state


def vong_lap(state, once, giay):
    while True:
        t = time.time()
        try:
            mot_vong(state, ep_xet=once)
        except Exception as e:
            log(f"LOI vòng lặp: {e!r} {traceback.format_exc().splitlines()[-1]}")
            save(state)
        if once:
            break
        time.sleep(max(5, giay - (time.time() - t)))


if __name__ == "__main__":
    main()
