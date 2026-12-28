# -*- coding: utf-8 -*-
"""engine.py – quản lý vị thế giấy, DÙNG CHUNG cho backtest và trader (cùng 1 logic khớp lệnh).

Quy ước bi quan: trong cùng 1 nến nếu chạm cả SL và TP → tính SL trước; dời SL hoà vốn/khoá lãi chỉ
có hiệu lực từ nến SAU; lệnh stop khớp tệ hơn giá stop (stop_extra) + trượt giá; mở cửa vượt SL → khớp
ở giá mở cửa; thanh lý khi giá chạy ngược ≥ 1/đòn bẩy − liq_buffer → mất trọn ký quỹ.
"""


def phi(limits):
    return limits["fee_pct_per_side"] / 100.0


def truot(limits, top20):
    return (limits["slip_pct_top20"] if top20 else limits["slip_pct_other"]) / 100.0


def mo_vi_the(sym, setup, side, gia, sl, p, von, limits, top20, t_ms, ly_do=""):
    """Mở vị thế tại giá thị trường `gia` (đã là giá sống). Trả dict hoặc None nếu SL không hợp lệ/vi phạm R5."""
    margin_pct, lev = p["size"]
    margin_pct = min(max(margin_pct, limits["margin_pct_min"] / 100), limits["margin_pct_max"] / 100)
    lev = min(lev, limits["lev_max"])
    if margin_pct * lev * 100 > limits["max_notional_pct_equity"] + 1e-9:
        lev = int(limits["max_notional_pct_equity"] / (margin_pct * 100))
    s = truot(limits, top20)
    entry = gia * (1 + side * s)
    kc = side * (1 - sl / entry)             # khoảng SL (dương nếu SL nằm đúng phía)
    if kc <= 0:
        return None                          # giá đã vượt SL
    if kc > limits["max_loss_pct_margin"] / 100.0 / lev and not p.get("bo_r5"):
        return None                          # R5
    margin = von * margin_pct
    notional = margin * lev
    if p.get("rui_ro_vi"):                   # 15/12/2026 SBb1: cỡ lệnh theo rủi ro % ví (CHỈ setup có khoá này – SB)
        cl = sb_co_lenh(gia, sl, side, p, von, limits, top20)
        if cl.get("bo"):
            return None
        margin, lev, notional = cl["margin"], cl["lev"], cl["notional"]
    # 10/12/2026 (L6Btp): TP/BE/lock theo bội số R = khoảng SL thật (kc, tính từ giá vào đã trượt).
    # CHỈ khi params có 'tp_R' / 'be_R' / 'lock_R' > 0 → setup khác không đổi hành vi.
    tp_pct = p["tp_R"] * kc if p.get("tp_R") else p["tp"]
    be = p["be_R"] * kc if p.get("be_R") else p.get("be", 0.0)
    lock = p["lock_R"] * kc if p.get("lock_R") else p.get("lock", 0.0)
    tp = entry * (1 + side * tp_pct)
    return {"sym": sym, "setup": setup, "side": side, "entry": entry, "sl": sl, "sl0": sl, "tp": tp,
            "margin": margin, "lev": lev, "notional": notional, "t_open": t_ms,
            "deadline": t_ms + int(p["hold_h"] * 3_600_000), "be": be, "be_sl": p.get("be_sl"), "lock": lock,
            "fav": 0.0, "funding": 0.0, "slip": s, "top20": top20, "ly_do": ly_do,
            "liq": entry * (1 - side * (1.0 / lev - limits["liq_buffer_pct"] / 100.0)), "sl_kind": "SL",
            **_khoa_chot_tung_phan(entry, side, p)}


def sb_chi_phi_sl(kc, side, limits):
    """15/12/2026 SBb1: tỷ lệ lỗ / notional khi dính SL ở khoảng kc (tính từ giá vào ĐÃ trượt), gồm trượt SL SB
    (sb_truot_stop, 0,3%) + phí 2 chiều (phí ra tính trên giá ra). g = giá ra / giá vào = (1 − side·kc)(1 − side·x);
    lỗ = −side·(g − 1) + phí·(1 + g). Short: (1+kc)(1+x)(1+f) − 1 + f ≈ kc + 0,3% + 0,1%.
    Trượt lúc vào đã nằm trong giá vào (entry = giá sống × (1 + side·trượt coin)) → không cộng lần hai."""
    x, f = sb_truot_stop(limits), phi(limits)
    g = (1 - side * kc) * (1 - side * x)
    return -side * (g - 1) + f * (1 + g)


def sb_co_lenh(gia, sl, side, p, von, limits, top20):
    """15/12/2026 SBb1 (Tuấn Anh) – cỡ lệnh SB theo rủi ro, thay ký quỹ 20% cố định:
      rui_ro = p['rui_ro_vi'] (0,01) × vốn ví lúc vào;  notional = rui_ro / L,  L = sb_chi_phi_sl(kc) (khoảng SL + trượt
      SL 0,3% + phí 2×0,05%) → dính SL đúng giá SL thì lỗ = rui_ro (chưa gồm funding; gap qua SL lỗ hơn).
      Đòn bẩy = min(p['size'][1], limits lev_max) = 6; ký quỹ = notional / đòn bẩy.
      Trần: notional ≤ đòn bẩy × vốn ví (6 × ví, tức ký quỹ ≤ cả ví) – SL rất gần thì cắt notional (lỗ < 1%).
      Bỏ lệnh: SL sai phía (kc ≤ 0) hoặc kc > p['sl_max_pct'] (0,06).
    Trả dict {entry, kc, L, rui_ro, notional, margin, lev, tran, bi_tran, bo}; 'bo' = lý do bỏ (chuỗi) hoặc ''."""
    s = truot(limits, top20)
    entry = gia * (1 + side * s)
    kc = side * (1 - sl / entry)
    out = {"entry": entry, "kc": kc, "bo": ""}
    if kc <= 0:
        out["bo"] = "giá đã vượt SL"
        return out
    smax = p.get("sl_max_pct")
    if smax and kc > smax + 1e-12:
        out["bo"] = f"SL cách giá vào {kc * 100:.2f}% > {smax * 100:.1f}% (sl_max_pct)"
        return out
    L = sb_chi_phi_sl(kc, side, limits)
    lev = min(p["size"][1], limits["lev_max"])
    rui_ro = p["rui_ro_vi"] * von
    notional = rui_ro / L
    tran = lev * von
    bi_tran = notional > tran + 1e-9
    if bi_tran:
        notional = tran
    out.update({"L": L, "rui_ro": rui_ro, "notional": notional, "lev": lev, "margin": notional / lev,
                "tran": tran, "bi_tran": bi_tran})
    return out


def _khoa_chot_tung_phan(entry, side, p):
    """Chốt từng phần (SB2): CHỈ khi params có 'tp1' > 0 → setup cũ không đổi hành vi.
    tp1: mức lãi chốt phần 1; tp1_frac: tỷ lệ chốt; sau đó SL phần còn lại về hoà vốn,
    trail15 > 0: SL đuổi trên đỉnh nến M15 gần nhất đã đóng + trail15."""
    if not p.get("tp1"):
        return {}
    return {"tp1": entry * (1 + side * p["tp1"]), "tp1_frac": p.get("tp1_frac", 0.5), "tp1_xong": False,
            "realized": 0.0, "trail15": p.get("trail15", 0.0), "m15_t": None, "m15_h": None, "m15_l": None}


def buoc(pos, o, h, l, c, limits, mo_cua_moi=True, t=None):
    """Xử lý 1 nến (o,h,l,c) cho vị thế. Trả (giá thoát, lý do) hoặc None. Cập nhật BE/lock sau nến.
    mo_cua_moi=False: nến đầu tiên (đã vào lệnh ở giá mở) → bỏ kiểm khoảng trống mở cửa."""
    side = pos["side"]
    xs = limits["stop_extra_pct"] / 100.0
    s = pos["slip"]
    xau = h if side < 0 else l                # cực trị bất lợi
    tot = l if side < 0 else h                # cực trị có lợi
    vuot = (lambda px, muc: px >= muc) if side < 0 else (lambda px, muc: px <= muc)
    # 0) SL đuổi theo đỉnh/đáy nến M15 vừa đóng (chỉ khi đã chốt phần 1 và có t = open_ms nến)
    if "tp1" in pos and t is not None:
        b = t // 900_000
        if pos["m15_t"] is not None and b != pos["m15_t"] and pos["tp1_xong"] and pos["trail15"] > 0:
            muc = pos["m15_h"] * (1 + pos["trail15"]) if side < 0 else pos["m15_l"] * (1 - pos["trail15"])
            if (side < 0 and muc < pos["sl"]) or (side > 0 and muc > pos["sl"]):
                pos["sl"], pos["sl_kind"] = muc, "TRAIL"
        if b != pos["m15_t"]:
            pos["m15_t"], pos["m15_h"], pos["m15_l"] = b, h, l
        else:
            pos["m15_h"], pos["m15_l"] = max(pos["m15_h"], h), min(pos["m15_l"], l)
    # 1) khoảng trống lúc mở cửa
    if mo_cua_moi:
        if vuot(o, pos["liq"]):
            return pos["liq"], "LIQ"
        if vuot(o, pos["sl"]):
            return o * (1 - side * (xs + s)), pos["sl_kind"]
    # 2) SL chạm trong nến (SL luôn gần hơn thanh lý; nếu SL xa hơn thanh lý → thanh lý trước)
    sl_xa_hon_liq = vuot(pos["sl"], pos["liq"])
    if vuot(xau, pos["liq"]) and sl_xa_hon_liq:
        return pos["liq"], "LIQ"
    if vuot(xau, pos["sl"]):
        return pos["sl"] * (1 - side * (xs + s)), pos["sl_kind"]
    # 2b) chốt phần 1 (lệnh giới hạn tại tp1) – giảm khối lượng, phần còn lại chạy tiếp
    if "tp1" in pos and not pos["tp1_xong"] and ((side < 0 and tot <= pos["tp1"]) or (side > 0 and tot >= pos["tp1"])):
        k = pos["tp1_frac"]
        n1 = pos["notional"] * k
        ret = side * (pos["tp1"] - pos["entry"]) / pos["entry"]
        pos["realized"] += n1 * ret - phi(limits) * n1 * (1 + pos["tp1"] / pos["entry"])
        pos["notional"] -= n1
        pos["margin"] *= (1 - k)
        pos["tp1_xong"] = True
        pos["fav"] = max(pos["fav"], side * (pos["tp1"] - pos["entry"]) / pos["entry"])
        pos["be"] = min(pos["be"], pos["fav"]) if pos["be"] > 0 else pos["fav"]   # → SL hoà vốn từ nến sau
    # 3) TP (lệnh giới hạn → khớp đúng giá TP)
    if (side < 0 and tot <= pos["tp"]) or (side > 0 and tot >= pos["tp"]):
        return pos["tp"], "TP"
    # 4) cập nhật dời SL cho các nến sau (R7, R8)
    lai_max = (pos["entry"] - tot) / pos["entry"] if side < 0 else (tot - pos["entry"]) / pos["entry"]
    pos["fav"] = max(pos["fav"], lai_max)
    f2 = 2 * phi(limits) + 2 * pos["slip"] + xs     # hoà vốn THẬT sau phí + trượt + stop khớp tệ
    if pos["lock"] > 0 and pos["fav"] >= pos["lock"]:
        muc = pos["entry"] * (1 + side * 0.7 * pos["fav"])   # khoá 70% lãi
        if (side < 0 and muc < pos["sl"]) or (side > 0 and muc > pos["sl"]):
            pos["sl"], pos["sl_kind"] = muc, "LOCK"
    if pos["be"] > 0 and pos["fav"] >= pos["be"]:
        muc = pos["entry"] * (1 + side * f2)     # hoà vốn sau phí (long: trên giá vào, short: dưới)
        if pos.get("be_sl") is not None:         # Tuấn Anh 30/11: dời SL về cách giá vào be_sl (phía lỗ)
            # 15/12/2026 SBb1: quy ước dấu – be_sl > 0 = phía LỖ (short: trên giá vào), be_sl < 0 = phía LÃI
            # (short: entry × (1 − |be_sl|) dưới giá vào; long: entry × (1 + |be_sl|)). SB nay be_sl = −0,005.
            muc = pos["entry"] * (1 - side * pos["be_sl"])
        if (side < 0 and muc < pos["sl"]) or (side > 0 and muc > pos["sl"]):
            pos["sl"], pos["sl_kind"] = muc, "BE"
    return None


# --------------------------------------------------------------------------- 15/12/2026 SBkhop (CHỈ setup SB)
M1 = 60_000


def sb_truot_stop(limits):
    """Trượt khi dính SL của SB = limits['sb_stop_truot_pct'] (đơn vị %, 15/12/2026 Tuấn Anh: 0,3 → SL×1,003 với
    short) / 100; thiếu khoá → stop_extra_pct. KHÔNG cộng thêm trượt top20/coin khác như buoc() của setup khác."""
    return limits.get("sb_stop_truot_pct", limits["stop_extra_pct"]) / 100.0


def sb_mae_mfe(pos, px, t):
    """15/12/2026 SBmae: cập nhật biên độ bất lợi (MAE) / có lợi (MFE) lớn nhất từ giá vào theo chiều lệnh (%,
    số dương) với giá px ở thời điểm t (ms). Chỉ gọi với giá SAU giờ vào; giá khớp thoát thay cho giá kích hoạt."""
    if px is None or not pos.get("entry"):
        return
    side, e = pos["side"], pos["entry"]
    pos.setdefault("mae_pct", 0.0)
    pos.setdefault("mfe_pct", 0.0)
    co_loi = side * (px - e) / e * 100.0
    if -co_loi > pos["mae_pct"] + 1e-12:
        pos["mae_pct"], pos["t_mae"] = -co_loi, t
    if co_loi > pos["mfe_pct"] + 1e-12:
        pos["mfe_pct"], pos["t_mfe"] = co_loi, t


def _sb_doi_sl(pos, tot, limits):
    """Sau 1 nến ĐÃ ĐÓNG: cập nhật lãi lớn nhất + dời SL (lock/BE) – cùng công thức bước 4 của buoc();
    SL mới chỉ dùng từ nến SAU (vì nến này đã xét xong với SL cũ)."""
    side = pos["side"]
    xs = limits["stop_extra_pct"] / 100.0
    lai_max = (pos["entry"] - tot) / pos["entry"] if side < 0 else (tot - pos["entry"]) / pos["entry"]
    pos["fav"] = max(pos["fav"], lai_max)
    f2 = 2 * phi(limits) + 2 * pos["slip"] + xs
    if pos["lock"] > 0 and pos["fav"] >= pos["lock"]:
        muc = pos["entry"] * (1 + side * 0.7 * pos["fav"])
        if (side < 0 and muc < pos["sl"]) or (side > 0 and muc > pos["sl"]):
            pos["sl"], pos["sl_kind"] = muc, "LOCK"
    if pos["be"] > 0 and pos["fav"] >= pos["be"]:
        muc = pos["entry"] * (1 + side * f2)
        if pos.get("be_sl") is not None:         # 15/12/2026 SBb1: be_sl < 0 = phía lãi (xem buoc())
            muc = pos["entry"] * (1 - side * pos["be_sl"])
        if (side < 0 and muc < pos["sl"]) or (side > 0 and muc > pos["sl"]):
            pos["sl"], pos["sl_kind"] = muc, "BE"


def sb_buoc(pos, b, limits, dong=True, t_vao=None, lay_ticks=None):
    """Khớp SL/TP của SB trên 1 nến 1m b=[open_ms,o,h,l,c] (Tuấn Anh 15/12/2026).
    - t_vao: nến chứa giờ vào → CHỈ xét giá SAU t_vao: dùng giao dịch từng lệnh lay_ticks(t_vao, hết nến);
      không có dữ liệu chi tiết → bỏ high/low nến đó, chỉ dùng giá đóng (khi nến đã đóng).
    - SL đang hiệu lực (SL cũ) xét trước; dời SL (BE/lock) chỉ sau khi nến ĐÃ ĐÓNG → hiệu lực từ nến sau.
    - Mở cửa đã vượt SL (gap) → khớp giá mở ± trượt SB; chạm SL trong nến → khớp SL ± trượt SB
      (limits sb_stop_truot_pct, 0,3% từ 15/12/2026 SBmae).
    - Chạm cả SL lẫn TP trong nến: có giao dịch từng lệnh thì theo thứ tự thật, không có → SL (giả định xấu).
    - TP = lệnh giới hạn → khớp đúng giá TP.
    - dong=False (nến đang chạy): chỉ kiểm SL/TP theo high/low tới lúc này, không dời SL.
    15/12/2026 SBmae: khi thoát ghi pos['sb_price_src'] (nguồn giá khớp, vd SL_cham_nen1m_da_dong,
    SL_cham_nen1m_dang_chay, SL_gap_gia_mo, TP_gia_TP, TP_theo_aggTrades_ca_hai, BE_..., SL_gia_dinh_SL_ca_hai).
    MAE/MFE (sb_mae_mfe) chỉ từ giá đã xét SAU giờ vào: nến vào lệnh → giao dịch sau giờ vào (không có → chỉ giá
    đóng); nến đã đóng không thoát → H/L; nến thoát → giá mở (+ giao dịch trước lúc thoát nếu có) + GIÁ KHỚP THOÁT
    (không dùng đỉnh/đáy vượt quá giá khớp); nến đang chạy không thoát → chưa cập nhật (cập nhật khi nến đóng).
    15/12/2026 SBR: khi thoát ghi thêm pos['sb_agg'] = 'agg' (MAE/MFE nến thoát đã theo giao dịch từng lệnh trước lúc
    khớp) / 'khong_can_agg' (gap: khớp ở giá mở = giao dịch đầu nến) / None (CHƯA có chi tiết → trader tải aggTrades
    SAU KHI ĐÃ ĐÓNG lệnh, gọi sb_mae_mfe_nen_thoat; lỗi → 'khong_agg') và pos['sb_nen_thoat'] = {tu, den, kieu, muc}.
    KHÔNG đổi giá khớp / lý do thoát.
    Trả (giá thoát, lý do) hoặc None."""
    side = pos["side"]
    xs = sb_truot_stop(limits)
    sl, tp, liq = pos["sl"], pos["tp"], pos["liq"]
    kind = pos["sl_kind"]
    vuot = (lambda px, muc: px >= muc) if side < 0 else (lambda px, muc: px <= muc)
    cham_tp = (lambda px: px <= tp) if side < 0 else (lambda px: px >= tp)
    sl_xa_hon_liq = vuot(sl, liq)
    nhan = "nen1m_da_dong" if dong else "nen1m_dang_chay"

    def thoat(gia, ly_do, src, t, agg=None, nen=None):
        pos["sb_price_src"] = src
        pos["sb_agg"] = agg                      # 15/12/2026 SBR: None = cần tải aggTrades nến thoát sau khi đóng
        pos["sb_nen_thoat"] = nen
        sb_mae_mfe(pos, gia, t)                  # giá khớp thoát thay cho giá kích hoạt (không vượt quá giá khớp)
        return gia, ly_do

    def nen_thoat(tu, kieu, muc):
        return {"tu": int(tu), "den": int(t0 + M1), "kieu": kieu, "muc": muc}

    def theo_ticks(ticks, duoi, tu=None):
        agg = "agg" if tu is None else None      # tu != None: 'ticks' chỉ là giá đóng nến vào → tải chi tiết sau
        for tt, px in ticks:
            if sl_xa_hon_liq and vuot(px, liq):
                return thoat(liq, "LIQ", "LIQ_" + duoi, tt, agg, None if agg else nen_thoat(tu, "LIQ", liq))
            if vuot(px, sl):
                return thoat(sl * (1 - side * xs), kind, f"{kind}_{duoi}", tt, agg,
                             None if agg else nen_thoat(tu, "SL", sl))
            if cham_tp(px):
                return thoat(tp, "TP", "TP_" + duoi, tt, agg, None if agg else nen_thoat(tu, "TP", tp))
            sb_mae_mfe(pos, px, tt)
        return None

    t0, o, h, l, c = b[0], b[1], b[2], b[3], b[4]
    if t_vao is not None and t0 <= t_vao < t0 + M1:          # nến chứa lúc vào lệnh
        ticks = None
        if lay_ticks:
            try:
                ticks = lay_ticks(t_vao, t0 + M1)
            except Exception:
                ticks = None
        if ticks is None:                                     # không có dữ liệu chi tiết
            pos["sb_nen_vao"] = "khong_chi_tiet"
            if not dong:
                return None
            ticks = [(t0 + M1 - 1, c)]                        # chỉ giá đóng (bỏ high/low cả nến)
            duoi = "gia_dong_nen_vao"
        else:
            pos["sb_nen_vao"] = f"{len(ticks)} giao dịch sau giờ vào"
            duoi = "theo_aggTrades_nen_vao"
        r = theo_ticks(ticks, duoi, t_vao if duoi == "gia_dong_nen_vao" else None)
        if r:
            return r
        if dong and ticks:
            gia = [px for _, px in ticks]
            _sb_doi_sl(pos, min(gia) if side < 0 else max(gia), limits)
        return None
    # nến thường
    if vuot(o, liq):
        return thoat(liq, "LIQ", "LIQ_gap_gia_mo", t0, "khong_can_agg")
    if vuot(o, sl):
        return thoat(o * (1 - side * xs), kind, f"{kind}_gap_gia_mo", t0, "khong_can_agg")
    xau = h if side < 0 else l
    tot = l if side < 0 else h
    a_sl, a_tp = vuot(xau, sl), cham_tp(tot)
    if a_sl and a_tp:
        ticks = None
        if lay_ticks:
            try:
                ticks = lay_ticks(t0, t0 + M1)
            except Exception:
                ticks = None
        if ticks:
            sb_mae_mfe(pos, o, t0)
        r = theo_ticks(ticks, "theo_aggTrades_ca_hai") if ticks else None
        if r:
            pos["sb_ca_hai"] = "theo_giao_dich"
            return r
        pos["sb_ca_hai"] = "gia_dinh_SL"
    if a_sl:
        sb_mae_mfe(pos, o, t0)
        if sl_xa_hon_liq and vuot(xau, liq):
            return thoat(liq, "LIQ", "LIQ_cham_" + nhan, t0, None, nen_thoat(t0, "LIQ", liq))
        return thoat(sl * (1 - side * xs), kind, f"{kind}_gia_dinh_SL_ca_hai" if a_tp else f"{kind}_cham_{nhan}", t0,
                     None, nen_thoat(t0, "SL", sl))
    if a_tp:
        sb_mae_mfe(pos, o, t0)
        return thoat(tp, "TP", "TP_gia_TP", t0, None, nen_thoat(t0, "TP", tp))
    if dong:
        sb_mae_mfe(pos, xau, t0)
        sb_mae_mfe(pos, tot, t0)
        _sb_doi_sl(pos, tot, limits)
    return None


def sb_mae_mfe_nen_thoat(pos, ticks):
    """15/12/2026 SBR – gọi SAU KHI đã đóng lệnh SB: cập nhật MAE/MFE bằng giao dịch từng lệnh (aggTrades) của nến
    thoát TRƯỚC thời điểm khớp. pos['sb_nen_thoat'] = {tu, den, kieu ('SL'|'LIQ'|'TP'|'thi_truong'), muc}.
    - SL/LIQ/TP: duyệt giao dịch trong [tu, den) tới giao dịch ĐẦU TIÊN chạm mức (= lúc khớp); chỉ áp các giá trước
      đó. Không thấy điểm chạm (dữ liệu thiếu/lệch) → KHÔNG áp gì, 'khong_agg'.
    - thi_truong (TIME/G5/C11 ở giá sống): áp mọi giao dịch trong [tu, den) (đều trước lúc đóng).
    ticks None (không tải được) → 'khong_agg'. Giá khớp / pnl KHÔNG đổi. Trả & ghi pos['sb_agg']."""
    nt = pos.get("sb_nen_thoat")
    if pos.get("sb_agg"):
        return pos["sb_agg"]
    if not nt or ticks is None:
        pos["sb_agg"] = "khong_agg"
        return "khong_agg"
    side, kieu, muc = pos["side"], nt.get("kieu"), nt.get("muc")
    vuot = (lambda px: px >= muc) if side < 0 else (lambda px: px <= muc)
    cham_tp = (lambda px: px <= muc) if side < 0 else (lambda px: px >= muc)
    cho = []
    thay = kieu == "thi_truong"
    for tt, px in ticks:
        if tt < nt["tu"]:
            continue
        if tt >= nt["den"]:
            break
        if kieu in ("SL", "LIQ") and vuot(px):
            thay = True
            break
        if kieu == "TP" and cham_tp(px):
            thay = True
            break
        cho.append((tt, px))
    if not thay:
        pos["sb_agg"] = "khong_agg"
        pos["sb_agg_ghi_chu"] = "aggTrades không có giao dịch chạm mức khớp → không dùng"
        return "khong_agg"
    for tt, px in cho:
        sb_mae_mfe(pos, px, tt)
    pos["sb_agg"] = "agg"
    pos["sb_agg_ghi_chu"] = f"{len(cho)} giao dịch trước lúc khớp"
    return "agg"


def tra_funding(pos, rate):
    """V6/V7: long trả khi rate dương, short trả khi rate âm. Cộng vào pos['funding'] (USD đã trả)."""
    pos["funding"] += pos["side"] * rate * pos["notional"]


def pnl_usd(pos, gia_thoat, ly_do, limits):
    da_chot = pos.get("realized", 0.0)            # lãi phần đã chốt (chỉ SB2/tp1)
    if ly_do == "LIQ":
        return da_chot - pos["margin"] - phi(limits) * pos["notional"]
    ret = pos["side"] * (gia_thoat - pos["entry"]) / pos["entry"]
    fee = phi(limits) * pos["notional"] * (1 + gia_thoat / pos["entry"])
    return da_chot + pos["notional"] * ret - fee - pos["funding"]


def gia_thi_truong_thoat(pos, gia):
    """Đóng bằng lệnh thị trường (hết giờ, G5, C11): áp trượt giá bất lợi."""
    return gia * (1 - pos["side"] * pos["slip"])
