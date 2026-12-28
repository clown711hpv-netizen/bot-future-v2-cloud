# -*- coding: utf-8 -*-
"""indicators.py – chỉ báo thuần Python (list float). Mọi hàm NHÂN QUẢ: giá trị ở vị trí i
chỉ dùng dữ liệu tới i. Swing/fractal chỉ được dùng sau khi đã đủ nến bên phải để xác nhận.

I1/I2 EMA 34/89 + giao cắt · I4 VuManChu Cipher B WaveTrend + phân kỳ · I9 đỉnh/đáy swing
· I10 râu nến · RSI, ATR (bổ trợ).
"""
import math

NAN = float("nan")


def ema(xs, n):
    """EMA kiểu Pine ta.ema: alpha = 2/(n+1), khởi đầu = giá trị đầu tiên không NaN."""
    a = 2.0 / (n + 1)
    out, s = [], None
    for x in xs:
        if x is None or (isinstance(x, float) and math.isnan(x)):
            out.append(NAN if s is None else s)
            continue
        s = x if s is None else a * x + (1 - a) * s
        out.append(s)
    return out


def sma(xs, n):
    out, tong, q = [], 0.0, []
    for x in xs:
        q.append(x)
        tong += x
        if len(q) > n:
            tong -= q.pop(0)
        out.append(tong / n if len(q) == n else NAN)
    return out


def rma(xs, n):
    """Wilder RMA (dùng cho RSI/ATR), khởi đầu bằng SMA n giá trị đầu."""
    out, s = [], None
    for i, x in enumerate(xs):
        if s is None:
            if i + 1 < n:
                out.append(NAN)
                continue
            s = sum(xs[i + 1 - n:i + 1]) / n
        else:
            s = (s * (n - 1) + x) / n
        out.append(s)
    return out


def rsi(close, n=14):
    up = [0.0] + [max(close[i] - close[i - 1], 0.0) for i in range(1, len(close))]
    dn = [0.0] + [max(close[i - 1] - close[i], 0.0) for i in range(1, len(close))]
    ru, rd = rma(up, n), rma(dn, n)
    out = []
    for u, d in zip(ru, rd):
        if math.isnan(u):
            out.append(NAN)
        elif d == 0:
            out.append(100.0 if u > 0 else 50.0)
        else:
            out.append(100 - 100 / (1 + u / d))
    return out


def atr(high, low, close, n=14):
    tr = [high[0] - low[0]] + [max(high[i] - low[i], abs(high[i] - close[i - 1]), abs(low[i] - close[i - 1]))
                               for i in range(1, len(close))]
    return rma(tr, n)


def giao_cat(nhanh, cham):
    """+1 khi nhanh cắt LÊN chậm tại i, −1 khi cắt XUỐNG, 0 còn lại (I2)."""
    out = [0]
    for i in range(1, len(nhanh)):
        if nhanh[i - 1] <= cham[i - 1] and nhanh[i] > cham[i]:
            out.append(1)
        elif nhanh[i - 1] >= cham[i - 1] and nhanh[i] < cham[i]:
            out.append(-1)
        else:
            out.append(0)
    return out


# ------------------------------------------------------------------ I4 WaveTrend (Cipher B)
def wavetrend(high, low, close, n1=9, n2=12, ma_len=3):
    """Cipher B: ap = hlc3; esa = EMA(ap,n1); de = EMA(|ap−esa|,n1); ci = (ap−esa)/(0.015·de);
    wt1 = EMA(ci,n2); wt2 = SMA(wt1,ma_len). Tham số mặc định tài liệu I4: 9, 12, hlc3, 3."""
    ap = [(h + l + c) / 3 for h, l, c in zip(high, low, close)]
    esa = ema(ap, n1)
    de = ema([abs(a - e) for a, e in zip(ap, esa)], n1)
    ci = [(a - e) / (0.015 * d) if d > 0 else 0.0 for a, e, d in zip(ap, esa, de)]
    wt1 = ema(ci, n2)
    wt2 = sma(wt1, ma_len)
    return wt1, wt2


def phan_ky_wt(wt, high, low, muc_dinh=45.0, muc_day=-65.0):
    """Phân kỳ kiểu Cipher B trên đường wt (fractal 5 nến). Kết quả ghi tại nến PHÁT HIỆN i
    (đỉnh/đáy fractal nằm ở i−2, đã có 2 nến bên phải → nhân quả).
    - GIẢM (bear): đỉnh fractal wt ≥ muc_dinh; giá high đỉnh sau > đỉnh trước, wt đỉnh sau < đỉnh trước.
    - TĂNG (bull): đáy fractal wt ≤ muc_day; giá low đáy sau < đáy trước, wt đáy sau > đáy trước.
    Trả (giam, tang): list, mỗi phần tử None hoặc dict {wt, gia, vi_tri_dinh}."""
    n = len(wt)
    giam, tang = [None] * n, [None] * n
    truoc_d, truoc_t = None, None
    for i in range(4, n):
        a, b, c, d, e = wt[i - 4], wt[i - 3], wt[i - 2], wt[i - 1], wt[i]
        if any(math.isnan(x) for x in (a, b, c, d, e)):
            continue
        if a < c and b < c and c > d and c > e and c >= muc_dinh:
            if truoc_d is not None and high[i - 2] > truoc_d[1] and c < truoc_d[0]:
                giam[i] = {"wt": c, "gia": high[i - 2], "vi_tri": i - 2}
            truoc_d = (c, high[i - 2])
        if a > c and b > c and c < d and c < e and c <= muc_day:
            if truoc_t is not None and low[i - 2] < truoc_t[1] and c > truoc_t[0]:
                tang[i] = {"wt": c, "gia": low[i - 2], "vi_tri": i - 2}
            truoc_t = (c, low[i - 2])
    return giam, tang


# ------------------------------------------------------------------ I9 swing
def swing(high, low, n=3):
    """Đỉnh swing tại p: high[p] > n nến trái và ≥ n nến phải (đáy tương tự).
    CHỈ dùng p khi đã có nến p+n (xác nhận ở p+n)."""
    L = len(high)
    sh, sl = [False] * L, [False] * L
    for p in range(n, L - n):
        h, l = high[p], low[p]
        if all(h > high[p - k] for k in range(1, n + 1)) and all(h >= high[p + k] for k in range(1, n + 1)):
            sh[p] = True
        if all(l < low[p - k] for k in range(1, n + 1)) and all(l <= low[p + k] for k in range(1, n + 1)):
            sl[p] = True
    return sh, sl


def tim_2_dinh(high, low, close, vol, sh, pos, n=3, sai_so=0.01, giam_min=0.02, nhin_lai=48, so_nen_vol=3):
    """S8: mô hình 2 đỉnh ở nến pos. Đỉnh 1 = swing high đã xác nhận gần nhất (p1+n ≤ pos);
    giữa 2 đỉnh có nhịp giảm ≥ giam_min; chưa có nến nào vượt đỉnh 1 quá sai_so;
    nến pos có high ≈ đỉnh 1 (±sai_so) và đóng cửa dưới đỉnh 1 (chưa phá). Trả dict/None.
    Ghi kèm sai số thực, mức giảm thực, tỷ lệ volume đỉnh 2/đỉnh 1 (S9/C19), số đỉnh."""
    lo = max(0, pos - nhin_lai)
    ung = [p for p in range(pos - n, lo - 1, -1) if sh[p]]
    if not ung:
        return None
    p1 = ung[0]
    if p1 >= pos - 1:
        return None
    d1 = high[p1]
    giua_low = min(low[p1 + 1:pos])
    giua_high = max(high[p1 + 1:pos])
    giam = (d1 - giua_low) / d1
    if giam < giam_min or giua_high > d1 * (1 + sai_so):
        return None
    lech = (high[pos] - d1) / d1
    if not (-sai_so <= lech <= sai_so) or close[pos] >= d1:
        return None
    v2 = sum(vol[max(0, pos - so_nen_vol + 1):pos + 1]) / min(so_nen_vol, pos + 1)
    v1 = sum(vol[max(0, p1 - so_nen_vol + 1):p1 + 1]) / min(so_nen_vol, p1 + 1)
    so_dinh = 2 + sum(1 for p in ung[1:] if abs(high[p] - d1) / d1 <= sai_so)
    return {"p1": p1, "dinh1": d1, "dinh2": high[pos], "dinh_max": max(d1, high[pos]),
            "day_giua": giua_low, "giam": giam, "lech": abs(lech), "ty_le_vol": v2 / v1 if v1 > 0 else 9.9,
            "so_dinh": so_dinh}


def tim_2_day(high, low, close, sl, pos, n=3, sai_so=0.01, tang_min=0.02, nhin_lai=72):
    """L1/L2: đang tăng (đáy trước thấp hơn hẳn đáy 1), nhịp tăng sau đáy 1 ≥ tang_min,
    chưa thủng đáy 1, nến pos về test đáy 1 (low ≈ đáy 1) và đóng trên đáy. 'lan_test' cho C20."""
    lo = max(0, pos - nhin_lai)
    ung = [p for p in range(pos - n, lo - 1, -1) if sl[p]]
    if len(ung) < 2:
        return None
    p1 = ung[0]
    if p1 >= pos - 1:
        return None
    d1 = low[p1]
    if not any(low[p] < d1 * (1 - sai_so) for p in ung[1:]):
        return None
    giua_high = max(high[p1 + 1:pos])
    giua_low = min(low[p1 + 1:pos])
    tang = (giua_high - d1) / d1
    if tang < tang_min or giua_low < d1 * (1 - sai_so):
        return None
    lech = (low[pos] - d1) / d1
    if not (-sai_so <= lech <= sai_so) or close[pos] <= d1:
        return None
    cung = 0
    for p in ung[1:]:
        if abs(low[p] - d1) / d1 <= sai_so:
            cung += 1
        else:
            break
    return {"p1": p1, "day1": d1, "day_min": min(d1, low[pos]), "tang": tang, "lech": abs(lech),
            "lan_test": 2 + cung}


# ------------------------------------------------------------------ I10 râu nến
def rau(o, h, l, c):
    """Trả (tỷ lệ râu trên, tỷ lệ râu dưới) so với biên độ nến (0..1)."""
    bien = h - l
    if bien <= 0:
        return 0.0, 0.0
    return (h - max(o, c)) / bien, (min(o, c) - l) / bien


def kc_pct(gia, moc):
    """Khoảng cách % (gia − moc)/moc (I3)."""
    return (gia - moc) / moc if moc else 0.0
