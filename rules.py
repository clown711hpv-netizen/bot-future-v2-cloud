# -*- coding: utf-8 -*-
"""rules.py – quy tắc giao dịch lấy từ TONG-HOP-KIEN-THUC-FUTURE.md (Phần 2–3).

Mỗi SETUP (SB, S2DINH, SPK, SEMA, SRAU, L2DAY, LPK, LEMA, L6) gồm:
  - hàm dac_trung_<X>(ctx, T): đo đặc trưng tại thời điểm T (ms) = lúc nến tín hiệu vừa ĐÓNG.
    Chỉ kiểm điều kiện cấu trúc lỏng; trả dict (có 'side', 'sl_ref', các số đo) hoặc None.
  - các ngưỡng (params) được kiểm trong chap_nhan(setup, dac_trung, params) → (ok, [mã chặn]).
Backtest và trader dùng CHUNG các hàm này nên tín hiệu thật = tín hiệu kiểm thử.

Bộ lọc chặn (C/G/F) đo trong do_loc(); ngưỡng không có trong tài liệu (mục 11 'T…') được tự đặt
ở BO_LOC_MAC_DINH và ghi rõ là ngưỡng tự đặt. Quy tắc thiếu dữ liệu lịch sử → 'live-only'
(chỉ ghi log 'lẽ ra chặn', KHÔNG chặn – shadow).
"""
import bisect
import math
from array import array

import indicators as I

H = 3_600_000
M15 = 900_000
D = 86_400_000
VN = 7 * H
KHUNG_MS = {"1m": 60_000, "15m": M15, "1h": H, "4h": 4 * H, "1d": D}

# --------------------------------------------------------------------------- danh mục quy tắc
# mã: (mô tả, nguồn, trạng thái)  trạng thái: 'backtest' | 'live-only' | 'thiet-ke' | 'khong-lam'
RULES = {
    "F1": ("Chỉ USDT perpetual Binance", "[TCT 02:00], [NF 06:01]", "backtest"),
    "F2": ("Volume Future 24h ≥ vol_min (80/100 triệu USD, M1) – đo tại thời điểm tín hiệu", "[P1 00:07], [docx SBS]", "backtest"),
    "F3": ("Volume 40–50 triệu → loại (nằm trong F2)", "[P1 00:19]", "backtest"),
    "F5": ("Vốn hoá > 100 triệu USD – KHÔNG có nguồn trong danh sách trắng Binance", "[P2], [docx SBS]", "khong-lam"),
    "F6": ("Ưu tiên coin %24h lớn khi nhiều tín hiệu cùng lúc", "[NF 06:09]", "thiet-ke"),
    "F7": ("D1 đi ngang (biên 7 ngày < f7_min) → bỏ coin (ngưỡng tự đặt T15)", "[NF 05:49]", "backtest"),
    "SB2": ("ShortSáng2: SB (mốc trượt 1h–12h) đủ điều kiện ở giờ tròn → chờ ≤4 nến M15 có râu trên ≥ wick2 biên nến mới vào; SL đỉnh+sl_buf",
            "[docx SBS] + backtest 27/11/2026 (sb2_b2.py)", "backtest"),
    "SB2X": ("SB2: lúc vào kiểm lại bộ lọc chung (G1, C8, C9…) trừ C2 (râu trên là xác nhận) và C6 (đã có SB9)", "SB2", "backtest"),
    "SB2W": ("SB2: hết 4 nến M15 (1 giờ) không có nến râu trên ≥ wick2 → bỏ", "SB2", "backtest"),
    "SB": ("Short buổi sáng: tăng từ 7h, H1 7h-8h(-9h) xanh, xa EMA M15+H1, Future≈Spot, BTC đi chậm, vào 9:15–10:00 (nến đỏ đầu tiên hoặc 10h), SL trên đỉnh", "[docx SBS], [SBS], SB1–SB11", "backtest"),
    "S2DINH": ("Short 2 đỉnh H1: tăng mạnh – giảm – hồi lên đỉnh 2≈đỉnh 1, volume đỉnh 2 nhỏ, SL trên đỉnh", "S8, S9, C19, S10, R1 [2DINH]", "backtest"),
    "SPK": ("Short phân kỳ giảm WaveTrend H1 (wt ≥ mức), chờ hồi (nến xanh) rồi short, kết hợp xa EMA", "S3, S14, S15, S16 [PKV], [5YT]", "backtest"),
    "SEMA": ("Short theo EMA: H1 chạm EMA34 từ dưới nhiều lần không phá, EMA34<EMA89", "S11, S12, C4 [EMA]", "backtest"),
    "SRAU": ("Short nến râu dưới ở trên đỉnh (dụ long) khi giá trên EMA, xác nhận nến đỏ", "S13 [NF]", "backtest"),
    "L2DAY": ("Long 2 đáy H1: đang tăng, về test đáy trước, không long đáy thứ 4", "L1, L2, C20, R2 [2DAY]", "backtest"),
    "LPK": ("Long phân kỳ tăng WaveTrend (wt ≤ mức), giá dưới EMA rồi cắt lên EMA34", "L3 [PKV]", "backtest"),
    "LEMA": ("Long phá EMA không test lại + EMA34 cắt lên EMA89", "L4, I2 [EMA]", "backtest"),
    "L6": ("Long sau đợt sập 6–9h: từ 9h có nến 15m đảo chiều (xanh, đóng trên đỉnh nến trước)", "L6, G3 [SLG]", "backtest"),
    "L5": ("Giá rơi dưới EMA hay bật lên – không có điểm vào cụ thể (trùng LPK)", "[EMA 03:17]", "khong-lam"),
    "L7": ("Đánh ngược đám đông – đo bằng topLongShortPositionRatio (chỉ ~30 ngày lịch sử)", "[SLG 02:16], [EMA 01:43]", "live-only"),
    "C1": ("Short: Future lệch Spot > gap_max → không short (SB7, S5)", "[LSN], [P3], [SBS 01:06]", "backtest"),
    "C2": ("Short: nến râu trên vừa xuất hiện (dụ short) → không short", "[NF 00:54]", "backtest"),
    "C3": ("Long: râu dưới liên tục (dụ long) → không long", "[NF 01:00]", "backtest"),
    "C4": ("Không vào chỉ vì chạm EMA – mọi setup đều cần thêm điều kiện", "[EMA 01:33]", "thiet-ke"),
    "C5": ("Short: coin sập 6–9h → không short (G3)", "[SLG 00:13]", "backtest"),
    "C6": ("Short: BTC đang tăng mạnh → hoãn (SB9)", "[SBS 03:07]", "backtest"),
    "C7": ("BTC sideway → không vào (trừ SB vì SB9 lại cần BTC đi ngang – mâu thuẫn ghi ở README)", "[ảnh KN]", "backtest"),
    "C8": ("BTC sập mạnh → không vào", "[ảnh KN]", "backtest"),
    "C9": ("Không short đuổi / bắt đáy (giá đã chạy xa trong 4 nến)", "[ảnh KN], [2DINH 00:49]", "backtest"),
    "C10": ("BTC quét 2 chiều liên tục → không vào", "[ảnh KN]", "backtest"),
    "C11": ("Thị trường sập rất mạnh → đóng hết lệnh, nằm im hết ngày (R11)", "[ảnh KN]", "backtest"),
    "C12": ("Không đánh ngược xu hướng H4+D1 (tham số bật/tắt theo setup; SB tắt theo lựa chọn A6 của người dùng)", "[ảnh NT], [EMA 00:37]", "backtest"),
    "C13": ("Không FOMO (gộp với C9)", "[ảnh NT]", "backtest"),
    "C14": ("Funding rất âm + gần giờ funding → không mở short", "[rtf], [CF 00:48]", "backtest"),
    "C15": ("Không long để ăn funding (funding rất âm gần giờ trả)", "[rtf]", "backtest"),
    "C16": ("Tối đa 3 lệnh/ngày (limits.json)", "[ảnh NT]", "backtest"),
    "C17": ("Vừa bị cắt lỗ → nghỉ hết ngày VN (limits.json)", "[QLV 01:33]", "backtest"),
    "C18": ("Giá gần EMA → không short (trong ngưỡng ema của từng setup short)", "[5YT 00:14]", "backtest"),
    "C19": ("Volume lớn khi hồi lên đỉnh 2 → bỏ (vol_max S2DINH)", "[2DINH 00:30]", "backtest"),
    "C20": ("Không long đáy thứ 4 (L2DAY lan_test ≤ 3)", "[2DAY 00:31]", "backtest"),
    "G1": ("07:00–09:15 VN: không short (chỉ theo dõi)", "[SBS 00:25]", "backtest"),
    "G2": ("09:15–10:00 VN cửa sổ short buổi sáng", "[SBS 00:51]", "backtest"),
    "G4": ("Funding mỗi 8h 07/15/23 VN (lấy giờ thật từ lịch sử funding)", "[rtf]", "backtest"),
    "G5": ("Short đang lãi + funding rất âm → đóng trước giờ funding", "[rtf]", "backtest"),
    "C21": ("[ĐÃ GỠ 26/11 theo Tuấn Anh] Không mở lệnh sẽ PHẢI TRẢ funding ≥0,05%/mốc khi mốc funding còn ≤60 phút (Tuấn Anh 26/11)", "[rtf], [người dùng]", "live+backtest"),
    "G7": ("[ĐÃ GỠ 26/11 theo Tuấn Anh] Còn ≤10 phút tới mốc funding, lệnh sắp PHẢI TRẢ ≥0,05% mà đang lãi lớn hơn phí đó → chốt trước mốc (Tuấn Anh 26/11)", "[rtf], [người dùng]", "live"),
    "F8": ("[ĐÃ GỠ 26/11 theo Tuấn Anh] Nhiều tín hiệu cùng lúc → ưu tiên coin mà lệnh được NHẬN funding (Tuấn Anh 26/11)", "[người dùng]", "live"),
    "G6": ("Mọi lệnh luôn có SL (kể cả qua đêm)", "[ảnh NT]", "thiet-ke"),
    "V1": ("Ký quỹ mỗi lệnh 10–20% vốn (tham số margin)", "[QLV 00:27]", "backtest"),
    "V2": ("Không all-in: tối đa 3 vị thế mở (limits.json)", "[QLV 00:09]", "backtest"),
    "V3": ("Không DCA, không gấp đôi", "[QLV 01:36]", "thiet-ke"),
    "V5": ("Lệnh lớn thì đòn bẩy nhỏ: ký quỹ×đòn bẩy ≤ 150% vốn (limits.json)", "[QLV 02:03]", "backtest"),
    "V6": ("Phí funding = rate × giá trị vị thế, trừ ở mỗi mốc funding", "[rtf]", "backtest"),
    "R1": ("Short: SL trên đỉnh + sl_buf", "[2DINH 00:55], [SBS 01:20]", "backtest"),
    "R2": ("Long: SL dưới đáy − sl_buf", "[2DAY 00:47]", "backtest"),
    "R4": ("SL gần", "[KL 00:26]", "backtest"),
    "R5": ("Lỗ tối đa 15% ký quỹ/lệnh → khoảng SL ≤ 15%/đòn bẩy, xa hơn thì bỏ lệnh (limits.json)", "[KL 00:31]", "backtest"),
    "R7": ("Dời SL về hoà vốn khi lãi be% (tham số)", "[KL 01:46]", "backtest"),
    "R8": ("SL dương khoá 70% lãi khi lãi ≥ lock% (tham số)", "[GL 00:51]", "backtest"),
    "R10": ("TP 'có lãi thì chốt' – mức TP do backtest chọn", "[SBS 05:25]", "backtest"),
    "K5": ("Thua 1 lệnh thì nghỉ (= C17)", "[QLV]", "backtest"),
}

# Ngưỡng bộ lọc tài liệu KHÔNG nêu số (mục 11) – tự đặt, cố định, ghi rõ ở README.
BO_LOC_MAC_DINH = {
    "btc_up_3h": 0.015,      # C6/SB9: BTC tăng ≥1,5% trong 3h = "tăng mạnh"           (T14)
    "btc_crash_24h": -0.05,  # C8: BTC −5%/24h                                          (T14)
    "btc_crash_1h": -0.02,   # C8: BTC −2% trong 1 nến H1                               (T14)
    "c11_crash_1h": -0.03,   # C11: BTC −3% trong 1 nến H1 → đóng hết, nghỉ hết ngày    (T14)
    "btc_side_24h": 0.012,   # C7: biên BTC 24h < 1,2% = sideway                        (T14)
    "c10_wick": 0.004,       # C10: nến H1 BTC có râu trên và dưới ≥0,4% giá …
    "c10_count": 3,          #      … ≥ 3/6 nến gần nhất = quét 2 chiều
    "chase": 0.03,           # C9/C13: giá đã chạy ≥3% so với 4 nến gần nhất = đuổi/FOMO
    "c2_wick": 0.6,          # C2: râu trên ≥60% biên nến
    "c3_wick": 0.5,          # C3: râu dưới ≥50% biên ở ≥2/3 nến
    "c5_drop": -0.03,        # C5/G3: coin −3% từ 6h (giờ 6–10 VN)
    "fund_neg": -0.005,      # C14/C15/G5: funding ≤ −0,5% = "rất âm" (tài liệu ví dụ −1%)   (T5)
    "fund_gan_phut": 60,
    "fund_tra_max": 0.0005,  # C21/G7: phải trả ≥0,05%/mốc = funding bất thường (bình thường 0,01%)     # "gần giờ funding" = ≤ 60 phút
    "f7_min": 0.05,          # F7: biên 7 ngày < 5% = D1 sideway                          (T15)
    "sl_min": 0.003,         # SL tối thiểu 0,3% (SL sát hơn bị nới ra 0,3%)
}

# Lưới tham số cho backtest chọn (mỗi setup). 'chung' gộp vào mọi setup.
LUOI_CHUNG = {
    "vol_min": [80e6, 100e6],          # F2/M1
    "sl_buf": [0.002, 0.005],          # R1/R2 "trên đỉnh một tí" (T8)
    "be": [0.0, 0.01, 0.015],          # R7 (0 = tắt); người dùng từng chọn 1,5%
    "lock": [0.0, 0.025],              # R8 khoá 70% lãi khi lãi ≥ lock (0 = tắt)
    "hold_h": [12, 24, 48],            # giữ tối đa (giờ) – tài liệu không nêu (tự đặt)
    "size": [(0.10, 10), (0.15, 10), (0.20, 5), (0.20, 3)],   # (ký quỹ % vốn, đòn bẩy) V1/V5
}
LUOI = {
    "SB": {"mode": ["red15", "at10"], "rise": [0.02, 0.03, 0.05], "green": [2, 3],
           "d15": [0.005, 0.015], "d1h": [0.01, 0.025], "gap": [0.001, 0.0025, None],
           "btc_max": [0.01, 0.02], "tp": [0.02, 0.03, 0.04], "c12": [False]},
    "S2DINH": {"tol": [0.005, 0.01], "drop": [0.02, 0.04], "volr": [0.8, 1.2], "rise": [0.05, 0.10],
               "d1h": [0.0, 0.01], "gap": [0.001, 0.0025], "tp": [0.02, 0.03, 0.04], "c12": [True, False]},
    "SPK": {"lvl": [45, 50, 60], "d1h": [0.0, 0.01, 0.02], "gap": [0.001, 0.0025],
            "tp": [0.02, 0.03, 0.04], "c12": [True, False]},
    "SEMA": {"touch": [2, 3], "tol": [0.002, 0.005], "gap": [0.001, 0.0025],
             "tp": [0.02, 0.03, 0.04], "c12": [True, False]},
    "SRAU": {"wick": [0.5, 0.65], "d1h": [0.01, 0.02], "gap": [0.001, 0.0025],
             "tp": [0.02, 0.03, 0.04], "c12": [True, False]},
    "L2DAY": {"tol": [0.005, 0.01], "rise": [0.02, 0.04], "dmax": [2, 3], "tp": [0.03, 0.05], "c12": [True, False]},
    "LPK": {"lvl": [-45, -50, -60], "tp": [0.03, 0.05], "c12": [True, False]},
    "LEMA": {"m": [3, 6], "tp": [0.03, 0.05], "c12": [True, False]},
    "L6": {"crash": [0.03, 0.05], "tp": [0.03, 0.05], "c12": [True, False]},
    # SB2: tham số đã chọn tay trên A-TRAIN (27/11/2026) – lưới 1 điểm, không tự dò
    "SB2": {"mode": ["at10"], "rise": [0.02], "green": [3], "d15": [0.015], "d1h": [0.01], "gap": [0.001],
            "btc_max": [0.01], "tp": [0.03], "c12": [False], "wick2": [0.5], "cho2": [4]},
}
SIDE = {"SB": -1, "SB2": -1, "S2DINH": -1, "SPK": -1, "SEMA": -1, "SRAU": -1,
        "L2DAY": 1, "LPK": 1, "LEMA": 1, "L6": 1}
# khung nến tín hiệu của setup: quyết định ở mỗi lần đóng nến khung đó
# Cửa sổ setup buổi sáng (giờ VN). Mặc định = tài liệu (backtest dùng). trader.py nới ra theo Tuấn Anh.
# SANG_TRUOT=True: mốc 7h/8h/9h (SB) và 6h–9h (L6) trượt theo giờ xét thay vì cố định.
CUA_SO_SB = (9.5, 10.0)
CUA_SO_L6 = (9.25, 11.0)
CUA_SO_SB2 = (1.0, 12.0)        # SB2 luôn dùng mốc trượt, backtest = live (trader gán = CUA_SO_SB)
SANG_TRUOT = False

KHUNG_TIN_HIEU = {"SB": "15m", "SB2": "15m", "L6": "15m", "S2DINH": "1h", "SPK": "1h", "SEMA": "1h",
                  "SRAU": "1h", "L2DAY": "1h", "LPK": "1h", "LEMA": "1h"}


def gio_vn(T):
    """Giờ VN (số thực, vd 9.25 = 9:15) của mốc T ms."""
    return ((T + VN) % D) / H


def dau_ngay_vn(T):
    """Mốc 00:00 VN của ngày chứa T (ms UTC)."""
    return (T + VN) // D * D - VN


# --------------------------------------------------------------------------- chuỗi nến 1 khung
class Khung:
    """Nến 1 khung + chỉ báo tính sẵn. bars: [open_ms, o, h, l, c, v, qv] đã đóng, tăng dần."""

    def __init__(self, bars, tf, n_swing=3):
        self.tf, self.dur = tf, KHUNG_MS[tf]
        # array('d') thay list để tiết kiệm RAM (80 coin × 19 nghìn nến 15m)
        self.t = [b[0] for b in bars]
        self.o = array("d", (b[1] for b in bars))
        self.h = array("d", (b[2] for b in bars))
        self.l = array("d", (b[3] for b in bars))
        self.c = array("d", (b[4] for b in bars))
        self.v = array("d", (b[5] for b in bars))
        self.qv = array("d", (b[6] for b in bars))
        self.idx = {t: i for i, t in enumerate(self.t)}
        self.e34 = array("d", I.ema(self.c, 34))
        self.e89 = array("d", I.ema(self.c, 89))
        if tf in ("1h", "4h"):
            self.wt2 = array("d", I.wavetrend(self.h, self.l, self.c)[1])
        if tf == "1h":
            self.pk_giam, self.pk_tang = I.phan_ky_wt(self.wt2, self.h, self.l, 45.0, -45.0)
            self.sh, self.sl = I.swing(self.h, self.l, n_swing)
            self.n_swing = n_swing
            self.cqv = [0.0]
            for x in self.qv:
                self.cqv.append(self.cqv[-1] + x)

    def __len__(self):
        return len(self.t)

    def cuoi_da_dong(self, T):
        """Chỉ số nến cuối cùng đã đóng tại thời điểm T (open + dur ≤ T), hoặc None."""
        k = T // self.dur * self.dur - self.dur
        i = self.idx.get(k)
        if i is not None:
            return i
        j = bisect.bisect_right(self.t, T - self.dur) - 1
        return j if j >= 0 else None

    def vi_tri(self, t_open):
        return self.idx.get(t_open)

    def tren_ema(self, i):
        """Khoảng cách % close tới EMA cao hơn trong 2 EMA (dương = nằm trên cả 2)."""
        m = max(self.e34[i], self.e89[i])
        return (self.c[i] - m) / m

    def duoi_ema(self, i):
        m = min(self.e34[i], self.e89[i])
        return (m - self.c[i]) / m

    def xu_huong(self, i):
        """+1 tăng (close > EMA89 và EMA34 > EMA89), −1 giảm, 0 không rõ."""
        if i is None or i < 89:
            return 0
        if self.c[i] > self.e89[i] and self.e34[i] > self.e89[i]:
            return 1
        if self.c[i] < self.e89[i] and self.e34[i] < self.e89[i]:
            return -1
        return 0


class BoiCanh:
    """Bối cảnh 1 symbol: các khung Futures + spot 1h + funding + BTC (cũng là BoiCanh)."""

    def __init__(self, sym, khung, spot_1h=None, he_so=1, funding=None, btc=None):
        self.sym = sym
        self.k = khung                          # {'15m': Khung, '1h': ..., '4h': ..., '1d': ...}
        self.spot = spot_1h or {}               # {open_ms: close}
        self.he_so = he_so
        self.f_t = [x[0] for x in (funding or [])]
        self.f_r = [x[1] for x in (funding or [])]
        self.btc = btc if btc is not None else self
        self.live = {}                           # trader điền: gap, funding, next_funding, lsr

    # funding cuối đã trả trước T và mốc funding kế tiếp (ước lượng theo nhịp cũ)
    def funding_tai(self, T):
        if "funding" in self.live:
            return self.live["funding"], self.live["next_funding"]
        j = bisect.bisect_right(self.f_t, T) - 1
        if j < 0:
            return 0.0, None
        nhip = (self.f_t[j] - self.f_t[j - 1]) if j >= 1 else 8 * H
        nxt = self.f_t[j + 1] if j + 1 < len(self.f_t) else self.f_t[j] + nhip
        return self.f_r[j], nxt

    def gap_tai(self, T):
        """Chênh |Future − Spot×hệ số|/(Spot×hệ số) ở nến H1 đã đóng gần nhất (I5)."""
        if "gap" in self.live:
            return self.live["gap"]
        k1 = self.k["1h"]
        i = k1.cuoi_da_dong(T)
        if i is None:
            return None
        s = self.spot.get(k1.t[i])
        if not s:
            return None
        s *= self.he_so
        return abs(k1.c[i] - s) / s


# --------------------------------------------------------------------------- bộ lọc chung
def do_loc(ctx, T, side, tf, p_loc=None):
    """Đo mọi chỉ số dùng cho bộ lọc C/G/F tại T. Không quyết định – chap_nhan() mới quyết."""
    L = dict(BO_LOC_MAC_DINH)
    if p_loc:
        L.update(p_loc)
    k1, k4, kd = ctx.k["1h"], ctx.k["4h"], ctx.k["1d"]
    i1 = k1.cuoi_da_dong(T)
    out = {}
    if i1 is None or i1 < 24:
        return None
    out["qv24"] = k1.cqv[i1 + 1] - k1.cqv[i1 - 23]
    idd = kd.cuoi_da_dong(T)
    if idd is not None and idd >= 6:
        hi = max(kd.h[idd - 6:idd + 1])
        lo = min(kd.l[idd - 6:idd + 1])
        out["f7"] = (hi - lo) / kd.c[idd]
    else:
        out["f7"] = 1.0
    out["tr4"] = k4.xu_huong(k4.cuoi_da_dong(T))
    out["trd"] = kd.xu_huong(idd)
    # BTC
    b1 = ctx.btc.k["1h"]
    j = b1.cuoi_da_dong(T)
    if j is None or j < 24:
        return None
    out["btc_3h"] = b1.c[j] / b1.o[j - 2] - 1
    out["btc_1h"] = b1.c[j] / b1.o[j] - 1
    out["btc_24h"] = b1.c[j] / b1.c[j - 24] - 1
    out["btc_rng24"] = (max(b1.h[j - 23:j + 1]) - min(b1.l[j - 23:j + 1])) / b1.c[j]
    dem = 0
    for q in range(j - 5, j + 1):
        tr = b1.h[q] - max(b1.o[q], b1.c[q])
        du = min(b1.o[q], b1.c[q]) - b1.l[q]
        if tr >= L["c10_wick"] * b1.c[q] and du >= L["c10_wick"] * b1.c[q]:
            dem += 1
    out["btc_quet"] = dem
    # nến khung tín hiệu
    kk = ctx.k[tf]
    i = kk.cuoi_da_dong(T)
    if i is None or i < 4:
        return None
    out["gia"] = kk.c[i]
    out["max4"] = max(kk.h[i - 3:i + 1])
    out["min4"] = min(kk.l[i - 3:i + 1])
    out["rau_tren"], _ = I.rau(kk.o[i], kk.h[i], kk.l[i], kk.c[i])
    out["rau_duoi3"] = sum(1 for q in range(i - 2, i + 1)
                           if I.rau(kk.o[q], kk.h[q], kk.l[q], kk.c[q])[1] >= L["c3_wick"])
    # coin từ 6h VN
    d0 = dau_ngay_vn(T)
    i6 = k1.vi_tri(d0 + 6 * H)
    out["tu_6h"] = (kk.c[i] / k1.o[i6] - 1) if (i6 is not None and k1.t[i6] < T) else 0.0
    out["gio"] = gio_vn(T)
    out["gap"] = ctx.gap_tai(T)
    fr, nxt = ctx.funding_tai(T)
    out["funding"] = fr
    out["phut_toi_funding"] = (nxt - T) / 60000 if nxt else 9999
    out["lsr"] = ctx.live.get("lsr")            # live-only
    return out


def chan_chung(setup, f, p):
    """Danh sách mã quy tắc chặn từ số đo f (do_loc). p: params của setup."""
    L = dict(BO_LOC_MAC_DINH)
    L.update(p.get("loc", {}))
    side = SIDE[setup]
    chan = []
    if f["qv24"] < p.get("vol_min", 80e6):
        chan.append("F2")
    if f["f7"] < L["f7_min"]:
        chan.append("F7")
    if f["btc_24h"] <= L["btc_crash_24h"] or f["btc_1h"] <= L["btc_crash_1h"]:
        chan.append("C8")
    if setup not in ("SB", "SB2") and f["btc_rng24"] < L["btc_side_24h"]:
        chan.append("C7")
    if f["btc_quet"] >= L["c10_count"]:
        chan.append("C10")
    if p.get("c12"):
        if side < 0 and f["tr4"] > 0 and f["trd"] >= 0:
            chan.append("C12")
        if side > 0 and f["tr4"] < 0 and f["trd"] <= 0:
            chan.append("C12")
    near = f["phut_toi_funding"] <= L["fund_gan_phut"]
    if side < 0:
        if f["btc_3h"] >= L["btc_up_3h"]:
            chan.append("C6")
        if f["gia"] <= f["max4"] * (1 - L["chase"]):
            chan.append("C9")
        if f["rau_tren"] >= L["c2_wick"]:
            chan.append("C2")
        if 6 <= f["gio"] < 10 and f["tu_6h"] <= L["c5_drop"]:
            chan.append("C5")
        if 7 <= f["gio"] < 9.25:
            chan.append("G1")
        if near and f["funding"] <= L["fund_neg"]:
            chan.append("C14")
        g = p.get("gap", 0.0025)
        if g is not None and (f["gap"] is None or f["gap"] > g):
            chan.append("C1")
    else:
        if f["gia"] >= f["min4"] * (1 + L["chase"]):
            chan.append("C9")
        if f["rau_duoi3"] >= 2:
            chan.append("C3")
        if near and f["funding"] <= L["fund_neg"]:
            chan.append("C15")
    return chan


def shadow_live(setup, f):
    """Quy tắc live-only: trả mã 'lẽ ra chặn' (chỉ ghi log, không chặn)."""
    out = []
    lsr = f.get("lsr")
    if lsr is not None:
        if SIDE[setup] < 0 and lsr < 1.0:      # đám đông đang short → không short theo đám đông
            out.append("L7")
        if SIDE[setup] > 0 and lsr > 1.0:
            out.append("L7")
    return out


# --------------------------------------------------------------------------- SETUP: SB
def dac_trung_SB(ctx, T, cua_so=None, truot=None):
    """SB1–SB11. T = lúc đóng nến 15m, chỉ xét 9:30, 9:45, 10:00 VN (nến mở 9:15/9:30/9:45).
    cua_so/truot: chỉ SB2 truyền vào; mặc định = CUA_SO_SB/SANG_TRUOT (SB không đổi)."""
    cua_so = CUA_SO_SB if cua_so is None else cua_so
    SANG_TRUOT = globals()["SANG_TRUOT"] if truot is None else truot
    g = gio_vn(T)
    if not (cua_so[0] - 1e-9 <= g <= cua_so[1] + 1e-9):
        return None
    k15, k1 = ctx.k["15m"], ctx.k["1h"]
    i = k15.cuoi_da_dong(T)
    d0 = dau_ngay_vn(T)
    # a = mốc "7h": cố định 7h, hoặc trượt = giờ tròn của (T − 2,5h) → 9:30–10:00 cho đúng 7h như tài liệu
    a = (T - 150 * 60_000) // H * H if SANG_TRUOT else d0 + 7 * H
    i7, i8, i9 = (k1.vi_tri(a + h * H) for h in (0, 1, 2))
    j7 = k15.vi_tri(a)
    if None in (i, i7, i8, i9, j7) or i < 100 or i7 < 100:
        return None
    o7 = k1.o[i7]
    dinh = max(k15.h[j7:i + 1])
    c = k15.c[i]
    rise = (dinh - o7) / o7
    g7, g8 = k1.c[i7] > k1.o[i7], k1.c[i8] > k1.o[i8]
    if not (g7 and g8 and rise >= 0.015):
        return None
    if T >= a + 3 * H:                         # nến "9h" đã đóng
        g9 = k1.c[i9] > k1.o[i9]
    else:                                      # nến 9h đang chạy: so giá hiện tại với giá mở 9h
        g9 = c > k1.o[i9]
    do = k15.c[i] < k15.o[i]
    # nến đỏ đầu tiên từ 9:15
    j915 = k15.vi_tri(a + 2 * H + M15)
    dau_tien = do and j915 is not None and all(k15.c[q] >= k15.o[q] for q in range(j915, i))
    ih = k1.cuoi_da_dong(T)
    b15 = ctx.btc.k["15m"]
    bi = b15.cuoi_da_dong(T)
    b1 = ctx.btc.k["1h"]
    bi7 = b1.vi_tri(a)
    if bi is None or bi7 is None:
        return None
    return {"side": -1, "gia": c, "sl_ref": dinh, "rise": rise, "g9": g9,
            "red15": dau_tien, "at10": abs(T - (a + 3 * H)) < 1000,
            "d15": k15.tren_ema(i), "d1h": k1.tren_ema(ih),
            "btc_tu7h": b15.c[bi] / b1.o[bi7] - 1, "ngay": d0}


def nguong_SB(f, p):
    chan = []
    if p["mode"] == "red15" and not f["red15"]:
        chan.append("SB5")
    if p["mode"] == "at10" and not f["at10"]:
        chan.append("SB5")
    if f["rise"] < p["rise"]:
        chan.append("SB2")
    if p["green"] >= 3 and not f["g9"]:
        chan.append("SB3")
    if f["d15"] < p["d15"] or f["d1h"] < p["d1h"]:
        chan.append("SB6")
    if f["btc_tu7h"] > p["btc_max"]:
        chan.append("SB9")
    return chan


# --------------------------------------------------------------------------- SETUP: SB2 (ShortSáng2)
def dac_trung_SB2(ctx, T):
    """SB2: mốc 'kích hoạt' Ta = giờ tròn trong ≤ 4 nến M15 trước T (SB at10 mốc trượt tại Ta);
    T = lúc đóng nến xác nhận (nến M15 vừa đóng). Ngưỡng SB tại Ta + xác nhận kiểm ở nguong_SB2."""
    g = gio_vn(T)
    if not (CUA_SO_SB2[0] - 1e-9 <= g <= CUA_SO_SB2[1] + 1e-9):
        return None
    k15 = ctx.k["15m"]
    i = k15.cuoi_da_dong(T)
    if i is None or i < 100:
        return None
    for lui in range(0, 5):                    # Ta = T, T−15', … T−60' (chỉ mốc giờ tròn)
        Ta = T - lui * M15
        if Ta % H:
            continue
        fa = dac_trung_SB(ctx, Ta, cua_so=CUA_SO_SB2, truot=True)
        if not fa or not fa["at10"]:
            continue
        fla = do_loc(ctx, Ta, -1, "15m")
        if not fla:
            continue
        a = (Ta - 150 * 60_000) // H * H
        j7 = k15.vi_tri(a)
        if j7 is None:
            continue
        o, h, l, c = k15.o[i], k15.h[i], k15.l[i], k15.c[i]
        rg = h - l
        return {"side": -1, "gia": c, "sl_ref": max(k15.h[j7:i + 1]), "lui": lui, "fa": fa, "fla": fla,
                "rau2": (h - max(o, c)) / rg if rg > 0 else 0.0, "ngay": fa["ngay"]}
    return None


def nguong_SB2(f, p):
    chan = nguong_SB(f["fa"], p) + [c + "@Ta" for c in chan_chung("SB", f["fla"], p) if c != "C6"]
    if f["lui"] > p.get("cho2", 4):
        chan.append("SB2W")
    if f["rau2"] < p.get("wick2", 0.5):
        chan.append("SB2W")
    return chan


# --------------------------------------------------------------------------- SETUP: L6
def dac_trung_L6(ctx, T):
    """L6/G3: coin sập 6h–9h VN, từ 9:15 tới 11:00 nến 15m xanh đóng trên đỉnh nến trước → long."""
    g = gio_vn(T)
    if not (CUA_SO_L6[0] - 1e-9 <= g <= CUA_SO_L6[1] + 1e-9):
        return None
    if SANG_TRUOT:                             # thử mọi mốc "6h" a với T − a trong [3h15, 5h] (như 9:15–11:00)
        for a in range((T - 5 * H) // H * H + H if (T - 5 * H) % H else T - 5 * H, T - 3 * H - M15 + 1, H):
            r = _L6_tai(ctx, T, a)
            if r:
                return r
        return None
    return _L6_tai(ctx, T, dau_ngay_vn(T) + 6 * H)


def _L6_tai(ctx, T, a):
    """L6 với mốc bắt đầu sập a (tài liệu: 6h); vùng sập a → a+3h, xét đảo chiều từ a+3h15."""
    k15, k1 = ctx.k["15m"], ctx.k["1h"]
    i = k15.cuoi_da_dong(T)
    d0 = dau_ngay_vn(T)
    i6 = k1.vi_tri(a)
    j6, j9 = k15.vi_tri(a), k15.vi_tri(a + 3 * H)
    if None in (i, i6, j6, j9) or i < 100:
        return None
    o6 = k1.o[i6]
    day_sang = min(k15.l[j6:j9])
    crash = (o6 - day_sang) / o6
    if crash < 0.02:
        return None
    if not (k15.c[i] > k15.o[i] and k15.c[i] > k15.h[i - 1]):
        return None
    # chỉ lấy tín hiệu đảo chiều đầu tiên trong ngày
    for q in range(j9, i):
        if k15.c[q] > k15.o[q] and k15.c[q] > k15.h[q - 1]:
            return None
    return {"side": 1, "gia": k15.c[i], "sl_ref": min(k15.l[j6:i + 1]), "crash": crash, "ngay": d0}


def nguong_L6(f, p):
    return [] if f["crash"] >= p["crash"] else ["L6"]


# --------------------------------------------------------------------------- SETUP: S2DINH
def dac_trung_S2DINH(ctx, T):
    k = ctx.k["1h"]
    i = k.cuoi_da_dong(T)
    if i is None or i < 150:
        return None
    r = I.tim_2_dinh(k.h, k.l, k.c, k.v, k.sh, i, n=k.n_swing, sai_so=0.01, giam_min=0.015, nhin_lai=48)
    if not r:
        return None
    p1 = r["p1"]
    day_truoc = min(k.l[max(0, p1 - 48):p1 + 1])
    return {"side": -1, "gia": k.c[i], "sl_ref": r["dinh_max"], "lech": r["lech"], "giam": r["giam"],
            "volr": r["ty_le_vol"], "rise": (r["dinh1"] - day_truoc) / day_truoc, "d1h": k.tren_ema(i)}


def nguong_S2DINH(f, p):
    chan = []
    if f["lech"] > p["tol"]:
        chan.append("S8")
    if f["giam"] < p["drop"] or f["rise"] < p["rise"]:
        chan.append("S8")
    if f["volr"] > p["volr"]:
        chan.append("C19")
    if f["d1h"] < p["d1h"]:
        chan.append("C18")
    return chan


# --------------------------------------------------------------------------- SETUP: SPK
def dac_trung_SPK(ctx, T):
    """Phân kỳ giảm phát hiện trong 6 nến trước; nến hiện tại là nến XANH đầu tiên sau đó (hồi) và
    vẫn dưới đỉnh phân kỳ → short (S14 chờ hồi)."""
    k = ctx.k["1h"]
    i = k.cuoi_da_dong(T)
    if i is None or i < 150 or not (k.c[i] > k.o[i]):
        return None
    for q in range(i - 1, i - 7, -1):
        d = k.pk_giam[q]
        if d:
            if any(k.c[x] > k.o[x] for x in range(q + 1, i)):
                return None                   # đã có nến hồi trước đó → tín hiệu cũ
            dinh = max(k.h[d["vi_tri"]:i + 1])
            if k.c[i] >= d["gia"]:
                return None
            return {"side": -1, "gia": k.c[i], "sl_ref": dinh, "wt": d["wt"], "d1h": k.tren_ema(i)}
    return None


def nguong_SPK(f, p):
    chan = []
    if f["wt"] < p["lvl"]:
        chan.append("S3")
    if f["d1h"] < p["d1h"]:
        chan.append("C18")
    return chan


# --------------------------------------------------------------------------- SETUP: SEMA
def dac_trung_SEMA(ctx, T):
    """S11/S12: 24 nến H1 gần nhất không đóng trên EMA34, EMA34<EMA89, nến hiện tại chạm EMA34 từ dưới
    rồi đóng đỏ dưới EMA34. Đếm số lần chạm theo 2 mức sai số."""
    k = ctx.k["1h"]
    i = k.cuoi_da_dong(T)
    if i is None or i < 150:
        return None
    if not (k.c[i] < k.o[i] and k.e34[i] < k.e89[i] and k.c[i] < k.e34[i]):
        return None
    if any(k.c[q] > k.e34[q] for q in range(i - 23, i + 1)):
        return None
    def cham(q, tol):
        return k.h[q] >= k.e34[q] * (1 - tol) and k.c[q] < k.e34[q]
    if not cham(i, 0.005):
        return None
    # đếm lần chạm riêng rẽ (gộp các nến chạm liền nhau thành 1 lần)
    dem = {}
    for tol in (0.002, 0.005):
        n, truoc = 0, False
        for q in range(i - 23, i + 1):
            x = cham(q, tol)
            if x and not truoc:
                n += 1
            truoc = x
        dem[tol] = n
    return {"side": -1, "gia": k.c[i], "sl_ref": max(k.h[i - 23:i + 1]), "t002": dem[0.002],
            "t005": dem[0.005], "cham_sat": cham(i, 0.002)}


def nguong_SEMA(f, p):
    n = f["t002"] if p["tol"] <= 0.002 else f["t005"]
    if p["tol"] <= 0.002 and not f["cham_sat"]:
        return ["S12"]
    return [] if n >= p["touch"] else ["S12"]


# --------------------------------------------------------------------------- SETUP: SRAU
def dac_trung_SRAU(ctx, T):
    """S13: nến i−1 râu dưới dài ở trên đỉnh (đã có ≥1 đỉnh cùng vùng trước đó), giá trên EMA34>EMA89;
    nến i đỏ xác nhận → short."""
    k = ctx.k["1h"]
    i = k.cuoi_da_dong(T)
    if i is None or i < 150:
        return None
    w = i - 1
    if not (k.c[i] < k.o[i]):
        return None
    _, du = I.rau(k.o[w], k.h[w], k.l[w], k.c[w])
    if du < 0.4 or not (k.c[w] > k.e34[w] > k.e89[w]):
        return None
    if k.h[w] < max(k.h[w - 24:w]) * 0.995:
        return None
    dinh_cu = sum(1 for q in range(w - 48, w - k.n_swing) if k.sh[q] and abs(k.h[q] - k.h[w]) / k.h[w] <= 0.015)
    if dinh_cu < 1:
        return None
    return {"side": -1, "gia": k.c[i], "sl_ref": max(k.h[w], k.h[i]), "wick": du, "d1h": k.tren_ema(w)}


def nguong_SRAU(f, p):
    chan = []
    if f["wick"] < p["wick"]:
        chan.append("S13")
    if f["d1h"] < p["d1h"]:
        chan.append("C18")
    return chan


# --------------------------------------------------------------------------- SETUP: L2DAY
def dac_trung_L2DAY(ctx, T):
    k = ctx.k["1h"]
    i = k.cuoi_da_dong(T)
    if i is None or i < 150:
        return None
    r = I.tim_2_day(k.h, k.l, k.c, k.sl, i, n=k.n_swing, sai_so=0.01, tang_min=0.015, nhin_lai=72)
    if not r or r["lan_test"] >= 4:           # C20: không long đáy thứ 4
        return None
    return {"side": 1, "gia": k.c[i], "sl_ref": r["day_min"], "lech": r["lech"], "rise": r["tang"],
            "lan": r["lan_test"]}


def nguong_L2DAY(f, p):
    chan = []
    if f["lech"] > p["tol"] or f["rise"] < p["rise"]:
        chan.append("L1")
    if f["lan"] > p["dmax"]:
        chan.append("L2")
    return chan


# --------------------------------------------------------------------------- SETUP: LPK
def dac_trung_LPK(ctx, T):
    """L3: phân kỳ tăng trong 12 nến trước, giá lúc đó dưới EMA, nay nến H1 đóng cắt lên EMA34 (lần đầu)."""
    k = ctx.k["1h"]
    i = k.cuoi_da_dong(T)
    if i is None or i < 150:
        return None
    if not (k.c[i] > k.e34[i] and k.c[i - 1] <= k.e34[i - 1]):
        return None
    for q in range(i - 1, i - 13, -1):
        d = k.pk_tang[q]
        if d:
            p0 = d["vi_tri"]
            if k.c[p0] >= k.e34[p0]:
                return None
            if any(k.c[x] > k.e34[x] for x in range(q, i)):
                return None
            return {"side": 1, "gia": k.c[i], "sl_ref": min(k.l[p0:i + 1]), "wt": d["wt"]}
    return None


def nguong_LPK(f, p):
    return [] if f["wt"] <= p["lvl"] else ["L3"]


# --------------------------------------------------------------------------- SETUP: LEMA
def dac_trung_LEMA(ctx, T):
    """L4: EMA34 cắt lên EMA89 trong 12 nến gần nhất, từ lúc cắt mọi nến đóng trên EMA34,
    m nến liên tiếp gần nhất có low > EMA34 (không test lại). Ghi m đúng bằng 3 hoặc 6."""
    k = ctx.k["1h"]
    i = k.cuoi_da_dong(T)
    if i is None or i < 150:
        return None
    x = None
    for q in range(i, i - 12, -1):
        if k.e34[q] > k.e89[q] and k.e34[q - 1] <= k.e89[q - 1]:
            x = q
            break
    if x is None or not all(k.c[q] > k.e34[q] for q in range(x, i + 1)):
        return None
    m = 0
    for q in range(i, x - 1, -1):
        if k.l[q] > k.e34[q]:
            m += 1
        else:
            break
    if m not in (3, 6):
        return None
    return {"side": 1, "gia": k.c[i], "sl_ref": min(k.l[x - 3:i + 1]), "m": m}


def nguong_LEMA(f, p):
    return [] if f["m"] == p["m"] else ["L4"]


DAC_TRUNG = {"SB": dac_trung_SB, "L6": dac_trung_L6, "S2DINH": dac_trung_S2DINH, "SPK": dac_trung_SPK,
             "SEMA": dac_trung_SEMA, "SRAU": dac_trung_SRAU, "L2DAY": dac_trung_L2DAY,
             "LPK": dac_trung_LPK, "LEMA": dac_trung_LEMA, "SB2": dac_trung_SB2}
NGUONG = {"SB": nguong_SB, "L6": nguong_L6, "S2DINH": nguong_S2DINH, "SPK": nguong_SPK,
          "SEMA": nguong_SEMA, "SRAU": nguong_SRAU, "L2DAY": nguong_L2DAY, "LPK": nguong_LPK,
          "LEMA": nguong_LEMA, "SB2": nguong_SB2}


def tinh_sl(side, sl_ref, gia, p, limits):
    """SL theo R1/R2 (+sl_buf), tối thiểu sl_min; trả (sl, khoảng %) hoặc (None, khoảng) nếu vượt R5."""
    if side < 0:
        sl = max(sl_ref * (1 + p["sl_buf"]), gia * (1 + BO_LOC_MAC_DINH["sl_min"]))
        kc = sl / gia - 1
    else:
        sl = min(sl_ref * (1 - p["sl_buf"]), gia * (1 - BO_LOC_MAC_DINH["sl_min"]))
        kc = 1 - sl / gia
    lev = p["size"][1]
    toi_da = limits["max_loss_pct_margin"] / 100.0 / lev      # R5: lỗ ≤ 15% ký quỹ
    if kc > toi_da and not p.get("bo_r5"):     # bo_r5: Tuấn Anh tắt R5 cho setup này
        return None, kc
    return sl, kc


def chap_nhan(setup, f_setup, f_loc, p, limits):
    """Quyết định cuối: (ok, danh sách mã chặn). Gồm ngưỡng setup + bộ lọc chung + R5."""
    chan = NGUONG[setup](f_setup, p) + chan_chung(setup, f_loc, p)
    if setup == "SB":
        chan = [c for c in chan if c != "C6"]      # SB dùng SB9 (BTC từ 7h) thay cho C6
    if setup == "SB2" and f_setup["lui"] > 0:      # SB2X: lúc vào (sau Ta) bỏ C2/C6; lui=0 đã kiểm ở Ta
        chan = [c for c in chan if c not in ("C2", "C6")]
    elif setup == "SB2":
        chan = [c for c in chan if c != "C6"]
    sl, kc = tinh_sl(f_setup["side"], f_setup["sl_ref"], f_setup["gia"], p, limits)
    if sl is None:
        chan.append("R5")
    return (len(chan) == 0), chan


def tin_hieu(setup, ctx, T, p, limits):
    """Tiện ích cho trader: trả (dac_trung, do_loc, ok, chan) hoặc None nếu không có cấu trúc."""
    f = DAC_TRUNG[setup](ctx, T)
    if not f:
        return None
    fl = do_loc(ctx, T, f["side"], KHUNG_TIN_HIEU[setup])
    if not fl:
        return None
    ok, chan = chap_nhan(setup, f, fl, p, limits)
    return f, fl, ok, chan



# =========================================================================== DK / DKN (30/11/2026)
# Hai setup nghiên cứu (dk3_lab.py V24 = 'DK' DuKích; dk_lab.py V1 = 'DKN' DKNhanh). Tín hiệu tính
# Y HỆT code nghiên cứu (cùng công thức EMA/ATR/RSI/ADX, cùng điều kiện) trên NẾN ĐÃ ĐÓNG; KHÔNG dùng
# do_loc/chan_chung của các setup cũ (backtest nghiên cứu không có các bộ lọc đó). Không nằm trong
# DAC_TRUNG nên backtest.py không đụng tới. Lệnh giả lập: trader.xet_dk().
M5 = 300_000
RULES.update({
    "DK1": ("DK: nến 15m vừa đóng chạm EMA20 rồi đóng vượt lại, cùng màu, đóng đúng phía EMA50 15m", "dk3_lab.py V24 (ho=PB, ref=20)", "backtest"),
    "DK2": ("DK: xu hướng 4h cùng chiều (EMA20>EMA50 & đóng>EMA20; short ngược lại)", "dk3_lab.py tr4", "backtest"),
    "DK3": ("DK: xu hướng 1h cùng chiều (EMA20>EMA50 & đóng>EMA50; short ngược lại)", "dk3_lab.py tr1", "backtest"),
    "DK4": ("DK: ADX 1h ≥ adx (35)", "dk3_lab.py manh", "backtest"),
    "DK5": ("DK: ADX 4h ≥ adx4 (30)", "dk3_lab.py manh", "backtest"),
    "DK6": ("DK: TP 2%, SL 1,5% tính từ giá vào (đã trượt), giữ tối đa 24h, không dời SL", "dk3_best.json cf", "backtest"),
    "DK7": ("DK: nghỉ coin nghi_h (4h) sau lệnh SL", "dk3_lab.py danh_muc nghi", "backtest"),
    "DKN1": ("DKN: xu hướng 1h EMA20>EMA50, EMA20 dốc lên so với 3 nến trước, đóng>EMA20 (short ngược lại)", "dk_lab.py xu_huong V1", "backtest"),
    "DKN2": ("DKN: 15m cùng chiều: EMA20>EMA50 và EMA20 > EMA20 3 nến trước", "dk_lab.py xu_huong loc15", "backtest"),
    "DKN3": ("DKN: 1 trong 3 nến 5m gần nhất chạm EMA20 5m (tol 0,05%), nến 5m vừa đóng cùng chiều, phá đỉnh/đáy nến trước, đóng đúng phía EMA20", "dk_lab.py tin_hieu pullback", "backtest"),
    "DKN4": ("DKN: thân nến ≤1,5 ATR, cách EMA20 ≤0,4%, RSI ≤75 (short ≥25)", "dk_lab.py tin_hieu", "backtest"),
    "DKN5": ("DKN: khối lượng 24h (288 nến 5m) ≥150 triệu $", "dk_lab.py du_dieu_kien_coin", "backtest"),
    "DKN6": ("DKN: ATR% 5m TB 24h trong [0,15%; 1,2%] và hệ số biến thiên ≤0,6", "dk_lab.py du_dieu_kien_coin", "backtest"),
    "DKN7": ("DKN: TP 0,5%, SL 0,5%, giữ tối đa 2h; nghỉ coin 1h sau SL/LIQ", "dk_final.json V1_pb_top20", "backtest"),
})
DK_SETUPS = ("DK", "DKN")


def _dk_ema(x, n):
    k, out, e = 2 / (n + 1), [], None
    for v in x:
        e = v if e is None else e + k * (v - e)
        out.append(e)
    return out


def _dk_atr(h, l, c, n=14):
    out, a = [], None
    for i in range(len(c)):
        tr = h[i] - l[i] if i == 0 else max(h[i] - l[i], abs(h[i] - c[i - 1]), abs(l[i] - c[i - 1]))
        a = tr if a is None else a + (tr - a) / n
        out.append(a)
    return out


def _dk_rsi(c, n=14):
    out, g, l = [50.0], None, None
    for i in range(1, len(c)):
        d = c[i] - c[i - 1]
        up, dn = max(d, 0), max(-d, 0)
        if g is None:
            g, l = up, dn
        else:
            g, l = g + (up - g) / n, l + (dn - l) / n
        out.append(100.0 if l == 0 else 100 - 100 / (1 + g / l))
    return out


def _dk_adx(h, l, c, n=14):
    out, tr_s, pd_s, md_s, ax = [0.0], None, None, None, None
    for i in range(1, len(c)):
        up, dn = h[i] - h[i - 1], l[i - 1] - l[i]
        pdm = up if up > dn and up > 0 else 0.0
        mdm = dn if dn > up and dn > 0 else 0.0
        tr = max(h[i] - l[i], abs(h[i] - c[i - 1]), abs(l[i] - c[i - 1]))
        if tr_s is None:
            tr_s, pd_s, md_s = tr, pdm, mdm
        else:
            tr_s += (tr - tr_s) / n; pd_s += (pdm - pd_s) / n; md_s += (mdm - md_s) / n
        pdi = 100 * pd_s / tr_s if tr_s else 0
        mdi = 100 * md_s / tr_s if tr_s else 0
        dx = 100 * abs(pdi - mdi) / (pdi + mdi) if pdi + mdi else 0
        ax = dx if ax is None else ax + (dx - ax) / n
        out.append(ax)
    return out


def _dong(bars, dur, T):
    """Nến đã đóng tại T (open + dur ≤ T)."""
    return [b for b in bars if b[0] + dur <= T]


def tin_hieu_DK(T, b15, b1h, b4h, p):
    """DK (dk3_lab V24). T = lúc nến 15m vừa đóng. b*: nến [open,o,h,l,c,v,qv] đã đóng.
    Trả None (không có cấu trúc DK1 / thiếu dữ liệu) hoặc dict {side, gia, chan[], ...}; chan rỗng = đạt."""
    q = _dong(b15, M15, T)
    if len(q) < 61 or q[-1][0] != T - M15:
        return None
    o = [b[1] for b in q]; h = [b[2] for b in q]; l = [b[3] for b in q]; c = [b[4] for b in q]
    e20, e50 = _dk_ema(c, 20), _dk_ema(c, 50)
    k = len(q) - 1
    side = 0
    if l[k] <= e20[k] < c[k] and c[k] > o[k] and c[k] > e50[k]:
        side = 1
    elif h[k] >= e20[k] > c[k] and c[k] < o[k] and c[k] < e50[k]:
        side = -1
    if not side:
        return None
    hb = _dong(b1h, H, T)
    b4 = _dong(b4h, 4 * H, T)
    if len(hb) < 61 or len(b4) < 51:
        return None
    hh = [b[2] for b in hb]; hl = [b[3] for b in hb]; hc = [b[4] for b in hb]
    he20, he50, hadx = _dk_ema(hc, 20), _dk_ema(hc, 50), _dk_adx(hh, hl, hc)
    j = len(hb) - 1
    h4 = [b[2] for b in b4]; l4 = [b[3] for b in b4]; c4 = [b[4] for b in b4]
    e20_4, e50_4, adx4 = _dk_ema(c4, 20), _dk_ema(c4, 50), _dk_adx(h4, l4, c4)
    k4 = len(b4) - 1
    tr4 = 1 if (e20_4[k4] > e50_4[k4] and c4[k4] > e20_4[k4]) else (-1 if (e20_4[k4] < e50_4[k4] and c4[k4] < e20_4[k4]) else 0)
    tr1 = 1 if (he20[j] > he50[j] and hc[j] > he50[j]) else (-1 if (he20[j] < he50[j] and hc[j] < he50[j]) else 0)
    chan = []
    if tr4 != side:
        chan.append("DK2")
    if tr1 != side:
        chan.append("DK3")
    if p.get("adx") and hadx[j] < p["adx"]:
        chan.append("DK4")
    if p.get("adx4") and adx4[k4] < p["adx4"]:
        chan.append("DK5")
    return {"side": side, "gia": c[k], "chan": chan, "adx1": hadx[j], "adx4": adx4[k4], "t_nen": q[-1][0]}


def tin_hieu_DKN(T, b5, b15, b1h, p, top20=True):
    """DKN (dk_lab V1_pb_top20). T = lúc nến 5m vừa đóng. Trả None (không xu hướng/không cấu trúc/thiếu
    dữ liệu) hoặc dict {side, gia, chan[], ...}; chan rỗng = đạt."""
    a5 = _dong(b5, M5, T)
    if len(a5) < 300 or a5[-1][0] != T - M5:
        return None
    hb = _dong(b1h, H, T)
    qb = _dong(b15, M15, T)
    if len(hb) < 61 or len(qb) < 4:
        return None
    # xu hướng 1h (DKN1) + 15m (DKN2)
    hc = [b[4] for b in hb]
    h20, h50 = _dk_ema(hc, 20), _dk_ema(hc, 50)
    j, kd, dm = len(hb) - 1, p.get("doc_h", 3), p.get("doc_min", 0)
    up = h20[j] > h50[j] and h20[j] > h20[j - kd] * (1 + dm) and hc[j] > h20[j]
    dn = h20[j] < h50[j] and h20[j] < h20[j - kd] * (1 - dm) and hc[j] < h20[j]
    s = 1 if up else (-1 if dn else 0)
    if not s:
        return None
    chan = []
    if p.get("loc15", True):
        qc = [b[4] for b in qb]
        m20, m50 = _dk_ema(qc, 20), _dk_ema(qc, 50)
        q = len(qb) - 1
        ok15 = (m20[q] > m50[q] and m20[q] > m20[q - 3]) if s > 0 else (m20[q] < m50[q] and m20[q] < m20[q - 3])
        if not ok15:
            chan.append("DKN2")
    # cấu trúc pullback 5m (DKN3) + chất lượng nến (DKN4)
    o = [b[1] for b in a5]; h = [b[2] for b in a5]; l = [b[3] for b in a5]; c = [b[4] for b in a5]
    qv = [b[6] for b in a5]
    em, at, rs = _dk_ema(c, 20), _dk_atr(h, l, c), _dk_rsi(c)
    i, lb, tol = len(a5) - 1, p.get("lookback", 3), p.get("tol", 0.0005)
    cham = any((l[x] <= em[x] * (1 + tol)) if s > 0 else (h[x] >= em[x] * (1 - tol)) for x in range(i - lb + 1, i + 1))
    if s > 0:
        xn = c[i] > o[i] and c[i] > h[i - 1] * (1 if p.get("break", True) else 0) and c[i] > em[i]
    else:
        xn = c[i] < o[i] and c[i] < (l[i - 1] if p.get("break", True) else 1e18) and c[i] < em[i]
    if not (cham and xn):
        return None
    if abs(c[i] - o[i]) > p.get("than_max", 1.5) * at[i] or abs(c[i] - em[i]) / c[i] > p.get("xa_max", 0.004) \
            or (s > 0 and rs[i] > p.get("rsi_max", 75)) or (s < 0 and rs[i] < 100 - p.get("rsi_max", 75)):
        chan.append("DKN4")
    # lọc coin (DKN5, DKN6): 288 nến 5m = 24h
    v24 = sum(qv[i - 287:i + 1])
    ap = [at[x] / c[x] for x in range(i - 287, i + 1)]
    mu = sum(ap) / 288
    cv = (max(sum(x * x for x in ap) / 288 - mu * mu, 0) ** 0.5) / mu if mu > 0 else 9
    if v24 < p.get("vol_min", 150e6):
        chan.append("DKN5")
    if mu < p.get("atr_min", 0.0015) or mu > p.get("atr_max", 0.012) or cv > p.get("atr_cv_max", 0.6):
        chan.append("DKN6")
    if p.get("chi_top20") and not top20:
        chan.append("DKN5")
    return {"side": s, "gia": c[i], "chan": chan, "v24": v24, "atrp": mu, "t_nen": a5[-1][0]}


def sl_dk(side, gia_song, p, limits, top20):
    """SL DK/DKN như code nghiên cứu: % cố định tính từ giá vào đã trượt (entry = giá × (1 ± trượt))."""
    s = (limits["slip_pct_top20"] if top20 else limits["slip_pct_other"]) / 100.0
    entry = gia_song * (1 + side * s)
    return entry * (1 - side * p["sl"])



# =========================================================================== L6B = LongSập2 (01/12/2026)
# l6b_lab.py V30 (chọn theo điểm A-TRAIN, ĐẠT A-TEST + B): L6 bản tài liệu (mốc sập CỐ ĐỊNH 6h VN, xét
# 9:15–11:00 VN), cùng ngưỡng L6 (crash ≥3%, vol ≥100tr, C12…), nhưng SL = giá đóng − 3×ATR14 (15m),
# cỡ lệnh theo rủi ro cố định 2% vốn/SL (ký quỹ 20%, đòn bẩy = rủi ro/(ký quỹ×(SL+phí)) ≤ 6), TP 3%,
# khoá 70% lãi khi lãi 2,5%, giữ 24h, nghỉ coin 48h sau SL. KHÔNG nằm trong DAC_TRUNG (backtest.py không đổi).
RULES.update({
    "L6B": ("LongSập2: L6 tài liệu (sập từ 6h, đảo chiều 9:15–11:00) + SL 3×ATR15m + rủi ro 2% vốn/lệnh + nghỉ coin 48h sau SL",
            "l6b_lab.py V30 (01/12/2026)", "backtest"),
    "L6B1": ("L6B: SL = giá đóng nến tín hiệu − atr_k × ATR14 Wilder 15m (tối thiểu 0,3%)", "l6b_lab.tinh_lenh", "backtest"),
    "L6B2": ("L6B: đòn bẩy = rui_ro / ký quỹ% / (khoảng SL + 2 phí + 2 trượt + stop tệ), tối đa 6; R5 tự thoả", "l6b_lab.tinh_lenh", "backtest"),
    "L6B3": ("L6B: nghỉ coin nghi_h (48h) sau lệnh SL/LIQ", "l6b_lab.danh_muc", "backtest"),
})
SIDE["L6B"] = 1
KHUNG_TIN_HIEU["L6B"] = "15m"
# 05/12/2026 (L6B24, Tuấn Anh): L6B xét CẢ NGÀY. params L6B 'ho' = 'dinh' → mốc sập = ĐỈNH N giờ gần nhất
# (l6b24_lab.py R23: N=6, crash ≥6%, ATR3, TP3, lock 2,5%, nghỉ 48h). Không có 'ho' → bản V30 cũ (mốc 6h cố định).
# Khôi phục V30: CUA_SO_L6B = (9.25, 11.0) + bỏ 'ho' khỏi params (hoặc chép old/*_L6B24.*).
CUA_SO_L6B = (0.0, 24.0)
RULES.update({
    "L6B4": ("L6B 24h: nến 15m vừa đóng xanh & đóng > đỉnh nến trước; đỉnh = high cao nhất 4N nến trước; đáy = low thấp nhất "
             "từ đỉnh tới nến hiện tại; crash = (đỉnh − đáy)/đỉnh ≥ crash; là nến đảo chiều ĐẦU TIÊN sau đáy; sl_ref = đáy",
             "l6b24_lab.py dinh_N (05/12/2026)", "backtest"),
    "L6B5": ("L6B 24h: không giới hạn lệnh/ngày (không tính max_trades_per_day), không 1 lần/coin/ngày – thay bằng nghỉ coin "
             "nghi_h sau SL; ví riêng 500$, không dừng lỗ ngày (max_loss_day_pct_L6B=100)", "l6b24_lab.danh_muc", "backtest"),
})


def dao_chieu_L6B(k15, i):
    return k15.c[i] > k15.o[i] and k15.c[i] > k15.h[i - 1]


def dinh_N_L6B(k15, i, N):
    """(crash, sl_ref, dau_tien) theo đỉnh N giờ gần nhất – Y HỆT l6b24_lab.dinh_N."""
    W = 4 * N
    if i - W < 1:
        return None
    p = max(range(i - W, i), key=lambda q: (k15.h[q], q))
    q = min(range(p, i + 1), key=lambda x: (k15.l[x], -x))
    crash = (k15.h[p] - k15.l[q]) / k15.h[p]
    dau = not any(dao_chieu_L6B(k15, x) for x in range(q + 1, i))
    return crash, k15.l[q], dau


def _atr15_cuoi(k15, i, n=14):
    """ATR14 Wilder của nến i trên toàn bộ nến 15m có sẵn (y hệt l6b_lab.atr_wilder)."""
    a = None
    for q in range(i + 1):
        tr = k15.h[q] - k15.l[q] if q == 0 else max(k15.h[q] - k15.l[q], abs(k15.h[q] - k15.c[q - 1]),
                                                    abs(k15.l[q] - k15.c[q - 1]))
        a = tr if a is None else a + (tr - a) / n
    return a


def tin_hieu_L6B(ctx, T, p, limits):
    """(dac_trung, do_loc, ok, chan) như tin_hieu() hoặc None. dac_trung có thêm 'sl_atr', 'atr'."""
    g = gio_vn(T)
    if not (CUA_SO_L6B[0] - 1e-9 <= g <= CUA_SO_L6B[1] + 1e-9):
        return None
    if any(a - 1e-9 <= g < b - 1e-9 for a, b in p.get("gio_bo", [])):
        return None
    if p.get("ho") == "dinh":                  # L6B4: mốc sập = đỉnh N giờ gần nhất (cả ngày)
        k15 = ctx.k["15m"]
        i = k15.cuoi_da_dong(T)
        if i is None or i < 100 or not dao_chieu_L6B(k15, i):
            return None
        r = dinh_N_L6B(k15, i, int(p.get("N", 6)))
        if not r or not r[2] or r[0] < p["crash"]:
            return None
        f = {"side": 1, "gia": k15.c[i], "sl_ref": r[1], "crash": r[0], "ngay": dau_ngay_vn(T), "N": int(p.get("N", 6))}
    else:
        f = _L6_tai(ctx, T, dau_ngay_vn(T) + 6 * H)
    if not f:
        return None
    fl = do_loc(ctx, T, 1, "15m")
    if not fl:
        return None
    p2 = dict(p, bo_r5=True)                   # R5 kiểm trên cỡ lệnh thật ở lev_L6B
    chan = NGUONG["L6"](f, p2) + chan_chung("L6", fl, p2)
    k15 = ctx.k["15m"]
    i = k15.cuoi_da_dong(T)
    atr = _atr15_cuoi(k15, i)
    f = dict(f, atr=atr, sl_atr=min(f["gia"] - p.get("atr_k", 3.0) * atr, f["gia"] * (1 - BO_LOC_MAC_DINH["sl_min"])))
    return f, fl, not chan, chan


def lev_L6B(gia, sl, p, limits, top20):
    """Đòn bẩy theo rủi ro cố định (l6b_lab.tinh_lenh). None nếu quá nhỏ (<0,5) hoặc vi phạm R5."""
    s = (limits["slip_pct_top20"] if top20 else limits["slip_pct_other"]) / 100
    kc = 1 - sl / gia
    if kc <= 0:
        return None
    chi_phi = 2 * limits["fee_pct_per_side"] / 100 + 2 * s + limits["stop_extra_pct"] / 100
    lev = min(p["size"][1], p["rui_ro"] / p["size"][0] / (kc + chi_phi))
    if lev < 0.5 or kc * lev > limits["max_loss_pct_margin"] / 100 + 1e-12:
        return None
    return lev
