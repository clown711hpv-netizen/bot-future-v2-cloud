# -*- coding: utf-8 -*-
"""data.py – lấy dữ liệu CÔNG KHAI của Binance (chỉ GET, không khóa API, không endpoint đặt lệnh).

Chỉ cho phép 2 host: fapi.binance.com (Futures USDT-M) và api.binance.com (Spot).
Có cache nến trên đĩa (cache/<thị trường>_<symbol>_<khung>.csv), thử lại khi lỗi mạng,
và tự chậm lại khi trọng số (X-MBX-USED-WEIGHT-1M) gần chạm giới hạn.
"""
import json
import os
import time
import urllib.error
import urllib.parse
import urllib.request

FAPI = "https://fapi.binance.com"
SAPI = "https://api.binance.com"
HOST_CHO_PHEP = {"fapi.binance.com", "api.binance.com"}
# Danh sách trắng đường dẫn: CHỈ các endpoint đọc dữ liệu công khai.
DUONG_DAN_CHO_PHEP = {
    "/fapi/v1/klines", "/fapi/v1/ticker/24hr", "/fapi/v1/ticker/price", "/fapi/v1/exchangeInfo",
    "/fapi/v1/premiumIndex", "/fapi/v1/fundingRate", "/fapi/v1/openInterest",
    "/futures/data/topLongShortPositionRatio",
    "/fapi/v1/aggTrades", "/fapi/v1/markPriceKlines", "/futures/data/openInterestHist",   # 15/12 SBkhop
    "/api/v3/klines", "/api/v3/ticker/price", "/api/v3/exchangeInfo",
}
THU_MUC = os.path.dirname(os.path.abspath(__file__))
CACHE = os.path.join(THU_MUC, "cache")
KHUNG_MS = {"1m": 60_000, "5m": 300_000, "15m": 900_000, "1h": 3_600_000, "4h": 14_400_000, "1d": 86_400_000}
_trong_so = {"fapi": 0, "api": 0}
_LECH = []             # mẫu (giờ máy − giờ server theo header Date) ms; Date làm tròn xuống giây → luôn ≥ lệch thật


def _ghi_lech(date_hdr):
    """Ghi lệch đồng hồ máy so với Binance (từ 01/12/2026 trader dùng cho MỌI setup)."""
    if not date_hdr:
        return
    try:
        import email.utils
        srv = email.utils.parsedate_to_datetime(date_hdr).timestamp()
        _LECH.append(int((time.time() - srv) * 1000))
        del _LECH[:-15]
    except Exception:
        pass


def lech_ms():
    """Giờ máy nhanh hơn server bao nhiêu ms (trung vị 15 mẫu gần nhất; ước lượng thiên về lớn → an toàn
    khi xét 'nến đã đóng'). 0 nếu chưa có mẫu."""
    if not _LECH:
        return 0
    s = sorted(_LECH)
    return s[len(s) // 2]


def gio_server_ms():
    return int(time.time() * 1000) - lech_ms()


def _get(url, params=None, thu_lai=5, timeout=20):
    """GET JSON có kiểm danh sách trắng + thử lại + nghỉ khi bị 429/418."""
    p = urllib.parse.urlparse(url)
    if p.scheme != "https" or p.hostname not in HOST_CHO_PHEP or p.path not in DUONG_DAN_CHO_PHEP:
        raise ValueError("URL không nằm trong danh sách trắng: " + url)
    if params:
        url = url + "?" + urllib.parse.urlencode(params)
    loi = None
    for lan in range(thu_lai):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": "bot-future-v2-paper"})
            with urllib.request.urlopen(req, timeout=timeout) as r:
                _ghi_lech(r.headers.get("Date"))
                w = r.headers.get("X-MBX-USED-WEIGHT-1M")
                if w:
                    k = "fapi" if p.hostname.startswith("fapi") else "api"
                    _trong_so[k] = int(w)
                    gioi_han = 2400 if k == "fapi" else 6000
                    if int(w) > gioi_han * 0.75:
                        time.sleep(15)       # gần chạm giới hạn → nghỉ cho cửa sổ 1 phút trôi qua
                return json.loads(r.read().decode("utf-8"))
        except urllib.error.HTTPError as e:
            loi = e
            if e.code in (429, 418):
                ra = e.headers.get("Retry-After")
                time.sleep(min(120, int(ra) if ra and ra.isdigit() else 30 * (lan + 1)))
            elif e.code >= 500:
                time.sleep(2 * (lan + 1))
            else:
                raise
        except Exception as e:   # mạng chập chờn, timeout
            loi = e
            time.sleep(2 * (lan + 1))
    raise RuntimeError(f"GET thất bại sau {thu_lai} lần: {url} ({loi})")


# ------------------------------------------------------------------ thông tin sàn / giá
def exchange_info_futures():
    return _get(FAPI + "/fapi/v1/exchangeInfo")


def exchange_info_spot():
    return _get(SAPI + "/api/v3/exchangeInfo", {"permissions": "SPOT"})


def ticker_24h():
    """{symbol: {...}} của Futures 24h."""
    return {d["symbol"]: d for d in _get(FAPI + "/fapi/v1/ticker/24hr")}


def gia_futures():
    return {d["symbol"]: float(d["price"]) for d in _get(FAPI + "/fapi/v1/ticker/price")}


def gia_spot():
    return {d["symbol"]: float(d["price"]) for d in _get(SAPI + "/api/v3/ticker/price")}


def premium_index():
    """{symbol: {markPrice, lastFundingRate, nextFundingTime}}."""
    out = {}
    for d in _get(FAPI + "/fapi/v1/premiumIndex"):
        out[d["symbol"]] = {"mark": float(d["markPrice"]), "funding": float(d["lastFundingRate"]),
                            "next_funding": int(d["nextFundingTime"])}
    return out


def open_interest(symbol):
    return float(_get(FAPI + "/fapi/v1/openInterest", {"symbol": symbol})["openInterest"])


def ty_le_long_short(symbol, period="1h", limit=30):
    """topLongShortPositionRatio – Binance chỉ giữ ~30 ngày → quy tắc dùng nó là 'live-only'."""
    return _get(FAPI + "/futures/data/topLongShortPositionRatio",
                {"symbol": symbol, "period": period, "limit": limit})


def lich_su_funding(symbol, bat_dau_ms, ket_thuc_ms=None):
    """[(time_ms, rate)] tăng dần."""
    out, t = [], bat_dau_ms
    ket_thuc_ms = ket_thuc_ms or int(time.time() * 1000)
    while t < ket_thuc_ms:
        d = _get(FAPI + "/fapi/v1/fundingRate", {"symbol": symbol, "startTime": t,
                                                 "endTime": ket_thuc_ms, "limit": 1000})
        if not d:
            break
        out += [(int(x["fundingTime"]), float(x["fundingRate"])) for x in d]
        if len(d) < 1000:
            break
        t = int(d[-1]["fundingTime"]) + 1
    return out


def giao_dich_khoang(symbol, tu_ms, den_ms, toi_da_trang=30):
    """aggTrades công khai trong [tu_ms, den_ms) → [(t_ms, giá)] tăng dần theo thời gian (15/12/2026 SBkhop).
    Trả None nếu lấy không đủ (quá nhiều trang / lỗi) → người gọi coi như KHÔNG có dữ liệu chi tiết."""
    if den_ms <= tu_ms:
        return []
    out = []
    d = _get(FAPI + "/fapi/v1/aggTrades", {"symbol": symbol, "startTime": int(tu_ms), "endTime": int(den_ms) - 1,
                                           "limit": 1000})
    for _ in range(toi_da_trang):
        out += [(int(x["T"]), float(x["p"])) for x in d if tu_ms <= int(x["T"]) < den_ms]
        if len(d) < 1000 or int(d[-1]["T"]) >= den_ms - 1:
            return out
        d = _get(FAPI + "/fapi/v1/aggTrades", {"symbol": symbol, "fromId": int(d[-1]["a"]) + 1, "limit": 1000})
        if not d:
            return out
    return None


def nen_mark(symbol, khung, bat_dau_ms, ket_thuc_ms):
    """markPriceKlines [open_ms, o, h, l, c] trong [bat_dau, ket_thuc) (15/12/2026 SBkhop, chỉ để đối chiếu)."""
    out, t = [], bat_dau_ms
    while t < ket_thuc_ms:
        d = _get(FAPI + "/fapi/v1/markPriceKlines", {"symbol": symbol, "interval": khung, "startTime": int(t),
                                                     "endTime": int(ket_thuc_ms) - 1, "limit": 1500})
        if not d:
            break
        out += [[int(x[0]), float(x[1]), float(x[2]), float(x[3]), float(x[4])] for x in d]
        if len(d) < 1500:
            break
        t = int(d[-1][0]) + KHUNG_MS[khung]
    return out


def oi_lich_su(symbol, period="5m", limit=289):
    """/futures/data/openInterestHist → [(t_ms, sumOpenInterest, sumOpenInterestValue)] tăng dần."""
    d = _get(FAPI + "/futures/data/openInterestHist", {"symbol": symbol, "period": period, "limit": limit})
    return [(int(x["timestamp"]), float(x["sumOpenInterest"]), float(x["sumOpenInterestValue"])) for x in d]


# ------------------------------------------------------------------ nến
def _tai_nen(spot, symbol, khung, bat_dau_ms, ket_thuc_ms):
    """Tải nến [open_ms, o, h, l, c, v, quote_v] trong [bat_dau, ket_thuc)."""
    url = (SAPI + "/api/v3/klines") if spot else (FAPI + "/fapi/v1/klines")
    lim = 1000 if spot else 1500
    out, t = [], bat_dau_ms
    while t < ket_thuc_ms:
        d = _get(url, {"symbol": symbol, "interval": khung, "startTime": t,
                       "endTime": ket_thuc_ms - 1, "limit": lim})
        if not d:
            break
        for x in d:
            out.append([int(x[0]), float(x[1]), float(x[2]), float(x[3]), float(x[4]),
                        float(x[5]), float(x[7])])
        if len(d) < lim:
            break
        t = int(d[-1][0]) + KHUNG_MS[khung]
    return out


def nen(symbol, khung, so_ngay=None, bat_dau_ms=None, spot=False, dung_cache=True, chi_da_dong=True):
    """Nến có cache đĩa. Trả list [open_ms, o, h, l, c, v, qv]; mặc định bỏ nến chưa đóng (theo giờ server)."""
    if not _LECH:
        try:
            _get(FAPI + "/fapi/v1/ticker/price", {"symbol": "BTCUSDT"})    # lấy 1 mẫu lệch giờ
        except Exception:
            pass
    bay_gio = gio_server_ms()                  # 01/12/2026: không ghi nến server chưa đóng vào cache
    dur = KHUNG_MS[khung]
    if bat_dau_ms is None:
        bat_dau_ms = bay_gio - int(so_ngay * 86_400_000)
    bat_dau_ms = bat_dau_ms // dur * dur
    ten = os.path.join(CACHE, f"{'spot' if spot else 'fut'}_{symbol}_{khung}.csv")
    co = []
    if dung_cache and os.path.exists(ten):
        with open(ten, encoding="utf-8") as f:
            for dong in f:
                p = dong.strip().split(",")
                if len(p) == 7:
                    co.append([int(p[0])] + [float(x) for x in p[1:]])
    moi = []
    if not co or co[0][0] > bat_dau_ms:
        moi = _tai_nen(spot, symbol, khung, bat_dau_ms, (co[0][0] if co else bay_gio))
    tu = (co[-1][0] + dur) if co else (moi[-1][0] + dur if moi else bat_dau_ms)
    sau = _tai_nen(spot, symbol, khung, tu, bay_gio) if tu < bay_gio else []
    gop = {b[0]: b for b in moi + co + sau}
    ds = [gop[k] for k in sorted(gop)]
    # nến chưa đóng không ghi vào cache
    da_dong = [b for b in ds if b[0] + dur <= bay_gio]
    if dung_cache:
        os.makedirs(CACHE, exist_ok=True)
        tmp = ten + f".{os.getpid()}.tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            for b in da_dong:
                f.write(",".join(str(x) for x in b) + "\n")
        os.replace(tmp, ten)
    ds = da_dong if chi_da_dong else ds
    return [b for b in ds if b[0] >= bat_dau_ms]


def nen_gan_day(symbol, khung, so_nen, spot=False, giu_nen_chay=False):
    """Nến mới nhất (không cache) – dùng cho chạy thật. Bỏ nến chưa đóng (trừ khi giu_nen_chay)."""
    url = (SAPI + "/api/v3/klines") if spot else (FAPI + "/fapi/v1/klines")
    d = _get(url, {"symbol": symbol, "interval": khung, "limit": min(so_nen + 1, 1000 if spot else 1500)})
    bay_gio = gio_server_ms()                  # 01/12/2026: 'đã đóng' theo GIỜ SERVER (máy nhanh ~87 s)
    return [[int(x[0]), float(x[1]), float(x[2]), float(x[3]), float(x[4]), float(x[5]), float(x[7])]
            for x in d if giu_nen_chay or int(x[0]) + KHUNG_MS[khung] <= bay_gio]


# ------------------------------------------------------------------ cache RAM nến ĐÃ ĐÓNG (setup DK/DKN, 30/11/2026)
_NEN_RAM = {}          # (symbol, khung) -> list nến đã đóng, tăng dần


def nen_dong_cache(symbol, khung, so_nen):
    """`so_nen` nến ĐÃ ĐÓNG gần nhất, giữ trong RAM. Chỉ gọi mạng khi đã có nến mới đóng:
    lần đầu tải đủ (limit ≤499 → weight 2), sau đó chỉ tải phần thiếu (limit nhỏ → weight 1)."""
    dur = KHUNG_MS[khung]
    bay_gio = gio_server_ms()                         # 'đã đóng' theo GIỜ SERVER (máy có thể lệch)
    moc_cuoi = bay_gio // dur * dur - dur            # open_ms của nến đã đóng mới nhất
    key = (symbol, khung)
    c = _NEN_RAM.get(key)
    if c and c[-1][0] >= moc_cuoi:
        return c[-so_nen:]
    thieu = (moc_cuoi - c[-1][0]) // dur if c else None
    if c and 0 < thieu <= 90:
        moi = nen_gan_day(symbol, khung, int(thieu) + 2, giu_nen_chay=True)
        gop = {b[0]: b for b in c}
        gop.update({b[0]: b for b in moi})
        c = [gop[k] for k in sorted(gop)]
    else:
        c = nen_gan_day(symbol, khung, so_nen, giu_nen_chay=True)     # limit = so_nen+1 (gồm nến đang chạy)
    bay_gio = gio_server_ms()
    c = [b for b in c if b[0] + dur <= bay_gio]       # bỏ nến server chưa đóng
    c = c[-max(so_nen, 1):]
    _NEN_RAM[key] = c
    return c


# ------------------------------------------------------------------ danh sách coin (F1, F2)
STABLE = {"USDCUSDT", "FDUSDUSDT", "TUSDUSDT", "BUSDUSDT", "USDPUSDT", "DAIUSDT", "EURUSDT",
          "USDEUSDT", "XUSDUSDT", "BFUSDUSDT", "RLUSDUSDT", "USD1USDT",
          # không phải coin (vàng token hoá) – tài liệu chỉ nói về coin
          "PAXGUSDT", "XAUTUSDT", "XAUUSDT", "XAGUSDT"}


def ban_do_spot(sym_fut, spot_syms):
    """Ánh xạ symbol Futures → (symbol Spot, hệ số). Ví dụ 1000PEPEUSDT → (PEPEUSDT, 1000)."""
    base = sym_fut[:-4]
    for tien_to, he_so in (("1000000", 1_000_000), ("1000", 1000), ("1M", 1_000_000)):
        if base.startswith(tien_to) and base[len(tien_to):] + "USDT" in spot_syms:
            return base[len(tien_to):] + "USDT", he_so
    if sym_fut in spot_syms:
        return sym_fut, 1
    return None, 1


def danh_sach_coin(top_n=40, vol_min=0.0):
    """F1: USDT perpetual đang TRADING; xếp theo volume Future 24h (USD) giảm dần."""
    info = exchange_info_futures()
    hop_le = {s["symbol"] for s in info["symbols"]
              if s.get("contractType") == "PERPETUAL" and s.get("quoteAsset") == "USDT"
              and s.get("status") == "TRADING"}
    tk = ticker_24h()
    ds = [(float(tk[s]["quoteVolume"]), s) for s in hop_le
          if s in tk and s not in STABLE and s.isascii() and s.isalnum()]
    ds.sort(reverse=True)
    return [s for v, s in ds if v >= vol_min][:top_n], {s: v for v, s in ds}


def thong_tin_lot(info=None):
    """{symbol: (stepSize, minNotional)} – dùng để làm tròn khối lượng giấy cho giống thật."""
    info = info or exchange_info_futures()
    out = {}
    for s in info["symbols"]:
        step, mn = 0.001, 5.0
        for f in s.get("filters", []):
            if f["filterType"] == "MARKET_LOT_SIZE":
                step = float(f["stepSize"])
            if f["filterType"] == "MIN_NOTIONAL":
                mn = float(f.get("notional", 5))
        out[s["symbol"]] = (step, mn)
    return out


# ------------------------------------------------------------------ 28/12/2026: chế độ OKX (GitHub Actions)
# BOT_DATA=okx → mọi hàm dữ liệu ở trên được thay bằng bản OKX (data_okx.py) cùng định dạng. Mặc định: Binance.
NGUON = "Binance"
if os.environ.get("BOT_DATA", "").lower() == "okx":
    import data_okx as _okx
    for _k in _okx.XUAT:
        globals()[_k] = getattr(_okx, _k)
    NGUON = _okx.NGUON


if __name__ == "__main__":
    ds, vol = danh_sach_coin(10)
    print("Top 10 volume:", [(s, round(vol[s] / 1e6)) for s in ds])
    print("BTC 1h nến cuối:", nen_gan_day("BTCUSDT", "1h", 2)[-1])
    print("Trọng số đã dùng:", _trong_so)
