# -*- coding: utf-8 -*-
"""data_okx.py – lớp dữ liệu OKX v5 (CHỈ GET công khai, không khoá API) trả ĐÚNG định dạng data.py (Binance)
mà trader.py / rules.py / engine.py / report.py đang dùng. Bật bằng biến môi trường BOT_DATA=okx (data.py tự
thay các hàm của mình bằng hàm ở đây). Dùng cho bản chạy trên GitHub Actions (runner Mỹ: Binance trả 451).

Khác Binance – ghi rõ:
  • Tên coin giữ kiểu Binance trong sổ (BTCUSDT ↔ BTC-USDT-SWAP). Coin gộp của Binance (1000PEPEUSDT…) ↔ PEPE-USDT-SWAP:
    giá OKX × hệ số (1000), khối lượng coin ÷ hệ số, khối lượng USDT giữ nguyên (okx_ten_binance.json).
    Coin trùng tên nhưng KHÁC coin (giá lệch >3%: BB, INIT, ON, QNT) và coin chỉ có trên OKX → loại khỏi vũ trụ.
    Coin Binance không có trên OKX → không có nến/giá (bot bỏ qua, không lỗi).
  • Nến: /market/candles (≤300/lần, tối đa 1440 nến gần nhất, phân trang 'after'); OKX trả MỚI→CŨ → đảo lại
    tăng dần. Nến [open_ms, o, h, l, c, v_coin (volCcy ÷ hệ số), qv_USDT (volCcyQuote)]. 'Đã đóng' theo GIỜ SERVER OKX
    (/public/time) như bản Binance; cờ confirm chỉ dùng cho cache (nến confirm=0 luôn tải lại). 1d = '1Dutc' (OKX '1D'
    là giờ HK). Cache RAM: chỉ gọi mạng khi có nến mới cần (hoặc cần nến đang chạy).
  • ticker 24h: quoteVolume = volCcy24h (coin) × giá last (OKX không có khối lượng USDT 24h cho SWAP) – XẤP XỈ;
    priceChangePercent = last/open24h − 1 (24h trượt).
  • premiumIndex: /public/funding-rate?instId=ANY (fundingRate kỳ hiện tại, fundingTime = mốc thu kế tiếp) + /public/mark-price.
  • fundingRate lịch sử: /public/funding-rate-history (realizedRate). openInterest: /public/open-interest (oiCcy ÷ hệ số).
  • openInterestHist: /rubik/stat/contracts/open-interest-history (5m; oiCcy, oiUsd).
  • aggTrades → /market/history-trades (từng giao dịch, phân trang theo tradeId, 100/lần; quá toi_da_trang → None).
  • topLongShortPositionRatio: KHÔNG ánh xạ (chỉ dùng cho shadow L7) → trả [].
  • Spot cho lọc gap C1: OKX SPOT (BASE-USDT) – cùng sàn với futures OKX.
Giới hạn tốc độ: tự giãn theo từng endpoint (ít hơn hạn OKX), 429/50011 → nghỉ rồi thử lại.
"""
import collections
import json
import os
import threading
import time
import urllib.error
import urllib.parse
import urllib.request

OKX = "https://www.okx.com"
HOST_CHO_PHEP = {"www.okx.com"}
# (số request, cửa sổ giây) – đặt THẤP hơn hạn OKX công bố
GIOI_HAN = {
    "/api/v5/public/time": (8, 2), "/api/v5/market/candles": (30, 2), "/api/v5/market/history-candles": (15, 2),
    "/api/v5/market/tickers": (15, 2), "/api/v5/public/instruments": (15, 2), "/api/v5/public/funding-rate": (8, 2),
    "/api/v5/public/funding-rate-history": (8, 2), "/api/v5/public/open-interest": (15, 2),
    "/api/v5/public/mark-price": (8, 2), "/api/v5/market/history-trades": (15, 2), "/api/v5/market/trades": (50, 2),
    "/api/v5/rubik/stat/contracts/open-interest-history": (4, 2),
    "/api/v5/market/mark-price-candles": (15, 2), "/api/v5/market/history-mark-price-candles": (8, 2),
}
DUONG_DAN_CHO_PHEP = set(GIOI_HAN)
THU_MUC = os.path.dirname(os.path.abspath(__file__))
KHUNG_MS = {"1m": 60_000, "5m": 300_000, "15m": 900_000, "1h": 3_600_000, "4h": 14_400_000, "1d": 86_400_000}
BAR_OKX = {"1m": "1m", "5m": "5m", "15m": "15m", "1h": "1H", "4h": "4H", "1d": "1Dutc"}
_LECH = []                       # mẫu (giờ máy − giờ server OKX) ms
_trong_so = {"fapi": 0, "api": 0, "okx_req_1phut": 0, "okx_req_tong": 0}
_GIO_LUC = [0.0]
_KHOA = threading.Lock()
_DS_GOI = collections.defaultdict(collections.deque)     # path -> thời điểm gọi
_TAT_CA = collections.deque()                             # mọi request 60 s gần nhất
LOI_429 = [0]
KHONG_CO = set()                 # symbol Binance không có trên OKX (đã hỏi)


# ------------------------------------------------------------------ bảng tên
def _nap_bang():
    p = os.path.join(THU_MUC, "okx_ten_binance.json")
    try:
        with open(p, encoding="utf-8") as f:
            d = json.load(f)
    except Exception:
        d = {}
    bang = {k: (v[0], float(v[1])) for k, v in d.get("bang", {}).items()}
    loai = {x[0].split("-")[0] for x in d.get("lech_gia_bo_qua", [])} | {x.split("-")[0] for x in d.get("khong_co_tren_binance", [])}
    return bang, loai


BANG, LOAI = _nap_bang()
NGUOC = {v[0]: (k, v[1]) for k, v in BANG.items()}


def sang_okx(sym):
    """Tên Binance → (instId OKX SWAP, hệ số giá). 1000PEPEUSDT → ('PEPE-USDT-SWAP', 1000)."""
    if sym in NGUOC:
        b, f = NGUOC[sym]
        return f"{b}-USDT-SWAP", f
    return f"{sym[:-4]}-USDT-SWAP", 1.0


def tu_okx(inst):
    """instId OKX SWAP → (tên Binance, hệ số) hoặc (None, 1) nếu bị loại (trùng tên khác coin / chỉ có trên OKX)."""
    b = inst.split("-")[0]
    if b in BANG:
        return BANG[b][0], BANG[b][1]
    if b in LOAI:
        return None, 1.0
    return b + "USDT", 1.0


def _x(v, f):
    """Giá OKX × hệ số (1000PEPE…) làm tròn 12 chữ số có nghĩa (bỏ nhiễu dấu phẩy động); hệ số 1 → giữ nguyên."""
    return v if f == 1 else float(f"{v * f:.12g}")


# ------------------------------------------------------------------ HTTP
def _cho(path):
    n, w = GIOI_HAN.get(path, (5, 2))
    with _KHOA:
        q = _DS_GOI[path]
        while True:
            now = time.time()
            while q and now - q[0] > w:
                q.popleft()
            if len(q) < n:
                q.append(now)
                break
            time.sleep(max(0.02, w - (now - q[0]) + 0.02))
        _TAT_CA.append(now)
        while _TAT_CA and now - _TAT_CA[0] > 60:
            _TAT_CA.popleft()
        _trong_so["okx_req_1phut"] = _trong_so["fapi"] = len(_TAT_CA)
        _trong_so["okx_req_tong"] += 1


def _get(path, params=None, thu_lai=5, timeout=20):
    url = OKX + path
    p = urllib.parse.urlparse(url)
    if p.scheme != "https" or p.hostname not in HOST_CHO_PHEP or p.path not in DUONG_DAN_CHO_PHEP:
        raise ValueError("URL không nằm trong danh sách trắng: " + url)
    if params:
        url += "?" + urllib.parse.urlencode(params)
    loi = None
    for lan in range(thu_lai):
        _cho(path)
        try:
            req = urllib.request.Request(url, headers={"User-Agent": "bot-future-v2-paper"})
            with urllib.request.urlopen(req, timeout=timeout) as r:
                d = json.loads(r.read().decode("utf-8"))
            code = str(d.get("code"))
            if code == "0":
                return d.get("data", [])
            if code in ("50011", "50061", "50013", "50026"):       # quá tốc độ / hệ thống bận
                LOI_429[0] += 1
                loi = RuntimeError(f"OKX {code} {d.get('msg')}")
                time.sleep(2 * (lan + 1))
                continue
            raise LookupError(f"OKX code {code} {d.get('msg')} ({path} {params})")
        except urllib.error.HTTPError as e:
            loi = e
            if e.code == 429:
                LOI_429[0] += 1
                time.sleep(2 * (lan + 1))
            elif e.code >= 500:
                time.sleep(2 * (lan + 1))
            else:
                try:
                    body = e.read().decode("utf-8", "replace")[:200]
                except Exception:
                    body = ""
                raise LookupError(f"HTTP {e.code} {body} ({path} {params})")
        except LookupError:
            raise
        except Exception as e:
            loi = e
            time.sleep(1.5 * (lan + 1))
    raise RuntimeError(f"GET thất bại sau {thu_lai} lần: {url} ({loi})")


# ------------------------------------------------------------------ giờ server OKX
def _lay_gio():
    t0 = time.time()
    d = _get("/api/v5/public/time")
    t1 = time.time()
    srv = int(d[0]["ts"])
    _LECH.append(int((t0 + t1) / 2 * 1000) - srv)
    del _LECH[:-15]
    _GIO_LUC[0] = t1


def lech_ms():
    """Giờ máy nhanh hơn server OKX bao nhiêu ms (trung vị ≤15 mẫu /public/time, chỉnh nửa thời gian khứ hồi)."""
    if not _LECH:
        return 0
    s = sorted(_LECH)
    return s[len(s) // 2]


def gio_server_ms():
    if not _LECH or time.time() - _GIO_LUC[0] > 300:
        try:
            _lay_gio()
        except Exception:
            pass
    return int(time.time() * 1000) - lech_ms()


# ------------------------------------------------------------------ tickers (cache vài giây: nhiều hàm dùng chung 1 lần gọi)
_TK = {}


def _tickers(loai, ttl=3.0):
    c = _TK.get(loai)
    if c and time.time() - c[0] < ttl:
        return c[1]
    d = _get("/api/v5/market/tickers", {"instType": loai})
    _TK[loai] = (time.time(), d)
    return d


_INST = [0.0, None]


def _instruments():
    if _INST[1] is None or time.time() - _INST[0] > 3600:
        _INST[1] = _get("/api/v5/public/instruments", {"instType": "SWAP"})
        _INST[0] = time.time()
    return _INST[1]


def _hop_le(x):
    """SWAP USDT tuyến tính đang giao dịch, loại hàng hoá/cổ phiếu token hoá (instCategory ≠ 1)."""
    return (x.get("settleCcy") == "USDT" and x.get("ctType") == "linear" and x.get("state") == "live"
            and str(x.get("instCategory", "1")) in ("1", "") and x["instId"].endswith("-USDT-SWAP"))


def exchange_info_futures():
    """Dạng giống Binance (chỉ các khoá bot dùng)."""
    out = []
    for x in _instruments():
        if not _hop_le(x):
            continue
        s, f = tu_okx(x["instId"])
        if not s:
            continue
        ct = float(x.get("ctVal") or 1) * float(x.get("ctMult") or 1)
        step = ct * float(x.get("lotSz") or 1) / f
        out.append({"symbol": s, "contractType": "PERPETUAL", "quoteAsset": "USDT", "status": "TRADING",
                    "okx_instId": x["instId"], "okx_he_so": f, "okx_ctVal": ct,
                    "filters": [{"filterType": "MARKET_LOT_SIZE", "stepSize": str(step)},
                                {"filterType": "MIN_NOTIONAL", "notional": "5"}]})
    return {"symbols": out}


def exchange_info_spot():
    d = _tickers("SPOT", ttl=60)
    return {"symbols": [{"symbol": x["instId"].replace("-", ""), "status": "TRADING"} for x in d
                        if x["instId"].endswith("-USDT")]}


def ticker_24h():
    """{symbol: {...}} kiểu Binance: quoteVolume (XẤP XỈ = volCcy24h × last), priceChangePercent, lastPrice."""
    out = {}
    for x in _tickers("SWAP"):
        if not x["instId"].endswith("-USDT-SWAP"):
            continue
        s, f = tu_okx(x["instId"])
        if not s:
            continue
        try:
            last, op = float(x["last"]), float(x["open24h"] or 0)
            vc = float(x.get("volCcy24h") or 0)
        except (TypeError, ValueError):
            continue
        out[s] = {"symbol": s, "lastPrice": str(_x(last, f)), "openPrice": str(_x(op, f)),
                  "priceChangePercent": f"{(last / op - 1) * 100:.3f}" if op else "0",
                  "volume": str(vc / f), "quoteVolume": str(vc * last), "okx_instId": x["instId"]}
    return out


def gia_futures():
    if len(_LECH) < 3:                      # như bản Binance: lần gọi giá đầu tiên lấy mẫu giờ server
        try:
            _lay_gio()
        except Exception:
            pass
    out = {}
    for x in _tickers("SWAP"):
        if x["instId"].endswith("-USDT-SWAP") and x.get("last"):
            s, f = tu_okx(x["instId"])
            if s:
                out[s] = _x(float(x["last"]), f)
    return out


def gia_spot():
    """Giá SPOT OKX {BASEUSDT: giá} (dùng cho lọc gap C1 qua data.ban_do_spot)."""
    out = {}
    for x in _tickers("SPOT"):
        if x["instId"].endswith("-USDT") and x.get("last"):
            out[x["instId"].replace("-", "")] = float(x["last"])
    return out


class _Prem(dict):
    """premium_index: dict thường (đã tải đủ), luôn 'truthy'."""
    def __bool__(self):
        return True


_PREM = [0.0, None]


def premium_index(ttl=10.0):
    """{symbol: {mark, funding, next_funding}} – funding = fundingRate kỳ hiện tại OKX, next = fundingTime."""
    if _PREM[1] is not None and time.time() - _PREM[0] < ttl:
        return _PREM[1]
    out = _Prem()
    mark = {}
    try:
        for x in _get("/api/v5/public/mark-price", {"instType": "SWAP"}):
            mark[x["instId"]] = float(x["markPx"])
    except Exception:
        pass
    for x in _get("/api/v5/public/funding-rate", {"instId": "ANY"}):
        if not x["instId"].endswith("-USDT-SWAP"):
            continue
        s, f = tu_okx(x["instId"])
        if not s:
            continue
        try:
            out[s] = {"mark": _x(mark.get(x["instId"], 0.0), f), "funding": float(x["fundingRate"]),
                      "next_funding": int(x["fundingTime"])}
        except (TypeError, ValueError):
            continue
    _PREM[:] = [time.time(), out]
    return out


def open_interest(symbol):
    inst, f = sang_okx(symbol)
    d = _get("/api/v5/public/open-interest", {"instType": "SWAP", "instId": inst})
    return float(d[0]["oiCcy"]) / f


def ty_le_long_short(symbol, period="1h", limit=30):
    """Binance topLongShortPositionRatio – OKX không ánh xạ (chỉ shadow L7) → rỗng."""
    return []


def lich_su_funding(symbol, bat_dau_ms, ket_thuc_ms=None):
    """[(fundingTime ms, realizedRate)] tăng dần trong [bat_dau, ket_thuc]. OKX REST chỉ giữ ~3 tháng."""
    inst, _ = sang_okx(symbol)
    ket_thuc_ms = ket_thuc_ms or int(time.time() * 1000)
    out, after = {}, ket_thuc_ms + 1
    for _ in range(50):
        d = _get("/api/v5/public/funding-rate-history", {"instId": inst, "after": int(after), "limit": 100})
        if not d:
            break
        for x in d:
            t = int(x["fundingTime"])
            r = x.get("realizedRate") or x.get("fundingRate")
            if bat_dau_ms <= t <= ket_thuc_ms:
                out[t] = float(r)
        after = min(int(x["fundingTime"]) for x in d)
        if after < bat_dau_ms or len(d) < 100:
            break
    return sorted(out.items())


def giao_dich_khoang(symbol, tu_ms, den_ms, toi_da_trang=30):
    """Thay aggTrades: từng giao dịch OKX trong [tu_ms, den_ms) → [(t_ms, giá × hệ số)] tăng dần.
    None nếu quá toi_da_trang trang (100 giao dịch/trang) → người gọi coi như KHÔNG có dữ liệu chi tiết."""
    if den_ms <= tu_ms:
        return []
    inst, f = sang_okx(symbol)
    out = {}
    d = _get("/api/v5/market/history-trades", {"instId": inst, "type": 2, "after": int(den_ms), "limit": 100})
    for _ in range(toi_da_trang):
        if not d:
            break
        for x in d:
            t = int(x["ts"])
            if tu_ms <= t < den_ms:
                out[int(x["tradeId"])] = (t, _x(float(x["px"]), f))
        if min(int(x["ts"]) for x in d) < tu_ms or len(d) < 100:
            return [out[k] for k in sorted(out)]
        d = _get("/api/v5/market/history-trades", {"instId": inst, "type": 1,
                                                   "after": min(int(x["tradeId"]) for x in d), "limit": 100})
    else:
        return None
    return [out[k] for k in sorted(out)]


def nen_mark(symbol, khung, bat_dau_ms, ket_thuc_ms):
    inst, f = sang_okx(symbol)
    rows, after = {}, int(ket_thuc_ms)
    for _ in range(200):
        d = _get("/api/v5/market/history-mark-price-candles", {"instId": inst, "bar": BAR_OKX[khung],
                                                               "after": after, "limit": 100})
        if not d:
            break
        for r in d:
            rows[int(r[0])] = [int(r[0])] + [_x(float(x), f) for x in r[1:5]]
        after = min(int(r[0]) for r in d)
        if after <= bat_dau_ms:
            break
    return [rows[k] for k in sorted(rows) if bat_dau_ms <= k < ket_thuc_ms]


def oi_lich_su(symbol, period="5m", limit=289):
    """[(t_ms, OI coin (÷ hệ số), OI USD)] tăng dần – rubik open-interest-history của đúng hợp đồng SWAP."""
    inst, f = sang_okx(symbol)
    d = _get("/api/v5/rubik/stat/contracts/open-interest-history", {"instId": inst, "period": period,
                                                                    "limit": min(int(limit), 100)})
    rows = {int(r[0]): (int(r[0]), float(r[2]) / f, float(r[3])) for r in d}
    if len(rows) < limit and rows:
        d = _get("/api/v5/rubik/stat/contracts/open-interest-history",
                 {"instId": inst, "period": period, "end": min(rows) - 1, "limit": 100})
        rows.update({int(r[0]): (int(r[0]), float(r[2]) / f, float(r[3])) for r in d})
        if len(rows) < limit:
            d = _get("/api/v5/rubik/stat/contracts/open-interest-history",
                     {"instId": inst, "period": period, "end": min(rows) - 1, "limit": 100})
            rows.update({int(r[0]): (int(r[0]), float(r[2]) / f, float(r[3])) for r in d})
    return [rows[k] for k in sorted(rows)][-limit:]


# ------------------------------------------------------------------ nến
def chuyen_nen(r, f):
    """Dòng OKX [ts,o,h,l,c,vol,volCcy,volCcyQuote,confirm] → ([open_ms,o,h,l,c,v_coin,qv_usdt], confirm)."""
    return ([int(r[0]), _x(float(r[1]), f), _x(float(r[2]), f), _x(float(r[3]), f), _x(float(r[4]), f),
             float(r[6]) / f, float(r[7])], str(r[8]) == "1")


def _inst(symbol, spot):
    if spot:
        return f"{symbol[:-4]}-USDT", 1.0
    return sang_okx(symbol)


def _tai_gan_nhat(inst, bar, n, f, sau_ms=None):
    """≤ n nến MỚI NHẤT (gồm nến đang chạy) qua /market/candles (≤300/lần, tối đa ~1440 nến). Dừng sớm khi đã
    lùi tới sau_ms. Trả {open_ms: (nến, confirm)}."""
    rows, after = {}, None
    while len(rows) < n:
        lim = max(2, min(300, n - len(rows) + (1 if after is None else 0)))
        p = {"instId": inst, "bar": bar, "limit": lim}
        if after is not None:
            p["after"] = after
        d = _get("/api/v5/market/candles", p)
        if not d:
            break
        for r in d:
            rows[int(r[0])] = chuyen_nen(r, f)
        after = min(int(r[0]) for r in d)
        if len(d) < lim or (sau_ms is not None and after <= sau_ms):
            break
    return rows


_RAM = {}          # (inst, bar) -> {open_ms: (nến, confirm)}


def nen_gan_day(symbol, khung, so_nen, spot=False, giu_nen_chay=False):
    """`so_nen` nến ĐÃ ĐÓNG gần nhất (theo GIỜ SERVER OKX), + nến đang chạy nếu giu_nen_chay – như bản Binance.
    Cache RAM: nến đã đóng VÀ confirm=1 giữ lại; chỉ tải phần thiếu. Coin không có trên OKX → []."""
    if symbol in KHONG_CO and not spot:
        return []
    inst, f = _inst(symbol, spot)
    bar, dur = BAR_OKX[khung], KHUNG_MS[khung]
    now = gio_server_ms()
    moc = now // dur * dur                    # open_ms nến đang chạy
    key = (inst, bar)
    c = _RAM.setdefault(key, {})
    dau = moc - so_nen * dur                  # open_ms nến đã đóng cũ nhất cần
    du = all((t in c and c[t][1]) for t in range(dau, moc, dur)) if c else False
    if not (du and not giu_nen_chay):
        xac_nhan = [t for t, v in c.items() if v[1]]
        cuoi = max(xac_nhan) if xac_nhan else None
        if cuoi is not None and min(c) <= dau and all(t in c for t in range(dau, cuoi + dur, dur)):
            thieu = (moc - cuoi) // dur + 1
            moi = _tai_gan_nhat(inst, bar, int(thieu) + 1, f, sau_ms=cuoi)
        else:
            try:
                moi = _tai_gan_nhat(inst, bar, so_nen + 2, f)
            except LookupError:
                if not spot:
                    KHONG_CO.add(symbol)
                return []
        c.update(moi)
        if len(c) > max(so_nen, 1000) + 50:
            for t in sorted(c)[:len(c) - max(so_nen, 1000) - 50]:
                del c[t]
    now = gio_server_ms()
    ds = [c[t][0] for t in sorted(c) if t >= dau or t + dur > now]
    da_dong = [b for b in ds if b[0] + dur <= now][-so_nen:]
    if giu_nen_chay:
        chay = [b for b in ds if b[0] + dur > now]
        return [list(b) for b in da_dong + chay[-1:]]
    return [list(b) for b in da_dong]


def nen_dong_cache(symbol, khung, so_nen):
    """Như bản Binance: `so_nen` nến ĐÃ ĐÓNG gần nhất, cache RAM (nen_gan_day đã cache)."""
    return nen_gan_day(symbol, khung, so_nen)


def nen(symbol, khung, so_ngay=None, bat_dau_ms=None, spot=False, dung_cache=True, chi_da_dong=True):
    """Nến lịch sử (không cache đĩa) qua /market/history-candles (100/lần) – chỉ cho công cụ, trader không dùng."""
    inst, f = _inst(symbol, spot)
    bar, dur = BAR_OKX[khung], KHUNG_MS[khung]
    now = gio_server_ms()
    if bat_dau_ms is None:
        bat_dau_ms = now - int(so_ngay * 86_400_000)
    bat_dau_ms = bat_dau_ms // dur * dur
    rows = _tai_gan_nhat(inst, bar, 300, f)
    after = min(rows) if rows else None
    while after is not None and after > bat_dau_ms:
        d = _get("/api/v5/market/history-candles", {"instId": inst, "bar": bar, "after": after, "limit": 100})
        if not d:
            break
        for r in d:
            rows[int(r[0])] = chuyen_nen(r, f)
        after = min(int(r[0]) for r in d)
    ds = [rows[t][0] for t in sorted(rows) if t >= bat_dau_ms]
    return [b for b in ds if b[0] + dur <= now] if chi_da_dong else ds


# ------------------------------------------------------------------ danh sách coin
STABLE = {"USDCUSDT", "FDUSDUSDT", "TUSDUSDT", "BUSDUSDT", "USDPUSDT", "DAIUSDT", "EURUSDT",
          "USDEUSDT", "XUSDUSDT", "BFUSDUSDT", "RLUSDUSDT", "USD1USDT",
          "PAXGUSDT", "XAUTUSDT", "XAUUSDT", "XAGUSDT"}


def ban_do_spot(sym_fut, spot_syms):
    base = sym_fut[:-4]
    for tien_to, he_so in (("1000000", 1_000_000), ("1000", 1000), ("1M", 1_000_000)):
        if base.startswith(tien_to) and base[len(tien_to):] + "USDT" in spot_syms:
            return base[len(tien_to):] + "USDT", he_so
    if sym_fut in spot_syms:
        return sym_fut, 1
    return None, 1


def danh_sach_coin(top_n=40, vol_min=0.0):
    """F1 trên OKX: USDT-SWAP đang giao dịch (loại hàng hoá/cổ phiếu token hoá, trùng tên khác coin), xếp theo
    khối lượng USDT 24h XẤP XỈ (volCcy24h × last)."""
    hop_le = set()
    for x in _instruments():
        if _hop_le(x):
            s, _ = tu_okx(x["instId"])
            if s:
                hop_le.add(s)
    tk = ticker_24h()
    ds = [(float(tk[s]["quoteVolume"]), s) for s in hop_le
          if s in tk and s not in STABLE and s.isascii() and s.isalnum()]
    ds.sort(reverse=True)
    return [s for v, s in ds if v >= vol_min][:top_n], {s: v for v, s in ds}


def thong_tin_lot(info=None):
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


# tên được data.py thay khi BOT_DATA=okx
XUAT = ["_LECH", "_trong_so", "_get", "lech_ms", "gio_server_ms", "exchange_info_futures", "exchange_info_spot",
        "ticker_24h", "gia_futures", "gia_spot", "premium_index", "open_interest", "ty_le_long_short",
        "lich_su_funding", "giao_dich_khoang", "nen_mark", "oi_lich_su", "nen", "nen_gan_day", "nen_dong_cache",
        "STABLE", "ban_do_spot", "danh_sach_coin", "thong_tin_lot", "KHUNG_MS"]
NGUON = "OKX"

if __name__ == "__main__":
    ds, vol = danh_sach_coin(10)
    print("Top 10 volume OKX:", [(s, round(vol[s] / 1e6)) for s in ds])
    print("BTC 1h nến cuối:", nen_gan_day("BTCUSDT", "1h", 2)[-1], "lệch giờ", lech_ms(), "ms")
    print("request:", _trong_so)
