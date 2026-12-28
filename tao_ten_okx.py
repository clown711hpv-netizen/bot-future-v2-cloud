# -*- coding: utf-8 -*-
"""tao_ten_okx.py – (chạy ở MÁY LOCAL, nơi còn gọi được Binance) dựng bảng tên OKX → tên Binance + hệ số giá.

OKX USDT-SWAP đặt tên theo coin gốc (PEPE-USDT-SWAP, giá 1 PEPE) còn Binance có hợp đồng gộp
(1000PEPEUSDT, giá 1000 PEPE). Bot giữ tên/giá kiểu Binance trong sổ → adapter nhân giá OKX × hệ số.
Kiểm chéo giá (lệch ≤ 3%) để không ghép nhầm. Ghi okx_ten_binance.json.
"""
import json
import os
import urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))


def get(url):
    with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": "map"}), timeout=30) as r:
        return json.loads(r.read())


def main():
    bi = get("https://fapi.binance.com/fapi/v1/exchangeInfo")
    bsym = {s["symbol"] for s in bi["symbols"] if s.get("contractType") == "PERPETUAL" and s.get("quoteAsset") == "USDT"}
    bgia = {d["symbol"]: float(d["price"]) for d in get("https://fapi.binance.com/fapi/v1/ticker/price")}
    ok = get("https://www.okx.com/api/v5/market/tickers?instType=SWAP")["data"]
    ogia = {d["instId"]: float(d["last"]) for d in ok if d["instId"].endswith("-USDT-SWAP")}
    bang, lech, khong = {}, [], []
    for inst, g in sorted(ogia.items()):
        base = inst.split("-")[0]
        cand = [(base + "USDT", 1), ("1000" + base + "USDT", 1000), ("1000000" + base + "USDT", 1_000_000),
                ("1M" + base + "USDT", 1_000_000)]
        hit = None
        for s, f in cand:
            if s in bsym and s in bgia and g > 0:
                r = bgia[s] / (g * f)
                if 0.97 <= r <= 1.03:
                    hit = (s, f)
                    break
                lech.append((inst, s, f, round(r, 4)))
        if hit is None:
            khong.append(inst)
            continue
        if hit != (base + "USDT", 1):
            bang[base] = list(hit)
    out = {"_ghi_chu": "OKX base → [tên Binance, hệ số giá]. Chỉ ghi coin KHÁC quy tắc mặc định (BASE-USDT-SWAP ↔ BASEUSDT, hệ số 1). "
                       "Dựng bởi tao_ten_okx.py (máy local, so giá Binance/OKX lệch ≤3%).",
           "bang": bang, "lech_gia_bo_qua": lech, "khong_co_tren_binance": khong}
    with open(os.path.join(HERE, "okx_ten_binance.json"), "w", encoding="utf-8") as f:
        json.dump(out, f, ensure_ascii=False, indent=1)
    print(f"OKX USDT-SWAP {len(ogia)}; ghép khác mặc định {len(bang)}: {bang}")
    print(f"lệch giá (bỏ): {lech}")
    print(f"không có trên Binance: {len(khong)}")


if __name__ == "__main__":
    main()
