# -*- coding: utf-8 -*-
"""chay_cloud.py – bot-future-v2 GIẢ LẬP (ShortSáng SB + DuKích DK) chạy trên GitHub Actions, dữ liệu OKX USDT-SWAP.

⛔ KHÔNG giao dịch thật, KHÔNG API key. Logic giao dịch = trader.py/engine.py/rules.py y nguyên (tham số params.json,
limits.json, bat_tay.json đọc lại MỖI VÒNG như bản local). Chỉ đổi lớp dữ liệu: BOT_DATA=okx (data_okx.py).
Một lượt:
  1) trader.khoi_dong() (như main local: nạp state, ghi bù sb_dong_lenh, log KHOI_DONG – giờ server OKX).
  2) XÉT BÙ khoảng hở giữa 2 lượt cho lệnh đang mở: SB – vòng đầu tự duyệt nến 1m OKX từ con trỏ sb_xong (≤999 nến,
     engine.sb_buoc); DK – duyệt nến 1m đã đóng từ t_kiem (≤999 nến) bằng logic khớp cũ (_quan_ly_nen_cu).
  3) Vòng lặp mot_vong mỗi ~15 s tới hạn (mặc định 5h45m); sau mỗi vòng chạy report.py → có tin vào/ra lệnh thì gửi
     Telegram (tin + bảng trạng thái), KHÔNG gửi cảnh báo lỗi/định kỳ.
  4) Lưu + commit state/trades/csv/log mỗi ~12 phút và khi thoát (kể cả SIGTERM).
Lệnh:  python chay_cloud.py [--phut 345] [--giay 15] [--git] [--thu-tele]
"""
import argparse
import contextlib
import html
import io
import json
import os
import signal
import subprocess
import sys
import time
import traceback
import urllib.parse
import urllib.request

os.environ.setdefault("BOT_DATA", "okx")
os.environ.setdefault("BOT_CHI_SETUP_BAT", "1")
HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import data          # noqa: E402
import trader as T   # noqa: E402
import report        # noqa: E402

FILES = ["state.json", "trades.csv", "trader.log", "shadow.csv", "sb_vao_lenh.csv", "sb_dong_lenh.csv",
         "report_seen.json", "logs"]
COMMIT_MOI_S = 12 * 60
LOG_TOI_DA = 2_000_000          # trader.log / shadow.csv > 2 MB → chuyển sang logs/ (giữ repo nhẹ)
DUNG = [False]


def g(*a):
    return subprocess.run(["git", *a], cwd=HERE, capture_output=True, text=True)


def git_commit(msg):
    g("add", *[f for f in FILES if os.path.exists(os.path.join(HERE, f))])
    if g("diff", "--cached", "--quiet").returncode == 0:
        return True
    g("commit", "-q", "-m", msg)
    r = None
    for i in range(4):
        g("pull", "--rebase", "-X", "theirs", "-q")      # file của bot thắng nếu trùng (người sửa tay chỉ sửa params/limits)
        r = g("push", "-q")
        if r.returncode == 0:
            return True
        time.sleep(3 * (i + 1))
    print("⚠ push lỗi:", (r.stderr if r else "")[-300:], flush=True)
    return False


def gui_telegram(msg):
    tok, chat = os.environ.get("TELEGRAM_BOT_TOKEN"), os.environ.get("TELEGRAM_CHAT_ID")
    if not tok or not chat:
        return False
    parts = msg.split("```")
    body = "\n".join(x for x in ((f"<pre>{html.escape(p.strip(chr(10)))}</pre>" if i % 2 else html.escape(p.strip(chr(10))))
                                 for i, p in enumerate(parts)) if x)
    d = urllib.parse.urlencode({"chat_id": chat, "text": body[:4096], "parse_mode": "HTML",
                                "disable_web_page_preview": "true"}).encode()
    urllib.request.urlopen(urllib.request.Request(f"https://api.telegram.org/bot{tok}/sendMessage", data=d),
                           timeout=20).read()
    return True


def bao_tele():
    """Chạy report.main() như cron local; có tin (vào/ra lệnh) → gửi Telegram. Lỗi chỉ ghi trader.log."""
    buf = io.StringIO()
    cu = sys.argv
    sys.argv = ["report.py"]
    try:
        with contextlib.redirect_stdout(buf):
            report.main()
    except Exception as e:
        T.log(f"LOI report (cloud): {e!r} {traceback.format_exc().splitlines()[-1]}")
        return
    finally:
        sys.argv = cu
    s = buf.getvalue().strip()
    if s:
        try:
            ok = gui_telegram(s)
            T.log(f"TELEGRAM {'đã gửi' if ok else 'KHÔNG gửi (thiếu secret)'} {len(s)} ký tự: {s.splitlines()[0][:120]}")
        except Exception as e:
            T.log(f"LOI gửi Telegram: {type(e).__name__}")


def xoay_file(ten):
    p = os.path.join(HERE, ten)
    if os.path.exists(p) and os.path.getsize(p) > LOG_TOI_DA:
        os.makedirs(os.path.join(HERE, "logs"), exist_ok=True)
        goc, duoi = os.path.splitext(ten)
        dich = os.path.join(HERE, "logs", f"{goc}_{time.strftime('%Y%m%d_%H%M', time.gmtime())}{duoi}")
        if duoi == ".csv":                       # giữ tiêu đề cho file mới
            with open(p, encoding="utf-8") as f:
                dau = f.readline()
            os.replace(p, dich)
            with open(p, "w", encoding="utf-8") as f:
                f.write(dau)
        else:
            os.replace(p, dich)
        return dich
    return None


def xet_bu(state):
    """Khoảng hở giữa 2 lượt: DK (khớp cũ) duyệt nến 1m ĐÃ ĐÓNG từ t_kiem (≤999 nến). SB tự bù ở vòng đầu (sb_xong)."""
    limits = T.doc_json("limits")
    now = T.bay_gio()
    for pos in list(state.get("vi_the", [])):
        sym = pos["sym"]
        try:
            ho = (now - pos.get("t_kiem", now)) / 1000
            if pos.get("khop_sb"):
                T.log(f"XET_BU {pos['setup']} {sym}: hở {ho:.0f}s – vòng đầu duyệt nến 1m OKX từ con trỏ sb_xong "
                      f"{T.gio_vn_str(pos.get('sb_xong') or pos['t_open'])} (engine.sb_buoc)")
                continue
            n = max(2, min(999, int((now - pos["t_kiem"]) / 60000) + 2))
            nen = data.nen_gan_day(sym, "1m", n)
            r = T._quan_ly_nen_cu(state, pos, nen, None, limits, now)
            if r:
                T.log(f"XET_BU {pos['setup']} {sym}: chạm {r} trong khoảng hở {ho:.0f}s ({len(nen)} nến 1m)")
            else:
                pos["t_kiem"] = now
                T.log(f"XET_BU {pos['setup']} {sym}: {len(nen)} nến 1m (hở {ho:.0f}s) không chạm SL/TP")
        except Exception as e:
            T.log(f"LOI xét bù {sym}: {e!r}")
    T.save(state)


def chay(phut, giay, co_git):
    t_bat = time.time()
    han = t_bat + phut * 60
    for f in ("trader.log", "shadow.csv"):
        d = xoay_file(f)
        if d:
            print("đã chuyển", f, "→", d, flush=True)
    state = T.khoi_dong(False, giay)
    try:
        co = {s["symbol"] for s in data.exchange_info_futures()["symbols"]}
        params = T.doc_json("params", {}) or {}
        thieu = [s for s in params.get("top20", []) if s not in co]
        import data_okx
        data_okx.KHONG_CO.update(thieu)
    except Exception as e:
        thieu = f"lỗi {e!r}"
    cuoi = state.get("t_vong_cuoi_ms")
    ho = (T.bay_gio() - cuoi) / 1000 if cuoi else None
    T.log(f"CLOUD_KHOI_DONG GitHub Actions run {os.environ.get('GITHUB_RUN_ID', 'local')} – dữ liệu OKX, setup bật "
          f"{sorted(T.bat_tay())} | hở với vòng cuối lượt trước {('%.0fs' % ho) if ho is not None else 'n/a'} | hạn "
          f"{T.gio_vn_str(int(han * 1000) - data.lech_ms())} VN | top20 DK không có trên OKX (bỏ qua): {thieu}")
    xet_bu(state)
    t_am = time.time()                       # làm nóng cache nến DK (lần chấm đầu không mất ~17 s)
    for sym in (T.doc_json("params", {}) or {}).get("top20", []):
        for kh, n_ in (("1h", 498), ("15m", 498), ("4h", 298)):
            try:
                data.nen_dong_cache(sym, kh, n_)
            except Exception as e:
                T.log(f"LOI làm nóng nến {sym} {kh}: {e!r}")
    print(f"làm nóng cache nến DK {time.time() - t_am:.1f}s", flush=True)
    lt = {"bat_dau": T.gio_vn_str(), "run": os.environ.get("GITHUB_RUN_ID"), "ho_truoc_s": round(ho, 1) if ho else None,
          "vong": 0, "khoang_tb_s": None, "khoang_max_s": None, "mot_vong_tb_s": None, "mot_vong_max_s": None}
    lan_commit = time.time()
    if co_git:
        git_commit("FutureV2: khởi động lượt")
    tong = mx = tvong = mvong = 0.0
    n = 0
    last = None
    while not DUNG[0] and time.time() + giay < han:
        t = time.time()
        try:
            T.mot_vong(state, ep_xet=False)
        except Exception as e:
            T.log(f"LOI vòng lặp: {e!r} {traceback.format_exc().splitlines()[-1]}")
            T.save(state)
        dv = time.time() - t
        state["t_vong_cuoi_ms"] = T.bay_gio()
        bao_tele()
        if last is not None:
            k = t - last
            tong, mx, n = tong + k, max(mx, k), n + 1
        last = t
        tvong, mvong = tvong + dv, max(mvong, dv)
        if time.time() - lan_commit >= COMMIT_MOI_S:
            lt.update(vong=n + 1, khoang_tb_s=round(tong / n, 1) if n else None, khoang_max_s=round(mx, 1),
                      mot_vong_tb_s=round(tvong / (n + 1), 2), mot_vong_max_s=round(mvong, 2),
                      okx_req_tong=data._trong_so.get("okx_req_tong"), okx_429=_n429())
            state["luot_cloud"] = lt
            T.save(state)
            if co_git:
                git_commit("FutureV2: lưu định kỳ")
            lan_commit = time.time()
        con = max(1.0, giay - (time.time() - t))
        while con > 0 and not DUNG[0]:          # ngủ từng nhịp 1 s → huỷ (SIGINT/SIGTERM) thoát nhanh, kịp commit
            time.sleep(min(1.0, con))
            con -= 1.0
    for th in list(T._SB_DONG_LUONG):
        th.join(timeout=20)
    lt.update(vong=n + 1 if last else 0, khoang_tb_s=round(tong / n, 1) if n else None,
              khoang_max_s=round(mx, 1) if n else None, mot_vong_tb_s=round(tvong / (n + 1), 2) if last else None,
              mot_vong_max_s=round(mvong, 2) if last else None, ket_thuc=T.gio_vn_str(),
              okx_req_tong=data._trong_so.get("okx_req_tong"), okx_429=_n429(), dung_som=DUNG[0])
    state["luot_cloud"] = lt
    hist = state.setdefault("lich_su_luot_cloud", [])
    hist.append(dict(lt))
    del hist[:-60]
    T.log(f"CLOUD_KET_THUC: {lt['vong']} vòng, khoảng TB {lt['khoang_tb_s']}s max {lt['khoang_max_s']}s, mot_vong TB "
          f"{lt['mot_vong_tb_s']}s max {lt['mot_vong_max_s']}s, request OKX {lt['okx_req_tong']}, 429 {lt['okx_429']}, "
          f"lệnh mở {len(state.get('vi_the', []))}")
    T.save(state)
    if co_git:
        git_commit("FutureV2: kết thúc lượt")


def _n429():
    try:
        import data_okx
        return data_okx.LOI_429[0]
    except Exception:
        return None


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--phut", type=float, default=345)
    ap.add_argument("--giay", type=float, default=15)
    ap.add_argument("--git", action="store_true")
    ap.add_argument("--thu-tele", action="store_true")
    a = ap.parse_args()
    if a.thu_tele:
        ok = gui_telegram("ShortSáng + DK đã lên GitHub – tin thử\n(giả lập, dữ liệu OKX, repo bot-future-v2-cloud)")
        print("đã gửi tin thử" if ok else "⚠ thiếu secret TELEGRAM_* – không gửi")
        return
    for sg in (signal.SIGTERM, signal.SIGINT):    # GitHub huỷ lượt: SIGINT rồi SIGTERM → lưu + commit rồi thoát
        signal.signal(sg, lambda *_: DUNG.__setitem__(0, True))
    chay(a.phut, a.giay, a.git)


if __name__ == "__main__":
    main()
