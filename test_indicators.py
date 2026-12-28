# -*- coding: utf-8 -*-
"""Kiểm thử chỉ báo: python -X utf8 -B test_indicators.py"""
import math
import unittest

import indicators as I


class TestChiBao(unittest.TestCase):
    def test_ema_hang_so(self):
        self.assertTrue(all(abs(x - 5) < 1e-12 for x in I.ema([5.0] * 50, 34)))

    def test_ema_cong_thuc(self):
        e = I.ema([1.0, 2.0, 3.0], 3)            # alpha 0.5
        self.assertAlmostEqual(e[0], 1.0)
        self.assertAlmostEqual(e[1], 1.5)
        self.assertAlmostEqual(e[2], 2.25)

    def test_sma(self):
        s = I.sma([1, 2, 3, 4], 2)
        self.assertTrue(math.isnan(s[0]))
        self.assertEqual(s[1:], [1.5, 2.5, 3.5])

    def test_rsi(self):
        up = [float(i) for i in range(30)]
        self.assertAlmostEqual(I.rsi(up, 14)[-1], 100.0)
        dn = [float(30 - i) for i in range(30)]
        self.assertAlmostEqual(I.rsi(dn, 14)[-1], 0.0)
        zz = [10.0 + (i % 2) for i in range(60)]
        self.assertAlmostEqual(I.rsi(zz, 14)[-1], 50.0, delta=5)

    def test_atr(self):
        h = [11.0] * 30
        l = [9.0] * 30
        c = [10.0] * 30
        self.assertAlmostEqual(I.atr(h, l, c, 14)[-1], 2.0)

    def test_giao_cat(self):
        self.assertEqual(I.giao_cat([1, 2, 3, 1], [2, 2, 2, 2]), [0, 0, 1, -1])

    def test_rau(self):
        tr, du = I.rau(10, 12, 9, 10.5)      # thân 10–10.5, râu trên 1.5, râu dưới 1, biên 3
        self.assertAlmostEqual(tr, 0.5)
        self.assertAlmostEqual(du, 1 / 3)
        self.assertEqual(I.rau(1, 1, 1, 1), (0.0, 0.0))

    def test_wavetrend_pham_vi(self):
        c = [100 + 10 * math.sin(i / 6) for i in range(300)]
        h = [x + 1 for x in c]
        l = [x - 1 for x in c]
        w1, w2 = I.wavetrend(h, l, c)
        self.assertEqual(len(w1), 300)
        self.assertTrue(max(w1[50:]) > 30 and min(w1[50:]) < -30)
        self.assertTrue(math.isnan(w2[0]) and not math.isnan(w2[5]))

    def test_wavetrend_nhan_qua(self):
        c = [100 + 10 * math.sin(i / 6) for i in range(200)]
        h = [x + 1 for x in c]
        l = [x - 1 for x in c]
        a = I.wavetrend(h, l, c)[1]
        c2 = c[:150] + [999.0] * 50
        b = I.wavetrend(h[:150] + [999.0] * 50, l[:150] + [998.0] * 50, c2)[1]
        self.assertEqual(a[:150], b[:150])    # thay đổi tương lai không làm đổi quá khứ

    def test_phan_ky_giam(self):
        # wt: đỉnh 80 ở vị trí 4, đỉnh 60 ở vị trí 10; giá: đỉnh sau cao hơn
        wt = [0, 10, 40, 60, 80, 60, 40, 30, 40, 50, 60, 50, 40, 30]
        hi = [1, 1, 1, 1, 10, 1, 1, 1, 1, 1, 12, 1, 1, 1]
        lo = [0] * len(wt)
        g, t = I.phan_ky_wt([float(x) for x in wt], hi, lo, 50, -50)
        self.assertIsNotNone(g[12])           # phát hiện tại 10+2
        self.assertEqual(g[12]["vi_tri"], 10)
        self.assertTrue(all(x is None for x in t))
        # ngưỡng 70: đỉnh 60 không đạt → không phân kỳ
        g2, _ = I.phan_ky_wt([float(x) for x in wt], hi, lo, 70, -50)
        self.assertTrue(all(x is None for x in g2))

    def test_phan_ky_tang(self):
        wt = [0, -10, -40, -60, -80, -60, -40, -30, -40, -50, -60, -50, -40, -30]
        lo = [5, 5, 5, 5, 3, 5, 5, 5, 5, 5, 2, 5, 5, 5]
        hi = [9] * len(wt)
        g, t = I.phan_ky_wt([float(x) for x in wt], hi, lo, 50, -50)
        self.assertIsNotNone(t[12])
        self.assertTrue(all(x is None for x in g))

    def test_swing(self):
        h = [1, 2, 3, 9, 3, 2, 1, 2, 3]
        l = [5, 4, 3, 0, 3, 4, 5, 4, 3]
        sh, sl = I.swing(h, l, 3)
        self.assertTrue(sh[3] and sl[3])
        self.assertEqual(sum(sh), 1)

    def test_2_dinh(self):
        # tăng lên 110 (đỉnh 1 ở 5), giảm về 100, hồi lên 109.8 ở 14 rồi đóng 108
        h = [100, 102, 104, 106, 108, 110, 107, 104, 101, 100, 102, 104, 106, 108, 109.8]
        l = [x - 1 for x in h]
        c = [x - 0.5 for x in h]
        c[-1] = 108
        v = [10] * 15
        v[-1] = 3
        sh, _ = I.swing(h, l, 3)
        r = I.tim_2_dinh(h, l, c, v, sh, 14, n=3, sai_so=0.005, giam_min=0.05)
        self.assertIsNotNone(r)
        self.assertEqual(r["dinh1"], 110)
        self.assertLess(r["ty_le_vol"], 1)
        # đóng cửa trên đỉnh 1 → đã phá, không phải 2 đỉnh
        c2 = list(c)
        c2[-1] = 110.5
        h2 = list(h)
        h2[-1] = 110.5
        self.assertIsNone(I.tim_2_dinh(h2, l, c2, v, sh, 14, n=3, sai_so=0.005, giam_min=0.05))

    def test_2_day(self):
        # đáy cũ 90, tăng, đáy 1 = 95 ở 10, tăng lên 101, về test 95.2 ở 18
        low = [100, 96, 92, 90, 92, 95, 97, 99, 98, 96, 95, 96, 98, 100, 100, 99, 98, 97, 95.2]
        high = [x + 1 for x in low]
        close = [x + 0.5 for x in low]
        sh, sl = I.swing(high, low, 3)
        self.assertTrue(sl[3] and sl[10])
        r = I.tim_2_day(high, low, close, sl, 18, n=3, sai_so=0.005, tang_min=0.04)
        self.assertIsNotNone(r)
        self.assertEqual(r["day1"], 95)
        self.assertEqual(r["lan_test"], 2)


if __name__ == "__main__":
    unittest.main(verbosity=2)
