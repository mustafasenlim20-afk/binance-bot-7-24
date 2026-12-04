#!/usr/bin/env python3
"""EMA kesisimi vs kirilim iskeleti - Binance USDT-M, 15dk. Emir GONDERMEZ, API anahtari istemez."""
import json, os, sys, time, urllib.request, urllib.error

DAYS, COINS = 60, 40
BASE = "https://fapi.binance.com"
FEE = 0.0010 + 0.0005          # gidis-donus komisyon + kayma tahmini
STOP_ATR, TRAIL_ATR, TARGET_R, MAX_BARS = 1.5, 3.0, 1.5, 96
BAR = 900_000

def get(path):
    time.sleep(1.2)            # bot ayni IP'de: yavas cek
    try:
        with urllib.request.urlopen(BASE + path, timeout=30) as r:
            return json.load(r)
    except urllib.error.HTTPError as e:
        if e.code in (418, 429):
            sys.exit("Binance limit uyarisi (%d). Durduruldu, 15 dk sonra tekrar dene." % e.code)
        raise

def klines(sym, start, end):
    os.makedirs("bt_cache", exist_ok=True)
    f = "bt_cache/%s_%d.json" % (sym, end)
    if os.path.exists(f):
        return json.load(open(f))
    out, t = [], start
    while t < end:
        d = get("/fapi/v1/klines?symbol=%s&interval=15m&startTime=%d&endTime=%d&limit=1000" % (sym, t, end - 1))
        if not d:
            break
        out += [[int(k[0])] + [float(x) for x in k[1:6]] for k in d]
        t = int(d[-1][0]) + BAR
    json.dump(out, open(f, "w"))
    return out

def ema(v, n):
    a, out = 2 / (n + 1), [v[0]]
    for x in v[1:]:
        out.append(out[-1] + a * (x - out[-1]))
    return out

def prepare(k):
    t, o, h, l, c, v = map(list, zip(*k))
    atr = [h[0] - l[0]]
    for i in range(1, len(c)):
        tr = max(h[i] - l[i], abs(h[i] - c[i-1]), abs(l[i] - c[i-1]))
        atr.append(atr[-1] + (tr - atr[-1]) / 14)
    # 1 saatlik yon: sadece KAPANMIS saatler kullanilir (gelecegi gormez)
    hc, hdir, cur = [], [], 0
    for i in range(len(c)):
        if (t[i] + BAR) % 3_600_000 == 0:
            hc.append(c[i])
            if len(hc) >= 50:
                e = ema(hc[-200:], 50)[-1]
                cur = 1 if c[i] > e else -1
        hdir.append(cur)
    return dict(t=t, o=o, h=h, l=l, c=c, v=v, atr=atr, hdir=hdir,
                e9=ema(c, 9), e21=ema(c, 21), e50=ema(c, 50))

def sig_ema(d, i, btc):
    c, f, s = d["c"], d["e9"], d["e21"]
    side = 1 if c[i] > d["e50"][i] else -1
    if (f[i] - s[i]) * side <= 0:
        return 0
    old = [j for j in range(i - 4, i) if (f[j] - s[j]) * side <= 0]
    if not old or (s[i] - s[i-3]) * side <= 0:
        return 0
    if (c[i] - c[max(old) + 1]) * side / d["atr"][i] > 3.0:
        return 0
    return side

def sig_break(d, i, btc):
    side = d["hdir"][i]
    now, prev = btc.get(d["t"][i]), btc.get(d["t"][i-96])
    if not side or not now or not prev:
        return 0
    rs = d["c"][i] / d["c"][i-96] - now / prev          # BTC'ye gore guc (24s)
    if rs * side <= 0:
        return 0
    if d["v"][i] < 1.5 * sum(d["v"][i-20:i]) / 20:
        return 0
    if side == 1:
        return 1 if d["c"][i] > max(d["h"][i-20:i]) else 0
    return -1 if d["c"][i] < min(d["l"][i-20:i]) else 0

def trade(d, i, side, mode):
    """i mumunda sinyal -> i+1 acilisinda giris. Sonuc R cinsinden (1R = ilk stop)."""
    entry = d["o"][i+1]
    risk = STOP_ATR * d["atr"][i]
    stop, best = entry - side * risk, entry
    last = min(i + MAX_BARS, len(d["c"]) - 1)
    for j in range(i + 1, last + 1):
        o, h, l = d["o"][j], d["h"][j], d["l"][j]
        if (l <= stop) if side == 1 else (h >= stop):    # ayni mumda ikisi de varsa stop say
            px = min(o, stop) if side == 1 else max(o, stop)
            return j, (side * (px - entry) - FEE * entry) / risk
        if mode == "hedef":
            tp = entry + side * TARGET_R * risk
            if (h >= tp) if side == 1 else (l <= tp):
                return j, (side * (tp - entry) - FEE * entry) / risk
        else:                                           # gezen stop, mum kapaninca guncellenir
            best = max(best, h) if side == 1 else min(best, l)
            new = best - side * TRAIL_ATR * d["atr"][j]
            stop = max(stop, new) if side == 1 else min(stop, new)
    return last, (side * (d["c"][last] - entry) - FEE * entry) / risk

def run(d, fn, mode, btc):
    res, i = [], 200
    while i < len(d["c"]) - MAX_BARS:
        s = fn(d, i, btc) if d["atr"][i] / d["c"][i] >= 0.003 else 0
        if s:
            j, r = trade(d, i, s, mode)
            res.append((d["t"][i], r))
            i = j + 1
        else:
            i += 1
    return res

def report(name, res, mid):
    if not res:
        print(name, "-> islem yok"); return
    r = [x[1] for x in sorted(res)]
    win = sum(x for x in r if x > 0); loss = -sum(x for x in r if x <= 0)
    eq = peak = dd = 0
    for x in r:
        eq += x; peak = max(peak, eq); dd = max(dd, peak - eq)
    a = [x for t, x in res if t < mid]; b = [x for t, x in res if t >= mid]
    print("\n%s\n islem %d | isabet %%%.0f | ort %+.3fR | toplam %+.0fR" %
          (name, len(r), 100 * sum(x > 0 for x in r) / len(r), sum(r) / len(r), sum(r)))
    print(" kar faktoru %.2f | en buyuk dusus %.0fR" % (win / loss if loss else 0, dd))
    print(" ilk yari ort %+.3fR | ikinci yari ort %+.3fR" %
          (sum(a) / max(len(a), 1), sum(b) / max(len(b), 1)))

def main():
    end = int(time.time() * 1000) // 86_400_000 * 86_400_000
    start = end - DAYS * 86_400_000
    info = get("/fapi/v1/exchangeInfo")
    ok = {s["symbol"] for s in info["symbols"]
          if s["status"] == "TRADING" and s["quoteAsset"] == "USDT"
          and s.get("contractType") == "PERPETUAL" and s.get("underlyingType") == "COIN"}
    tick = [x for x in get("/fapi/v1/ticker/24hr")
            if x["symbol"] in ok and x["symbol"] != "BTCUSDT"
            and 20e6 <= float(x["quoteVolume"]) <= 1.5e9]
    syms = [x["symbol"] for x in sorted(tick, key=lambda x: -float(x["quoteVolume"]))[:COINS]]
    btc = {k[0]: k[4] for k in klines("BTCUSDT", start, end)}
    tests = [(n + " / " + m, f, m) for n, f in (("EMA KESISIMI", sig_ema), ("KIRILIM ISKELETI", sig_break))
             for m in ("hedef", "gezen")]
    results = {n: [] for n, _, _ in tests}
    for no, s in enumerate(syms, 1):
        print("%d/%d %s" % (no, len(syms), s), flush=True)
        k = klines(s, start, end)
        if len(k) < 1000:
            continue
        d = prepare(k)
        for n, f, m in tests:
            results[n] += run(d, f, m, btc)
    for n, _, _ in tests:
        report(n, results[n], (start + end) // 2)

if __name__ == "__main__":
    main()
