import requests
from collections import defaultdict
H = {'User-Agent': 'Mozilla/5.0', 'Referer': 'https://quote.eastmoney.com/'}
UT = 'bd1d9ddb04089700cf9c27f6f7426281'
for secid in ('1.000001', '0.399001', '0.399106', '0.899050'):
    u = ('https://push2his.eastmoney.com/api/qt/stock/kline/get?ut=%s&secid=%s'
         '&klt=1&fqt=1&lmt=1500&end=20500101&fields1=f1,f2,f3,f4,f5,f6'
         '&fields2=f51,f52,f53,f54,f55,f56,f57') % (UT, secid)
    try:
        r = requests.get(u, headers=H, timeout=15)
        j = r.json() if r.text.strip() else {}
        kl = (j.get('data') or {}).get('klines') or []
        d = defaultdict(list)
        for x in kl:
            p = x.split(',')
            d[p[0][:10]].append((p[0][11:], float(p[6] or 0)))
        print('SECID', secid, 'http', r.status_code, 'bars', len(kl), 'days', len(d))
        for day in sorted(d):
            b = d[day]
            amt = sum(v for t, v in b if t <= '11:30')
            tot = sum(v for t, v in b)
            print(' ', day, 'bars', len(b), 'amt_all 亿 %.2f' % (tot / 1e8),
                  '11:30占比 %.2f%%' % (100 * amt / tot if tot else 0))
    except Exception as e:
        print('SECID', secid, 'ERR', repr(e)[:150])
