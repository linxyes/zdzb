#!/usr/bin/env python3
"""服务端抓取 A 股涨停/跌停/炸板快照（同花顺外，东财 push2ex 池）。
与 hots 一致：由 GitHub Actions 定时调用，产出 zdzb_latest.json，页面只读快照。
"""
import json, sys, time, re, datetime
from concurrent.futures import ThreadPoolExecutor, as_completed
import requests

UT = '7eea3edcaed734bea9cbfc24409ed989'
API = 'https://push2ex.eastmoney.com/'
HDR = {'User-Agent': 'Mozilla/5.0', 'Referer': 'https://quote.eastmoney.com/'}
BJ = datetime.timezone(datetime.timedelta(hours=8))
NON_CONCEPT = re.compile(
    r'板块$|昨日|连板|涨停|龙虎榜|基金增仓|基金减仓|机构重仓|机构减仓|QFII|融资融券|沪股通|深股通|'
    r'富时罗素|标准普尔|MSCI|中报|年报|季报|预增|预减|预盈|预亏|扭亏|增持|减持|回购|解禁|复牌|'
    r'高送转|分红|久不分红|低价股|高价股|微盘股|小盘股|大盘股|中盘股|超跌|新高|新低|热股|趋势股|'
    r'题材股|成长|价值|绩优|亏损|ST|昨日高振幅|连续|疑似|计划|重仓|减仓|含一字|标准普尔|富时|罗素', re.I)
ZT_KEYS = ('c', 'n', 'lbc', 'fbt', 'lbt', 'fund', 'hybk', 'zbc', 'zdp')


def now_str():
    return datetime.datetime.now(BJ).strftime('%m-%d %H:%M')


def pool(ep, sort, date):
    url = (API + ep + '?ut=' + UT + '&dpt=wz.ztzt&Pageindex=0&pagesize=500&sort='
           + sort + '&date=' + date + '&_=' + str(int(time.time() * 1000)))
    r = requests.get(url, headers=HDR, timeout=12)
    r.raise_for_status()
    return r.json()


def valid_zt():
    """向前找最近一个有效交易日，返回 (涨停池data, qdate)"""
    d = datetime.datetime.now(BJ).date()
    for i in range(10):
        ds = (d - datetime.timedelta(days=i)).strftime('%Y%m%d')
        try:
            j = pool('getTopicZTPool', 'fbt:asc', ds)
            data = (j or {}).get('data') or {}
            if data.get('tc', 0) > 0:
                return data, str(data.get('qdate') or ds)
        except Exception:
            pass
    return None, None


def slim(items):
    return [{k: x[k] for k in ZT_KEYS if k in x} for x in (items or [])]


def concepts(code):
    sec = ('1.' if code.startswith(('6', '9')) else '0.') + code
    url = ('https://push2.eastmoney.com/api/qt/slist/get?fltt=2&invt=2&fields=f12,f14&secid='
           + sec + '&pn=1&np=1&pz=100&spt=3&_=' + str(int(time.time() * 1000)))
    try:
        j = requests.get(url, headers=HDR, timeout=8).json()
        diff = (j.get('data') or {}).get('diff') or []
        return [x['f14'] for x in diff if x.get('f14') and not NON_CONCEPT.search(x['f14'])]
    except Exception:
        return []


def concept_top(first):
    """首板个股所属概念统计 Top8（概念板块列表接口不稳定，按名称过滤）"""
    cnt = {}
    codes = [x['c'] for x in first if x.get('c')][:60]
    with ThreadPoolExecutor(max_workers=12) as ex:
        futs = {ex.submit(concepts, c): c for c in codes}
        for f in as_completed(futs):
            for name in f.result():
                cnt[name] = cnt.get(name, 0) + 1
    return [[k, v] for k, v in sorted(cnt.items(), key=lambda kv: -kv[1])[:8]]


def main(out):
    t0 = time.time()
    zt, qdate = valid_zt()
    if not zt:
        print('未获取到有效交易日数据')
        return False
    dt = (pool('getTopicDTPool', 'fund:asc', qdate) or {}).get('data') or {}
    zb = (pool('getTopicZBPool', 'fbt:asc', qdate) or {}).get('data') or {}
    first = [x for x in (zt.get('pool') or []) if x.get('lbc') == 1]
    ct = concept_top(first)
    data = {
        'u': now_str(), 'td': qdate,
        'zt': {'tc': zt.get('tc', 0), 'qdate': zt.get('qdate', qdate), 'pool': slim(zt.get('pool'))},
        'dt': {'tc': dt.get('tc', 0), 'pool': slim(dt.get('pool'))},
        'zb': {'tc': zb.get('tc', 0), 'pool': slim(zb.get('pool'))},
        'concept_top': ct,
    }
    with open(out, 'w', encoding='utf-8') as f:
        json.dump(data, f, ensure_ascii=False, separators=(',', ':'))
    print('saved', out, '%.1fs' % (time.time() - t0),
          'u', data['u'], 'td', qdate, 'zt', data['zt']['tc'],
          'dt', data['dt']['tc'], 'zb', data['zb']['tc'], '概念Top', len(ct))
    return True


if __name__ == '__main__':
    sys.exit(0 if main(sys.argv[1] if len(sys.argv) > 1 else 'zdzb_latest.json') else 1)
