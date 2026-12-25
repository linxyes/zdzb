#!/usr/bin/env python3
"""服务端抓取 A 股涨停/跌停/炸板快照（东财 push2ex 池，剔除 ST）及全市场涨跌家数、沪深京成交额。
由 GitHub Actions 定时调用，产出 zdzb_latest.json，页面只读快照。
"""
import json, sys, time, re, datetime, os, tempfile
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed
import requests

UT = '7eea3edcaed734bea9cbfc24409ed989'
EM_UT = 'bd1d9ddb04089700cf9c27f6f7426281'
EM_FS_BJ = 'm:0+t:81+s:2048'
API = 'https://push2ex.eastmoney.com/'
HDR = {'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/120.0 Safari/537.36',
       'Referer': 'https://quote.eastmoney.com/'}
THS_HDR = {'User-Agent': HDR['User-Agent'], 'Referer': 'https://q.10jqka.com.cn/'}
BJ = datetime.timezone(datetime.timedelta(hours=8))
NON_CONCEPT = re.compile(
    r'板块$|昨日|连板|涨停|龙虎榜|基金增仓|基金减仓|机构重仓|机构减仓|QFII|融资融券|沪股通|深股通|'
    r'富时罗素|标准普尔|MSCI|中报|年报|季报|预增|预减|预盈|预亏|扭亏|增持|减持|回购|解禁|复牌|'
    r'高送转|分红|久不分红|低价股|高价股|微盘股|小盘股|大盘股|中盘股|超跌|新高|新低|热股|趋势股|'
    r'题材股|成长|价值|绩优|亏损|ST|昨日高振幅|连续|疑似|计划|重仓|减仓|含一字|标准普尔|富时|罗素', re.I)
ZT_KEYS = ('c', 'n', 'lbc', 'fbt', 'lbt', 'fund', 'hybk', 'zbc', 'zdp', 'amount', 'zljlr')


def now_str():
    return datetime.datetime.now(BJ).strftime('%m-%d %H:%M')


def pool(ep, sort, date):
    url = (API + ep + '?ut=' + UT + '&dpt=wz.ztzt&Pageindex=0&pagesize=500&sort='
           + sort + '&date=' + date + '&_=' + str(int(time.time() * 1000)))
    last = None
    for i in range(2):
        try:
            r = requests.get(url, headers=HDR, timeout=7)
            r.raise_for_status()
            return r.json()
        except Exception as e:
            last = e
            time.sleep(0.4)
    raise last


def valid_zt():
    """向前找最近一个有效交易日，返回 (涨停池data, qdate)"""
    d = datetime.datetime.now(BJ).date()
    for i in range(10):
        ds = (d - datetime.timedelta(days=i)).strftime('%Y%m%d')
        try:
            j = pool('getTopicZTPool', 'fbt:asc', ds)
        except Exception:
            # 接口网络异常：本轮直接失败，避免拿更早日期冒充，也避免逐日空等
            return None, None
        data = (j or {}).get('data') or {}
        if data.get('tc', 0) > 0:
            return data, str(data.get('qdate') or ds)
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
    """首板个股所属概念统计 Top8（开盘啦涨停原因不可用时的备源）"""
    cnt = {}
    codes = [x['c'] for x in first if x.get('c')][:60]
    with ThreadPoolExecutor(max_workers=12) as ex:
        futs = {ex.submit(concepts, c): c for c in codes}
        for f in as_completed(futs):
            for name in f.result():
                cnt[name] = cnt.get(name, 0) + 1
    return [[k, v] for k, v in sorted(cnt.items(), key=lambda kv: -kv[1])[:8]]


# ---------- 开盘啦接口（免登录移动端接口，仅低频按需调用） ----------
KPL_URLS = {
    'hq': 'https://apphq.longhuvip.com/w1/api/index.php',
    'whhq': 'https://apphwhq.longhuvip.com/w1/api/index.php',
    'hwshq': 'https://apphwshhq.longhuvip.com/w1/api/index.php',
    'his': 'https://apphis.longhuvip.com/w1/api/index.php',
}
KPL_HDR = {
    'User-Agent': 'lhb/5.13.0.9 (com.kaipanla.www; build:0; iOS 16.6.0) Alamofire/4.9.1',
    'Content-Type': 'application/x-www-form-urlencoded',
}


def kpl_post(params, retries=2, timeout=8, host='hq'):
    body = {'PhoneOSNew': 1, 'apiv': 'w35'}
    body.update(params)
    url = KPL_URLS.get(host, KPL_URLS['hq'])
    for _ in range(retries):
        try:
            r = requests.post(url, headers=KPL_HDR, data=body, timeout=timeout)
            if r.status_code == 200:
                j = r.json()
                if str(j.get('errcode')) == '0':
                    return j
        except Exception:
            pass
        time.sleep(0.3)
    return None


def kpl_info_rows(j):
    """开盘啦 info 结构：[ [行, 行, ...] ] 或 [行, ...]"""
    info = (j or {}).get('info') or []
    if info and isinstance(info[0], list) and info[0] and isinstance(info[0][0], list):
        return info[0]
    return info


def kpl_market():
    """开盘啦全市场情绪：涨跌家数、涨停/跌停家数、沪深京成交额（万元）、昨日成交额、较昨日%"""
    j = kpl_post({'c': 'MarketMood', 'a': 'MoodNumCount', 'apiv': 'w43', 'VerSion': '5.22.0.2'}, host='hwshq')
    d = ((j or {}).get('list') or {})
    try:
        up, down = int(d['SZJS']), int(d['XDJS'])
        zt, dt = int(d['ZTJS']), int(d['DTJS'])
        amt = round(float(d['qscln']) / 1e4, 2)
        prev_amt = round(float(d['q_zrcs']) / 1e4, 2)
        if up + down < 1000 or amt <= 0:
            return None
        return {'up': up, 'down': down, 'zt': zt, 'dt': dt, 'amt': amt,
                'prev_amt': prev_amt, 'bl': d.get('bl')}
    except (KeyError, TypeError, ValueError):
        return None


def kpl_rise_fall():
    """开盘啦涨跌停/炸板统计：[涨停, 跌停, 自然涨停, 曾跌停, 炸板率, 炸板, 日期]"""
    j = kpl_post({'c': 'HomeDingPan', 'a': 'RiseFallAnalysis', 'apiv': 'w43',
                  'PhoneOSNew': 1, 'VerSion': '5.22.0.2'}, host='hwshq')
    info = ((j or {}).get('info') or [None])[0]
    if not isinstance(info, list) or len(info) < 7:
        return None
    try:
        return {'zt': int(info[0]), 'dt': int(info[1]), 'zb': int(info[5]),
                'zbl': float(info[4]), 'day': str(info[6])}
    except (TypeError, ValueError):
        return None


def kpl_capacity():
    """开盘啦官方分钟级预测量能曲线，取不超过当前分钟的最后一条 yclnstr"""
    j = kpl_post({'c': 'HomeDingPan', 'a': 'MarketCapacity', 'apiv': 'w31',
                  'PhoneOSNew': 2, 'VerSion': '5.12.0.1', 'Type': 0}, host='hq')
    trends = (((j or {}).get('info') or {}).get('trends') or [])
    if not isinstance(trends, list) or not trends:
        return None
    now = datetime.datetime.now(BJ)
    hm = now.hour * 100 + now.minute
    row = None
    for x in trends:
        try:
            t = int(str(x[0]).replace(':', ''))
        except (IndexError, TypeError, ValueError):
            continue
        if t <= hm or hm >= 1500:
            row = x
        else:
            break
    if not row or len(row) < 6:
        return None
    m = re.search(r'(\d+(?:\.\d+)?)亿\(([+-]?[\d.]+)%,(增量|缩量)(\d+(?:\.\d+)?)亿\)', str(row[5]))
    if not m:
        return None
    return {'slot': str(row[0]), 'pred': float(m.group(1)), 'pct': float(m.group(2)),
            'diff': float(m.group(4)) * (1 if m.group(3) == '增量' else -1)}


def kpl_plate(date=None):
    """开盘啦涨停复盘（实时/历史）：按复盘板块分组，返回 (板块Top, 个股原因映射)。
    个股行 [0]代码 [1]名称 [4]涨幅 [6]涨停时间epoch [8]封单额 [9]连板标签 [10]连板数
    [11]涨停原因短标签 [12]题材标签 [16]归因板块 [17]详细原因。"""
    if date:
        d = datetime.datetime.strptime(date, '%Y%m%d').strftime('%Y-%m-%d')
        j = kpl_post({'c': 'HisLimitResumption', 'a': 'GetPlateInfo_w38', 'apiv': 'w47',
                      'VerSion': '6.2.20.2', 'Date': d, 'st': 100, 'Index': 0}, host='his')
    else:
        j = kpl_post({'c': 'DailyLimitResumption', 'a': 'GetPlateInfo_w38', 'apiv': 'w42',
                      'PhoneOSNew': 1, 'st': 1000, 'Index': 0}, host='hwshq')
    lst = (j or {}).get('list') or []
    if not isinstance(lst, list) or not lst:
        return None, None
    top, rmap = [], {}
    for p in lst:
        name, stocks = p.get('ZSName') or '', p.get('StockList') or []
        if not stocks or name in ('其他', 'ST板块'):
            continue
        top.append([name, len(stocks)])
        for r in stocks:
            if isinstance(r, list) and len(r) > 11 and re.match(r'^\d{6}$', str(r[0])):
                rmap[str(r[0])] = {
                    'reason': str(r[11] or ''), 'tags': str(r[12] or ''),
                    'plate': str(r[16] or ''), 'detail': str(r[17] or ''),
                    'lbc': r[10] if isinstance(r[10], (int, float)) else 1,
                    'fbt': r[6] if isinstance(r[6], (int, float)) else None,
                    'fund': r[8] if isinstance(r[8], (int, float)) else None,
                    'zdp': r[4] if isinstance(r[4], (int, float)) else None,
                }
    top = sorted(top, key=lambda kv: -kv[1])[:8]
    return (top if top else None), (rmap if rmap else None)


def kpl_ep_to_hhmmss(ts):
    """开盘啦涨停/炸板时间戳（ Unix 秒）→ 东财 fbt 格式 HHMMSS 整数"""
    if not isinstance(ts, (int, float)) or ts < 1e9:
        return None
    t = datetime.datetime.fromtimestamp(ts, BJ)
    return int(t.strftime('%H%M%S'))


def kpl_zt_pool(rmap=None, zbc_map=None):
    """开盘啦涨停个股明细（PidType 1..5，剔除 ST/脏行），对齐东财池结构。
    开盘啦明细不含炸板次数，zbc 用东财涨停池同代码的 zbc 补齐（首板判断封板质量用）。"""
    rmap = rmap or {}
    zbc_map = zbc_map or {}
    out = []
    for pid in range(1, 6):
        j = kpl_post({'c': 'HomeDingPan', 'a': 'DailyLimitPerformance', 'apiv': 'w39',
                      'VerSion': '5.18.0.2', 'PhoneOSNew': 1, 'Order': 0,
                      'st': 2000, 'Index': 0, 'PidType': pid, 'Type': 4}, host='whhq')
        for r in kpl_info_rows(j):
            if not isinstance(r, list) or len(r) < 9 or not re.match(r'^\d{6}$', str(r[0])):
                continue
            c = str(r[0])
            m = rmap.get(c, {})
            tags = m.get('reason') or r[12] or r[5] or ''
            AMT_I, ZL_I = 11, 8  # 开盘啦明细：11 成交额(元)，8 主力净额(元)
            out.append({
                'c': c, 'n': str(r[1] or ''), 'lbc': m.get('lbc') or pid,
                'fbt': kpl_ep_to_hhmmss(r[4]), 'lbt': kpl_ep_to_hhmmss(r[4]),
                'fund': m.get('fund') if m.get('fund') is not None else r[6],
                'hybk': str(r[5] or ''), 'zbc': zbc_map.get(c, 0),
                'zdp': m.get('zdp') if m.get('zdp') is not None else (r[-1] if len(r) > 20 else None),
                'amount': r[AMT_I] if len(r) > AMT_I and isinstance(r[AMT_I], (int, float)) else None,
                'zljlr': r[ZL_I] if len(r) > ZL_I and isinstance(r[ZL_I], (int, float)) else None,
                'kpl_reason': tags,
            })
    return out if out else None


def kpl_zb_pool(fbt_map=None):
    """开盘啦炸板个股明细（DailyLimitPerformance2 Type=5，PidType=1/2）。
    PidType=2 行没有炸板时间戳，用东财炸板池同代码 fbt 补齐。"""
    fbt_map = fbt_map or {}
    out = {}
    for pid in (1, 2):
        j = kpl_post({'c': 'HomeDingPan', 'a': 'DailyLimitPerformance2', 'apiv': 'w43',
                      'VerSion': '5.22.0.2', 'PhoneOSNew': 1, 'Order': 1,
                      'PidType': pid, 'Type': 5, 'st': 1000, 'Index': 0}, host='whhq')
        for r in kpl_info_rows(j):
            if not isinstance(r, list) or len(r) < 18 or not re.match(r'^\d{6}$', str(r[0])):
                continue
            c = str(r[0])
            # PidType=1 的 r[13] 为炸板时间戳；PidType=2 的 r[13] 为标记位，仅作补充
            ts = r[13] if pid == 1 and isinstance(r[13], (int, float)) and r[13] > 1e9 else None
            if pid == 2 and c in out:
                continue
            out[c] = {'c': c, 'n': str(r[1] or ''), 'fbt': kpl_ep_to_hhmmss(ts) or fbt_map.get(c),
                      'hybk': str(r[6] or ''), 'zbc': 0,
                      'zdp': r[5] if isinstance(r[5], (int, float)) else None}
    # PidType=2 包含大幅回撤股，仅保留与东财炸板池口径相近的高涨幅个股
    return list(out.values()) if out else None

def get_retry(url, headers=HDR, encoding='utf-8', retries=3, timeout=10):
    for i in range(retries):
        try:
            r = requests.get(url, headers=headers, timeout=timeout)
            r.raise_for_status()
            r.encoding = encoding
            return r.text
        except Exception:
            if i < retries - 1:
                time.sleep(0.5)
    return None


def ths_realhead(code):
    txt = get_retry('https://d.10jqka.com.cn/v2/realhead/%s/last.js?t=%d' % (code, int(time.time() * 1000)), THS_HDR)
    if not txt:
        return None
    m = re.search(r'\((\{.*\})\)', txt)
    if not m:
        return None
    try:
        return json.loads(m.group(1)).get('items')
    except Exception:
        return None


EM_HOSTS = ('push2.eastmoney.com', '1.push2.eastmoney.com', '82.push2.eastmoney.com')


def em_get(path, retries=1, timeout=5):
    for _ in range(2):
        for host in EM_HOSTS:
            txt = get_retry('https://%s/api/qt/%s' % (host, path), HDR, retries=retries, timeout=timeout)
            if not txt:
                continue
            try:
                return json.loads(txt)
            except Exception:
                pass
    return None


SINA_URL = ('https://vip.stock.finance.sina.com.cn/quotes_service/api/json_v2.php/'
            'Market_Center.getHQNodeData?page=%d&num=100&sort=symbol&asc=1&node=%s')
SINA_HDR = {'User-Agent': HDR['User-Agent'], 'Referer': 'https://finance.sina.com.cn/'}
SINA_PAGES = 60


def _sina_page(page, node='hs_a'):
    for _ in range(2):
        try:
            r = requests.get(SINA_URL % (page, node), headers=SINA_HDR, timeout=10)
            if r.status_code == 200 and r.text.strip().startswith('['):
                d = json.loads(r.text)
                if isinstance(d, list):
                    return d
        except Exception:
            pass
        time.sleep(0.25)
    return None


def sina_breadth():
    """新浪 A 股全量（hs_a，含北交所、不含 B 股）分页统计，口径与同花顺涨跌家数一致"""
    first = _sina_page(1)
    if not first:
        return None
    rows = list(first)
    with ThreadPoolExecutor(max_workers=8) as ex:
        futs = [ex.submit(_sina_page, p) for p in range(2, SINA_PAGES + 1)]
        for f in as_completed(futs):
            d = f.result()
            if d:
                rows.extend(d)
    seen = {}
    for x in rows:
        s = x.get('symbol') if isinstance(x, dict) else None
        if s:
            seen[s] = x
    if len(seen) < 4500:
        return None
    up = dn = fl = 0
    for x in seen.values():
        try:
            p = float(x.get('changepercent') or 0)
        except Exception:
            continue
        if p > 0:
            up += 1
        elif p < 0:
            dn += 1
        else:
            fl += 1
    if up + dn < 1000:
        return None
    return up, dn, fl


def bj_breadth():
    """北交所全量涨跌平家数：腾讯行情批量统计（东财 clist 分页在 Actions 出口常被限流）"""
    try:
        fn = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'bj_codes.json')
        codes = json.load(open(fn, encoding='utf-8'))
    except Exception:
        return None
    bu = bd = bf = 0
    for i in range(0, len(codes), 50):
        q = ','.join('bj' + c for c in codes[i:i + 50])
        r = None
        for _ in range(3):
            try:
                r = requests.get('https://qt.gtimg.cn/q=' + q, headers=HDR, timeout=15)
                r.encoding = 'gbk'
                if r.text.strip():
                    break
            except Exception:
                r = None
            time.sleep(0.4)
        if r is None or not r.text.strip():
            return None
        for line in r.text.split(';'):
            if '"' not in line or '~' not in line:
                continue
            try:
                f = line[line.index('"') + 1:line.rindex('"')].split('~')
                if len(f) < 35:
                    continue
                if float(f[3] or 0) <= 0:
                    continue
                pct = float(f[32] or 0)
                if pct > 0:
                    bu += 1
                elif pct < 0:
                    bd += 1
                else:
                    bf += 1
            except Exception:
                pass
    return (bu, bd, bf) if bu + bd + bf >= 50 else None


def em_breadth(prev=None):
    """东财沪深指数涨跌家数 + 北交所列表统计，返回 (up, down, flat, scope, bju, bjd, bjf) 或 None。
    北交所分页偶发失败时沿用上一快照的北交所分项，避免退化为沪深口径。"""
    j = em_get('ulist.np/get?ut=%s&fltt=2&invt=2&fields=f12,f104,f105,f106&secids=1.000001,0.399001' % EM_UT)
    diff = ((j or {}).get('data') or {}).get('diff') or []
    if isinstance(diff, dict):
        diff = list(diff.values())
    up = dn = fl = 0
    for x in diff:
        try:
            up += int(x.get('f104') or 0)
            dn += int(x.get('f105') or 0)
            fl += int(x.get('f106') or 0)
        except Exception:
            pass
    if up + dn < 1000:
        return None
    bj = bj_breadth() or bj_breadth()
    if not bj and isinstance(prev, dict) and prev.get('bju') is not None:
        bj = (int(prev.get('bju') or 0), int(prev.get('bjd') or 0), int(prev.get('bjf') or 0))
    if bj:
        return up + bj[0], dn + bj[1], fl + bj[2], '全市场', bj[0], bj[1], bj[2]
    return up, dn, fl, '沪深', None, None, None


def market_overview(prev=None):
    """全市场涨跌家数、成交额、涨停/跌停/炸板统计与预测量能：开盘啦主源，同花顺/新浪/腾讯备源"""
    mkt = {'up': None, 'down': None, 'flat': None, 'scope': '',
           'amt': None, 'sh': None, 'sz': None, 'bj': None, 'ut': '',
           'bju': None, 'bjd': None, 'bjf': None,
           'kpl_zt': None, 'kpl_dt': None, 'kpl_zb': None, 'kpl_cap': None}
    num = lambda d, k: float(d[k]) if d and d.get(k) not in (None, '') else None

    km = kpl_market()
    rf = kpl_rise_fall()
    cap = kpl_capacity()
    kpl_ok = False
    if km:
        total = None
        if isinstance(prev, dict) and prev.get('up') is not None and prev.get('down') is not None:
            total = int(prev['up']) + int(prev['down']) + int(prev.get('flat') or 0)
        flat = max(0, total - km['up'] - km['down']) if total else None
        mkt.update(up=km['up'], down=km['down'], flat=flat, amt=km['amt'],
                   prev_amt=km['prev_amt'], scope='全市场',
                   ut=datetime.datetime.now(BJ).strftime('%Y-%m-%d %H:%M'))
        if rf:
            mkt['kpl_zt'], mkt['kpl_dt'], mkt['kpl_zb'] = rf['zt'], rf['dt'], rf['zb']
        if cap:
            mkt['kpl_cap'] = cap
        kpl_ok = True

    sh, sz = ths_realhead('hs_1A0001'), ths_realhead('hs_399001')
    a_sh, a_sz = num(sh, '19'), num(sz, '19')
    if a_sh is not None:
        mkt['sh'] = round(a_sh / 1e8, 2)
    if a_sz is not None:
        mkt['sz'] = round(a_sz / 1e8, 2)
    mkt['ut'] = (sh or {}).get('updateTime') or ''

    txt = get_retry('https://qt.gtimg.cn/q=sh000001,sz399001,bj899050', HDR, 'gbk')
    if txt:
        for line in txt.strip().split(';'):
            if '"' not in line or '~' not in line:
                continue
            try:
                f = line[line.index('"') + 1:line.rindex('"')].split('~')
                code, amt = f[2], round(float(f[37]) / 1e4, 2)
                if code == '000001' and mkt['sh'] is None:
                    mkt['sh'] = amt
                elif code == '399001' and mkt['sz'] is None:
                    mkt['sz'] = amt
                elif code == '899050':
                    mkt['bj'] = amt
                t = f[30] if len(f) > 37 and f[30] else ''
                if not mkt['ut'] and len(t) >= 12:
                    mkt['ut'] = '%s-%s-%s %s:%s' % (t[:4], t[4:6], t[6:8], t[8:10], t[10:12])
            except Exception:
                pass

    if not kpl_ok and all(mkt[k] is not None for k in ('sh', 'sz', 'bj')):
        mkt['amt'] = round(mkt['sh'] + mkt['sz'] + mkt['bj'], 2)

    if not kpl_ok:
        # 备源：优先新浪 A 股全量（纯 A 股含北交所、不含 B 股）
        b = sina_breadth()
        if b:
            mkt.update(up=b[0], down=b[1], flat=b[2], scope='全市场')
        else:
            b = em_breadth(prev)
            if b:
                mkt.update(up=b[0], down=b[1], flat=b[2], scope=b[3],
                           bju=b[4], bjd=b[5], bjf=b[6])
    if not mkt['scope']:
        flash = get_retry('https://q.10jqka.com.cn/api.php?t=indexflash&', THS_HDR, retries=1, timeout=6)
        if flash:
            try:
                zd = json.loads(flash)['zdfb_data']
                up, down = int(zd['znum']), int(zd['dnum'])
                mkt.update(up=up, down=down, flat=max(0, sum(zd.get('zdfb') or []) - up - down), scope='全市场')
            except Exception:
                pass
    if mkt['up'] is None and isinstance(prev, dict) and prev.get('up') is not None:
        for k in ('up', 'down', 'flat', 'scope', 'bju', 'bjd', 'bjf'):
            if k in prev:
                mkt[k] = prev[k]
        if not mkt['ut'] and prev.get('ut'):
            mkt['ut'] = prev['ut']
    return mkt



def traded_mins(now):
    """已交易分钟数：9:30-11:30、13:00-15:00 共 240 分钟"""
    hm = now.hour * 60 + now.minute
    if hm < 570:
        return 0
    if hm <= 690:
        return hm - 570
    if hm < 780:
        return 120
    if hm <= 900:
        return 120 + (hm - 780)
    return 240


def slot_of(m):
    """已交易分钟 -> 5 分钟 K 线刻度"""
    t = (9 * 60 + 30 + m) if m <= 120 else (13 * 60 + m - 120)
    return '%02d:%02d' % (t // 60, t % 60)


# 沪深京成交额日内累计占比校准曲线（5 分钟刻度，09:35~15:00 共 48 点）
# 来源：2026-12-14 ~ 12-24 共 9 个完整交易日，新浪 sh000001 + sz399106 + bj899050
# 5 分钟 K 线 amount 真实成交额的中位数占比；11:30 累计占比 64.45%（旧经验值 53% 明显偏低）
_AMT_CURVE_PCT = (
    10.06, 15.44, 19.91, 24.13, 27.86, 31.09, 34.37, 36.98,
    39.42, 41.40, 43.13, 45.02, 46.91, 48.46, 50.23, 52.46,
    53.96, 55.43, 56.65, 57.69, 58.89, 60.51, 62.91, 64.45,
    67.00, 68.51, 69.75, 71.04, 72.47, 73.55, 74.71, 75.70,
    76.78, 78.14, 79.46, 80.42, 81.97, 83.17, 84.30, 85.37,
    86.69, 87.91, 89.33, 90.99, 92.75, 94.84, 97.40, 100.00,
)


def curve_ratio(m):
    if m <= 0:
        return 0.0
    if m >= 240:
        return 100.0
    return _AMT_CURVE_PCT[min(47, max(0, (m - 5) // 5))]


SINA_K_URL = ('https://quotes.sina.cn/cn/api/jsonp_v2.php/var%20_=/'
              'CN_MarketDataService.getKLineData?symbol={}&scale=5&ma=no&datalen=1023')


def sina_minute_amt():
    """新浪 5 分钟 K 线沪深京成交额（亿元），返回 {日期: {HHMM: 该 5 分钟段成交额}}"""
    raw = defaultdict(float)
    for code in ('sh000001', 'sz399106', 'bj899050'):
        try:
            r = requests.get(SINA_K_URL.format(code), headers=SINA_HDR, timeout=8)
            m = re.search(r'var _=\((.*)\);?\s*$', r.text, re.S)
            arr = json.loads(m.group(1)) if m else []
        except Exception:
            return None
        for x in arr:
            try:
                raw[(x['day'][:10], x['day'][11:16])] += float(x.get('amount') or 0) / 1e8
            except Exception:
                pass
    days = defaultdict(dict)
    for (day, tm), v in raw.items():
        days[day][tm] = v
    return days if len(days) >= 2 else None


CURVE_N_HIST = 10         # 历史形态窗口：最近 N 个完整交易日
ANCHOR_BARS = 12          # 早盘锚：开盘前 1 小时（12 根 5 分钟 K 线）
ANCHOR_W0 = 0.95          # 上午早盘锚权重
ANCHOR_W1 = 0.50          # 尾盘早盘锚权重下限（其余交给实时形态）


def minute_curve(days, dash, n_hist=CURVE_N_HIST, now_hm=None):
    """返回 (hist, today, n)：hist 为最近 n_hist 个完整交易日各 5 分钟刻度的平均成交额，
    today 为今日各刻度成交额，n 为今日最后一根已出 K 线的下标（now_hm 给出时丢弃尚未走完的 K 线）；数据不足返回 None。"""
    full = [d for d in sorted(days) if d < dash and len(days[d]) >= 48]
    if not full:
        return None
    full = full[-n_hist:]
    slots = sorted(days[full[-1]])
    if len(slots) < 48:
        return None
    hist = [0.0] * len(slots)
    for d in full:
        for i, s in enumerate(slots):
            hist[i] += days[d].get(s, 0.0)
    hist = [v / len(full) for v in hist]
    t = days.get(dash) or {}
    cur = [t.get(s) for s in slots]
    n = -1
    for i, v in enumerate(cur):
        if v is not None:
            n = i
    if n < 0:
        return None
    if now_hm is not None:
        # 新浪 5 分钟 K 线以结束时刻标记，丢弃当前尚未走完的那一根（避免半根量造成预测抖动）
        while n >= 0:
            hh, mm = slots[n].split(':')
            if now_hm >= int(hh) * 60 + int(mm):
                break
            n -= 1
        if n < 0:
            return None
    today = [float(cur[i]) if i <= n and cur[i] is not None else 0.0 for i in range(len(slots))]
    return hist, today, n


def anchor_weight(n, slot):
    """早盘锚权重：10:30 前不满 1 小时用历史形态；10:30-13:00 锚定 0.95；13:00-15:00 线性降到 0.50，
    让预测在保留「早盘定全天」主基调的同时逐步吸收下午真实量能。"""
    if n < ANCHOR_BARS - 1:
        return 0.0
    hh, mm = slot.split(':')
    hm = int(hh) * 60 + int(mm)
    if hm <= 780:
        return ANCHOR_W0
    w = ANCHOR_W0 - (ANCHOR_W0 - ANCHOR_W1) * (hm - 780) / 120.0
    return max(ANCHOR_W1, w)


def bar_mins(n):
    """分时下标 -> 该 K 线结束时刻对应的交易分钟数（9:30 起算）"""
    return (n + 1) * 5 if n < 24 else 120 + (n - 23) * 5


def apply_pred(mkt, qdate, old):
    """今日预测量能：早盘前 1 小时成交额按历史同段占比锚定全天（与开盘啦口径一致），
    再与「今日累计 ÷ 历史同时刻累计占比」的实时形态加权，权重 10:30-13:00 为 0.95、午后线性降到尾盘 0.50；
    数据不足时回退为历史成交占比校准曲线；并给出昨日全天对比。"""
    prev = (old or {}).get('mkt') if isinstance(old, dict) else {}
    prev = prev if isinstance(prev, dict) else {}
    old_td = (old or {}).get('td') if isinstance(old, dict) else None
    now = datetime.datetime.now(BJ)
    today = now.strftime('%Y%m%d')
    dash = '%s-%s-%s' % (today[:4], today[4:6], today[6:])
    hm = now.hour * 100 + now.minute
    m = traded_mins(now)

    # 昨日全天成交额：开盘啦直接给出昨额，否则跨交易日取旧快照收盘量能
    if mkt.get('prev_amt') is None:
        if old_td and qdate and old_td != qdate:
            mkt['prev_amt'] = prev.get('full_amt')
        else:
            mkt['prev_amt'] = prev.get('prev_amt')
    full = prev.get('full_amt')
    if mkt.get('amt') is not None and qdate == today and hm >= 1500:
        full = mkt['amt']
    if full is not None:
        mkt['full_amt'] = full

    # 盘中优先使用开盘啦官方分钟级预测量能（与 App 展示一致）；收盘后取实际全天成交额
    cap = mkt.pop('kpl_cap', None)
    if cap and qdate == today and 5 <= m < 240:
        mkt['pred'] = cap['pred']
        mkt['pred_pct'] = cap['pct']
        mkt['pred_diff'] = cap['diff']
        mkt['pred_method'] = 'kpl'
        mkt['pred_slot'] = cap['slot']
        return mkt

    # 拉取新浪 5 分钟数据：补全昨日全天成交额 + 提供历史形态与今日分时
    days = None
    slot = slot_of(m) if 5 <= m <= 240 else ''
    if slot:
        days = sina_minute_amt()
        if days:
            pdays = [d for d in days if d < dash and len(days[d]) >= 40]
            if pdays:
                pd = max(pdays)
                prev_full = round(sum(days[pd].values()), 2)
                if prev_full:
                    mkt['prev_amt'] = prev_full
                if full is None:
                    full = prev_full
                    mkt['full_amt'] = full

    if qdate == today and mkt.get('amt') is not None and 5 <= m <= 240:
        if m >= 240:
            mkt['pred'] = round(mkt['amt'], 2)
            mkt['pred_method'] = 'close'
        else:
            mc = minute_curve(days, dash, now_hm=now.hour * 60 + now.minute) if days else None
            if mc:
                hist, v, n = mc
                cur = sum(v)
                amt = mkt['amt']
                scale = (amt / cur) if cur > 0 else 0
                if 0.8 < scale < 1.25:
                    if abs(scale - 1) > 1e-4:
                        v = [x * scale for x in v]
                    cur = amt
                else:
                    mc = None
            if mc:
                tot = sum(hist)
                base = sum(hist[:n + 1])
                p_hist = cur * tot / base if base > 0 else None
                p_anchor = None
                if n >= ANCHOR_BARS - 1 and sum(hist[:ANCHOR_BARS]) > 0:
                    p_anchor = sum(v[:ANCHOR_BARS]) * tot / sum(hist[:ANCHOR_BARS])
                if p_hist:
                    mkt['pred_shape'] = round(p_hist, 2)
                if p_anchor and p_hist:
                    w = anchor_weight(n, slot_of(bar_mins(n)))
                    mkt['pred_anchor'] = round(p_anchor, 2)
                    mkt['pred_w'] = round(w, 2)
                    mkt['pred'] = round(w * p_anchor + (1 - w) * p_hist, 2)
                    mkt['pred_method'] = 'anchor'
                elif p_hist:
                    mkt['pred'] = round(p_hist, 2)
                    mkt['pred_method'] = 'curve'
            if mkt.get('pred') is None:
                mkt['pred_shape'] = round(mkt['amt'] * 100.0 / curve_ratio(m), 2)
                mkt['pred'] = mkt['pred_shape']
                mkt['pred_method'] = 'curve'
        if mkt.get('prev_amt'):
            mkt['pred_pct'] = round((mkt['pred'] / mkt['prev_amt'] - 1) * 100, 2)
            mkt['pred_diff'] = round(mkt['pred'] - mkt['prev_amt'], 2)
    return mkt


ARCHIVE_MAX = 30       # 归档保留最近 30 个交易日
TX_Q_URL = 'https://qt.gtimg.cn/q='


def tx_quotes(codes):
    """腾讯批量行情：返回 {code: 涨跌幅%}，用于统计昨日涨停股今日表现"""
    out = {}
    codes = list(codes)
    for i in range(0, len(codes), 50):
        batch = codes[i:i + 50]
        q = ','.join(('sh' if c[0] == '6' else 'sz' if c[0] in '03' else 'bj') + c for c in batch)
        for _ in range(3):
            try:
                r = requests.get(TX_Q_URL + q, headers={'User-Agent': HDR['User-Agent']}, timeout=6)
                r.encoding = 'gbk'
                for line in r.text.splitlines():
                    m = re.match(r'v_[a-z]{2}(\d{6})="([^"]+)"', line)
                    if not m:
                        continue
                    f = m.group(2).split('~')
                    if len(f) > 32:
                        try:
                            out[m.group(1)] = float(f[32])
                        except ValueError:
                            pass
                break
            except Exception:
                time.sleep(0.5)
    return out


def sync_archive(data, archive_path, quotes=None):
    """收盘后把当日定稿写入 archive.json（保留 30 个交易日），并计算昨日榜单今日表现与一句话复盘。
    盘中不写，避免盘中快照覆盖收盘定稿；内容无变化则不落盘。"""
    u = data.get('u') or ''
    m = re.match(r'\d\d-\d\d (\d\d):(\d\d)$', u)
    if not m or int(m.group(1)) * 60 + int(m.group(2)) < 15 * 60:
        return False
    td = data.get('td')
    if not td:
        return False
    try:
        arc = json.load(open(archive_path, encoding='utf-8'))
        if not isinstance(arc, dict):
            arc = {}
    except Exception:
        arc = {}
    zt = (data.get('zt') or {}).get('pool') or []
    dt = (data.get('dt') or {}).get('pool') or []
    zb = (data.get('zb') or {}).get('pool') or []
    mkt = data.get('mkt') or {}
    entry = {
        'u': u,
        'zt': [[x['c'], x['n'], x.get('lbc', 1), x.get('fbt'), x.get('lbt'), x.get('fund'),
                x.get('hybk', ''), x.get('zbc'), x.get('zdp'), x.get('amount'), x.get('zljlr')] for x in zt],
        'dt': [[x['c'], x['n'], x.get('lbt'), x.get('fund'), x.get('hybk', ''), x.get('zdp')] for x in dt],
        'zb': [[x['c'], x['n'], x.get('fbt'), x.get('hybk', ''), x.get('zbc'), x.get('zdp')] for x in zb],
        'concept': data.get('concept_top') or [],
        'ct_src': 'kpl' if data.get('concept_src') == 'kpl' else 'em',
        'up': mkt.get('up'), 'down': mkt.get('down'), 'flat': mkt.get('flat'),
        'amt': mkt.get('amt'), 'sh': mkt.get('sh'), 'sz': mkt.get('sz'), 'bj': mkt.get('bj'),
        'scope': mkt.get('scope'), 'ut': mkt.get('ut'),
        'zt_tc': (data.get('zt') or {}).get('tc', len(zt)),
        'dt_tc': (data.get('dt') or {}).get('tc', len(dt)),
        'zb_tc': (data.get('zb') or {}).get('tc', len(zb)),
    }
    days = sorted(k for k in arc if len(k) == 8 and k.isdigit() and k < td)
    prev = days[-1] if days else None
    if prev:
        p = arc[prev]
        pcodes = [x[0] for x in p.get('zt', [])]
        zt_set = {x['c'] for x in zt}
        dt_set = {x['c'] for x in dt}
        zb_set = {x['c'] for x in zb}
        qmap = quotes if quotes is not None else tx_quotes(pcodes)
        chgs = [qmap[c] for c in pcodes if c in qmap]
        adv = sum(1 for c in pcodes if c in zt_set)
        fell = sum(1 for c in pcodes if c in dt_set)
        broken = sum(1 for c in pcodes if c in zb_set)
        avg = round(sum(chgs) / len(chgs), 2) if chgs else None
        ptop = (p.get('concept') or [])[:1]
        pname = ptop[0][0] if ptop else ''
        ctop = (data.get('concept_top') or [])[:3]
        cnames = [x[0] for x in ctop]
        same_src = (p.get('ct_src') or 'em') == entry['ct_src']
        keep = (pname in cnames) if (same_src and pname) else None
        entry['prev_perf'] = {
            'date': prev, 'total': len(pcodes), 'adv': adv,
            'adv_rate': round(adv / len(pcodes) * 100, 1) if pcodes else None,
            'avg_chg': avg, 'dt': fell, 'zb': broken,
            'prev_top': pname, 'top_kept': keep,
        }
        # 一句话总结只分析「昨日主线方向 → 今日主线方向」，晋级/涨幅/涨跌停/炸板在下方「昨日榜单今日表现」展示
        ctop2 = (data.get('concept_top') or [])[:3]
        if pname and ctop2:
            pnum = (p.get('concept') or [[pname, 0]])[0][1]
            tname, tnum = ctop2[0][0], ctop2[0][1]
            if pname == tname:
                entry['review'] = '昨日主线「%s」（%d 只）今日延续（%d 只），仍为最强方向%s。' % (
                    pname, pnum, tnum, ('；「%s」（%d 只）居次' % (ctop2[1][0], ctop2[1][1])) if len(ctop2) > 1 else '')
            elif pname in [x[0] for x in ctop2[1:]]:
                entry['review'] = '昨日主线「%s」（%d 只）今日降温退居次席，主线切换至「%s」（%d 只）。' % (
                    pname, pnum, tname, tnum)
            else:
                entry['review'] = '昨日主线「%s」（%d 只）今日退潮，主线切换至「%s」（%d 只）%s。' % (
                    pname, pnum, tname, tnum,
                    ('；「%s」（%d 只）跟随' % (ctop2[1][0], ctop2[1][1])) if len(ctop2) > 1 else '')
        elif ctop2:
            entry['review'] = '今日主线「%s」（%d 只）%s。' % (
                ctop2[0][0], ctop2[0][1],
                ('；「%s」（%d 只）居次' % (ctop2[1][0], ctop2[1][1])) if len(ctop2) > 1 else '')
    arc[td] = entry
    keep_days = sorted(arc)[-ARCHIVE_MAX:]
    new_arc = {k: arc[k] for k in keep_days}
    text = json.dumps(new_arc, ensure_ascii=False, separators=(',', ':'))
    try:
        if os.path.exists(archive_path) and open(archive_path, encoding='utf-8').read() == text:
            return False
    except Exception:
        pass
    with open(archive_path, 'w', encoding='utf-8') as f:
        f.write(text)
    return True


def main(out):
    t0 = time.time()
    zt, qdate = valid_zt()
    if not zt:
        print('未获取到有效交易日数据')
        return False
    dt = (pool('getTopicDTPool', 'fund:asc', qdate) or {}).get('data') or {}
    zb = (pool('getTopicZBPool', 'fbt:asc', qdate) or {}).get('data') or {}
    first = [x for x in (zt.get('pool') or []) if x.get('lbc') == 1]
    try:
        old = json.load(open(out, encoding='utf-8'))
        prev = old.get('mkt') if isinstance(old, dict) else None
    except Exception:
        old = None
        prev = None

    # 涨停原因/主线板块 + 个股原因标签：开盘啦涨停复盘主源，东财概念备源
    ct, rmap = kpl_plate()
    ct_src = 'kpl' if ct else 'em'
    if not ct:
        ct = concept_top(first)

    # 涨停/炸板个股明细：开盘啦主源，东财备源；跌停明细东财（开盘啦免登录无跌停个股列表）
    zbc_map = {x['c']: x.get('zbc') or 0 for x in (zt.get('pool') or [])}
    zb_fbt_map = {x['c']: x.get('fbt') for x in (zb.get('pool') or []) if x.get('fbt')}
    zt_pool, zb_pool = kpl_zt_pool(rmap, zbc_map), kpl_zb_pool(zb_fbt_map)
    zb_em_codes = {x['c'] for x in (zb.get('pool') or [])}
    if zb_pool and zb_em_codes:
        zb_pool = [x for x in zb_pool if x['fbt'] is not None or x['c'] in zb_em_codes]
    mkt = market_overview(prev)
    zt_tc = mkt.pop('kpl_zt', None) or zt.get('tc', 0)
    dt_tc = mkt.pop('kpl_dt', None) or dt.get('tc', 0)
    zb_tc = mkt.pop('kpl_zb', None) or zb.get('tc', 0)
    apply_pred(mkt, qdate, old)
    data = {
        'u': now_str(), 'td': qdate, 'mkt': mkt,
        'zt': {'tc': zt_tc, 'qdate': zt.get('qdate', qdate),
               'pool': slim(zt_pool) if zt_pool else slim(zt.get('pool'))},
        'dt': {'tc': dt_tc, 'pool': slim(dt.get('pool'))},
        'zb': {'tc': zb_tc, 'pool': slim(zb_pool) if zb_pool else slim(zb.get('pool'))},
        'concept_top': ct, 'concept_src': ct_src,
    }
    with open(out, 'w', encoding='utf-8') as f:
        json.dump(data, f, ensure_ascii=False, separators=(',', ':'))
    sync_archive(data, os.path.join(os.path.dirname(os.path.abspath(out)), 'archive.json'))
    print('saved', out, '%.1fs' % (time.time() - t0),
          'u', data['u'], 'td', qdate, 'zt', data['zt']['tc'],
          'dt', data['dt']['tc'], 'zb', data['zb']['tc'], '涨停原因Top', len(ct),
          '涨跌', mkt['up'], mkt['down'], mkt['scope'], '成交', mkt['amt'],
          '预测', mkt.get('pred'), mkt.get('pred_method'))
    return True


if __name__ == '__main__':
    sys.exit(0 if main(sys.argv[1] if len(sys.argv) > 1 else 'zdzb_latest.json') else 1)
