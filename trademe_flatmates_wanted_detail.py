"""
TradeMe Flatmates Wanted 详情爬虫
- 逐条抓取详情页 HTML，解析 page_views
- 更新到 trademe.flatmates_wanted 表
"""

import re
import os
import time
import gzip
import configparser
import threading
from concurrent.futures import ThreadPoolExecutor, as_completed
import psycopg2
from urllib.request import Request, urlopen
from urllib.error import URLError

# ============================================================
# 读取配置
# ============================================================
config = configparser.ConfigParser()
config.read('config.ini', encoding='utf-8')

DB_CONFIG = {
    'host': config.get('database', 'host'),
    'port': config.getint('database', 'port'),
    'dbname': config.get('database', 'dbname'),
    'user': config.get('database', 'user'),
    'password': config.get('database', 'password'),
}

# ============================================================
# 表结构调整（增加 page_views 列）
# ============================================================
ALTER_TABLE_SQL = """
ALTER TABLE trademe.flatmates_wanted
    ADD COLUMN IF NOT EXISTS page_views BIGINT;
ALTER TABLE trademe.flatmates_wanted
    ALTER COLUMN page_views TYPE BIGINT;
"""

# ============================================================
# 请求配置
# ============================================================
HEADERS = {
    'Accept-Language': 'zh-CN,zh;q=0.9',
    'Cache-Control': 'no-cache',
    'Pragma': 'no-cache',
    'Priority': 'u=0, i',
    'sec-ch-ua': '"Google Chrome";v="149", "Chromium";v="149", "Not)A;Brand";v="24"',
    'sec-ch-ua-mobile': '?0',
    'sec-ch-ua-platform': '"Windows"',
    'sec-fetch-dest': 'document',
    'sec-fetch-mode': 'navigate',
    'sec-fetch-site': 'none',
    'sec-fetch-user': '?1',
    'upgrade-insecure-requests': '1',
    'User-Agent': (
        'Mozilla/5.0 (Windows NT 10.0; Win64; x64) '
        'AppleWebKit/537.36 (KHTML, like Gecko) '
        'Chrome/149.0.0.0 Safari/537.36'
    ),
    'Cookie': (
        'trademeclientid=dd6ec8bc-69d5-47fa-8a09-45d1baec6996; '
        '_gcl_au=1.1.1321241444.1782225010; '
        '_gid=GA1.3.814645883.1782225010; '
        '_lr_sampling_rate=0; '
        '_lr_env_src_ats=false; '
        'cto_bundle=QHM8NV85bVpqNkNTZzdJMVl1QVVIWHRFRTNyRjVVZUowTUgydXpUMm96Y0lwYmhQaVBrTlR6cyUyQlIzdk5VTjU2cHdic1gwWmFkUTNRWVBoNHNVclMlMkZqZFJZMG5QJTJCYTZPbCUyRnJ0Z0Q3YnBTdHhud21lbU14R1plSk51aXBjUEI2bUtCSVJsYXZSdWtOdjVtbldySjZwZSUyQjIzSG53JTNEJTNE; '
        'cto_bidid=oeaOCV92RzlFYXlMeExEcEZVYnN6ZFJpRHc2amtyeVI2TzQ2MFppRVhLOUxKcm1JdVRzdkNqY0tQMkJiNUNRQ0FRQ0tzeUhCY0xjb1lxamJENzdaSSUyRnQ0eXZUMFBLRWlZZyUyQlZIVjJkTldHODhRMHclM0Q; '
        '__gsas=ID=b804220d3210606e:T=1782309708:RT=1782309708:S=ALNI_MYwVTeoEwAo-OVEsTZtMWsDJ8MvEA; '
        '_lr_retry_request=true; '
        'session=%7bF5051D67-A6C2-45CC-8FA5-88A5CF9B6C43%7d; '
        '__gads=ID=639e8b6bb413852f:T=1782309397:RT=1782315204:S=ALNI_MZ7c3rLdZgTIktwnFDsdVOPwpwEjQ; '
        '__gpi=UID=00001482d287785d:T=1782309397:RT=1782315204:S=ALNI_MbzCI2v83ZL-OO0Km9OBrf19qYPRA; '
        '__eoi=ID=1b7ea17f87d884da:T=1782309397:RT=1782315204:S=AA-AfjbsVOUIto-0WuhjQpPeSsqv; '
        '_ga_JJTLVXMBWX=GS2.1.s1782309325$o2$g1$t1782315400$j60$l0$h1059456900; '
        '_ga=GA1.3.1534319754.1782225010'
    ),
}


def extract_page_views(html):
    """从 HTML 中解析 Page views 数值，使用 BeautifulSoup"""
    from bs4 import BeautifulSoup
    if 'Page views:' not in html:
        return None
    soup = BeautifulSoup(html, 'html.parser')
    div = soup.find('div', class_='tm-property-listing__listing-metadata-page-views')
    if not div:
        return None
    text = div.get_text(strip=True)
    # text 形如 "Page views: 243"
    import re as _re
    m = _re.search(r'([\d,]+)', text)
    return int(m.group(1).replace(',', '')) if m else None


def fetch_page_views(listing_id):
    """请求详情页，提取 page_views 数值，返回 (page_views, error_str)"""
    url = f'https://www.trademe.co.nz/a/property/flatmates-wanted/listing/{listing_id}'
    req = Request(url, headers=HEADERS, method='GET')
    debug_dir = 'debug_html'
    for attempt in range(1, 4):
        try:
            with urlopen(req, timeout=130) as resp:
                body = resp.read()
                encoding = resp.headers.get('Content-Encoding', '')
                if 'gzip' in encoding:
                    body = gzip.decompress(body)
                html = body.decode('utf-8', errors='replace')
            views = extract_page_views(html)
            if views is None:
                # 保存调试 HTML，方便排查
                os.makedirs(debug_dir, exist_ok=True)
                with open(os.path.join(debug_dir, f'{listing_id}.html'), 'w', encoding='utf-8') as f:
                    f.write(html)
            return views, None
        except (URLError, OSError) as e:
            err = f'请求失败（{listing_id}，第{attempt}次）: {e}'
            if attempt < 3:
                print(f'  [重试] {err}，等待 {attempt * 3}s...')
                time.sleep(attempt * 3)
    return None, err


# ============================================================
# 多线程处理
# ============================================================
_lock = threading.Lock()
_success = 0
_fail = 0


def _process_one(lid, idx, total):
    """单线程处理一条 listing"""
    global _success, _fail

    # 每个线程独立 DB 连接
    conn = psycopg2.connect(**DB_CONFIG)
    try:
        views, err = fetch_page_views(lid)
        with conn.cursor() as cur:
            if views is not None:
                cur.execute(
                    'UPDATE trademe.flatmates_wanted SET page_views = %s WHERE listing_id = %s',
                    (views, lid)
                )
                conn.commit()
                with _lock:
                    _success += 1
                    s, f = _success, _fail
                print(f'  [{idx}/{total}] listing_id={lid}  page_views={views}  (ok={s}, fail={f})')
            else:
                with _lock:
                    _fail += 1
                    s, f = _success, _fail
                print(f'  [{idx}/{total}] listing_id={lid}  [跳过] {err}  (ok={s}, fail={f})')
    except Exception as e:
        with _lock:
            _fail += 1
            s, f = _success, _fail
        print(f'  [{idx}/{total}] listing_id={lid}  [异常] {e}  (ok={s}, fail={f})')
    finally:
        conn.close()


def crawl_all_details(max_workers=5):
    """
    多线程抓取详情页，更新 page_views。
    - max_workers: 并发线程数
    """
    global _success, _fail
    _success = 0
    _fail = 0

    conn = psycopg2.connect(**DB_CONFIG)
    try:
        # 1. 确保表有 page_views 列
        with conn.cursor() as cur:
            cur.execute(ALTER_TABLE_SQL)
            conn.commit()
            print('[OK] 表结构已检查')

        # 2. 获取需要处理的 listing_ids
        with conn.cursor() as cur:
            cur.execute("""
                SELECT listing_id FROM trademe.flatmates_wanted
                WHERE page_views IS NULL
                ORDER BY listing_id
            """)
            rows = cur.fetchall()
            listing_ids = [r[0] for r in rows]

        if not listing_ids:
            print('[信息] 所有 listing 均已包含 page_views，无需处理')
            return

        total = len(listing_ids)
        print(f'[信息] 共 {total} 条 listing，启动 {max_workers} 个线程')

        # 3. 多线程执行
        with ThreadPoolExecutor(max_workers=max_workers) as executor:
            futures = {
                executor.submit(_process_one, lid, idx, total): idx
                for idx, lid in enumerate(listing_ids, 1)
            }
            for _ in as_completed(futures):
                pass  # 异常已在 _process_one 内部处理

        print(f'\n[完成] 成功 {_success} 条，失败 {_fail} 条')

    except Exception as e:
        conn.rollback()
        print(f'[异常] {e}')
        raise
    finally:
        conn.close()


if __name__ == '__main__':
    print('=' * 60)
    print('TradeMe Flatmates Wanted 详情爬虫（多线程）')
    print('=' * 60)
    crawl_all_details(max_workers=5)
