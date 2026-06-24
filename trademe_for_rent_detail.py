"""
TradeMe Residential For Rent 详情爬虫
- 抓取详情页解析 page_views
- 调 schools API 存储学区数据
- 多线程处理
"""

import re
import os
import time
import gzip
import json
import configparser
import threading
from concurrent.futures import ThreadPoolExecutor, as_completed
import psycopg2
import psycopg2.extras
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
# 建表 / 改表 SQL
# ============================================================
CREATE_SCHEMA_SQL = 'CREATE SCHEMA IF NOT EXISTS trademe;'

ALTER_FOR_RENT_SQL = """
ALTER TABLE trademe.for_rent
    ADD COLUMN IF NOT EXISTS page_views BIGINT;
ALTER TABLE trademe.for_rent
    ALTER COLUMN page_views TYPE BIGINT;
"""

CREATE_SCHOOL_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS trademe.for_rent_school (
    listing_id             BIGINT NOT NULL,
    school_id              INTEGER NOT NULL,
    name                   TEXT,
    location               JSONB,
    street_address         TEXT,
    suburb                 TEXT,
    city_district          TEXT,
    post_code              TEXT,
    institution_type       TEXT,
    authority              TEXT,
    school_roll            INTEGER,
    gender                 INTEGER,
    gender_description     TEXT,
    age_groups             JSONB,
    zones                  JSONB,
    distance_from_property INTEGER,
    zoning_calculated      BOOLEAN,
    created_at             TIMESTAMPTZ DEFAULT NOW(),
    PRIMARY KEY (listing_id, school_id)
);
"""

# ============================================================
# 请求配置
# ============================================================

# 详情页请求头（带 cookie）
PAGE_HEADERS = {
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

# Schools API 请求头
SCHOOL_API_HEADERS = {
    'Origin': 'https://www.trademe.co.nz',
    'Referer': 'https://www.trademe.co.nz/',
    'User-Agent': (
        'Mozilla/5.0 (Windows NT 10.0; Win64; x64) '
        'AppleWebKit/537.36 (KHTML, like Gecko) '
        'Chrome/149.0.0.0 Safari/537.36'
    ),
    'Cache-Control': 'no-cache',
    'Pragma': 'no-cache',
    'Priority': 'u=1, i',
    'sec-ch-ua': '"Google Chrome";v="149", "Chromium";v="149", "Not)A;Brand";v="24"',
    'sec-ch-ua-mobile': '?0',
    'sec-ch-ua-platform': '"Windows"',
    'sec-fetch-dest': 'empty',
    'sec-fetch-mode': 'cors',
    'sec-fetch-site': 'same-site',
    'x-trademe-uniqueclientid': 'dd6ec8bc-69d5-47fa-8a09-45d1baec6996',
}

# ============================================================
# 辅助函数
# ============================================================

def _fetch_with_retry(url, headers, max_attempts=3):
    """通用 GET 请求 + gzip 解压 + 重试，返回 (body_bytes, error)"""
    req = Request(url, headers=headers, method='GET')
    for attempt in range(1, max_attempts + 1):
        try:
            with urlopen(req, timeout=130) as resp:
                body = resp.read()
                encoding = resp.headers.get('Content-Encoding', '')
                if 'gzip' in encoding:
                    body = gzip.decompress(body)
            return body, None
        except (URLError, OSError) as e:
            err = f'第{attempt}次失败: {e}'
            if attempt < max_attempts:
                time.sleep(attempt * 3)
    return None, err


def extract_page_views(html):
    """BeautifulSoup 解析 page_views"""
    from bs4 import BeautifulSoup
    if 'Page views:' not in html:
        return None
    soup = BeautifulSoup(html, 'html.parser')
    div = soup.find('div', class_='tm-property-listing__listing-metadata-page-views')
    if not div:
        return None
    text = div.get_text(strip=True)
    m = re.search(r'([\d,]+)', text)
    return int(m.group(1).replace(',', '')) if m else None


def fetch_page_views(listing_id):
    """获取详情页 HTML，提取 page_views"""
    url = f'https://www.trademe.co.nz/a/property/residential/rent/listing/{listing_id}'
    body, err = _fetch_with_retry(url, PAGE_HEADERS)
    if err:
        return None, err
    html = body.decode('utf-8', errors='replace')
    views = extract_page_views(html)
    if views is None:
        os.makedirs('debug_html', exist_ok=True)
        with open(f'debug_html/{listing_id}.html', 'w', encoding='utf-8') as f:
            f.write(html)
    return views, None


def fetch_schools(listing_id):
    """调 schools API，返回 (schools_list, error)"""
    url = f'https://api.trademe.co.nz/v1/listings/{listing_id}/schools.json'
    body, err = _fetch_with_retry(url, SCHOOL_API_HEADERS)
    if err:
        return None, err
    try:
        data = json.loads(body.decode('utf-8'))
        return data.get('Schools', []), None
    except json.JSONDecodeError as e:
        return None, str(e)


def parse_school_record(listing_id, school, zoning_calculated):
    """将单条 school JSON 转为插入 dict"""
    return {
        'listing_id': listing_id,
        'school_id': school.get('SchoolId'),
        'name': school.get('Name'),
        'location': json.dumps(school.get('Location')),
        'street_address': school.get('StreetAddress'),
        'suburb': school.get('Suburb'),
        'city_district': school.get('CityDistrict'),
        'post_code': school.get('PostCode'),
        'institution_type': school.get('InstitutionType'),
        'authority': school.get('Authority'),
        'school_roll': school.get('SchoolRoll'),
        'gender': school.get('Gender'),
        'gender_description': school.get('GenderDescription'),
        'age_groups': json.dumps(school.get('AgeGroups')),
        'zones': json.dumps(school.get('Zones')),
        'distance_from_property': school.get('DistanceFromProperty'),
        'zoning_calculated': zoning_calculated,
    }


INSERT_SCHOOL_SQL = """
INSERT INTO trademe.for_rent_school (
    listing_id, school_id, name, location, street_address, suburb,
    city_district, post_code, institution_type, authority, school_roll,
    gender, gender_description, age_groups, zones, distance_from_property,
    zoning_calculated
) VALUES (
    %(listing_id)s, %(school_id)s, %(name)s, %(location)s::JSONB,
    %(street_address)s, %(suburb)s, %(city_district)s, %(post_code)s,
    %(institution_type)s, %(authority)s, %(school_roll)s,
    %(gender)s, %(gender_description)s, %(age_groups)s::JSONB,
    %(zones)s::JSONB, %(distance_from_property)s, %(zoning_calculated)s
)
ON CONFLICT (listing_id, school_id) DO UPDATE SET
    name                 = EXCLUDED.name,
    distance_from_property = EXCLUDED.distance_from_property;
"""

# ============================================================
# 多线程处理
# ============================================================
_lock = threading.Lock()
_success = 0
_fail = 0


def _process_one(lid, idx, total):
    """单线程处理一条 listing：抓取 page_views + schools"""
    global _success, _fail

    conn = psycopg2.connect(**DB_CONFIG)
    try:
        # 1. page_views
        views, err = fetch_page_views(lid)
        schools, school_err = fetch_schools(lid)

        with conn.cursor() as cur:
            # 更新 page_views
            if views is not None:
                cur.execute(
                    'UPDATE trademe.for_rent SET page_views = %s WHERE listing_id = %s',
                    (views, lid)
                )

            # 写入 schools
            if schools is not None:
                zoning_calculated = True  # 从 API 顶层获取，有数据就默认 true
                records = [parse_school_record(lid, s, zoning_calculated) for s in schools]
                for rec in records:
                    cur.execute(INSERT_SCHOOL_SQL, rec)

            conn.commit()

            with _lock:
                _success += 1
                s, f = _success, _fail
            school_count = len(schools) if schools else 0
            print(f'  [{idx}/{total}] lid={lid}  views={views}  schools={school_count}  (ok={s}, fail={f})')

    except Exception as e:
        conn.rollback()
        with _lock:
            _fail += 1
            s, f = _success, _fail
        print(f'  [{idx}/{total}] lid={lid}  [异常] {e}  (ok={s}, fail={f})')
    finally:
        conn.close()


def crawl_all_details(max_workers=5):
    """多线程抓取详情页 + schools"""
    global _success, _fail
    _success = 0
    _fail = 0

    conn = psycopg2.connect(**DB_CONFIG)
    try:
        # 建表 / 改表
        with conn.cursor() as cur:
            cur.execute(CREATE_SCHEMA_SQL)
            cur.execute(ALTER_FOR_RENT_SQL)
            cur.execute(CREATE_SCHOOL_TABLE_SQL)
            conn.commit()
            print('[OK] 数据库结构已就绪')

        # 获取需要处理的 listing_ids
        with conn.cursor() as cur:
            cur.execute("""
                SELECT listing_id FROM trademe.for_rent
                WHERE page_views IS NULL
                ORDER BY listing_id
            """)
            rows = cur.fetchall()
            listing_ids = [r[0] for r in rows]

        if not listing_ids:
            print('[信息] 所有 listing 均已处理，无需执行')
            return

        total = len(listing_ids)
        print(f'[信息] 共 {total} 条 listing，启动 {max_workers} 个线程')

        with ThreadPoolExecutor(max_workers=max_workers) as executor:
            futures = {
                executor.submit(_process_one, lid, idx, total): idx
                for idx, lid in enumerate(listing_ids, 1)
            }
            for _ in as_completed(futures):
                pass

        print(f'\n[完成] 成功 {_success} 条，失败 {_fail} 条')

    except Exception as e:
        conn.rollback()
        print(f'[异常] {e}')
        raise
    finally:
        conn.close()


if __name__ == '__main__':
    print('=' * 60)
    print('TradeMe For Rent 详情 + 学区爬虫（多线程）')
    print('=' * 60)
    crawl_all_details(max_workers=5)
