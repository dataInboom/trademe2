"""
TradeMe Residential For Rent 爬虫
- 从 TradeMe API 抓取住宅出租房源数据
- 存储到 PostgreSQL (trademe 模式)
"""

import re
import json
import gzip
import time
import configparser
import psycopg2
import psycopg2.extras
from datetime import datetime, timezone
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
# 建表 SQL（trademe 模式）
# ============================================================
CREATE_SCHEMA_SQL = 'CREATE SCHEMA IF NOT EXISTS trademe;'

CREATE_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS trademe.for_rent (
    listing_id               BIGINT PRIMARY KEY,
    title                    TEXT,
    category                 TEXT,
    start_price              INTEGER,
    start_date               TIMESTAMPTZ,
    end_date                 TIMESTAMPTZ,
    listing_length           INTEGER,
    is_featured              BOOLEAN,
    has_gallery              BOOLEAN,
    is_bold                  BOOLEAN,
    is_highlighted           BOOLEAN,
    as_at                    TIMESTAMPTZ,
    category_path            TEXT,
    picture_href             TEXT,
    region_id                INTEGER,
    region                   TEXT,
    suburb_id                INTEGER,
    suburb                   TEXT,
    note_date                TIMESTAMPTZ,
    reserve_state            INTEGER,
    is_classified            BOOLEAN,
    open_homes               JSONB,
    geographic_location      JSONB,
    price_display            TEXT,
    photo_urls               JSONB,
    additional_data          JSONB,
    canonical_path           TEXT,
    listing_extras           JSONB,
    member_id                INTEGER,
    listing_platform         INTEGER,
    allows_pickups           INTEGER,
    address                  TEXT,
    district                 TEXT,
    agency_reference         TEXT,
    available_from           TEXT,
    bathrooms                INTEGER,
    bedrooms                 INTEGER,
    best_contact_time        TEXT,
    listing_group            TEXT,
    max_tenants              INTEGER,
    parking                  TEXT,
    pets_okay                INTEGER,
    property_type            TEXT,
    rent_per_week            NUMERIC(10, 2),
    smokers_okay             INTEGER,
    whiteware                TEXT,
    adjacent_suburb_names    JSONB,
    adjacent_suburb_ids      JSONB,
    district_id              INTEGER,
    agency                   JSONB,
    total_parking            INTEGER,
    property_search_tags     JSONB,
    created_at               TIMESTAMPTZ DEFAULT NOW()
);
"""

# ============================================================
# 辅助函数
# ============================================================

# Microsoft ASP.NET JSON 日期格式: /Date(UnixMs)/
_ASP_DATE_RE = re.compile(r'/Date\((\d+)\)/')


def parse_asp_date(value):
    if not value or not isinstance(value, str):
        return None
    m = _ASP_DATE_RE.match(value)
    if m:
        ts_ms = int(m.group(1))
        return datetime.fromtimestamp(ts_ms / 1000, tz=timezone.utc)
    return None


def safe_int(value, default=None):
    if value is None:
        return default
    try:
        return int(value)
    except (ValueError, TypeError):
        return default


def safe_float(value, default=None):
    if value is None:
        return default
    try:
        return float(value)
    except (ValueError, TypeError):
        return default


def safe_bool(value):
    if isinstance(value, bool):
        return value
    if isinstance(value, int):
        return bool(value)
    return False


# ============================================================
# 核心爬取 & 入库
# ============================================================

HEADERS = {
    'Accept-Language': 'zh-CN,zh;q=0.9',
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


def build_url(page=1, rows=100, rsqid=None):
    base = (
        'https://api.trademe.co.nz/v1/search/property/rental.json'
        f'?page={page}&rows={rows}'
        '&return_canonical=true'
        '&return_metadata=true'
        '&return_ads=true'
        '&return_empty_categories=true'
        '&return_super_features=true'
        '&return_did_you_mean=true'
        '&canonical_path=%2Fproperty%2Fresidential%2Frent'
        '&return_variants=true'
    )
    if rsqid:
        base += f'&rsqid={rsqid}'
    return base


def fetch_page(page=1, rows=100, rsqid=None):
    """请求 API 并返回 (json_data, error_str)，自动重试 3 次"""
    url = build_url(page, rows, rsqid)
    req = Request(url, headers=HEADERS, method='GET')
    last_error = None
    for attempt in range(1, 4):
        try:
            with urlopen(req, timeout=30) as resp:
                body = resp.read()
                encoding = resp.headers.get('Content-Encoding', '')
                if 'gzip' in encoding:
                    body = gzip.decompress(body)
                data = json.loads(body.decode('utf-8'))
            return data, None
        except (URLError, OSError) as e:
            last_error = f'请求失败（第{page}页，第{attempt}次）: {e}'
            print(f'  [重试] {last_error}，等待 {attempt * 2}s...')
            time.sleep(attempt * 2)
        except json.JSONDecodeError as e:
            return None, f'JSON 解析失败（第{page}页）: {e}'
    return None, last_error


def parse_record(item):
    """将 API List 中的单条数据转为插入用的 dict"""
    return {
        'listing_id': item.get('ListingId'),
        'title': item.get('Title'),
        'category': item.get('Category'),
        'start_price': safe_int(item.get('StartPrice')),
        'start_date': parse_asp_date(item.get('StartDate')),
        'end_date': parse_asp_date(item.get('EndDate')),
        'listing_length': safe_int(item.get('ListingLength')),
        'is_featured': safe_bool(item.get('IsFeatured')),
        'has_gallery': safe_bool(item.get('HasGallery')),
        'is_bold': safe_bool(item.get('IsBold')),
        'is_highlighted': safe_bool(item.get('IsHighlighted')),
        'as_at': parse_asp_date(item.get('AsAt')),
        'category_path': item.get('CategoryPath'),
        'picture_href': item.get('PictureHref'),
        'region_id': safe_int(item.get('RegionId')),
        'region': item.get('Region'),
        'suburb_id': safe_int(item.get('SuburbId')),
        'suburb': item.get('Suburb'),
        'note_date': parse_asp_date(item.get('NoteDate')),
        'reserve_state': safe_int(item.get('ReserveState')),
        'is_classified': safe_bool(item.get('IsClassified')),
        'open_homes': json.dumps(item.get('OpenHomes')) if item.get('OpenHomes') is not None else None,
        'geographic_location': json.dumps(item.get('GeographicLocation')) if item.get('GeographicLocation') is not None else None,
        'price_display': item.get('PriceDisplay'),
        'photo_urls': json.dumps(item.get('PhotoUrls')) if item.get('PhotoUrls') is not None else None,
        'additional_data': json.dumps(item.get('AdditionalData')) if item.get('AdditionalData') is not None else None,
        'canonical_path': item.get('CanonicalPath'),
        'listing_extras': json.dumps(item.get('ListingExtras')) if item.get('ListingExtras') is not None else None,
        'member_id': safe_int(item.get('MemberId')),
        'listing_platform': safe_int(item.get('ListingPlatform')),
        'allows_pickups': safe_int(item.get('AllowsPickups')),
        'address': item.get('Address'),
        'district': item.get('District'),
        'agency_reference': item.get('AgencyReference'),
        'available_from': item.get('AvailableFrom'),
        'bathrooms': safe_int(item.get('Bathrooms')),
        'bedrooms': safe_int(item.get('Bedrooms')),
        'best_contact_time': item.get('BestContactTime'),
        'listing_group': item.get('ListingGroup'),
        'max_tenants': safe_int(item.get('MaxTenants')),
        'parking': item.get('Parking'),
        'pets_okay': safe_int(item.get('PetsOkay')),
        'property_type': item.get('PropertyType'),
        'rent_per_week': safe_float(item.get('RentPerWeek')),
        'smokers_okay': safe_int(item.get('SmokersOkay')),
        'whiteware': item.get('Whiteware'),
        'adjacent_suburb_names': json.dumps(item.get('AdjacentSuburbNames')) if item.get('AdjacentSuburbNames') is not None else None,
        'adjacent_suburb_ids': json.dumps(item.get('AdjacentSuburbIds')) if item.get('AdjacentSuburbIds') is not None else None,
        'district_id': safe_int(item.get('DistrictId')),
        'agency': json.dumps(item.get('Agency')) if item.get('Agency') is not None else None,
        'total_parking': safe_int(item.get('TotalParking')),
        'property_search_tags': json.dumps(item.get('PropertySearchListingsTag')) if item.get('PropertySearchListingsTag') is not None else None,
    }


INSERT_SQL = """
INSERT INTO trademe.for_rent (
    listing_id, title, category, start_price,
    start_date, end_date, listing_length,
    is_featured, has_gallery, is_bold, is_highlighted, as_at,
    category_path, picture_href, region_id, region, suburb_id, suburb,
    note_date, reserve_state, is_classified,
    open_homes, geographic_location, price_display, photo_urls,
    additional_data, canonical_path, listing_extras,
    member_id, listing_platform, allows_pickups,
    address, district, agency_reference, available_from,
    bathrooms, bedrooms, best_contact_time, listing_group,
    max_tenants, parking, pets_okay, property_type, rent_per_week,
    smokers_okay, whiteware,
    adjacent_suburb_names, adjacent_suburb_ids, district_id, agency,
    total_parking, property_search_tags
) VALUES (
    %(listing_id)s, %(title)s, %(category)s, %(start_price)s,
    %(start_date)s, %(end_date)s, %(listing_length)s,
    %(is_featured)s, %(has_gallery)s, %(is_bold)s, %(is_highlighted)s, %(as_at)s,
    %(category_path)s, %(picture_href)s, %(region_id)s, %(region)s, %(suburb_id)s, %(suburb)s,
    %(note_date)s, %(reserve_state)s, %(is_classified)s,
    %(open_homes)s::JSONB, %(geographic_location)s::JSONB, %(price_display)s, %(photo_urls)s::JSONB,
    %(additional_data)s::JSONB, %(canonical_path)s, %(listing_extras)s::JSONB,
    %(member_id)s, %(listing_platform)s, %(allows_pickups)s,
    %(address)s, %(district)s, %(agency_reference)s, %(available_from)s,
    %(bathrooms)s, %(bedrooms)s, %(best_contact_time)s, %(listing_group)s,
    %(max_tenants)s, %(parking)s, %(pets_okay)s, %(property_type)s, %(rent_per_week)s,
    %(smokers_okay)s, %(whiteware)s,
    %(adjacent_suburb_names)s::JSONB, %(adjacent_suburb_ids)s::JSONB, %(district_id)s, %(agency)s::JSONB,
    %(total_parking)s, %(property_search_tags)s::JSONB
)
ON CONFLICT (listing_id) DO UPDATE SET
    title                = EXCLUDED.title,
    end_date             = EXCLUDED.end_date,
    is_featured          = EXCLUDED.is_featured,
    is_bold              = EXCLUDED.is_bold,
    is_highlighted       = EXCLUDED.is_highlighted,
    price_display        = EXCLUDED.price_display,
    rent_per_week        = EXCLUDED.rent_per_week,
    available_from       = EXCLUDED.available_from,
    as_at                = EXCLUDED.as_at,
    agency               = EXCLUDED.agency;
"""


def init_database():
    """初始化 trademe 模式和表"""
    conn = psycopg2.connect(**DB_CONFIG)
    try:
        with conn.cursor() as cur:
            cur.execute(CREATE_SCHEMA_SQL)
            cur.execute(CREATE_TABLE_SQL)
        conn.commit()
        print('[OK] 数据库 schema / table 已就绪')
    finally:
        conn.close()


def crawl_all_pages(max_pages=None, rows=100):
    """
    逐页爬取并写入数据库。
    - max_pages: 最多抓取页数（None 表示全部）
    - rows: 每页条数
    返回 (总抓取条数, 总页数)
    """
    conn = psycopg2.connect(**DB_CONFIG)
    total_fetched = 0
    rsqid = None
    page = 1

    try:
        with conn.cursor() as cur:
            while True:
                if max_pages and page > max_pages:
                    break

                print(f'[请求] 第 {page} 页...')
                data, err = fetch_page(page, rows, rsqid)

                if err:
                    print(f'[错误] {err}')
                    break

                total_count = data.get('TotalCount', 0)
                listings = data.get('List', [])
                if not listings:
                    print('[信息] 没有更多数据，结束。')
                    break

                sqid = data.get('SearchQueryId')
                if sqid:
                    rsqid = sqid

                records = [parse_record(item) for item in listings]
                psycopg2.extras.execute_batch(cur, INSERT_SQL, records)
                conn.commit()

                total_fetched += len(records)
                print(f'  -> 写入 {len(records)} 条，累计 {total_fetched} / {total_count}')

                if len(listings) < rows:
                    break

                page += 1

    except Exception as e:
        conn.rollback()
        print(f'[异常] {e}')
        raise
    finally:
        conn.close()

    return total_fetched, page


# ============================================================
# 主入口
# ============================================================
if __name__ == '__main__':
    print('=' * 60)
    print('TradeMe Residential For Rent 爬虫')
    print('=' * 60)

    init_database()

    count, pages = crawl_all_pages(max_pages=None)

    print('=' * 60)
    print(f'爬取完成：共 {pages} 页，{count} 条记录')
    print('=' * 60)
