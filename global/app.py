#!/usr/bin/env python3
"""park-and-pee Global — 好泊車的洗手間（全球版，香港試點）

獨立於台灣版的單檔服務，純 Python stdlib，目標部署 Oracle tokyo-e2-micro
（1GB RAM，頌缽全黑直播共用），所以刻意輕量：無框架、記憶體快取有上限、
單項查詢總預算 <10 秒、Overpass 失敗快速回空＋老實提示。

資料源：
- OpenStreetMap / Overpass（全球基礎：廁所、停車位、停車場、超商）
- 香港 data.gov.hk「Parking Vacancy Data (One-Stop Version)」
  GET https://api.data.gov.hk/v1/carpark-info-vacancy
  免金鑰免註冊、更新頻率 Real-Time；info 與 vacancy 分開查、以 park_Id 合併。
  授權：DATA.GOV.HK Terms and Conditions——可商用/非商用，須標明來源、
  承認香港特區政府及相關機構的知識產權並致謝 DATA.GOV.HK（頁尾已標示）。
  官方文件：https://data.gov.hk/en-data/dataset/hk-dpo-datagovhk1-carpark-info-vacancy
  資料規格：https://resource.data.one.gov.hk/opendata/carpark/Parking_Vacancy_Data_Specification.pdf
  vacancy_type：A=實際空位數（0=滿、-1=營運者未提供數據）、
                B=只知有位/滿（1=有車位、0=滿、-1=未提供）、C=停車場關閉。

紅線（Ken哥定版）：
- 五功能固定順序：廁所、好泊車的洗手間（核心、預設）、停車位、停車場、超商。
- 廁所只列公廁與對外開放場所；學校不列；需消費才能用要標註。
- 每張卡紅色「回報錯誤」鍵；回報先進本地佇列，查證後修正自家網頁並回饋 OSM。
- Google 資料絕不抄進 OSM（授權違規）；回饋 OSM 只能用使用者現場回報/實地查證。
- 無即時資料就老實標「無即時空位資料」，不假裝即時。
"""
import hashlib
import hmac
import html
import json
import math
import os
import secrets
import threading
import time
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

VERSION = "0.13.0-pro"
PORT = int(os.environ.get("PORT", "8080"))
SITE_URL = os.environ.get("SITE_URL", "https://global.amrie.tw").rstrip("/")
REPORT_QUEUE = os.environ.get("REPORT_QUEUE", os.path.join(os.path.dirname(os.path.abspath(__file__)), "reports.jsonl"))
QUERY_BUDGET_SEC = 9.0          # 單項查詢總預算（<10 秒）
HK_API = "https://api.data.gov.hk/v1/carpark-info-vacancy"
OVERPASS_HOSTS = ("https://overpass-api.de/api/interpreter",
                  "https://overpass.kumi.systems/api/interpreter")
USER_AGENT = "park-and-pee-global/0.1 (contact: airi@amrie.tw)"
HKT = timezone(timedelta(hours=8))

# 香港 rough bbox（lat_min, lat_max, lon_min, lon_max）
HK_BOX = (22.13, 22.57, 113.83, 114.51)
# 澳門 rough bbox（半島＋氹仔＋路環）
MO_BOX = (22.10, 22.22, 113.52, 113.60)
# 新加坡 rough bbox
SG_BOX = (1.22, 1.48, 103.60, 104.05)
# 日本 rough bbox（本州/九州/四國/北海道主要城市）
JP_BOX = (30.9, 45.6, 129.3, 146.0)
LA_BOX = (33.70, 34.35, -118.70, -117.90)
LONDON_BOX = (51.28, 51.70, -0.55, 0.35)
SEOUL_BOX = (37.42, 37.72, 126.73, 127.27)
BANGKOK_BOX = (13.49, 13.96, 100.33, 100.94)  # 曼谷市區 rough bbox
# 美國西岸四城 rough bbox（2026-12-30 查證皆無免 key 即時停車 API，OSM 基礎版；
# 舊金山與洛杉磯、聖地牙哥緯度帶互不重疊）
SEATTLE_BOX = (47.45, 47.75, -122.55, -122.20)
PORTLAND_BOX = (45.38, 45.65, -122.85, -122.45)
SF_BOX = (37.65, 37.85, -122.55, -122.35)
SAN_DIEGO_BOX = (32.55, 32.95, -117.30, -116.95)
# 拉斯維加斯 rough bbox（2026-12-30 Ken哥拍板基礎版；市營車庫 Flash 系統無公開 API）
LAS_VEGAS_BOX = (35.95, 36.35, -115.45, -114.95)
# 東南亞大城 rough bbox（2027-01-01 Ken哥定版補齊：當地語言預設＋中英切換，
# OSM 基礎版、無即時空位老實標；雅加達印尼文、胡志明/河內越南文、馬尼拉菲律賓文）
JAKARTA_BOX = (-6.37, -6.08, 106.68, 106.97)
HCMC_BOX = (10.65, 10.90, 106.55, 106.85)
HANOI_BOX = (20.95, 21.12, 105.75, 105.95)
MANILA_BOX = (14.45, 14.75, 120.90, 121.10)
# 澳門 DSAT 即時空位接口（data.gov.mo 開放數據，目錄標示無條件開放、
# 接口訪問、10 秒更新）：https://dsat.apigateway.data.gov.mo/car_park_maintance
# APPCODE 公開在 data.gov.mo 資料集詳情「API信息」分頁（免登入免審核，
# 2026-12-30 實測：官方目錄 API /datadir/detail/{id} 回 appCode）。
# key 只放環境變數，絕不寫進程式碼；未設定時澳門走 OSM＋老實標無即時資料。
# 實測欄位：車位集 ID/name/Car_CNT/MB_CNT/Time/maintenance（無座標）；
# 停車場資料集 CP_ID/NameC/NameE/X_coords(緯度)/Y_coords(經度)/收費，
# 兩集以 ID=CP_ID 合併（2026-12-30 實測車位 96 筆、資料 97 筆、合併 96 筆）。
DSAT_APPCODE = os.environ.get("DSAT_APPCODE", "")
DSAT_API = "https://dsat.apigateway.data.gov.mo/car_park_maintance"
DSAT_DETAIL_API = "https://dsat.apigateway.data.gov.mo/car_park_detail"
# 新加坡 LTA DataMall CarPark Availability（免費申請 AccountKey、email 註冊；
# 未申請/未設定時新加坡走 OSM 基礎版＋老實標無即時，key 只放環境變數）
LTA_ACCOUNT_KEY = os.environ.get("LTA_ACCOUNT_KEY", "")
LTA_API = "https://datamall2.mytransport.sg/ltaodataservice/CarParkAvailabilityv2"
# 洛杉磯 LADOT 路邊感測（data.lacity.org Socrata，免金鑰；2026-12-30 實測
# occupancy 事件即時更新、inventory 含座標/費率/時限，兩集以 spaceid 合併）
LA_OCC_API = "https://data.lacity.org/resource/e7h6-4a3e.json"
LA_INV_API = "https://data.lacity.org/resource/s49e-q6j2.json"
# 倫敦 TfL Unified API（Place/Type/CarPark 免金鑰可讀 58 座車站停車場；
# Occupancy/CarPark 免金鑰實測回 500，需免費註冊 app_key——key 只放環境變數，
# 未設定時倫敦顯示 TfL 停車場位置＋老實標無即時。OGL：Powered by TfL Open Data）
TFL_APP_KEY = os.environ.get("TFL_APP_KEY", "")
TFL_PLACE_API = "https://api.tfl.gov.uk/Place/Type/CarPark"
TFL_OCC_API = "https://api.tfl.gov.uk/Occupancy/CarPark"
# Pro（2027-01-02 Ken哥拍板）：NT$60/月；急用（洗手間/好泊車的洗手間）不限次，
# 其他查詢免費每天 10 次，Pro 不限＋收藏同步＋離線包＋家人 5 裝置。
# 同一啟用碼台灣＋Global 共用，驗證對接台灣 gateway（規格預留，見 PRO_GATEWAY_URL：
# POST {code, device_hash, platform:"global"} -> {ok, expires_at, devices_used, devices_max}；
# 家人 5 裝置上限由 gateway 依 device_hash 計數）。未設定 gateway 時啟用回 503 老實標未開通，
# 不假裝驗證成功。結帳連結 Gumroad 上架後以 env GUMROAD_PRO_URL 補，未設定顯示即將推出。
PRO_GATEWAY_URL = os.environ.get("PRO_GATEWAY_URL", "")
GUMROAD_PRO_URL = os.environ.get("GUMROAD_PRO_URL", "")
PRO_PRICE_TWD = 60
FREE_DAILY_LIMIT = 10
URGENT_KINDS = ("toilet", "toilet_parking")  # 急用不限次，尿急時刻不能擋
PRO_STATE_FILE = os.environ.get("PRO_STATE_FILE", os.path.join(os.path.dirname(os.path.abspath(__file__)), "pro_state.json"))

KINDS = ["toilet", "toilet_parking", "parking_space", "parking", "convenience"]
# 急找區（PitStop 生活資訊站，2026-12-30 Ken哥拍板）：充電站/藥局/診所，
# 與五功能同列但不取代核心預設（好泊車的洗手間仍預設選中）。
EXTRA_KINDS = ["charging", "pharmacy", "clinic"]
ALL_KINDS = KINDS + EXTRA_KINDS
# 欄位順序：icon, zh, en, th, id, vi, fil（每城市當地語言預設＋中英切換，
# Ken哥 2027-01-01 定版，不做全語言）
KIND_LABEL = {
    "toilet": ("🚻", "洗手間", "Toilets", "ห้องน้ำ", "Toilet", "Nhà vệ sinh", "Palikuran"),
    "toilet_parking": ("🚻🅿️", "好泊車的洗手間", "Toilet with parking", "ห้องน้ำที่มีที่จอดรถ", "Toilet dengan parkir", "Nhà vệ sinh có bãi đỗ xe", "Palikuran na may paradahan"),
    "parking_space": ("🅿️", "泊車位", "Parking spaces", "ช่องจอดรถ", "Tempat parkir", "Chỗ đỗ xe", "Espasyo sa paradahan"),
    "parking": ("🏢🅿️", "停車場", "Car parks", "ลานจอดรถ", "Area parkir", "Bãi đỗ xe", "Lugar ng paradahan"),
    "convenience": ("🏪", "便利店", "Convenience stores", "ร้านสะดวกซื้อ", "Minimarket", "Cửa hàng tiện lợi", "Convenience store"),
    "charging": ("⚡", "充電站", "EV charging", "สถานีชาร์จรถยนต์ไฟฟ้า", "Stasiun pengisian EV", "Trạm sạc xe điện", "Istasyon ng pag-charge ng EV"),
    "pharmacy": ("💊", "藥局", "Pharmacy", "ร้านขายยา", "Apotek", "Nhà thuốc", "Botika"),
    "clinic": ("🏥", "診所", "Clinic", "คลินิก", "Klinik", "Phòng khám", "Klinika"),
}
KIND_LANG_INDEX = {"zh": 1, "en": 2, "th": 3, "id": 4, "vi": 5, "fil": 6}
STREET_PARKING = {"street_side", "lane", "on_street", "street"}


def hav(a, b, c, d):
    r = 6371000
    p = math.radians
    x = math.sin(p(c - a) / 2) ** 2 + math.cos(p(a)) * math.cos(p(c)) * math.sin(p(d - b) / 2) ** 2
    return 2 * r * math.asin(math.sqrt(x))


def in_hong_kong(lat, lon):
    return HK_BOX[0] <= lat <= HK_BOX[1] and HK_BOX[2] <= lon <= HK_BOX[3]


def in_macau(lat, lon):
    return MO_BOX[0] <= lat <= MO_BOX[1] and MO_BOX[2] <= lon <= MO_BOX[3]


def in_singapore(lat, lon):
    return SG_BOX[0] <= lat <= SG_BOX[1] and SG_BOX[2] <= lon <= SG_BOX[3]


def in_japan(lat, lon):
    return JP_BOX[0] <= lat <= JP_BOX[1] and JP_BOX[2] <= lon <= JP_BOX[3]


def in_los_angeles(lat, lon):
    return LA_BOX[0] <= lat <= LA_BOX[1] and LA_BOX[2] <= lon <= LA_BOX[3]


def in_london(lat, lon):
    return LONDON_BOX[0] <= lat <= LONDON_BOX[1] and LONDON_BOX[2] <= lon <= LONDON_BOX[3]


def in_seoul(lat, lon):
    return SEOUL_BOX[0] <= lat <= SEOUL_BOX[1] and SEOUL_BOX[2] <= lon <= SEOUL_BOX[3]


def in_bangkok(lat, lon):
    return BANGKOK_BOX[0] <= lat <= BANGKOK_BOX[1] and BANGKOK_BOX[2] <= lon <= BANGKOK_BOX[3]


def in_seattle(lat, lon):
    return SEATTLE_BOX[0] <= lat <= SEATTLE_BOX[1] and SEATTLE_BOX[2] <= lon <= SEATTLE_BOX[3]


def in_portland(lat, lon):
    return PORTLAND_BOX[0] <= lat <= PORTLAND_BOX[1] and PORTLAND_BOX[2] <= lon <= PORTLAND_BOX[3]


def in_san_francisco(lat, lon):
    return SF_BOX[0] <= lat <= SF_BOX[1] and SF_BOX[2] <= lon <= SF_BOX[3]


def in_san_diego(lat, lon):
    return SAN_DIEGO_BOX[0] <= lat <= SAN_DIEGO_BOX[1] and SAN_DIEGO_BOX[2] <= lon <= SAN_DIEGO_BOX[3]


def in_las_vegas(lat, lon):
    return LAS_VEGAS_BOX[0] <= lat <= LAS_VEGAS_BOX[1] and LAS_VEGAS_BOX[2] <= lon <= LAS_VEGAS_BOX[3]


def in_jakarta(lat, lon):
    return JAKARTA_BOX[0] <= lat <= JAKARTA_BOX[1] and JAKARTA_BOX[2] <= lon <= JAKARTA_BOX[3]


def in_hcmc(lat, lon):
    return HCMC_BOX[0] <= lat <= HCMC_BOX[1] and HCMC_BOX[2] <= lon <= HCMC_BOX[3]


def in_hanoi(lat, lon):
    return HANOI_BOX[0] <= lat <= HANOI_BOX[1] and HANOI_BOX[2] <= lon <= HANOI_BOX[3]


def in_manila(lat, lon):
    return MANILA_BOX[0] <= lat <= MANILA_BOX[1] and MANILA_BOX[2] <= lon <= MANILA_BOX[3]


def in_sea_cities(lat, lon):
    return (in_jakarta(lat, lon) or in_hcmc(lat, lon)
            or in_hanoi(lat, lon) or in_manila(lat, lon))


def in_us_west(lat, lon):
    return (in_seattle(lat, lon) or in_portland(lat, lon)
            or in_san_francisco(lat, lon) or in_san_diego(lat, lon)
            or in_las_vegas(lat, lon))


def region_of(lat, lon):
    if in_hong_kong(lat, lon):
        return "hk"
    if in_macau(lat, lon):
        return "mo"
    if in_singapore(lat, lon):
        return "sg"
    if in_japan(lat, lon):
        return "jp"
    if in_los_angeles(lat, lon):
        return "la"
    if in_london(lat, lon):
        return "london"
    if in_seoul(lat, lon):
        return "seoul"
    if in_bangkok(lat, lon):
        return "bangkok"
    if in_seattle(lat, lon):
        return "seattle"
    if in_portland(lat, lon):
        return "portland"
    if in_san_francisco(lat, lon):
        return "san-francisco"
    if in_san_diego(lat, lon):
        return "san-diego"
    if in_las_vegas(lat, lon):
        return "las-vegas"
    if in_jakarta(lat, lon):
        return "jakarta"
    if in_hcmc(lat, lon):
        return "ho-chi-minh-city"
    if in_hanoi(lat, lon):
        return "hanoi"
    if in_manila(lat, lon):
        return "manila"
    return "other"


# ---------------- 快取（有上限，避免 micro 記憶體爆掉）----------------
_cache = {}
_cache_lock = threading.Lock()
_CACHE_MAX = 256


def cached(key, ttl, fn):
    now = time.time()
    with _cache_lock:
        hit = _cache.get(key)
        if hit and now - hit[0] < ttl:
            return hit[1]
    val = fn()
    with _cache_lock:
        if len(_cache) >= _CACHE_MAX:
            _cache.clear()
        _cache[key] = (now, val)
    return val


def http_get_json(url, timeout, data=None):
    req = urllib.request.Request(url, data=data, headers={"User-Agent": USER_AGENT})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return json.loads(r.read().decode("utf-8"))


# ---------------- Overpass（fail-fast，不乾等）----------------
class UpstreamDown(Exception):
    pass


def overpass(query, deadline):
    """Overpass 查詢：座標已取整格網 → 24h 快取；主站失敗只在 429/5xx
    才試鏡像；總等待不超過 deadline。失敗丟 UpstreamDown，呼叫端回空＋提示。"""
    def fetch():
        last = None
        for i, host in enumerate(OVERPASS_HOSTS):
            remain = deadline - time.time()
            if remain <= 0.5:
                break
            tmo = min(remain, 6.0 if i == 0 else 3.0)
            try:
                body = urllib.parse.urlencode({"data": query}).encode()
                return http_get_json(host, timeout=tmo, data=body).get("elements", [])
            except Exception as e:  # noqa: BLE001 - 上游任何失敗都快速降級
                last = e
                code = getattr(e, "code", None)
                if i == 0 and code not in (429, 502, 503, 504):
                    break  # 主站逾時時鏡像通常更慢，直接放棄
        raise UpstreamDown(str(last))
    try:
        return cached(("osm", query), 86400, fetch)
    except UpstreamDown:
        # stale-while-error：有舊快取就用舊的，沒有才回空
        with _cache_lock:
            hit = _cache.get(("osm", query))
        if hit:
            return hit[1]
        raise


def _center(el):
    if el.get("lat") is not None:
        return el["lat"], el["lon"]
    c = el.get("center") or {}
    return c.get("lat"), c.get("lon")


# ---------------- 廁所過濾：只列公廁與對外開放場所 ----------------
_EDU_AMENITY = {"school", "university", "college", "kindergarten",
                "language_school", "music_school", "driving_school"}
_EDU_BUILDING = {"school", "university", "college", "kindergarten"}
_RESTRICTED_ACCESS = {"private", "no", "permit", "members", "employees",
                      "staff", "students", "residents", "military"}
_RESTRICTED_WORDS = ("學校", "小學", "中學", "大學", "學院", "幼稚園", "幼兒園",
                     "托兒所", "補習班", "校內", "校園", "員工專用", "職員專用",
                     "教職員", "學生專用", "內部專用", "宿舍專用",
                     "school", "university", "college", "kindergarten",
                     "staff only", "students only", "private toilet")
_PUBLIC_WORDS = ("公廁", "公共廁所", "公園", "車站", "捷運", "地鐵", "市場",
                 "派出所", "警署", "警察局", "加油站", "油站", "圖書館",
                 "public toilet", "public convenience")


def _is_restricted_venue(tags):
    if tags.get("amenity") in _EDU_AMENITY or tags.get("building") in _EDU_BUILDING:
        return True
    nm = (tags.get("name") or "").lower()
    return any(w in nm for w in ("學校", "小學", "中學", "幼稚園", "幼兒園", "托兒所"))


def _is_public_venue(tags):
    if _is_restricted_venue(tags):
        return False
    return (tags.get("amenity") in ("fuel", "police", "library", "marketplace",
                                    "cafe", "restaurant", "fast_food", "bar",
                                    "bus_station", "ferry_terminal")
            or tags.get("shop") in ("convenience", "supermarket",
                                    "department_store", "mall")
            or tags.get("railway") == "station"
            or tags.get("public_transport") == "station"
            or tags.get("leisure") == "park")


def is_public_toilet(tags, venues, lat, lon):
    """學校/專用廁所排除；名稱明寫公廁/公園/車站等對外場所者保留
    （路名含「大學」不誤刪）；緊貼校園（≤90m）且無更近對外場所者排除。"""
    access = str(tags.get("access") or "").strip().lower()
    if access in _RESTRICTED_ACCESS or "private" in access:
        return False
    name = tags.get("name") or ""
    probe = " ".join(str(tags.get(k) or "") for k in
                     ("name", "operator", "brand", "description")).lower()
    explicit_public = any(w in name.lower() for w in _PUBLIC_WORDS)
    if any(w in probe for w in _RESTRICTED_WORDS):
        hard = ("員工專用", "職員專用", "教職員", "學生專用", "內部專用",
                "校內", "staff only", "students only")
        if not explicit_public or any(w in probe for w in hard):
            return False
    d_restricted = d_public = None
    for v in venues:
        d = hav(lat, lon, v["lat"], v["lon"])
        if d > 120:
            continue
        if _is_restricted_venue(v["tags"]):
            d_restricted = d if d_restricted is None else min(d_restricted, d)
        elif _is_public_venue(v["tags"]):
            d_public = d if d_public is None else min(d_public, d)
    if d_restricted is not None and d_restricted <= 90 and not explicit_public:
        if d_public is None or d_restricted < d_public:
            return False
    return True


def _nearest_venue(venues, lat, lon, max_m=120):
    cand = [(hav(lat, lon, v["lat"], v["lon"]), v) for v in venues
            if not _is_restricted_venue(v["tags"])]
    cand = [c for c in cand if c[0] <= max_m]
    cand.sort(key=lambda x: x[0])
    return cand[0][1] if cand else None


_PURCHASE_AMENITY = {"cafe", "restaurant", "fast_food", "bar"}


_VENUE_LABEL = {
    "public": ("公廁", "Public toilet", "ห้องน้ำสาธารณะ", "Toilet umum", "Nhà vệ sinh công cộng", "Pampublikong palikuran"),
    "convenience": ("便利店", "Convenience store", "ร้านสะดวกซื้อ", "Minimarket", "Cửa hàng tiện lợi", "Convenience store"),
    "fuel": ("油站", "Petrol station", "ปั๊มน้ำมัน", "SPBU", "Trạm xăng", "Gasolinahan"),
    "police": ("警署", "Police station", "สถานีตำรวจ", "Kantor polisi", "Đồn công an", "Istasyon ng pulis"),
    "station": ("車站", "Station", "สถานี", "Stasiun", "Nhà ga", "Istasyon"),
    "mall": ("商場", "Shopping mall", "ห้างสรรพสินค้า", "Mal", "Trung tâm thương mại", "Mall"),
    "restaurant": ("食肆", "Restaurant", "ร้านอาหาร", "Restoran", "Nhà hàng", "Restawran"),
    "supermarket": ("超市", "Supermarket", "ซูเปอร์มาร์เก็ต", "Supermarket", "Siêu thị", "Supermarket"),
    "market": ("街市", "Market", "ตลาด", "Pasar", "Chợ", "Palengke"),
    "library": ("圖書館", "Library", "ห้องสมุด", "Perpustakaan", "Thư viện", "Aklatan"),
    "park": ("公園公廁", "Park toilet", "ห้องน้ำในสวนสาธารณะ", "Toilet taman", "Nhà vệ sinh công viên", "Palikuran sa parke"),
}
_LI = {"zh": 0, "en": 1, "th": 2, "id": 3, "vi": 4, "fil": 5}


def toilet_desc(tags, venues, lat, lon, lang="zh"):
    """回傳 (場所類型, 場所主名, 當地名次要, 說明, 需消費bool)，語言跟 lang。
    英文模式主名英文、當地名次要；泰文模式泰文主名＋原名次要。"""
    li = _LI.get(lang, 1)
    name = tags.get("name") or ""
    v = _nearest_venue(venues, lat, lon)
    vt = v["tags"] if v else {}
    vlocal = vt.get("name") or vt.get("brand") or ""
    amen, shop = vt.get("amenity", ""), vt.get("shop", "")
    probe = name + " " + vlocal
    purchase = (str(tags.get("access") or "").lower() == "customers"
                or str(tags.get("fee") or "").lower() == "yes"
                or amen in _PURCHASE_AMENITY)

    def venue(key):
        label = _VENUE_LABEL[key][li]
        primary, local = pick_name(vt, lang, label)
        if not vlocal and not vt.get("name:en") and not vt.get("name:th") and not vt.get("name:" + lang):
            primary, local = label, None
        return label, primary, local

    def desc3(zh, en, th, id_="", vi="", fil=""):
        return (zh, en, th, id_ or en, vi or en, fil or en)[li]

    if any(w in name for w in ("公廁", "公共廁所")) or "public toilet" in name.lower() \
            or "sanitário público" in name.lower():
        label = _VENUE_LABEL["public"][li]
        primary, local = pick_name(tags, lang, label)
        return (label, primary, local,
                desc3(f"🚻 {primary}，到場留意 🚻 標誌",
                      "Public toilet; look for toilet signs on site",
                      "ห้องน้ำสาธารณะ มองหาป้ายห้องน้ำหน้างาน",
                      "Toilet umum; cari tanda toilet di lokasi",
                      "Nhà vệ sinh công cộng; tìm biển chỉ dẫn tại chỗ",
                      "Pampublikong palikuran; hanapin ang karatula sa lugar"),
                str(tags.get("fee") or "").lower() == "yes")
    checks = [
        ("convenience", shop == "convenience" or any(k in probe for k in
         ("7-Eleven", "7-11", "Circle K", "OK便利", "全家", "FamilyMart"))),
        ("fuel", amen == "fuel" or "加油站" in probe or "油站" in probe),
        ("police", amen == "police" or any(k in probe for k in ("警署", "派出所", "警察局"))),
        ("station", vt.get("railway") == "station" or vt.get("public_transport") == "station"
         or (any(k in probe for k in ("車站", "地鐵", "捷運", "站")) and vlocal)),
        ("mall", shop in ("department_store", "mall")
         or any(k in probe for k in ("商場", "百貨", "購物中心"))),
        ("restaurant", amen in _PURCHASE_AMENITY),
        ("supermarket", shop == "supermarket" or "超市" in probe),
        ("market", amen == "marketplace" or "市場" in probe or "街市" in probe),
        ("library", amen == "library" or "圖書館" in probe),
        ("park", vt.get("leisure") == "park" or "公園" in probe),
    ]
    _DESC = {
        "convenience": ("🏪 {n} 的洗手間，入店向店員查詢位置",
                        "Toilet inside the convenience store; ask the staff",
                        "ห้องน้ำในร้านสะดวกซื้อ ถามพนักงานได้เลย",
                        "Toilet di minimarket; tanya petugas",
                        "Nhà vệ sinh trong cửa hàng tiện lợi; hỏi nhân viên",
                        "Palikuran sa convenience store; magtanong sa staff"),
        "fuel": ("⛽ {n} 的洗手間，通常在油站大樓旁或後方，留意 🚻 標誌",
                 "Toilet at the petrol station; usually beside or behind the station building",
                 "ห้องน้ำที่ปั๊มน้ำมัน มักอยู่ข้างหรือหลังอาคารปั๊ม",
                 "Toilet di SPBU; biasanya di samping atau belakang bangunan",
                 "Nhà vệ sinh tại trạm xăng; thường ở cạnh hoặc sau tòa nhà trạm",
                 "Palikuran sa gasolinahan; karaniwang nasa tabi o likod ng gusali"),
        "police": ("👮 {n} 開放的洗手間，入內向值班人員查詢",
                   "Public toilet at the police station; ask the officer on duty",
                   "ห้องน้ำสาธารณะที่สถานีตำรวจ ถามเจ้าหน้าที่เวรได้เลย",
                   "Toilet umum di kantor polisi; tanya petugas jaga",
                   "Nhà vệ sinh công cộng tại đồn công an; hỏi cán bộ trực",
                   "Pampublikong palikuran sa istasyon ng pulis; magtanong sa naka-duty"),
        "station": ("🚉 {n} 的洗手間，在大堂留意 🚻 標誌指示",
                    "Toilet inside the station; follow the signs in the concourse",
                    "ห้องน้ำในสถานี ตามป้ายในโถงสถานี",
                    "Toilet di stasiun; ikuti tanda di area stasiun",
                    "Nhà vệ sinh trong nhà ga; theo biển chỉ dẫn",
                    "Palikuran sa istasyon; sundan ang mga karatula"),
        "mall": ("🛍️ {n} 內的洗手間，留意樓層 🚻 標誌",
                 "Toilet inside the shopping mall; follow floor signs",
                 "ห้องน้ำในห้างสรรพสินค้า ตามป้ายบอกชั้น",
                 "Toilet di mal; ikuti tanda tiap lantai",
                 "Nhà vệ sinh trong trung tâm thương mại; theo biển chỉ dẫn tầng",
                 "Palikuran sa mall; sundan ang karatula sa bawat palapag"),
        "restaurant": ("🍽️ {n} 的洗手間，只供顧客使用，先消費再向店員查詢",
                       "Toilet at the restaurant; for paying customers only",
                       "ห้องน้ำในร้านอาหาร สำหรับลูกค้าเท่านั้น",
                       "Toilet di restoran; khusus pelanggan yang membeli",
                       "Nhà vệ sinh trong nhà hàng; chỉ dành cho khách mua hàng",
                       "Palikuran sa restawran; para sa mga bumibili lamang"),
        "supermarket": ("🛒 {n} 的洗手間，入店向店員查詢位置",
                        "Toilet at the supermarket; ask staff",
                        "ห้องน้ำในซูเปอร์มาร์เก็ต ถามพนักงานได้เลย",
                        "Toilet di supermarket; tanya petugas",
                        "Nhà vệ sinh trong siêu thị; hỏi nhân viên",
                        "Palikuran sa supermarket; magtanong sa staff"),
        "market": ("🧺 {n} 的公廁，在街市內留意 🚻 標誌",
                   "Public toilet in the market; follow signs",
                   "ห้องน้ำสาธารณะในตลาด ตามป้ายหน้างาน",
                        "Toilet umum di pasar; ikuti tanda di lokasi",
                        "Nhà vệ sinh công cộng trong chợ; theo biển chỉ dẫn",
                        "Pampublikong palikuran sa palengke; sundan ang karatula"),
        "library": ("📚 {n} 內的洗手間", "Toilet inside the library",
                    "ห้องน้ำในห้องสมุด",
                    "Toilet di perpustakaan",
                    "Nhà vệ sinh trong thư viện",
                    "Palikuran sa aklatan"),
        "park": ("🌳 {n} 的公廁，入公園留意 🚻 標誌",
                 "Public toilet in the park; follow signs",
                 "ห้องน้ำสาธารณะในสวน ตามป้ายหน้างาน",
                 "Toilet umum di taman; ikuti tanda di lokasi",
                 "Nhà vệ sinh công cộng trong công viên; theo biển chỉ dẫn",
                 "Pampublikong palikuran sa parke; sundan ang karatula"),
    }
    for key, hit in checks:
        if hit:
            label, primary, local = venue(key)
            d = _DESC[key][li].format(n=primary)
            return (label, primary, local, d,
                    True if key == "restaurant" else purchase)
    if name and name not in ("廁所", "公廁", "公共廁所", "洗手間"):
        label = _VENUE_LABEL["public"][li]
        primary, local = pick_name(tags, lang, label)
        return (label, primary, local,
                desc3(f"🚻 {primary}，到場留意 🚻 標誌",
                      "Public toilet; look for toilet signs on site",
                      "ห้องน้ำสาธารณะ มองหาป้ายห้องน้ำหน้างาน",
                      "Toilet umum; cari tanda toilet di lokasi",
                      "Nhà vệ sinh công cộng; tìm biển chỉ dẫn tại chỗ",
                      "Pampublikong palikuran; hanapin ang karatula sa lugar"),
                purchase)
    op = tags.get("operator") or ""
    label = _VENUE_LABEL["public"][li]
    extra = f"（{op} 管理）" if op and lang == "zh" else ""
    return (label, label, None,
            desc3(f"🚻 公廁{extra}，到場留意 🚻 標誌",
                  "Public toilet; look for toilet signs on site",
                  "ห้องน้ำสาธารณะ มองหาป้ายห้องน้ำหน้างาน",
                  "Toilet umum; cari tanda toilet di lokasi",
                  "Nhà vệ sinh công cộng; tìm biển chỉ dẫn tại chỗ",
                  "Pampublikong palikuran; hanapin ang karatula sa lugar"),
            purchase)


# ---------------- 結果語言：英文為主＋當地名次要（Ken哥 2026-12-30）----------------
def _script_of(text):
    """粗判文字系統：cjk / kana / hangul / thai / latin。"""
    for ch in text or "":
        o = ord(ch)
        if 0x4E00 <= o <= 0x9FFF or 0x3400 <= o <= 0x4DBF:
            return "cjk"
        if 0x3040 <= o <= 0x30FF:
            return "kana"
        if 0xAC00 <= o <= 0xD7AF:
            return "hangul"
        if 0x0E00 <= o <= 0x0E7F:
            return "thai"
    return "latin"


def pick_name(tags, lang, fallback):
    """回傳 (主顯示名, 當地名次要顯示或 None)。
    英文模式：name:en 優先；當地名是拉丁字母（如新加坡/倫敦）直接用；
    當地名非拉丁又無英文名時，主名用英文類型名、當地名小字次要方便現場找。
    泰文模式：泰文名優先，無泰文名用泰文類型名＋原名次要。
    繁中模式：維持原樣（name:zh 優先、無次要名）。"""
    tags = tags or {}
    local = (tags.get("name") or "").strip()
    if lang == "zh":
        return (tags.get("name:zh-Hant") or tags.get("name:zh") or local
                or fallback), None
    if lang in ("id", "vi", "fil"):
        loc_tag = (tags.get("name:" + lang)
                   or (tags.get("name:tl") if lang == "fil" else "")
                   or "").strip()
        if loc_tag:
            return loc_tag, (local if local and local != loc_tag else None)
        if local and _script_of(local) == "latin":
            return local, None
        return fallback, (local or None)
    if lang == "th":
        th = (tags.get("name:th") or "").strip()
        if th:
            return th, (local if local and local != th else None)
        if local and _script_of(local) in ("thai", "latin"):
            return local, None
        return fallback, (local or None)
    en = (tags.get("name:en") or tags.get("int_name") or "").strip()
    if en:
        loc = local.replace(en, "").strip(" ·-") if local else ""
        return en, (loc or None)
    if local and _script_of(local) == "latin":
        return local, None
    return fallback, (local or None)


def _join_local(*parts):
    seen, out = set(), []
    for x in parts:
        x = (x or "").strip()
        if x and x not in seen:
            seen.add(x); out.append(x)
    return " · ".join(out) or None


# ---------------- 香港 data.gov.hk 即時空位 ----------------
def parse_hk_vacancy(entry):
    """解析 privateCar vacancy 陣列 → dict。
    A=實際數字（0 滿、-1 未提供）；B=1 有位/0 滿/-1 未提供；C=關閉。"""
    if not entry:
        return {"live": False, "vacancy": None, "status": "no_data",
                "lastupdate": None, "category": None}
    # 優先 HOURLY（時租），其次第一筆
    pick = next((e for e in entry if e.get("category") == "HOURLY"), entry[0])
    vtype = pick.get("vacancy_type")
    vac = pick.get("vacancy")
    out = {"live": False, "vacancy": None, "status": "no_data",
           "lastupdate": pick.get("lastupdate"), "category": pick.get("category")}
    if vtype == "C":
        out["status"] = "closed"
    elif vac is None or vac == -1:
        out["status"] = "no_data"
    elif vtype == "A":
        out.update(live=True, vacancy=int(vac),
                   status="full" if vac == 0 else "available")
    elif vtype == "B":
        out.update(live=True, vacancy=None,
                   status="full" if vac == 0 else "available_no_count")
    return out


def hk_carparks(lat, lon, radius, lang, deadline):
    """香港停車場＋即時空位（info/vacancy 兩支並行、以 park_Id 合併）。
    回傳 list[dict]；API 失敗丟 UpstreamDown，呼叫端降級 OSM＋老實標示。"""
    dlat = radius / 111320.0
    dlon = radius / (111320.0 * max(0.2, math.cos(math.radians(lat))))
    extent = f"{lon-dlon:.6f},{lat-dlat:.6f},{lon+dlon:.6f},{lat+dlat:.6f}"
    api_lang = "zh_TW" if lang == "zh" else "en_US"
    grid = (round(lat, 3), round(lon, 3), radius, api_lang)

    def fetch(data):
        q = urllib.parse.urlencode({"data": data, "vehicleTypes": "privateCar",
                                    "extent": extent, "lang": api_lang})
        remain = max(0.5, deadline - time.time())
        return http_get_json(f"{HK_API}?{q}", timeout=min(remain, 6.0)).get("results", [])

    def fetch_both():
        with ThreadPoolExecutor(max_workers=2) as ex:
            f_info = ex.submit(fetch, "info")
            f_vac = ex.submit(fetch, "vacancy")
            try:
                infos, vacs = f_info.result(), f_vac.result()
            except Exception as e:  # noqa: BLE001
                raise UpstreamDown(str(e))
        vac_by_id = {v.get("park_Id"): v.get("privateCar") for v in vacs}
        out = []
        for info in infos:
            plat, plon = info.get("latitude"), info.get("longitude")
            if plat is None or plon is None:
                continue
            dist = hav(lat, lon, plat, plon)
            if dist > radius * 1.2:
                continue
            v = parse_hk_vacancy(vac_by_id.get(info.get("park_Id")))
            nature = info.get("nature")  # government / commercial
            out.append({
                "id": f"hk:{info.get('park_Id')}",
                "name": info.get("name") or "停車場",
                "address": info.get("displayAddress") or "",
                "district": info.get("district") or "",
                "lat": plat, "lon": plon, "distance_m": round(dist),
                "nature": nature,
                "opening_status": info.get("opening_status"),
                "live": v["live"], "vacancy": v["vacancy"],
                "vacancy_status": v["status"], "lastupdate": v["lastupdate"],
                "source": "data.gov.hk",
            })
        out.sort(key=lambda x: x["distance_m"])
        return out

    # 空位 60 秒快取（即時資料不放太久）；同格網重查不重打 API
    return cached(("hk", grid), 60, fetch_both)


# ---------------- 澳門 DSAT 即時空位 ----------------
def _dsat_get_xml(url, timeout):
    req = urllib.request.Request(url, headers={
        "User-Agent": USER_AGENT,
        "Authorization": f"APPCODE {DSAT_APPCODE}"})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return r.read().decode("utf-8", "ignore")


def parse_dsat_vacancy(xml_text):
    """車位集 XML → {ID: dict}。Car_CNT 空字串=未提供，不假裝 0。"""
    out = {}
    for e in ET.fromstring(xml_text).iter("Car_park_info"):
        a = e.attrib
        def num(k):
            v = (a.get(k) or "").strip()
            return int(v) if v.lstrip("-").isdigit() else None
        lu = None
        t = (a.get("Time") or "").strip()
        if t:
            try:
                lu = datetime.strptime(t, "%m/%d/%Y %I:%M:%S %p").strftime(
                    "%Y-%m-%d %H:%M:%S")
            except ValueError:
                lu = None
        out[a.get("ID")] = {"car": num("Car_CNT"), "mb": num("MB_CNT"),
                            "lastupdate": lu,
                            "maintenance": (a.get("maintenance") or "0") == "1"}
    return out


def parse_dsat_detail(xml_text):
    """停車場資料集 XML → list[dict]（含座標與收費）。"""
    out = []
    for e in ET.fromstring(xml_text).iter("Car_park_info"):
        a = e.attrib
        try:
            lat, lon = float(a["X_coords"]), float(a["Y_coords"])
        except (KeyError, TypeError, ValueError):
            continue
        out.append({"id": a.get("CP_ID"), "name_c": a.get("NameC") or "",
                    "name_e": a.get("NameE") or "",
                    "location_c": a.get("LocationC") or "",
                    "location_e": a.get("LocationE") or "",
                    "price_c": (a.get("Lcar_price_C") or "").replace("##", "；"),
                    "price_e": (a.get("Lcar_price_E") or "").replace("##", "; "),
                    "lat": lat, "lon": lon})
    return out


def macau_carparks(lat, lon, radius, lang, deadline):
    """澳門停車場＋即時空位（資料集座標 × 車位集 ID 合併）。
    失敗丟 UpstreamDown，呼叫端降級 OSM＋老實標示。"""
    if not DSAT_APPCODE:
        raise UpstreamDown("DSAT_APPCODE not set")

    def fetch_detail():
        remain = max(0.5, deadline - time.time())
        return parse_dsat_detail(_dsat_get_xml(DSAT_DETAIL_API, min(remain, 6.0)))

    def fetch_vacancy():
        remain = max(0.5, deadline - time.time())
        return parse_dsat_vacancy(_dsat_get_xml(DSAT_API, min(remain, 6.0)))

    try:
        details = cached(("dsat_detail",), 3600, fetch_detail)
        vacs = cached(("dsat_vacancy",), 60, fetch_vacancy)
    except Exception as e:  # noqa: BLE001
        raise UpstreamDown(str(e))
    out = []
    for d in details:
        dist = hav(lat, lon, d["lat"], d["lon"])
        if dist > radius * 1.2:
            continue
        v = vacs.get(d["id"]) or {}
        car = v.get("car")
        if v.get("maintenance"):
            live, status = False, "closed"
        elif car is None:
            live, status = False, "no_data"
        else:
            live, status = True, ("full" if car == 0 else "available")
        out.append({
            "id": f"mo:{d['id']}",
            "name": (d["name_c"] if lang == "zh" else d["name_e"])
                    or ("停車場" if lang == "zh" else "Car park"),
            "local_name": (d["name_c"] if lang != "zh" and d["name_c"]
                           and d["name_c"] != d["name_e"] else None),
            "address": d["location_c"] if lang == "zh" else d["location_e"],
            "price": d["price_c"] if lang == "zh" else d["price_e"],
            "lat": d["lat"], "lon": d["lon"], "distance_m": round(dist),
            "live": live, "vacancy": car if live else None,
            "vacancy_status": status, "lastupdate": v.get("lastupdate"),
            "mb_vacancy": v.get("mb"),
            "source": "data.gov.mo / DSAT",
        })
    out.sort(key=lambda x: x["distance_m"])
    return out



# ---------------- 新加坡 LTA DataMall 即時空位 ----------------
def parse_lta_carparks(payload, lat, lon, radius):
    """LTA CarParkAvailabilityv2 → list[dict]。只取汽車 LotType C；
    Location 為 "lat lon" 字串；AvailableLots 缺失不假裝 0。"""
    out = []
    for e in (payload or {}).get("value", []):
        if str(e.get("LotType", "C")).upper() != "C":
            continue
        try:
            plat_s, plon_s = str(e.get("Location", "")).split()
            plat, plon = float(plat_s), float(plon_s)
            lots = int(e["AvailableLots"])
        except (ValueError, KeyError, TypeError):
            continue
        dist = hav(lat, lon, plat, plon)
        if dist > radius * 1.2:
            continue
        out.append({
            "id": f"sg:{e.get('CarParkID')}",
            "name": e.get("Development") or "Car park",
            "address": e.get("Area") or "",
            "agency": e.get("Agency") or "",
            "lat": plat, "lon": plon, "distance_m": round(dist),
            "live": True, "vacancy": lots,
            "vacancy_status": "full" if lots == 0 else "available",
            "lastupdate": None,
            "source": "LTA DataMall",
        })
    out.sort(key=lambda x: x["distance_m"])
    return out


def fetch_lta_payload(deadline):
    """抓齊 LTA CarParkAvailabilityv2 全部分頁。

    DataMall 每頁最多 500 筆，須以 $skip=500、1000… 繼續取；只抓第一頁
    會漏掉後段的商場／URA／HDB 停車場。"""
    values = []
    skip = 0
    while skip <= 10000:
        remain = deadline - time.time()
        if remain <= 0.2:
            raise UpstreamDown("LTA pagination deadline exceeded")
        url = f"{LTA_API}?$skip={skip}"
        req = urllib.request.Request(url, headers={
            "User-Agent": USER_AGENT, "AccountKey": LTA_ACCOUNT_KEY,
            "accept": "application/json"})
        with urllib.request.urlopen(req, timeout=min(remain, 6.0)) as r:
            payload = json.loads(r.read().decode("utf-8", "ignore"))
        page = (payload or {}).get("value") or []
        if not isinstance(page, list):
            raise UpstreamDown("LTA payload value is not a list")
        values.extend(page)
        if len(page) < 500:
            break
        skip += 500
    return {"value": values}


def merge_sg_carparks(lta_items, hdb_items):
    """合併 LTA（商場/URA/HDB）與 data.gov.sg HDB 即時資料並去重。"""
    merged = []
    seen_ids = set()
    for item in list(lta_items or []) + list(hdb_items or []):
        raw_id = str(item.get("id") or "")
        norm_id = raw_id.split(":", 1)[-1].strip().upper()
        if norm_id and norm_id in seen_ids:
            continue
        duplicate = False
        for kept in merged:
            if (str(kept.get("agency") or "").upper()
                    == str(item.get("agency") or "").upper()
                    and hav(kept["lat"], kept["lon"], item["lat"], item["lon"]) <= 30):
                duplicate = True
                break
        if duplicate:
            continue
        merged.append(item)
        if norm_id:
            seen_ids.add(norm_id)
    merged.sort(key=lambda x: x["distance_m"])
    return merged


def sg_carparks(lat, lon, radius, lang, deadline):
    """新加坡停車場＋即時空位：LTA 商場/URA/HDB 合併 HDB 免金鑰資料。

    未設定 AccountKey 時只用 HDB；任一上游失敗時保留另一來源，兩者皆
    失敗才丟 UpstreamDown，讓呼叫端降級 OSM＋老實標示。"""
    lta_items = []
    hdb_items = []
    errors = []
    if LTA_ACCOUNT_KEY:
        try:
            payload = cached(("lta_carparks",), 60,
                             lambda: fetch_lta_payload(deadline))
            lta_items = parse_lta_carparks(payload, lat, lon, radius)
        except Exception as e:  # noqa: BLE001
            errors.append(f"LTA: {e}")
    try:
        hdb_items = hdb_carparks(lat, lon, radius, deadline)
    except Exception as e:  # noqa: BLE001
        errors.append(f"HDB: {e}")
    merged = merge_sg_carparks(lta_items, hdb_items)
    if merged or not errors:
        return merged
    raise UpstreamDown("; ".join(errors))



# 新加坡免金鑰即時：data.gov.sg HDB Carpark Availability（每分鐘更新）
# × HDB Carpark Information（座標 SVY21 需轉 WGS84）。商場/URA 需 LTA key 補。
HDB_AVAIL_API = "https://api.data.gov.sg/v1/transport/carpark-availability"
HDB_INFO_API = ("https://data.gov.sg/api/action/datastore_search"
                "?resource_id=d_23f946fa557947f93a8043bbef41dd09&limit=3000")


def svy21_to_wgs84(x, y):
    """SVY21 (EPSG:3414) 平面座標 → WGS84 經緯度（標準反算公式）。"""
    a, f = 6378137.0, 1 / 298.257223563
    lat0, lon0 = math.radians(1.366666), math.radians(103.833333)
    n0, e0, k0 = 38744.572, 28001.642, 1.0
    e2 = 2 * f - f * f
    m0 = a * ((1 - e2 / 4 - 3 * e2 ** 2 / 64) * lat0
              - (3 * e2 / 8 + 3 * e2 ** 2 / 32) * math.sin(2 * lat0)
              + (15 * e2 ** 2 / 256) * math.sin(4 * lat0))
    m = m0 + (y - n0) / k0
    mu = m / (a * (1 - e2 / 4 - 3 * e2 ** 2 / 64))
    e1 = (1 - math.sqrt(1 - e2)) / (1 + math.sqrt(1 - e2))
    fp = (mu + (3 * e1 / 2 - 27 * e1 ** 3 / 32) * math.sin(2 * mu)
          + (21 * e1 ** 2 / 16 - 55 * e1 ** 4 / 32) * math.sin(4 * mu)
          + (151 * e1 ** 3 / 96) * math.sin(6 * mu))
    sin_fp, cos_fp, tan_fp = math.sin(fp), math.cos(fp), math.tan(fp)
    c1 = e2 / (1 - e2) * cos_fp ** 2
    t1 = tan_fp ** 2
    n1 = a / math.sqrt(1 - e2 * sin_fp ** 2)
    r1 = a * (1 - e2) / (1 - e2 * sin_fp ** 2) ** 1.5
    d = (x - e0) / (n1 * k0)
    lat = fp - (n1 * tan_fp / r1) * (d ** 2 / 2
          - (5 + 3 * t1 + 10 * c1 - 4 * c1 ** 2 - 9 * e2 / (1 - e2)) * d ** 4 / 24
          + (61 + 90 * t1 + 298 * c1 + 45 * t1 ** 2
             - 252 * e2 / (1 - e2) - 3 * c1 ** 2) * d ** 6 / 720)
    lon = lon0 + (d - (1 + 2 * t1 + c1) * d ** 3 / 6
          + (5 - 2 * c1 + 28 * t1 - 8 * c1 ** 2 + 8 * e2 / (1 - e2)
             + 24 * t1 ** 2) * d ** 5 / 120) / cos_fp
    return math.degrees(lat), math.degrees(lon)


def parse_hdb_carparks(avail_payload, info_records, lat, lon, radius):
    """HDB 即時空位 × 停車場資訊（座標/地址）以 carpark_number 合併。"""
    info = {}
    for r in info_records or []:
        try:
            plat, plon = svy21_to_wgs84(float(r["x_coord"]), float(r["y_coord"]))
        except (KeyError, TypeError, ValueError):
            continue
        info[r.get("car_park_no")] = {**r, "lat": plat, "lon": plon}
    out = []
    items = (avail_payload or {}).get("items") or [{}]
    for e in items[0].get("carpark_data", []):
        meta = info.get(e.get("carpark_number"))
        if not meta:
            continue
        dist = hav(lat, lon, meta["lat"], meta["lon"])
        if dist > radius * 1.2:
            continue
        lots = None
        for ci in e.get("carpark_info", []):
            if str(ci.get("lot_type", "C")).upper() == "C":
                try:
                    lots = int(ci["lots_available"])
                except (KeyError, TypeError, ValueError):
                    lots = None
        if lots is None:
            continue
        lu = (e.get("update_datetime") or "").replace("T", " ")[:19] or None
        out.append({
            "id": f"sg-hdb:{e.get('carpark_number')}",
            "name": f"HDB {e.get('carpark_number')}",
            "address": (meta.get("address") or "").title(),
            "agency": "HDB",
            "lat": meta["lat"], "lon": meta["lon"], "distance_m": round(dist),
            "live": True, "vacancy": lots,
            "vacancy_status": "full" if lots == 0 else "available",
            "lastupdate": lu,
            "source": "data.gov.sg / HDB",
        })
    out.sort(key=lambda x: x["distance_m"])
    return out


def hdb_carparks(lat, lon, radius, deadline):
    def fetch_avail():
        remain = max(0.5, deadline - time.time())
        return http_get_json(HDB_AVAIL_API, timeout=min(remain, 6.0))

    def fetch_info():
        remain = max(0.5, deadline - time.time())
        payload = http_get_json(HDB_INFO_API, timeout=min(remain, 8.0))
        return payload.get("result", {}).get("records", [])

    try:
        avail = cached(("hdb_avail",), 60, fetch_avail)
        records = cached(("hdb_info",), 86400, fetch_info)
    except Exception as e:  # noqa: BLE001
        raise UpstreamDown(str(e))
    return parse_hdb_carparks(avail, records, lat, lon, radius)


# ---------------- 洛杉磯 LADOT 路邊感測即時空位 ----------------
def parse_la_vacant(inventory, occupancy, lat, lon, radius, lang="en"):
    """inventory × occupancy 最新狀態 → VACANT 路邊位卡片原料。
    occupancy 是事件流（每位最新一筆為準）；感測時間老實標示。"""
    latest = {}
    for ev in occupancy:
        sid = ev.get("spaceid")
        if sid and sid not in latest:  # 已依 eventtime DESC 排序
            latest[sid] = ev
    items = []
    for inv in inventory:
        ev = latest.get(inv.get("spaceid"))
        if not ev or ev.get("occupancystate") != "VACANT":
            continue
        ll = inv.get("latlng") or {}
        try:
            la, lo = float(ll["latitude"]), float(ll["longitude"])
        except (KeyError, TypeError, ValueError):
            continue
        d = round(hav(lat, lon, la, lo))
        if d > radius:
            continue
        when = (ev.get("eventtime") or "")[:16].replace("T", " ")
        bits = [inv.get("blockface") or ""]
        if inv.get("timelimit"):
            bits.append({"zh":"時限 ","th":"จำกัดเวลา "}.get(lang,"Limit ") + inv["timelimit"])
        if inv.get("raterange"):
            bits.append(inv["raterange"])
        bits.append({"zh": "感測器顯示有空位（" + when + " UTC）",
                     "th": "เซนเซอร์แจ้งว่าง (" + when + " UTC)"}.get(
                         lang, "Sensor: vacant (" + when + " UTC)"))
        items.append({
            "id": "la:" + str(inv["spaceid"]), "kind": "parking_space",
            "name": {"zh":"路邊泊車位 ","th":"ช่องจอดรถริมถนน "}.get(lang,"Meter space ") + str(inv["spaceid"]),
            "desc": "・".join(x for x in bits if x), "address": inv.get("blockface") or "",
            "lat": la, "lon": lo, "distance_m": d,
            "live": True, "vacancy": None, "vacancy_status": "available_no_count",
            "lastupdate": None, "source": "LADOT via data.lacity.org",
            "purchase_required": False,
        })
    items.sort(key=lambda x: x["distance_m"])
    return items


def la_vacant_spaces(lat, lon, radius, lang, deadline):
    def fetch_occ():
        since = (datetime.now(timezone.utc) - timedelta(hours=24)).strftime("%Y-%m-%dT%H:%M:%S")
        q = urllib.parse.urlencode({
            "$where": f"eventtime > '{since}'", "$order": "eventtime DESC",
            "$limit": "10000", "$select": "spaceid,eventtime,occupancystate"})
        remain = max(0.5, deadline - time.time())
        return http_get_json(LA_OCC_API + "?" + q, timeout=min(remain, 6.0))

    def fetch_inv():
        q = urllib.parse.urlencode({
            "$select": "spaceid,blockface,timelimit,raterange,latlng",
            "$where": f"within_circle(latlng,{lat:.3f},{lon:.3f},{int(radius)})",
            "$limit": "5000"})
        remain = max(0.5, deadline - time.time())
        return http_get_json(LA_INV_API + "?" + q, timeout=min(remain, 6.0))

    try:
        occ = cached(("la_occ",), 120, fetch_occ)
        inv = cached(("la_inv", round(lat, 3), round(lon, 3), int(radius)), 86400, fetch_inv)
    except Exception as e:  # noqa: BLE001
        raise UpstreamDown(str(e))
    return parse_la_vacant(inv, occ, lat, lon, radius, lang)


# ---------------- 倫敦 TfL 車站停車場（+ app_key 即時）----------------
def parse_tfl_carparks(places, occupancy, lat, lon, radius):
    """TfL Place/Type/CarPark × Occupancy/CarPark（有 key 才有 occupancy）。"""
    occ = {}
    for o in occupancy or []:
        oid = o.get("id") or o.get("carParkId")
        if oid:
            occ[str(oid)] = o
    items = []
    for pl in places or []:
        try:
            la, lo = float(pl["lat"]), float(pl["lon"])
        except (KeyError, TypeError, ValueError):
            continue
        d = round(hav(lat, lon, la, lo))
        if d > radius:
            continue
        props = {p.get("key"): p.get("value") for p in pl.get("additionalProperties") or []}
        addr = ", ".join(x for x in (props.get("Address1"), props.get("Address2"),
                                     props.get("PostCode")) if x)
        o = occ.get(str(pl.get("id"))) or {}
        bays = o.get("bays") or []
        free = None
        for b in bays:
            if str(b.get("bayType", "")).lower() in ("standard", ""):
                try:
                    free = int(b.get("free"))
                except (TypeError, ValueError):
                    free = None
        items.append({
            "id": "tfl:" + str(pl.get("id")), "kind": "parking",
            "name": pl.get("commonName") or "TfL car park",
            "address": addr, "capacity": props.get("NumberOfSpaces"),
            "lat": la, "lon": lo, "distance_m": d,
            "live": free is not None, "vacancy": free,
            "vacancy_status": "live" if free is not None else "no_data",
            "lastupdate": None, "source": "TfL Open Data",
            "purchase_required": False,
        })
    items.sort(key=lambda x: x["distance_m"])
    return items


def tfl_carparks(lat, lon, radius, deadline):
    def fetch_places():
        remain = max(0.5, deadline - time.time())
        return http_get_json(TFL_PLACE_API, timeout=min(remain, 6.0))

    def fetch_occ():
        url = TFL_OCC_API + "?app_key=" + urllib.parse.quote(TFL_APP_KEY)
        remain = max(0.5, deadline - time.time())
        return http_get_json(url, timeout=min(remain, 6.0))

    try:
        places = cached(("tfl_places",), 86400, fetch_places)
    except Exception as e:  # noqa: BLE001
        raise UpstreamDown(str(e))
    occupancy = []
    if TFL_APP_KEY:
        try:
            occupancy = cached(("tfl_occ",), 120, fetch_occ)
        except Exception:  # noqa: BLE001 - 即時掛掉降級位置版
            occupancy = []
    return parse_tfl_carparks(places, occupancy, lat, lon, radius)



def vacancy_text(item, lang):
    """即時空位顯示文字；無資料老實說，不假裝即時。"""
    st = item.get("vacancy_status")
    if item.get("live") and item.get("vacancy") is not None:
        n = item["vacancy"]
        if n == 0:
            return {"zh": "即時車位：已滿", "th": "ที่จอดว่างตอนนี้: เต็ม", "id": "Langsung: penuh", "vi": "Trực tiếp: đã đầy", "fil": "Live: puno na"}.get(lang, "Live: full")
        return {"zh": f"剩餘車位：{n} 個", "th": f"ที่จอดว่างตอนนี้: {n} ช่อง", "id": f"Langsung: sisa {n} tempat", "vi": f"Trực tiếp: còn {n} chỗ", "fil": f"Live: {n} espasyo ang natitira"}.get(
            lang, f"Live: {n} spaces left")
    if st == "available_no_count":
        return {"zh": "即時資料：有空位（未提供數目）",
                "th": "ข้อมูลเรียลไทม์: มีที่ว่าง (ไม่ระบุจำนวน)", "id": "Langsung: ada tempat (jumlah tidak disebutkan)", "vi": "Trực tiếp: còn chỗ (không nêu số lượng)", "fil": "Live: may espasyo (hindi nakasaad ang bilang)"}.get(
                    lang, "Live: spaces available (count not provided)")
    if st == "full":
        return {"zh": "即時車位：已滿", "th": "ที่จอดว่างตอนนี้: เต็ม", "id": "Langsung: penuh", "vi": "Trực tiếp: đã đầy", "fil": "Live: puno na"}.get(lang, "Live: full")
    if st == "closed":
        return {"zh": "停車場現已關閉", "th": "ลานจอดรถปิดอยู่", "id": "Area parkir tutup", "vi": "Bãi đỗ xe đang đóng", "fil": "Sarado ang paradahan"}.get(lang, "Car park closed")
    if item.get("kind") in ("pharmacy", "clinic", "convenience", "toilet"):
        return ""
    if item.get("kind") == "charging":
        return {"zh": "沒有即時充電狀態資料", "th": "ไม่มีข้อมูลสถานะการชาร์จแบบเรียลไทม์", "id": "Tidak ada data status pengisian langsung", "vi": "Không có dữ liệu trạng thái sạc trực tiếp", "fil": "Walang live na status ng pag-charge"}.get(lang, "No live charging status")
    return {"zh": "沒有即時車位資料", "th": "ไม่มีข้อมูลที่จอดว่างแบบเรียลไทม์", "id": "Tidak ada data ketersediaan parkir langsung", "vi": "Không có dữ liệu chỗ trống trực tiếp", "fil": "Walang live na datos ng bakanteng paradahan"}.get(lang, "No live vacancy data")


def vacancy_age_note(item, lang):
    """lastupdate 太舊就老實標時間，不裝新鮮。"""
    lu = item.get("lastupdate")
    if not lu or not item.get("live"):
        return ""
    try:
        ts = datetime.strptime(lu, "%Y-%m-%d %H:%M:%S").replace(tzinfo=HKT)
    except ValueError:
        return ""
    age_min = (datetime.now(HKT) - ts).total_seconds() / 60
    if age_min <= 30:
        return {"zh": f"（更新 {lu[11:16]}）", "th": f" (อัปเดต {lu[11:16]})", "id": f" (diperbarui {lu[11:16]})", "vi": f" (cập nhật {lu[11:16]})", "fil": f" (na-update {lu[11:16]})"}.get(
            lang, f"(updated {lu[11:16]})")
    return {"zh": f"（資料時間 {lu}，可能已有變動）",
            "th": f" (ข้อมูล ณ {lu} อาจเปลี่ยนแปลงแล้ว)", "id": f" (data per {lu}, mungkin sudah berubah)", "vi": f" (dữ liệu lúc {lu}, có thể đã thay đổi)", "fil": f" (datos noong {lu}, maaaring nagbago na)"}.get(
                lang, f"(data as of {lu}, may have changed)")


# ---------------- OSM 查詢 ----------------
VENUE_SELS = [
    'nwr["amenity"~"^(fuel|police|library|marketplace|cafe|restaurant|fast_food|bar|bus_station|ferry_terminal)$"]',
    'nwr["shop"~"^(convenience|supermarket|department_store|mall)$"]',
    'nwr["railway"="station"]',
    'nwr["public_transport"="station"]',
    'nwr["leisure"="park"]',
    'nwr["amenity"~"^(school|university|college|kindergarten|language_school)$"]',
    'nwr["building"~"^(school|university|college|kindergarten)$"]',
]


def _q(sels, lat, lon, radius):
    body = "".join(f"{s}(around:{radius},{lat:.3f},{lon:.3f});" for s in sels)
    return f"[out:json][timeout:8];({body});out center tags;"


def _elements_to_points(els):
    pts = []
    for el in els:
        la, lo = _center(el)
        if la is None:
            continue
        pts.append({"lat": la, "lon": lo, "tags": el.get("tags") or {},
                    "osm_id": f"{el.get('type')}/{el.get('id')}"})
    return pts


def osm_toilets_and_venues(lat, lon, radius, deadline):
    els = overpass(_q(['nwr["amenity"="toilets"]'] + VENUE_SELS, lat, lon, radius), deadline)
    pts = _elements_to_points(els)
    toilets = [p for p in pts if p["tags"].get("amenity") == "toilets"]
    venues = [p for p in pts if p["tags"].get("amenity") != "toilets"]
    return toilets, venues


def osm_parking_points(lat, lon, radius, deadline, street_only=False):
    if street_only:
        sels = ['nwr["amenity"="parking_space"]',
                'nwr["amenity"="parking"]["parking"~"^(street_side|lane|on_street|street)$"]']
    else:
        sels = ['nwr["amenity"="parking"]', 'nwr["amenity"="parking_space"]']
    els = overpass(_q(sels, lat, lon, radius), deadline)
    return _elements_to_points(els)


def osm_convenience(lat, lon, radius, deadline):
    els = overpass(_q(['nwr["shop"="convenience"]'], lat, lon, radius), deadline)
    return _elements_to_points(els)


def _maps_url(lat, lon):
    return f"https://www.google.com/maps/dir/?api=1&destination={lat},{lon}"


def _card(base, lang):
    base["maps_url"] = _maps_url(base["lat"], base["lon"])
    base["vacancy_text"] = vacancy_text(base, lang) + vacancy_age_note(base, lang)
    return base


ACCESSIBLE_VALUES = {"yes", "designated", "limited"}


def is_accessible(tags):
    """OSM wheelchair 標記：yes/designated/limited 視為有無障礙標記；
    toilets:wheelchair 為東南亞常見替代標籤，一併認（雅加達稀疏補強）。"""
    return any(str(tags.get(k) or "").strip().lower() in ACCESSIBLE_VALUES
               for k in ("wheelchair", "toilets:wheelchair"))


def toilet_cards(lat, lon, radius, lang, deadline, limit=10, accessible=False):
    toilets, venues = osm_toilets_and_venues(lat, lon, radius, deadline)
    cards = []
    for t in toilets:
        if accessible and not is_accessible(t["tags"]):
            continue
        if not is_public_toilet(t["tags"], venues, t["lat"], t["lon"]):
            continue
        vtype, vname, vlocal, desc, purchase = toilet_desc(
            t["tags"], venues, t["lat"], t["lon"], lang)
        own_primary, own_local = pick_name(
            t["tags"], lang, {"zh": "公廁", "th": "ห้องน้ำสาธารณะ", "id": "Toilet umum", "vi": "Nhà vệ sinh công cộng", "fil": "Pampublikong palikuran"}.get(lang, "Public toilet"))
        # 主名：廁所本身有英文/泰文名用它；否則用場所主名（英文類型名）
        name = own_primary if (t["tags"].get("name:en") or t["tags"].get("name:th")
                               or t["tags"].get("name:" + lang)
                               or lang in ("zh", "id", "vi", "fil") and t["tags"].get("name")) else vname
        local_name = _join_local(own_local, vlocal)
        if local_name == name:
            local_name = None
        cards.append({
            "id": f"osm:{t['osm_id']}", "kind": "toilet", "name": name,
            "local_name": local_name,
            "venue_type": vtype, "venue_name": vname,
            "desc": desc,
            "purchase_required": purchase,
            "wheelchair": is_accessible(t["tags"]),
            "lat": t["lat"], "lon": t["lon"],
            "distance_m": round(hav(lat, lon, t["lat"], t["lon"])),
            "live": False, "vacancy": None, "vacancy_status": "no_data",
            "lastupdate": None, "source": "OpenStreetMap",
        })
    cards.sort(key=lambda x: x["distance_m"])
    return [_card(c, lang) for c in cards[:limit]]


def parking_cards(lat, lon, radius, lang, deadline, limit=10):
    """停車場：香港接 data.gov.hk 即時空位；其他地區 OSM＋老實標無即時資料。"""
    if in_hong_kong(lat, lon):
        try:
            items = hk_carparks(lat, lon, radius, lang, deadline)
            if items:
                cards = []
                for it in items[:limit]:
                    nature = {"government": "政府停車場", "commercial": "商業停車場"}.get(it["nature"], "停車場")
                    if lang == "en":
                        nature = {"government": "Government car park",
                                  "commercial": "Commercial car park"}.get(it["nature"], "Car park")
                    desc = "・".join(x for x in (nature, it["address"]) if x)
                    cards.append(_card({**it, "kind": "parking", "desc": desc,
                                        "purchase_required": False}, lang))
                return cards, None
        except UpstreamDown:
            pass  # 降級 OSM，下面老實提示
        cards = _osm_parking_cards(lat, lon, radius, lang, deadline, limit)
        note = {"zh": "即時車位暫時找不到，先顯示位置",
                "th": "ข้อมูลที่ว่างเรียลไทม์ใช้ไม่ได้ชั่วคราว แสดงตำแหน่งก่อน"}.get(
                    lang, "Live vacancy temporarily unavailable; showing map locations")
        return cards, note
    if in_macau(lat, lon):
        try:
            items = macau_carparks(lat, lon, radius, lang, deadline)
            if items:
                cards = []
                for it in items[:limit]:
                    bits = [it["address"]]
                    if it.get("mb_vacancy") is not None:
                        bits.append({"zh": f"電單車位剩 {it['mb_vacancy']} 個",
                                 "th": f"ที่จอดมอเตอร์ไซค์ว่าง {it['mb_vacancy']} ช่อง"}.get(
                                     lang, f"Motorcycle: {it['mb_vacancy']} left"))
                    if it.get("price") and it["price"] not in ("-", "---"):
                        bits.append(it["price"])
                    desc = "・".join(x for x in bits if x)
                    cards.append(_card({**it, "kind": "parking", "desc": desc,
                                        "purchase_required": False}, lang))
                return cards, None
        except UpstreamDown:
            pass  # 降級 OSM，下面老實提示
        cards = _osm_parking_cards(lat, lon, radius, lang, deadline, limit)
        note = {"zh": "即時車位暫時找不到，先顯示位置",
                "th": "ข้อมูลที่ว่างเรียลไทม์ใช้ไม่ได้ชั่วคราว แสดงตำแหน่งก่อน"}.get(
                    lang, "Live vacancy temporarily unavailable; showing map locations")
        return cards, note
    if in_singapore(lat, lon):
        try:
            items = sg_carparks(lat, lon, radius, lang, deadline)
            if items:
                cards = []
                for it in items[:limit]:
                    desc = "・".join(x for x in (it["address"], it["agency"]) if x)
                    cards.append(_card({**it, "kind": "parking", "desc": desc,
                                        "purchase_required": False}, lang))
                return cards, None
        except UpstreamDown:
            pass  # API 掛：降級 OSM，下面老實提示
        cards = _osm_parking_cards(lat, lon, radius, lang, deadline, limit)
        note = {"zh": "附近暫無即時車位，先顯示位置",
                "th": "ใกล้ ๆ ยังไม่มีข้อมูลที่ว่างเรียลไทม์ แสดงตำแหน่งก่อน"}.get(
                    lang, "No live vacancy nearby; showing locations")
        return cards, note
    if in_los_angeles(lat, lon):
        cards = _osm_parking_cards(lat, lon, radius, lang, deadline, limit)
        note = {"zh": "路邊即時空位在「泊車位」看；這裡先顯示位置",
                "th": "ช่องริมถนนแบบเรียลไทม์ดูที่เมนูช่องจอดรถ ที่นี่แสดงตำแหน่งก่อน"}.get(
                    lang, "Live meter spaces are under Parking spaces; here are locations")
        return cards, note
    if in_london(lat, lon):
        cards = []
        try:
            # TfL 停車場多為外圍車站 Park & Ride，搜尋半徑放寬到 6 公里
            for it in tfl_carparks(lat, lon, max(radius, 6000), deadline)[:5]:
                bits = [it["address"]]
                if it.get("capacity"):
                    bits.append({"zh": f"約 {it['capacity']} 個車位",
                                 "th": f"ประมาณ {it['capacity']} ช่อง"}.get(
                                     lang, f"~{it['capacity']} spaces"))
                cards.append(_card({**it, "desc": "・".join(x for x in bits if x)}, lang))
        except UpstreamDown:
            pass
        try:
            cards += _osm_parking_cards(lat, lon, radius, lang, deadline, limit)
        except UpstreamDown:
            if not cards:
                raise
        cards.sort(key=lambda x: x["distance_m"])
        note = None
        if not any(c.get("live") for c in cards):
            note = {"zh": "暫無即時車位，先顯示位置",
                    "th": "ยังไม่มีข้อมูลที่ว่างเรียลไทม์ แสดงตำแหน่งก่อน",
                "id": "Belum ada data ketersediaan langsung; menampilkan lokasi",
                "vi": "Chưa có dữ liệu chỗ trống trực tiếp; hiển thị vị trí",
                "fil": "Wala pang live na bakante; ipinapakita ang mga lokasyon"}.get(
                        lang, "No live vacancy yet; showing locations")
        return cards[:limit], note
    if in_seoul(lat, lon) or in_us_west(lat, lon):
        cards = _osm_parking_cards(lat, lon, radius, lang, deadline, limit)
        note = {"zh": "暫無即時車位，先顯示位置",
                "th": "ยังไม่มีข้อมูลที่ว่างเรียลไทม์ แสดงตำแหน่งก่อน",
                "id": "Belum ada data ketersediaan langsung; menampilkan lokasi",
                "vi": "Chưa có dữ liệu chỗ trống trực tiếp; hiển thị vị trí",
                "fil": "Wala pang live na bakante; ipinapakita ang mga lokasyon"}.get(
                    lang, "No live vacancy yet; showing locations")
        return cards, note
    if in_japan(lat, lon) or in_sea_cities(lat, lon):
        cards = _osm_parking_cards(lat, lon, radius, lang, deadline, limit)
        note = {"zh": "暫無即時車位，先顯示位置",
                "th": "ยังไม่มีข้อมูลที่ว่างเรียลไทม์ แสดงตำแหน่งก่อน",
                "id": "Belum ada data ketersediaan langsung; menampilkan lokasi",
                "vi": "Chưa có dữ liệu chỗ trống trực tiếp; hiển thị vị trí",
                "fil": "Wala pang live na bakante; ipinapakita ang mga lokasyon"}.get(
                    lang, "No live vacancy yet; showing locations")
        return cards, note
    return _osm_parking_cards(lat, lon, radius, lang, deadline, limit), None


def _osm_parking_cards(lat, lon, radius, lang, deadline, limit=10):
    pts = osm_parking_points(lat, lon, radius, deadline)
    cards = []
    for p in pts:
        t = p["tags"]
        if t.get("amenity") == "parking" and t.get("parking") in STREET_PARKING:
            continue  # 路邊位歸「停車位」，不混進停車場
        name, local_name = pick_name(
            t, lang, {"zh": "停車場", "th": "ลานจอดรถ", "id": "Area parkir", "vi": "Bãi đỗ xe", "fil": "Lugar ng paradahan"}.get(lang, "Car park"))
        access = str(t.get("access") or "").lower()
        private = access in ("private", "permit", "customers")
        desc_bits = []
        if private:
            desc_bits.append({"zh": "私人/只限指定人士", "th": "ส่วนตัว/เฉพาะผู้มีสิทธิ์", "id": "Pribadi / terbatas", "vi": "Riêng tư / hạn chế", "fil": "Pribado / limitado"}.get(
                lang, "Private / restricted"))
        if t.get("capacity"):
            desc_bits.append({"zh": f"約 {t['capacity']} 個車位",
                              "th": f"ประมาณ {t['capacity']} ช่อง", "id": f"~{t['capacity']} tempat", "vi": f"~{t['capacity']} chỗ", "fil": f"~{t['capacity']} espasyo"}.get(
                                  lang, f"~{t['capacity']} spaces"))
        if t.get("fee") == "yes":
            desc_bits.append({"zh": "收費", "th": "มีค่าจอด", "id": "Berbayar", "vi": "Có thu phí", "fil": "May bayad"}.get(lang, "Paid"))
        elif t.get("fee") == "no":
            desc_bits.append({"zh": "不收費", "th": "จอดฟรี", "id": "Gratis parkir", "vi": "Đỗ xe miễn phí", "fil": "Walang bayad sa paradahan"}.get(lang, "No fee"))
        cards.append(_card({
            "id": f"osm:{p['osm_id']}", "kind": "parking", "name": name,
            "local_name": local_name,
            "desc": "・".join(desc_bits), "purchase_required": False,
            "lat": p["lat"], "lon": p["lon"],
            "distance_m": round(hav(lat, lon, p["lat"], p["lon"])),
            "live": False, "vacancy": None, "vacancy_status": "no_data",
            "lastupdate": None, "source": "OpenStreetMap",
        }, lang))
    cards.sort(key=lambda x: x["distance_m"])
    return cards[:limit]


def parking_space_cards(lat, lon, radius, lang, deadline, limit=10):
    if in_los_angeles(lat, lon):
        try:
            live = la_vacant_spaces(lat, lon, radius, lang, deadline)
            if live:
                return [_card(dict(it), lang) for it in live[:limit]]
        except UpstreamDown:
            pass  # 降級 OSM
    pts = osm_parking_points(lat, lon, radius, deadline, street_only=True)
    cards = []
    for p in pts:
        t = p["tags"]
        ref = t.get("ref") or ""
        fallback = {"zh": f"路邊泊車位 {ref}".strip(),
                    "th": f"ช่องจอดรถริมถนน {ref}".strip(),
                    "id": f"Tempat parkir tepi jalan {ref}".strip(),
                    "vi": f"Chỗ đỗ xe ven đường {ref}".strip(),
                    "fil": f"Espasyo sa gilid ng kalsada {ref}".strip()}.get(
                        lang, f"On-street space {ref}".strip())
        name, local_name = pick_name(t, lang, fallback)
        bits = []
        if ref:
            bits.append({"zh": f"編號 {ref}", "th": f"หมายเลข {ref}", "id": f"No. {ref}", "vi": f"Số {ref}", "fil": f"Blg. {ref}"}.get(lang, f"No. {ref}"))
        if t.get("fee") == "yes":
            bits.append({"zh": "收費", "th": "มีค่าจอด", "id": "Berbayar", "vi": "Có thu phí", "fil": "May bayad"}.get(lang, "Paid"))
        elif t.get("fee") == "no":
            bits.append({"zh": "不收費", "th": "จอดฟรี", "id": "Gratis parkir", "vi": "Đỗ xe miễn phí", "fil": "Walang bayad sa paradahan"}.get(lang, "No fee"))
        if t.get("capacity"):
            bits.append({"zh": f"約 {t['capacity']} 個車位",
                         "th": f"ประมาณ {t['capacity']} ช่อง", "id": f"~{t['capacity']} tempat", "vi": f"~{t['capacity']} chỗ", "fil": f"~{t['capacity']} espasyo"}.get(
                             lang, f"~{t['capacity']} spaces"))
        op = t.get("operator") or ""
        if op and _script_of(op) == "latin":
            bits.append(op)
        elif op:
            local_name = _join_local(local_name, op)
        fee_c = t.get("fee:conditional") or ""
        if fee_c.startswith("yes"):
            hrs = fee_c.split("@", 1)[-1].strip()
            bits.append({"zh": "收費時段 " + hrs, "th": "ช่วงเก็บค่าจอด " + hrs, "id": "Jam berbayar " + hrs, "vi": "Giờ thu phí " + hrs, "fil": "Oras na may bayad " + hrs}.get(
                lang, "Paid hours " + hrs))
        maxstay = t.get("maxstay") or (t.get("maxstay:conditional") or "").split("@")[0].strip()
        if maxstay:
            bits.append({"zh": f"停泊時限 {maxstay}", "th": f"จอดได้ไม่เกิน {maxstay}", "id": f"Maks. parkir {maxstay}", "vi": f"Đỗ tối đa {maxstay}", "fil": f"Pinakamahabang paradahan {maxstay}"}.get(
                lang, f"Max stay {maxstay}"))
        if not bits:
            bits.append({"zh": "編號資料未齊全，按導航查看位置",
                         "th": "ไม่มีหมายเลขช่องในข้อมูลแผนที่ ใช้ปุ่มนำทางดูตำแหน่ง",
                         "id": "Nomor tempat tidak ada di data peta; gunakan petunjuk arah",
                         "vi": "Số chỗ không có trong dữ liệu bản đồ; dùng chỉ đường",
                         "fil": "Wala ang numero ng espasyo sa datos ng mapa; gamitin ang direksyon"}.get(
                             lang, "Space number not in map data; use directions"))
        cards.append(_card({
            "id": f"osm:{p['osm_id']}", "kind": "parking_space", "name": name,
            "local_name": local_name,
            "desc": "・".join(bits), "purchase_required": False,
            "lat": p["lat"], "lon": p["lon"],
            "distance_m": round(hav(lat, lon, p["lat"], p["lon"])),
            "live": False, "vacancy": None, "vacancy_status": "no_data",
            "lastupdate": None, "source": "OpenStreetMap",
        }, lang))
    cards.sort(key=lambda x: x["distance_m"])
    return cards[:limit]


def convenience_cards(lat, lon, radius, lang, deadline, limit=10):
    pts = osm_convenience(lat, lon, radius, deadline)
    cards = []
    for p in pts:
        t = p["tags"]
        fallback = {"zh": "便利店", "th": "ร้านสะดวกซื้อ", "id": "Minimarket", "vi": "Cửa hàng tiện lợi", "fil": "Convenience store"}.get(lang, "Convenience store")
        # 品牌優先英文/泰文；branch 多為當地名，英文模式放次要小字
        brand_tags = dict(t)
        if lang == "en" and t.get("brand:en"):
            brand_tags["name:en"] = t["brand:en"]
        if lang == "th" and t.get("brand:th"):
            brand_tags["name:th"] = t["brand:th"]
        if lang in ("id", "vi", "fil") and t.get("brand:" + lang):
            brand_tags["name:" + lang] = t["brand:" + lang]
        name, local_name = pick_name(brand_tags, lang, fallback)
        branch = (t.get("branch") or "").strip()
        if branch:
            if lang == "zh":
                if branch not in name:
                    name = f"{name} {branch}"
            else:
                local_name = _join_local(local_name, branch)
        addr_en = (" ".join(x for x in (t.get("addr:street:en"),
                                        t.get("addr:housenumber")) if x)
                   if t.get("addr:street:en") else "")
        addr = (t.get("addr:full") or "").strip() or " ".join(
            x for x in (t.get("addr:street"), t.get("addr:housenumber")) if x)
        if lang == "zh":
            desc = addr or "分店資料未齊全，按導航查看位置"
        elif lang == "th":
            desc = addr if addr and _script_of(addr) == "thai" else "ใช้ปุ่มนำทางดูตำแหน่งสาขา"
            if addr and _script_of(addr) != "thai":
                local_name = _join_local(local_name, addr)
        elif lang in ("id", "vi", "fil"):
            desc = addr or {"id": "Nama cabang tidak ada di data peta; gunakan petunjuk arah",
                            "vi": "Tên chi nhánh không có trong dữ liệu bản đồ; dùng chỉ đường",
                            "fil": "Wala ang pangalan ng sangay sa datos ng mapa; gamitin ang direksyon"}[lang]
        else:
            desc = addr_en or (addr if addr and _script_of(addr) == "latin"
                               and t.get("addr:street")
                               else "Branch name not in map data; use directions")
            if addr and _script_of(addr) != "latin":
                local_name = _join_local(local_name, addr)
        if t.get("opening_hours"):
            desc += {"zh": "・營業時間 ", "th": "・เวลาเปิด ", "id": "・Jam buka ", "vi": "・Giờ mở cửa ", "fil": "・Oras ng bukas "}.get(
                lang, "・Hours ") + t["opening_hours"]
        if local_name == name:
            local_name = None
        cards.append(_card({
            "id": f"osm:{p['osm_id']}", "kind": "convenience", "name": name,
            "local_name": local_name,
            "desc": desc, "purchase_required": False,
            "lat": p["lat"], "lon": p["lon"],
            "distance_m": round(hav(lat, lon, p["lat"], p["lon"])),
            "live": False, "vacancy": None, "vacancy_status": "no_data",
            "lastupdate": None, "source": "OpenStreetMap",
        }, lang))
    cards.sort(key=lambda x: x["distance_m"])
    return cards[:limit]


def osm_extra(lat, lon, radius, deadline, kind):
    # healthcare=* 為東南亞常見替代標籤（雅加達/河內稀疏補強），結果以 osm_id 去重
    sels = {"charging": ['nwr["amenity"="charging_station"]'],
            "pharmacy": ['nwr["amenity"="pharmacy"]', 'nwr["healthcare"="pharmacy"]'],
            "clinic": ['nwr["amenity"~"^(clinic|doctors)$"]',
                       'nwr["healthcare"~"^(clinic|doctor|centre)$"]']}[kind]
    els = overpass(_q(sels, lat, lon, radius), deadline)
    return _elements_to_points(els)


def extra_cards(lat, lon, radius, lang, deadline, kind, limit=10):
    """急找區：充電站/藥局/診所。品牌/功率/營業時間 OSM 有才標，沒有不編；
    充電站無即時狀態老實標（vacancy_text）。"""
    fallback = {"charging": {"zh": "充電站", "th": "สถานีชาร์จรถยนต์ไฟฟ้า", "id": "Stasiun pengisian EV", "vi": "Trạm sạc xe điện", "fil": "Istasyon ng pag-charge ng EV"},
                "pharmacy": {"zh": "藥局", "th": "ร้านขายยา", "id": "Apotek", "vi": "Nhà thuốc", "fil": "Botika"},
                "clinic": {"zh": "診所", "th": "คลินิก", "id": "Klinik", "vi": "Phòng khám", "fil": "Klinika"}}[kind].get(
                    lang, {"charging": "EV charging station", "pharmacy": "Pharmacy",
                           "clinic": "Clinic"}[kind])
    cards = []
    _seen = set()
    for p in osm_extra(lat, lon, radius, deadline, kind):
        if p["osm_id"] in _seen:
            continue
        _seen.add(p["osm_id"])
        t = p["tags"]
        name, local_name = pick_name(t, lang, fallback)
        bits = []
        brand = (t.get("brand") or t.get("operator") or "").strip()
        if brand and brand not in name:
            bits.append(brand)
        if kind == "charging":
            # 功率：charging_station:output / socket:*:output，OSM 有才顯示
            power = (t.get("charging_station:output") or "").strip()
            if not power:
                outs = [v for k, v in t.items()
                        if k.startswith("socket:") and k.endswith(":output") and v]
                power = " / ".join(sorted(set(outs)))
            if power:
                bits.append({"zh": f"功率 {power}", "th": f"กำลังไฟ {power}", "id": f"Daya {power}", "vi": f"Công suất {power}", "fil": f"Lakas {power}"}.get(
                    lang, f"Power {power}"))
            cap = (t.get("capacity") or "").strip()
            if cap:
                bits.append({"zh": f"{cap} 個充電位", "th": f"{cap} ช่องชาร์จ", "id": f"{cap} tempat pengisian", "vi": f"{cap} chỗ sạc", "fil": f"{cap} puwesto ng pag-charge"}.get(
                    lang, f"{cap} charging bays"))
            sockets = sorted({k.split(":")[1] for k in t
                              if k.startswith("socket:") and len(k.split(":")) == 2
                              and t[k] not in ("0", "no")})
            if sockets:
                bits.append(", ".join(sockets))
        if t.get("opening_hours"):
            bits.append({"zh": "營業時間 ", "th": "เวลาเปิด ", "id": "Jam buka ", "vi": "Giờ mở cửa ", "fil": "Oras ng bukas "}.get(
                lang, "Hours ") + t["opening_hours"])
        addr = (t.get("addr:full") or "").strip() or " ".join(
            x for x in (t.get("addr:street"), t.get("addr:housenumber")) if x)
        if addr:
            if lang == "en" and _script_of(addr) != "latin":
                local_name = _join_local(local_name, addr)
            elif lang == "th" and _script_of(addr) != "thai":
                local_name = _join_local(local_name, addr)
            else:
                bits.append(addr)
        if local_name == name:
            local_name = None
        cards.append(_card({
            "id": f"osm:{p['osm_id']}", "kind": kind, "name": name,
            "local_name": local_name, "desc": "・".join(bits),
            "purchase_required": False,
            "lat": p["lat"], "lon": p["lon"],
            "distance_m": round(hav(lat, lon, p["lat"], p["lon"])),
            "live": False, "vacancy": None, "vacancy_status": "no_data",
            "lastupdate": None, "source": "OpenStreetMap",
        }, lang))
    cards.sort(key=lambda x: x["distance_m"])
    return cards[:limit]


def toilet_parking_cards(lat, lon, radius, lang, deadline, limit=8, accessible=False):
    """核心功能：廁所＋最近停車點配對，標停車離廁所多遠；
    香港停車場附即時空位。排序看「走到廁所＋停車到廁所」總距離。"""
    toilets = toilet_cards(lat, lon, radius, lang, deadline, limit=30 if accessible else 15, accessible=accessible)
    # 停車候選：OSM 停車點 +（香港）即時空位停車場，兩路並行不串等
    park_pts, hk_items = [], []
    def get_osm():
        try:
            return osm_parking_points(lat, lon, radius, deadline)
        except UpstreamDown:
            return []
    def get_hk():
        try:
            if in_hong_kong(lat, lon):
                return hk_carparks(lat, lon, radius + 600, lang, deadline)
            if in_macau(lat, lon):
                return macau_carparks(lat, lon, radius + 600, lang, deadline)
            if in_singapore(lat, lon):
                return sg_carparks(lat, lon, radius + 600, lang, deadline)
            if in_los_angeles(lat, lon):
                return la_vacant_spaces(lat, lon, radius + 600, lang, deadline)
            if in_london(lat, lon):
                return tfl_carparks(lat, lon, max(radius + 600, 6000), deadline)
        except UpstreamDown:
            return []
        return []
    with ThreadPoolExecutor(max_workers=2) as ex:
        f1, f2 = ex.submit(get_osm), ex.submit(get_hk)
        park_pts, hk_items = f1.result(), f2.result()
    candidates = []
    for p in park_pts:
        _pn, _pl = pick_name(p["tags"], lang,
                             {"zh": "泊車位", "th": "ที่จอดรถ", "id": "Parkir", "vi": "Chỗ đỗ xe", "fil": "Paradahan"}.get(lang, "Parking"))
        candidates.append({"name": _pn, "local_name": _pl,
                           "lat": p["lat"], "lon": p["lon"], "live": False,
                           "vacancy": None, "vacancy_status": "no_data",
                           "lastupdate": None, "source": "OpenStreetMap"})
    for it in hk_items:
        candidates.append({"name": it["name"], "local_name": it.get("local_name"),
                           "lat": it["lat"], "lon": it["lon"],
                           "live": it["live"], "vacancy": it["vacancy"],
                           "vacancy_status": it["vacancy_status"],
                           "lastupdate": it["lastupdate"], "source": it.get("source", "data.gov.hk")})
    cards = []
    for t in toilets:
        best = None
        for c in candidates:
            d = hav(t["lat"], t["lon"], c["lat"], c["lon"])
            # 有即時空位資料的停車場等效距離 -250m：寧可多走一點，
            # 也要讓使用者先看到「剩幾格」再決定（核心功能價值）
            eff = d - 250 if c.get("live") else d
            if d <= 600 and (best is None or eff < best[2]):
                best = (d, c, eff)
        card = dict(t)
        card["kind"] = "toilet_parking"
        if best:
            d, c = best[0], best[1]
            card["parking_name"] = c["name"]
            card["parking_local_name"] = c.get("local_name")
            card["parking_distance_m"] = round(d)
            card["parking_lat"], card["parking_lon"] = c["lat"], c["lon"]
            card["live"] = c["live"]
            card["vacancy"] = c["vacancy"]
            card["vacancy_status"] = c["vacancy_status"]
            card["lastupdate"] = c["lastupdate"]
            card["parking_source"] = c["source"]
            card["score_m"] = t["distance_m"] + round(d)
        else:
            card["parking_name"] = None
            card["parking_distance_m"] = None
            card["score_m"] = t["distance_m"] + 9999
        # 最近停車點若無即時資料，另外附最近「有即時空位」的停車場，
        # 讓使用者能用剩餘格數做決定（香港試點核心價值）
        card["live_parking_name"] = None
        if not card.get("live"):
            live_cands = [(hav(t["lat"], t["lon"], c["lat"], c["lon"]), c)
                          for c in candidates if c.get("live")]
            live_cands = [x for x in live_cands if x[0] <= 1200]
            if live_cands:
                d, c = min(live_cands, key=lambda x: x[0])
                card["live_parking_name"] = c["name"]
                card["live_parking_local_name"] = c.get("local_name")
                card["live_parking_distance_m"] = round(d)
                card["live_parking_vacancy_text"] = (
                    vacancy_text(c, lang) + vacancy_age_note(c, lang))
        card["vacancy_text"] = vacancy_text(card, lang) + vacancy_age_note(card, lang)
        cards.append(card)
    cards.sort(key=lambda x: x["score_m"])
    return cards[:limit]


def nearby(lat, lon, kind, lang="zh", radius=1200, accessible=False):
    """單項查詢入口：總預算 QUERY_BUDGET_SEC，上游掛掉快速回空＋提示。"""
    if kind not in ALL_KINDS:
        kind = "toilet_parking"
    radius = max(300, min(int(radius), 3000))
    deadline = time.time() + QUERY_BUDGET_SEC
    note = None
    try:
        if kind == "toilet":
            results = toilet_cards(lat, lon, radius, lang, deadline,
                                   limit=30 if accessible else 10, accessible=accessible)
            results = results[:10]
        elif kind == "toilet_parking":
            results = toilet_parking_cards(lat, lon, radius, lang, deadline, accessible=accessible)
        elif kind == "parking_space":
            results = parking_space_cards(lat, lon, radius, lang, deadline)
        elif kind == "parking":
            results, note = parking_cards(lat, lon, radius, lang, deadline)
        elif kind in EXTRA_KINDS:
            results = extra_cards(lat, lon, radius, lang, deadline, kind)
        else:
            results = convenience_cards(lat, lon, radius, lang, deadline)
    except UpstreamDown:
        results = []
        note = {"zh": "地圖資料暫時無法載入，請稍後再試",
                "th": "โหลดข้อมูลแผนที่ไม่ได้ชั่วคราว โปรดลองใหม่",
                "id": "Data peta sementara tidak tersedia; coba lagi nanti",
                "vi": "Dữ liệu bản đồ tạm thời không tải được; thử lại sau",
                "fil": "Pansamantalang hindi available ang datos ng mapa; subukan ulit mamaya"}.get(
                    lang, "Map data temporarily unavailable; please try again shortly")
    # 稀疏補強（雅加達泊車位/馬尼拉充電等）：結果太少時擴大到 3 公里再查一次，
    # 合併去重、依距離排序；只擴泊車位與急找區，不動核心配對半徑。
    if kind in ("parking_space", "charging", "pharmacy", "clinic") and len(results) < 3 and radius < 3000:
        try:
            if kind == "parking_space":
                wider = parking_space_cards(lat, lon, 3000, lang, deadline)
            else:
                wider = extra_cards(lat, lon, 3000, lang, deadline, kind)
            seen = {r["id"] for r in results}
            results = sorted(results + [r for r in wider if r["id"] not in seen],
                             key=lambda x: x["distance_m"])[:10]
            if results and not note:
                note = {"zh": "附近結果較少，已擴大搜尋範圍",
                        "th": "ผลลัพธ์ใกล้ ๆ มีน้อย ขยายพื้นที่ค้นหาแล้ว",
                        "id": "Hasil di dekat sini sedikit; area pencarian diperluas",
                        "vi": "Kết quả gần đây ít; đã mở rộng phạm vi tìm kiếm",
                        "fil": "Kaunti ang resulta malapit; pinalawak ang sakop ng paghahanap"}.get(
                            lang, "Few results nearby; search area widened")
        except UpstreamDown:
            pass
    if not results and not note:
        if accessible and kind in ("toilet", "toilet_parking"):
            note = {"zh": "找不到有無障礙標記的，不代表現場沒有，關掉篩選可看全部",
                    "th": "ไม่พบห้องน้ำที่มีเครื่องหมายสำหรับผู้ใช้รถเข็น ไม่ได้แปลว่าหน้างานไม่มี ปิดตัวกรองเพื่อดูทั้งหมด",
                    "id": "Tidak ditemukan toilet bertanda aksesibel; bukan berarti di lokasi tidak ada — matikan filter untuk melihat semua",
                    "vi": "Không tìm thấy nhà vệ sinh có dấu tiếp cận; không có nghĩa là tại chỗ không có — tắt bộ lọc để xem tất cả",
                    "fil": "Walang nakitang palikurang may markang accessible; hindi ibig sabihin na wala sa lugar — patayin ang filter para makita lahat"}.get(
                        lang, "No toilets marked accessible found; that does not mean there are none on site — turn the filter off to see all")
        else:
            note = {"zh": "附近找不到，換個位置再試",
                    "th": "ไม่พบใกล้ ๆ ลองเปลี่ยนตำแหน่งดู",
                    "id": "Tidak ditemukan di dekat sini; coba titik lain",
                    "vi": "Không tìm thấy gần đây; thử vị trí khác",
                    "fil": "Walang nakita malapit; subukan ang ibang lugar"}.get(
                        lang, "Nothing found nearby; try another spot")
    return {"kind": kind, "lang": lang, "lat": lat, "lon": lon, "accessible": bool(accessible),
            "in_hong_kong": in_hong_kong(lat, lon),
            "region": region_of(lat, lon),
            "live_vacancy_supported": in_hong_kong(lat, lon) or in_macau(lat, lon)
            or in_singapore(lat, lon) or in_los_angeles(lat, lon),
            "results": results, "note": note}


# ---------------- 回報 / email 名單（本地佇列，之後接修正與寄信流程）----------------
EMAIL_QUEUE = os.environ.get("EMAIL_QUEUE", os.path.join(os.path.dirname(os.path.abspath(__file__)), "emails.jsonl"))
SRC_QUEUE = os.environ.get("SRC_QUEUE", os.path.join(os.path.dirname(os.path.abspath(__file__)), "src.jsonl"))
SRC_WHITELIST = frozenset({"data", "hk", "mo", "moru", "fb", "sg", "jp", "la", "london", "seoul", "bangkok",
                           "share", "tw", "line", "ig", "yt", "threads", "x", "qr", "klegal", "nowater",
                           "jakarta", "hcmc", "hanoi", "manila", "id", "vn", "ph"})
_queue_lock = threading.Lock()


def append_queue(path, record):
    record = dict(record)
    record["received_at"] = datetime.now(timezone.utc).isoformat()
    with _queue_lock:
        with open(path, "a", encoding="utf-8") as f:
            f.write(json.dumps(record, ensure_ascii=False) + "\n")
    return record


def clean_src(value):
    """推廣來源標記白名單；不在名單回 None（不記錄、不報錯）。"""
    v = (value or "").strip().lower()
    return v if v in SRC_WHITELIST else None


def record_src(path, src):
    if src:
        append_queue(SRC_QUEUE, {"type": "src", "src": src, "path": path})


SHARE_JS = """
async function sharePage(btn){
  const u=new URL(location.href);u.searchParams.set('src','share');
  const data={title:document.title,url:u.toString()};
  try{if(navigator.share){await navigator.share(data);return;}}catch(e){if(e&&e.name==='AbortError')return;}
  try{await navigator.clipboard.writeText(u.toString());btn.textContent=btn.dataset.copied||'Link copied';}
  catch(e){prompt('Copy this link:',u.toString());}
}
"""


def share_button(lang):
    label = {"zh": "📤 分享給朋友", "th": "📤 แชร์ให้เพื่อน", "id": "📤 Bagikan ke teman", "vi": "📤 Chia sẻ cho bạn bè", "fil": "📤 Ibahagi sa kaibigan"}.get(lang, "📤 Share with a friend")
    copied = {"zh": "✅ 連結已複製", "th": "✅ คัดลอกลิงก์แล้ว", "id": "✅ Tautan disalin", "vi": "✅ Đã sao chép liên kết", "fil": "✅ Nakopya ang link"}.get(lang, "✅ Link copied")
    return (f'<button type="button" class="press" data-copied="{copied}" onclick="sharePage(this)" '
            f'style="width:100%;margin:12px 0;padding:14px;min-height:64px;font-size:17px;font-weight:700;'
            f'border:2px solid #0f766e;border-radius:16px;background:#fff;color:#0f766e;cursor:pointer">{label}</button>')


def twpark_link(lang):
    label = {"zh": "🇹🇼 台灣版（twpark）", "th": "🇹🇼 เวอร์ชันไต้หวัน", "id": "🇹🇼 Versi Taiwan", "vi": "🇹🇼 Phiên bản Đài Loan", "fil": "🇹🇼 Bersyon ng Taiwan"}.get(lang, "🇹🇼 Taiwan version")
    return f'<a href="https://twpark.amrie.tw/?src=global">{label}</a>'


def valid_email(s):
    s = (s or "").strip()
    return 3 < len(s) <= 254 and "@" in s and "." in s.rsplit("@", 1)[-1] and " " not in s


# ---------------- 頁面 ----------------
SEO_KEYWORDS_ZH = ("香港好泊車的洗手間,澳門好泊車的洗手間,香港洗手間泊車,澳門洗手間泊車,"
                   "香港停車場剩餘車位,澳門停車場剩餘車位")
SEO_KEYWORDS_EN = ("find toilet with parking,parking near restroom,restroom with parking,"
                   "toilet near parking,Hong Kong toilet with parking,Macau toilet with parking,"
                   "Hong Kong parking vacancy,Macau parking vacancy,Hong Kong car park vacancy,"
                   "live parking spaces Hong Kong,live parking spaces Macau")
SEO_KEYWORDS = SEO_KEYWORDS_ZH  # 相容舊引用


# 預設語言：Global 落地頁英文為主（Ken哥 2026-12-30 定版），
# 城市頁跟當地：港澳繁中、曼谷泰文、美國/新加坡/倫敦英文，
# 東京/大阪/首爾在地介面未做前維持繁中（不假裝在地語言）。
DEFAULT_LANG = {
    "/": "en", "/advertise": "en",
    "/hong-kong": "zh", "/macau": "zh", "/tokyo": "zh",
    "/osaka": "zh", "/seoul": "zh", "/bangkok": "th",
    "/singapore": "en", "/los-angeles": "en", "/london": "en",
    "/seattle": "en", "/portland": "en", "/san-francisco": "en",
    "/san-diego": "en", "/las-vegas": "en",
    "/jakarta": "id", "/ho-chi-minh-city": "vi", "/hanoi": "vi",
    "/manila": "fil",
}
# 每城市當地語言（預設）＋中文英文切換即可，不做全語言（Ken哥 2027-01-01）
CITY_LOCAL_LANG = {"/bangkok": "th", "/jakarta": "id",
                   "/ho-chi-minh-city": "vi", "/hanoi": "vi", "/manila": "fil"}
LOCAL_LANG_NAME = {"th": "ไทย", "id": "Bahasa Indonesia",
                   "vi": "Tiếng Việt", "fil": "Filipino"}
HTML_LANG = {"zh": "zh-Hant", "th": "th", "id": "id", "vi": "vi", "fil": "fil"}
OG_LOCALE = {"zh": "zh_HK", "th": "th_TH", "id": "id_ID", "vi": "vi_VN", "fil": "fil_PH"}


def default_lang(path):
    return DEFAULT_LANG.get(path, "zh")  # 分區頁（港澳）繁中


def _page_url(path, lang):
    """canonical URL：預設語言用乾淨路徑，首頁繁中用 /zh，
    其他語言用 ?lang=。"""
    if path == "/" and lang == "zh":
        return SITE_URL + "/zh"
    if lang == default_lang(path):
        return SITE_URL + path
    return SITE_URL + path + f"?lang={lang}"


def _rel_url(path, lang):
    return _page_url(path, lang)[len(SITE_URL):]


def seo_head(path, lang, title, description, keywords=None):
    """每頁一致的 SEO head：description/keywords/canonical/hreflang
    （繁中＋英文＋x-default）/OG/Twitter card/JSON-LD。文案賣價值，
    不標榜免費/誠實/最多人用。"""
    zh = lang == "zh"
    if keywords is None:
        keywords = SEO_KEYWORDS_ZH if zh else SEO_KEYWORDS_EN
    url = _page_url(path, lang)
    esc = lambda s: html.escape(s, quote=True)  # noqa: E731
    ld = {"@context": "https://schema.org", "@type": "WebPage",
          "name": title, "description": description, "url": url,
          "inLanguage": HTML_LANG.get(lang, "en"),
          "isPartOf": {"@type": "WebSite", "name": "Park & Pee Global",
                       "url": SITE_URL + "/"}}
    return f"""<title>{esc(title)}</title>
<meta name="description" content="{esc(description)}">
<meta name="keywords" content="{esc(keywords)}">
<meta name="robots" content="index,follow">
<link rel="canonical" href="{esc(url)}">
<link rel="alternate" hreflang="zh-Hant" href="{esc(_page_url(path, 'zh'))}">
<link rel="alternate" hreflang="en" href="{esc(_page_url(path, 'en'))}">{f'<link rel="alternate" hreflang="{CITY_LOCAL_LANG[path]}" href="{esc(_page_url(path, CITY_LOCAL_LANG[path]))}">' if path in CITY_LOCAL_LANG else ""}
<link rel="alternate" hreflang="x-default" href="{esc(_page_url(path, default_lang(path)))}">
<meta property="og:type" content="website">
<meta property="og:site_name" content="Park &amp; Pee Global">
<meta property="og:title" content="{esc(title)}">
<meta property="og:description" content="{esc(description)}">
<meta property="og:url" content="{esc(url)}">
<meta property="og:locale" content="{OG_LOCALE.get(lang, 'en_US')}">
<meta property="og:locale:alternate" content="{'en_US' if zh else 'zh_HK'}">
<meta name="twitter:card" content="summary">
<meta name="twitter:title" content="{esc(title)}">
<meta name="twitter:description" content="{esc(description)}">
<script type="application/ld+json">{json.dumps(ld, ensure_ascii=False)}</script>"""


def render_robots():
    return ("User-agent: *\nAllow: /\nDisallow: /api/\n"
            f"Sitemap: {SITE_URL}/sitemap.xml\n")


# sitemap 收錄頁（path, priority, changefreq）；每頁繁中＋英文兩版
SITEMAP_PAGES = [("/", "1.0", "daily"), ("/hong-kong", "0.9", "daily"),
                 ("/macau", "0.9", "daily"), ("/singapore", "0.9", "daily"),
                 ("/tokyo", "0.8", "daily"), ("/osaka", "0.8", "daily"),
                 ("/los-angeles", "0.9", "daily"), ("/london", "0.8", "daily"),
                 ("/seoul", "0.8", "daily"), ("/bangkok", "0.9", "daily"),
                 ("/seattle", "0.8", "daily"), ("/portland", "0.8", "daily"),
                 ("/san-francisco", "0.9", "daily"), ("/san-diego", "0.8", "daily"),
                 ("/las-vegas", "0.8", "daily"),
                 ("/jakarta", "0.9", "daily"), ("/ho-chi-minh-city", "0.9", "daily"),
                 ("/hanoi", "0.9", "daily"), ("/manila", "0.9", "daily"),
                 ("/advertise", "0.3", "monthly"), ("/pro", "0.5", "monthly")]


def render_sitemap():
    rows = []
    pages = SITEMAP_PAGES + [(district_path(slug), "0.8", "weekly")
                             for slug in PUBLISHED_DISTRICTS]
    for path, prio, freq in pages:
        _langs = ("zh", "en", CITY_LOCAL_LANG[path]) if path in CITY_LOCAL_LANG else ("zh", "en")
        for lang in _langs:
            rows.append(
                f"<url><loc>{html.escape(_page_url(path, lang))}</loc>"
                f'<xhtml:link rel="alternate" hreflang="zh-Hant" '
                f'href="{html.escape(_page_url(path, "zh"))}"/>'
                f'<xhtml:link rel="alternate" hreflang="en" '
                f'href="{html.escape(_page_url(path, "en"))}"/>'
                + (f'<xhtml:link rel="alternate" hreflang="{CITY_LOCAL_LANG[path]}" '
                   f'href="{html.escape(_page_url(path, CITY_LOCAL_LANG[path]))}"/>'
                   if path in CITY_LOCAL_LANG else "")
                + f'<xhtml:link rel="alternate" hreflang="x-default" '
                f'href="{html.escape(_page_url(path, default_lang(path)))}"/>'
                f"<changefreq>{freq}</changefreq><priority>{prio}</priority></url>")
    return ('<?xml version="1.0" encoding="UTF-8"?>\n'
            '<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9" '
            'xmlns:xhtml="http://www.w3.org/1999/xhtml">'
            + "".join(rows) + "</urlset>\n")


def lang_toggle(path, lang):
    """當地語言（城市頁）＋EN＋繁體中文並列，不做全語言。"""
    cur = ' aria-current="true" style="font-weight:800;text-decoration:underline"'
    parts = []
    if path in CITY_LOCAL_LANG:
        _ll = CITY_LOCAL_LANG[path]
        parts.append(f'<a href="{_rel_url(path, _ll)}"{cur if lang == _ll else ""}>{LOCAL_LANG_NAME[_ll]}</a>')
    parts.append(f'<a href="{_rel_url(path, "en")}"{cur if lang == "en" else ""}>EN</a>')
    parts.append(f'<a href="{_rel_url(path, "zh")}"{cur if lang == "zh" else ""}>繁體中文</a>')
    return '<nav class="lang">' + " · ".join(parts) + "</nav>"


def render_home(lang="en"):
    zh = lang == "zh"
    buttons = "".join(
        f'<button class="kind{" active" if k == "toilet_parking" else ""}" data-kind="{k}">'
        f'<span class="ico">{KIND_LABEL[k][0]}</span>{KIND_LABEL[k][KIND_LANG_INDEX.get(lang,2)]}</button>'
        for k in KINDS)
    urgent_buttons = "".join(
        f'<button class="kind urgent" data-kind="{k}">'
        f'<span class="ico">{KIND_LABEL[k][0]}</span>{KIND_LABEL[k][KIND_LANG_INDEX.get(lang,2)]}</button>'
        for k in EXTRA_KINDS)
    urgent_h = {"zh": "急著找：充電站・藥局・診所",
                "th": "ต้องการด่วน: ชาร์จรถ・ร้านขายยา・คลินิก",
                "id": "Butuh sekarang: pengisian EV・apotek・klinik",
                "vi": "Cần ngay: trạm sạc xe điện・nhà thuốc・phòng khám",
                "fil": "Kailangan ngayon: EV charging・botika・klinika"}.get(
                    lang, "Need it now: EV charging · Pharmacy · Clinic")
    t = {
        "title": "好泊車的洗手間" if zh else "Park & Pee",
        "sub": "停靠站 PitStop by AMRIE 旗下工具・搜尋附近洗手間和泊車位・即時車位城市：香港・澳門" if zh else "A PitStop by AMRIE tool · Find toilets and parking near you · Live vacancy cities: Hong Kong · Macau",
        "locate": "📍 使用我的位置搜尋" if zh else "📍 Use my location",
        "locating": "定位中…" if zh else "Locating…",
        "searching": "搜尋中…" if zh else "Searching…",
        "geo_fail": "無法取得位置，請允許位置存取或稍後再試" if zh else "Could not get your location; please allow location access",
        "report": "報告錯誤" if zh else "Report an error",
        "reported": "報告已送到客服，謝謝你" if zh else "Report received, thank you",
        "purchase": "須消費" if zh else "Purchase required",
        "accessible": "♿ 無障礙洗手間" if zh else "♿ Accessible toilets",
        "accessible_badge": "♿ 無障礙" if zh else "♿ Accessible",
        "away": "米" if zh else "m away",
        "parking_near": "最近泊車位" if zh else "Nearest parking",
        "from_toilet": "距離洗手間" if zh else "from toilet",
        "no_parking": "附近 600 米內找不到泊車位" if zh else "No parking found within 600 m",
        "nav": "導航前往" if zh else "Directions",
        "email_title": "新城市推出時通知我" if zh else "Tell me when new cities launch",
        "email_ph": "你的電郵地址" if zh else "Your email",
        "email_btn": "通知我" if zh else "Notify me",
        "email_ok": "好，新城市推出時電郵通知你" if zh else "Done — we will email you at launch",
        "email_bad": "電郵格式似乎不正確，請再檢查" if zh else "That email looks off; please check it",
        "advertise": "廣告 / 合作" if zh else "Advertise / Partner",
        "other_lang": "English" if zh else "繁體中文",
        "other_code": "en" if zh else "zh",
        "hk_page": "🇭🇰 香港（即時車位）" if zh else "🇭🇰 Hong Kong (live vacancy)",
        "mo_page": "🇲🇴 澳門（即時車位）" if zh else "🇲🇴 Macau (live vacancy)",
        "sg_page": "🇸🇬 新加坡（HDB 即時車位）" if zh else "🇸🇬 Singapore (HDB live vacancy)",
        "tokyo_page": "🇯🇵 東京" if zh else "🇯🇵 Tokyo",
        "osaka_page": "🇯🇵 大阪" if zh else "🇯🇵 Osaka",
        "la_page": "🇺🇸 洛杉磯（路邊感測即時）" if zh else "🇺🇸 Los Angeles (live meter sensors)",
        "london_page": "🇬🇧 倫敦" if zh else "🇬🇧 London",
        "seoul_page": "🇰🇷 首爾" if zh else "🇰🇷 Seoul",
        "bangkok_page": "🇹🇭 曼谷" if zh else "🇹🇭 Bangkok",
        "seattle_page": "🇺🇸 西雅圖" if zh else "🇺🇸 Seattle",
        "portland_page": "🇺🇸 波特蘭" if zh else "🇺🇸 Portland",
        "sf_page": "🇺🇸 舊金山" if zh else "🇺🇸 San Francisco",
        "sd_page": "🇺🇸 聖地牙哥" if zh else "🇺🇸 San Diego",
        "lv_page": "🇺🇸 拉斯維加斯" if zh else "🇺🇸 Las Vegas",
        "jakarta_page": "🇮🇩 雅加達" if zh else "🇮🇩 Jakarta",
        "hcmc_page": "🇻🇳 胡志明市" if zh else "🇻🇳 Ho Chi Minh City",
        "hanoi_page": "🇻🇳 河內" if zh else "🇻🇳 Hanoi",
        "manila_page": "🇵🇭 馬尼拉" if zh else "🇵🇭 Manila",
        "cities_h": "即時車位城市與新城市" if zh else "Live-vacancy cities & new cities",
    }
    if lang == "th":
        t.update({
            "title": "ห้องน้ำที่มีที่จอดรถ", "sub": "เครื่องมือของ PitStop by AMRIE · ค้นหาห้องน้ำและที่จอดรถใกล้คุณ · กรุงเทพฯ",
            "locate": "📍 ใช้ตำแหน่งของฉัน", "locating": "กำลังระบุตำแหน่ง…",
            "searching": "กำลังค้นหา…", "geo_fail": "ระบุตำแหน่งไม่ได้ โปรดอนุญาตการเข้าถึงตำแหน่ง",
            "report": "แจ้งข้อมูลผิด", "reported": "ส่งเรื่องถึงฝ่ายบริการแล้ว ขอบคุณครับ/ค่ะ",
            "purchase": "ต้องซื้อสินค้า", "away": "เมตร",
            "accessible": "♿ ห้องน้ำสำหรับผู้ใช้รถเข็น", "accessible_badge": "♿ รถเข็นเข้าได้", "parking_near": "ที่จอดรถใกล้ที่สุด",
            "from_toilet": "จากห้องน้ำ", "no_parking": "ไม่พบที่จอดรถภายใน 600 เมตร",
            "nav": "นำทาง", "email_title": "แจ้งเตือนเมื่อเปิดเมืองใหม่",
            "email_ph": "อีเมลของคุณ", "email_btn": "แจ้งเตือนฉัน",
            "email_ok": "เรียบร้อย จะอีเมลแจ้งเมื่อเปิดเมืองใหม่",
            "email_bad": "รูปแบบอีเมลไม่ถูกต้อง โปรดตรวจสอบ",
            "advertise": "โฆษณา / ร่วมมือ", "bangkok_page": "🇹🇭 กรุงเทพฯ",
            "cities_h": "เมืองที่มีข้อมูลที่จอดว่างและเมืองใหม่",
        })
    if lang in ("id", "vi", "fil"):
        t.update({
            "id": {"title": "Toilet dengan parkir", "sub": "Alat PitStop by AMRIE · Cari toilet dan parkir di dekat Anda · Jakarta",
                   "locate": "📍 Gunakan lokasi saya", "locating": "Mencari lokasi…", "searching": "Mencari…",
                   "geo_fail": "Lokasi tidak dapat diperoleh; izinkan akses lokasi",
                   "report": "Laporkan kesalahan", "reported": "Laporan diterima, terima kasih",
                   "purchase": "Harus membeli", "away": "m",
                   "accessible": "♿ Toilet aksesibel", "accessible_badge": "♿ Aksesibel",
                   "parking_near": "Parkir terdekat", "from_toilet": "dari toilet",
                   "no_parking": "Tidak ada parkir dalam 600 m", "nav": "Petunjuk arah",
                   "email_title": "Beri tahu saya saat kota baru dibuka", "email_ph": "Email Anda",
                   "email_btn": "Beri tahu saya", "email_ok": "Siap — kami akan email saat dibuka",
                   "email_bad": "Format email sepertinya salah; periksa lagi",
                   "advertise": "Iklan / Kemitraan", "jakarta_page": "🇮🇩 Jakarta",
                   "cities_h": "Kota dengan data langsung & kota baru"},
            "vi": {"title": "Nhà vệ sinh có bãi đỗ xe", "sub": "Công cụ của PitStop by AMRIE · Tìm nhà vệ sinh và bãi đỗ xe gần bạn · TP. Hồ Chí Minh · Hà Nội",
                   "locate": "📍 Dùng vị trí của tôi", "locating": "Đang định vị…", "searching": "Đang tìm…",
                   "geo_fail": "Không lấy được vị trí; hãy cho phép truy cập vị trí",
                   "report": "Báo lỗi", "reported": "Đã nhận báo cáo, cảm ơn bạn",
                   "purchase": "Cần mua hàng", "away": "m",
                   "accessible": "♿ Nhà vệ sinh tiếp cận", "accessible_badge": "♿ Tiếp cận",
                   "parking_near": "Bãi đỗ xe gần nhất", "from_toilet": "từ nhà vệ sinh",
                   "no_parking": "Không có bãi đỗ xe trong 600 m", "nav": "Chỉ đường",
                   "email_title": "Thông báo khi có thành phố mới", "email_ph": "Email của bạn",
                   "email_btn": "Thông báo cho tôi", "email_ok": "Xong — chúng tôi sẽ gửi email khi mở",
                   "email_bad": "Email có vẻ chưa đúng; kiểm tra lại",
                   "advertise": "Quảng cáo / Hợp tác", "hcmc_page": "🇻🇳 TP. Hồ Chí Minh", "hanoi_page": "🇻🇳 Hà Nội",
                   "cities_h": "Thành phố có dữ liệu trực tiếp & thành phố mới"},
            "fil": {"title": "Palikuran na may paradahan", "sub": "Tool ng PitStop by AMRIE · Hanapin ang palikuran at paradahan malapit sa iyo · Maynila",
                    "locate": "📍 Gamitin ang lokasyon ko", "locating": "Hinahanap ang lokasyon…", "searching": "Naghahanap…",
                    "geo_fail": "Hindi makuha ang lokasyon; payagan ang access sa lokasyon",
                    "report": "Iulat ang mali", "reported": "Natanggap ang ulat, salamat",
                    "purchase": "Kailangang bumili", "away": "m ang layo",
                    "accessible": "♿ Accessible na palikuran", "accessible_badge": "♿ Accessible",
                    "parking_near": "Pinakamalapit na paradahan", "from_toilet": "mula sa palikuran",
                    "no_parking": "Walang paradahan sa loob ng 600 m", "nav": "Direksyon",
                    "email_title": "Sabihan ako pag may bagong lungsod", "email_ph": "Email mo",
                    "email_btn": "Sabihan ako", "email_ok": "Ayos — mag-eemail kami pag bukas na",
                    "email_bad": "Mukhang mali ang email; pakisuri",
                    "advertise": "Advertise / Partner", "manila_page": "🇵🇭 Maynila",
                    "cities_h": "Mga lungsod na may live na datos at mga bagong lungsod"},
        }[lang])
    seo_title = ("香港好泊車的洗手間・澳門好泊車的洗手間｜停車場剩餘車位 Park & Pee"
                 if zh else
                 "Find Toilet with Parking in Hong Kong & Macau | Live Parking Vacancy")
    footer_text = (
        "地圖資料 © OpenStreetMap contributors（ODbL）。香港停車場即時車位資料來源："
        "香港特別行政區政府運輸署／數字政策辦公室，經 DATA.GOV.HK 提供；知識產權屬"
        "香港特區政府及相關機構所有。澳門停車場即時車位資料來源：澳門特別行政區政府"
        "交通事務局（DSAT），經 data.gov.mo 開放數據平台提供。洛杉磯路邊感測資料來源：LADOT，經 data.lacity.org 提供。倫敦停車場資料：Powered by TfL Open Data。資料按現況提供，"
        "出發前請以現場為準。<br>Map data © OpenStreetMap contributors (ODbL). "
        "Hong Kong live parking vacancy data: Transport Department / Digital Policy "
        "Office, Government of the HKSAR, via DATA.GOV.HK; intellectual property "
        "rights belong to the Government of the HKSAR and the relevant organisations. "
        "Macau live parking vacancy data: Transport Bureau (DSAT), Macao SAR "
        "Government, via data.gov.mo. Los Angeles meter sensor data: LADOT via data.lacity.org. London car park data: Powered by TfL Open Data. Data provided as-is; please rely on conditions "
        "on site." if zh else
        "Map data © OpenStreetMap contributors (ODbL). Hong Kong live parking "
        "vacancy data: Transport Department / Digital Policy Office, Government of "
        "the HKSAR, via DATA.GOV.HK; intellectual property rights belong to the "
        "Government of the HKSAR and the relevant organisations. Macau live parking "
        "vacancy data: Transport Bureau (DSAT), Macao SAR Government, via "
        "data.gov.mo. Data provided as-is; please rely on conditions on site.")
    en_landing = """
<section class="box"><h2 style="margin-top:0">Need a toilet, but nowhere to park?</h2>
<p>Park &amp; Pee is a tool of <strong>PitStop by AMRIE</strong>, the stop-and-go
life information station for drivers. Stuck in traffic in Hong Kong or Macau, desperate for a restroom, and every
street is jammed? Park &amp; Pee pairs each toilet with the parking near it, and
shows live car park vacancy for Hong Kong and Macau — so you pick a spot that
actually has space before you drive over, instead of circling the block.</p>
<h3>How it works</h3>
<ol style="padding-left:20px;line-height:1.7">
<li>Tap <strong>Use my location</strong> (or open a city page below).</li>
<li>Choose a search: toilets, toilet with parking, parking spaces, car parks,
convenience stores — or the urgent row: EV charging, pharmacy, clinic.</li>
<li>See distance, parking near each restroom, and live spaces left — then tap
Directions and go.</li></ol>
<h3>Five searches, plus an urgent row</h3>
<ul style="padding-left:20px;line-height:1.7">""" + "".join(
        f"<li><strong>{h}</strong> — {d}</li>" for h, d in _FEATURES["en"]) + """</ul>
<h3>Cities with live vacancy &amp; new cities</h3>
<p><a href="/hong-kong?lang=en" style="color:#0f766e;font-weight:700">🇭🇰 Hong Kong</a>
— live Hong Kong parking vacancy from the Transport Department via DATA.GOV.HK.<br>
<a href="/macau?lang=en" style="color:#0f766e;font-weight:700">🇲🇴 Macau</a>
— live Macau parking vacancy from the Transport Bureau (DSAT) via data.gov.mo.<br>
<a href="/singapore?lang=en" style="color:#0f766e;font-weight:700">🇸🇬 Singapore</a>
— live HDB car park vacancy via data.gov.sg; mall and URA car parks via LTA DataMall being connected.<br>
<a href="/tokyo?lang=en" style="color:#0f766e;font-weight:700">🇯🇵 Tokyo</a> ·
<a href="/osaka?lang=en" style="color:#0f766e;font-weight:700">🇯🇵 Osaka</a>
— toilets paired with parking from map data.<br>
<a href="/los-angeles?lang=en" style="color:#0f766e;font-weight:700">🇺🇸 Los Angeles</a>
— live vacant meter spaces from LADOT street sensors via data.lacity.org.<br>
<a href="/seattle?lang=en" style="color:#0f766e;font-weight:700">🇺🇸 Seattle</a> ·
<a href="/portland?lang=en" style="color:#0f766e;font-weight:700">🇺🇸 Portland</a> ·
<a href="/san-francisco?lang=en" style="color:#0f766e;font-weight:700">🇺🇸 San Francisco</a> ·
<a href="/san-diego?lang=en" style="color:#0f766e;font-weight:700">🇺🇸 San Diego</a> ·
<a href="/las-vegas?lang=en" style="color:#0f766e;font-weight:700">🇺🇸 Las Vegas</a>
— US West Coast toilets paired with parking from map data; no live vacancy count yet.<br>
<a href="/london?lang=en" style="color:#0f766e;font-weight:700">🇬🇧 London</a> ·
<a href="/seoul?lang=en" style="color:#0f766e;font-weight:700">🇰🇷 Seoul</a> ·
<a href="/bangkok?lang=en" style="color:#0f766e;font-weight:700">🇹🇭 Bangkok</a>
— toilets paired with parking; live vacancy being connected.<br>
<a href="/jakarta?lang=en" style="color:#0f766e;font-weight:700">🇮🇩 Jakarta</a> ·
<a href="/ho-chi-minh-city?lang=en" style="color:#0f766e;font-weight:700">🇻🇳 Ho Chi Minh City</a> ·
<a href="/hanoi?lang=en" style="color:#0f766e;font-weight:700">🇻🇳 Hanoi</a> ·
<a href="/manila?lang=en" style="color:#0f766e;font-weight:700">🇵🇭 Manila</a>
— Southeast Asia toilets paired with parking in the local language, plus EV charging, pharmacy and clinic; no live vacancy count yet.</p>
<h3>Good to know</h3>
<p><strong>Is the vacancy live?</strong> Hong Kong and Macau car park cards show
spaces left with the data update time. Where an operator provides no count, the
card says so instead of showing a stale number.<br>
<strong>Which toilets are listed?</strong> Public toilets and places open to the
public. Toilets that need a purchase are labelled “Purchase required”.<br>
<strong>Something wrong on site?</strong> Every card has a red report button —
tap it and we will check and fix the listing.</p></section>"""
    seo_desc = ("駕車時急尿、塞車又找不到泊車位？一鍵找香港好泊車的洗手間、澳門好泊車的洗手間，"
                "連同香港、澳門停車場剩餘車位一起看，先知道剩多少個車位再出發，少兜路、不用忍。"
                if zh else
                "Find a toilet with parking near you in Hong Kong and Macau: parking "
                "near restrooms, live Hong Kong parking vacancy and Macau parking "
                "vacancy, so you head straight to a space instead of circling in traffic.")
    if lang in ("id", "vi", "fil"):
        seo_title, seo_desc = {
            "id": ("Toilet dengan parkir di Jakarta | Cari toilet dekat parkir",
                   "Mengemudi di Jakarta dan butuh toilet? Cari toilet dengan parkir di dekat Anda, apotek dan stasiun pengisian EV."),
            "vi": ("Nhà vệ sinh có bãi đỗ xe tại TP.HCM và Hà Nội | Tìm nhà vệ sinh gần bãi đỗ xe",
                   "Lái xe tại TP.HCM hoặc Hà Nội và cần nhà vệ sinh? Tìm nhà vệ sinh có bãi đỗ xe gần bạn, nhà thuốc và trạm sạc xe điện."),
            "fil": ("Palikuran na may paradahan sa Maynila | Hanapin ang palikuran malapit sa paradahan",
                    "Nagmamaneho sa Maynila at kailangang magpalikuran? Hanapin ang palikuran na may paradahan malapit sa iyo, botika at EV charging."),
        }[lang]
    return f"""<!DOCTYPE html>
<html lang="{HTML_LANG.get(lang, 'en')}"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
{seo_head("/", lang, seo_title, seo_desc)}
<style>
*{{box-sizing:border-box}}body{{margin:0;font-family:-apple-system,'PingFang TC','Microsoft JhengHei',sans-serif;background:#f6f7f9;color:#1c2430}}
button,.cta,.citylinks a,.nav,.press{{transition:transform .12s ease,box-shadow .12s ease}}
button:active,.cta:active,.citylinks a:active,.nav:active,.press:active{{transform:scale(.98);box-shadow:none}}
button:disabled{{background:#e5e7eb;color:#374151;cursor:default;transform:none}}
header{{background:#0f766e;color:#fff;padding:18px 16px 14px}}
header h1{{margin:0;font-size:26px}}header p{{margin:4px 0 0;opacity:.9}}
.lang{{float:right;color:#fff;border:1px solid #ffffff88;border-radius:999px;padding:4px 12px;font-size:14px}}
.lang a{{color:#fff;text-decoration:none}}
main{{max-width:640px;margin:0 auto;padding:14px}}
.kinds{{display:grid;grid-template-columns:repeat(2,1fr);gap:12px}}
.kinds.urgent-row{{grid-template-columns:repeat(3,1fr)}}
.kind.urgent{{font-size:16px;padding:13px 4px;min-height:64px}}
.kind{{font-size:19px;padding:16px 8px;min-height:64px;border:2px solid #d5dbe3;border-radius:16px;background:#fff;cursor:pointer}}
.kind .ico{{display:block;font-size:30px;margin-bottom:4px}}
.kind.active{{border-color:#0f766e;background:#e6f4f1;font-weight:700}}
#accessibleToggle{{width:100%;margin:12px 0 0;padding:13px;min-height:64px;font-size:17px;border:2px solid #d5dbe3;border-radius:16px;background:#fff;cursor:pointer}}
#accessibleToggle.active{{border-color:#7c3aed;background:#f3efff;font-weight:700}}
#locate{{width:100%;margin:14px 0;padding:16px;min-height:64px;font-size:20px;font-weight:700;border:0;border-radius:16px;background:#0f766e;color:#fff;cursor:pointer}}
.card{{background:#fff;border-radius:16px;padding:14px 16px;margin:10px 0;box-shadow:0 1px 4px #0001}}
.card h3{{margin:0 0 4px;font-size:19px}}
.meta{{color:#52606d;font-size:15px;line-height:1.55}}
.vac{{font-weight:700;color:#0f766e}}
.badge{{display:inline-block;background:#fef3c7;color:#92400e;border-radius:999px;padding:1px 10px;font-size:13px;margin-left:6px}}
.row{{display:flex;gap:12px;margin-top:12px}}
.nav{{flex:1;display:flex;align-items:center;justify-content:center;text-align:center;padding:12px;min-height:64px;border-radius:8px;background:#e6f4f1;color:#0f766e;font-weight:700;text-decoration:none}}
.report{{padding:12px 16px;min-height:64px;border-radius:8px;border:0;background:#dc2626;color:#fff;font-weight:700;cursor:pointer}}
.note{{background:#fff7ed;border:1px solid #fed7aa;border-radius:16px;padding:12px 14px;margin:10px 0}}
#expandBtn{{width:100%;min-height:64px;margin:12px 0;padding:14px;font-size:18px;font-weight:700;border:2px solid #0f766e;border-radius:16px;background:#fff;color:#0f766e;cursor:pointer}}
section.box{{background:#fff;border-radius:16px;padding:16px;margin:18px 0}}
section.box input{{width:100%;padding:13px;min-height:64px;font-size:17px;border:1px solid #d5dbe3;border-radius:8px;margin:8px 0}}
section.box button{{width:100%;padding:13px;min-height:64px;font-size:17px;font-weight:700;border:0;border-radius:8px;background:#1c2430;color:#fff;cursor:pointer}}
footer{{color:#444444;font-size:12.5px;line-height:1.6;padding:8px 16px 28px;max-width:640px;margin:0 auto}}
footer a{{color:#374151}}
.citylinks{{display:grid;grid-template-columns:1fr 1fr;gap:12px;margin:4px 0 14px}}
.citylinks a{{display:flex;align-items:center;justify-content:center;text-align:center;padding:14px 8px;min-height:64px;border-radius:16px;background:#fff;border:2px solid #0f766e;color:#0f766e;font-weight:700;text-decoration:none;font-size:16px}}
</style></head><body>
<header>{lang_toggle("/", lang)}
<h1>🚻🅿️ {t['title']}</h1><p>{t['sub']}</p></header>
<main>
<div class="kinds">{buttons}</div>
<h2 style="font-size:17px;margin:16px 0 8px">{urgent_h}</h2>
<div class="kinds urgent-row">{urgent_buttons}</div>
<button id="accessibleToggle" aria-pressed="false">{t['accessible']}</button>
<button id="locate">{t['locate']}</button>
<div id="out"></div>
<h2 style="font-size:19px;margin:18px 0 8px">{t['cities_h']}</h2>
<nav class="citylinks"><a href="/hong-kong?lang={lang}">{t['hk_page']}</a><a href="/macau?lang={lang}">{t['mo_page']}</a><a href="/singapore?lang={lang}">{t['sg_page']}</a><a href="/tokyo?lang={lang}">{t['tokyo_page']}</a><a href="/osaka?lang={lang}">{t['osaka_page']}</a><a href="/los-angeles?lang={lang}">{t['la_page']}</a><a href="/london?lang={lang}">{t['london_page']}</a><a href="/seoul?lang={lang}">{t['seoul_page']}</a><a href="/bangkok?lang={lang if lang in ("en","zh") else "th"}">{t['bangkok_page']}</a><a href="/seattle?lang={lang if lang in ("en","zh") else "en"}">{t['seattle_page']}</a><a href="/portland?lang={lang if lang in ("en","zh") else "en"}">{t['portland_page']}</a><a href="/san-francisco?lang={lang if lang in ("en","zh") else "en"}">{t['sf_page']}</a><a href="/san-diego?lang={lang if lang in ("en","zh") else "en"}">{t['sd_page']}</a><a href="/las-vegas?lang={lang if lang in ("en","zh") else "en"}">{t['lv_page']}</a><a href="/jakarta?lang={lang if lang in ("en","zh","id") else "id"}">{t['jakarta_page']}</a><a href="/ho-chi-minh-city?lang={lang if lang in ("en","zh","vi") else "vi"}">{t['hcmc_page']}</a><a href="/hanoi?lang={lang if lang in ("en","zh","vi") else "vi"}">{t['hanoi_page']}</a><a href="/manila?lang={lang if lang in ("en","zh","fil") else "fil"}">{t['manila_page']}</a><a href="https://twpark.amrie.tw/?src=global">{'🇹🇼 台灣版' if zh else '🇹🇼 Taiwan'}</a></nav>
{en_landing if lang == 'en' else ""}
{share_button(lang)}
<section class="box"><strong>✉️ {t['email_title']}</strong>
<input id="email" type="email" placeholder="{t['email_ph']}" autocomplete="email">
<button id="emailBtn">{t['email_btn']}</button><div id="emailMsg" class="meta"></div></section>
<section class="box"><a href="/pro?lang={lang}" style="font-weight:700;color:#0f766e">⭐ PitStop Pro NT$60</a> · <a href="/advertise?lang={lang}" style="font-weight:700;color:#0f766e">📣 {t['advertise']}</a>{'' if lang != 'en' else ' — car parks, malls and petrol stations: email <a href="mailto:airi@amrie.tw" style="color:#0f766e;font-weight:700">airi@amrie.tw</a>'}</section>
</main>
<footer>
停靠站 PitStop by AMRIE — Park &amp; Pee is a PitStop by AMRIE tool.<br>
{footer_text}
</footer>
<script>
const LANG="{lang}";let kind="toilet_parking",pos=null,accessible=false;
const out=document.getElementById('out');
const _q=new URLSearchParams(location.search);
if(_q.get('kind')){{const _b=document.querySelector('.kind[data-kind="'+_q.get('kind')+'"]');
  if(_b){{document.querySelectorAll('.kind').forEach(x=>x.classList.remove('active'));
  _b.classList.add('active');kind=_q.get('kind');}}}}
if(_q.get('lat')&&_q.get('lon')){{pos={{lat:parseFloat(_q.get('lat')),lon:parseFloat(_q.get('lon'))}};
  if(isFinite(pos.lat)&&isFinite(pos.lon))setTimeout(search,50);else pos=null;}}
const accBtn=document.getElementById('accessibleToggle');
function setAccessible(v){{accessible=v;accBtn.classList.toggle('active',v);
  accBtn.setAttribute('aria-pressed',v?'true':'false');}}
if(_q.get('accessible')==='1')setAccessible(true);
accBtn.onclick=()=>{{
  setAccessible(!accessible);
  if(accessible&&kind!=='toilet'&&kind!=='toilet_parking'){{
    kind='toilet_parking';
    document.querySelectorAll('.kind').forEach(x=>x.classList.toggle('active',x.dataset.kind===kind));
  }}
  if(pos)search();
}};
document.querySelectorAll('.kind').forEach(b=>b.onclick=()=>{{
  document.querySelectorAll('.kind').forEach(x=>x.classList.remove('active'));
  b.classList.add('active');kind=b.dataset.kind;if(pos)search();
}});
document.getElementById('locate').onclick=()=>{{
  out.innerHTML='<div class="note">{t['locating']}</div>';
  navigator.geolocation.getCurrentPosition(p=>{{
    pos={{lat:p.coords.latitude,lon:p.coords.longitude}};search();
  }},()=>{{out.innerHTML='<div class="note">{t['geo_fail']}</div>';}},{{timeout:10000}});
}};
async function search(radius){{radius=radius||1200;
  out.innerHTML='<div class="note">{t['searching']}</div>';
  const r=await fetch(`/api/nearby?lat=${{pos.lat}}&lon=${{pos.lon}}&kind=${{kind}}&lang=${{LANG}}&radius=${{radius}}${{accessible?'&accessible=1':''}}`);
  const d=await r.json();let h='';
  if(d.note)h+=`<div class="note">${{d.note}}</div>`;
  for(const c of d.results){{
    h+=`<div class="card"><h3>${{c.name}}${{c.wheelchair?'<span class="badge">{t['accessible_badge']}</span>':''}}${{c.purchase_required?'<span class="badge">{t['purchase']}</span>':''}}</h3>
    ${{c.local_name?`<div class="meta" style="font-size:13.5px;opacity:.75">${{c.local_name}}</div>`:''}}
    <div class="meta">${{c.distance_m}} {t['away']}${{c.desc?'・'+c.desc:''}}</div>`;
    if(kind==='toilet_parking'){{
      h+=c.parking_name?`<div class="meta">🅿️ {t['parking_near']}：${{c.parking_name}}${{c.parking_local_name?' ('+c.parking_local_name+')':''}}（{t['from_toilet']} ${{c.parking_distance_m}} {t['away']}）</div>`
                       :`<div class="meta">🅿️ {t['no_parking']}</div>`;
    }}
    if(kind==='parking'||kind==='toilet_parking'||kind==='charging')
      h+=`<div class="meta vac">${{c.vacancy_text}}</div>`;
    if(kind==='toilet_parking'&&c.live_parking_name)
      h+=`<div class="meta vac">🅿️ ${{LANG==='zh'?'最近有空位':LANG==='th'?'ที่จอดว่างใกล้ที่สุด':LANG==='id'?'Terdekat dengan tempat kosong langsung':LANG==='vi'?'Gần nhất còn chỗ trực tiếp':LANG==='fil'?'Pinakamalapit na may live na bakante':'Nearest with live vacancy'}}：${{c.live_parking_name}}${{c.live_parking_local_name?' ('+c.live_parking_local_name+')':''}}（{t['from_toilet']} ${{c.live_parking_distance_m}} {t['away']}）・${{c.live_parking_vacancy_text}}</div>`;
    h+=`<div class="row"><a class="nav" href="${{c.maps_url}}" target="_blank" rel="noopener">{t['nav']}</a>
    <button class="report" onclick="report(this,'${{c.id}}','${{kind}}')">{t['report']}</button></div></div>`;
  }}
  if(!d.results.length&&radius<3000){{
    const lbl={{zh:'🔍 擴大範圍再找（3 公里）',th:'🔍 ขยายพื้นที่ค้นหา (3 กม.)',id:'🔍 Perluas area pencarian (3 km)',vi:'🔍 Mở rộng phạm vi tìm (3 km)',fil:'🔍 Palawakin ang sakop (3 km)'}}[LANG]||'🔍 Widen search area (3 km)';
    h+=`<button id="expandBtn" onclick="search(3000)">${{lbl}}</button>`;
  }}
  out.innerHTML=h;
}}
async function report(btn,id,k){{
  const reason=prompt(LANG==='zh'?'哪裡有誤？（不存在／不開放／須消費／名稱錯誤／其他）':LANG==='th'?'ข้อมูลผิดตรงไหน? (ไม่มีอยู่จริง / ไม่เปิดให้ใช้ / ต้องซื้อสินค้า / ชื่อผิด / อื่น ๆ)':LANG==='id'?'Apa yang salah? (sudah tidak ada / tidak terbuka / harus membeli / nama salah / lainnya)':LANG==='vi'?'Sai ở đâu? (không còn / không mở / cần mua hàng / sai tên / khác)':LANG==='fil'?'Ano ang mali? (wala na / hindi bukas / kailangang bumili / maling pangalan / iba pa)':'What is wrong? (gone / not open / purchase required / wrong name / other)');
  if(reason===null)return;
  await fetch('/api/report',{{method:'POST',headers:{{'Content-Type':'application/json'}},
    body:JSON.stringify({{id:id,kind:k,reason:reason,lat:pos?pos.lat:null,lon:pos?pos.lon:null}})}});
  btn.textContent='{t['reported']}';btn.disabled=true;
}}
{SHARE_JS}
document.getElementById('emailBtn').onclick=async()=>{{
  const email=document.getElementById('email').value;
  const r=await fetch('/api/subscribe',{{method:'POST',headers:{{'Content-Type':'application/json'}},
    body:JSON.stringify({{email:email,lang:LANG,source:'home'+(_q.get('src')?':'+_q.get('src'):'')}})}});
  document.getElementById('emailMsg').textContent=r.ok?'{t['email_ok']}':'{t['email_bad']}';
}};
</script></body></html>"""


CITIES = {
    "hong-kong": {
        "lat": 22.2976, "lon": 114.1722, "other": "macau", "live": "live",
        "zh": {
            "name": "香港", "other_name": "澳門",
            "title": "香港好泊車的洗手間｜香港停車場剩餘車位一鍵搜尋 Park & Pee",
            "desc": "在香港駕車急尿、塞車又找不到泊車位？一鍵找香港好泊車的洗手間，"
                    "同時看香港停車場剩餘車位，先選好停車場再出發，少在尖沙咀、"
                    "銅鑼灣一帶兜圈找位。",
            "h1": "🚻🅿️ 香港好泊車的洗手間",
            "pain": "香港市區路窄車多，尖沙咀、旺角、銅鑼灣一到繁忙時間就塞車。"
                    "駕車途中突然急尿，最怕的是洗手間找到了、車卻無處停泊；"
                    "或是兜了半天去到停車場，才發現已經滿位。這頁把兩件事一次解決："
                    "先看附近哪間洗手間好泊車，再看停車場即時剩餘車位，決定了再駕車前往。",
            "cta": "📍 用我的位置找香港好泊車的洗手間",
            "demo": "先看尖沙咀一帶的搜尋結果 →",
            "source_h": "香港即時車位資料來源",
            "source": "即時車位資料來自香港運輸署的停車場空位資料，經政府資料一線通"
                      "（data.gov.hk）提供，更新頻率為即時。每張停車場卡會標示"
                      "剩餘車位數目與資料更新時間；營運者未提供數字的停車場，我們就"
                      "標示沒有即時車位資料，不會以舊數字充數。感謝香港特別行政區政府"
                      "運輸署／數字政策辦公室經 DATA.GOV.HK 提供資料，知識產權屬"
                      "香港特區政府及相關機構所有。",
        },
        "en": {
            "name": "Hong Kong", "other_name": "Macau",
            "title": "Hong Kong Toilet with Parking | Live Hong Kong Car Park Vacancy",
            "desc": "Need a toilet while driving in Hong Kong? Find a Hong Kong toilet "
                    "with parking and check live Hong Kong car park vacancy before you "
                    "set off, instead of circling Tsim Sha Tsui or Causeway Bay for a space.",
            "h1": "🚻🅿️ Hong Kong toilet with parking",
            "pain": "Hong Kong streets are narrow and busy districts like Tsim Sha Tsui, "
                    "Mong Kok and Causeway Bay jam up fast. When you suddenly need a "
                    "toilet mid-drive, the worst part is finding one with nowhere to "
                    "leave the car — or queuing into a car park only to find it full. "
                    "This page solves both at once: see which nearby toilets are easy "
                    "to park at, and how many live spaces each car park has left, "
                    "before you drive over.",
            "cta": "📍 Find a Hong Kong toilet with parking near me",
            "demo": "See example results around Tsim Sha Tsui →",
            "source_h": "Where the live vacancy data comes from",
            "source": "Live spaces come from the Transport Department's parking vacancy "
                    "data, published via DATA.GOV.HK (data.gov.hk) with real-time "
                    "updates. Each car park card shows spaces left and when the data "
                    "was updated; where an operator provides no count, we say so "
                    "instead of showing a stale number. With thanks to the Transport "
                    "Department / Digital Policy Office, Government of the HKSAR, via "
                    "DATA.GOV.HK; intellectual property rights belong to the "
                    "Government of the HKSAR and the relevant organisations.",
        },
    },
    "macau": {
        "lat": 22.1937, "lon": 113.5399, "other": "hong-kong", "live": "live",
        "zh": {
            "name": "澳門", "other_name": "香港",
            "title": "澳門好泊車的洗手間｜澳門停車場剩餘車位即時搜尋 Park & Pee",
            "desc": "在澳門駕車急尿、舊區找不到泊車位？一鍵找澳門好泊車的洗手間，"
                    "同時看澳門停車場剩餘車位，先選好停車場再出發，少在大三巴、"
                    "議事亭前地一帶兜路。",
            "h1": "🚻🅿️ 澳門好泊車的洗手間",
            "pain": "澳門半島舊區街道狹窄，議事亭前地、大三巴一帶遊客與車流擠在一起，"
                    "停車場常常一位難求。駕車途中想找洗手間，光知道洗手間在哪還不夠，"
                    "車無法停下便一切白費。這頁把洗手間與泊車一起看：哪間洗手間附近好泊車、"
                    "停車場即時剩餘車位，一次看清再出發。",
            "cta": "📍 用我的位置找澳門好泊車的洗手間",
            "demo": "先看議事亭前地一帶的搜尋結果 →",
            "source_h": "澳門即時車位資料來源",
            "source": "即時車位資料來自澳門交通事務局（DSAT）的停車場車位資訊，經澳門"
                      "政府開放數據平台（data.gov.mo）提供。每張停車場卡會標示汽車"
                      "剩餘車位、電單車位與資料更新時間；沒有即時數字的停車場，"
                      "我們就標示沒有即時車位資料。感謝澳門特別行政區政府交通事務局"
                      "經 data.gov.mo 提供資料。",
        },
        "en": {
            "name": "Macau", "other_name": "Hong Kong",
            "title": "Macau Toilet with Parking | Live Macau Parking Vacancy",
            "desc": "Need a toilet while driving in Macau? Find a Macau toilet with "
                    "parking and check live Macau parking vacancy before you set off, "
                    "instead of circling Senado Square or the Ruins of St. Paul's.",
            "h1": "🚻🅿️ Macau toilet with parking",
            "pain": "Macau Peninsula's old town streets are narrow, and around Senado "
                    "Square and the Ruins of St. Paul's, visitors and traffic squeeze "
                    "together while car parks fill up. Knowing where a toilet is does "
                    "not help if you cannot stop the car. This page shows both together: "
                    "which nearby toilets are easy to park at, and how many live spaces "
                    "each car park has left, so you can decide before you drive over.",
            "cta": "📍 Find a Macau toilet with parking near me",
            "demo": "See example results around Senado Square →",
            "source_h": "Where the live vacancy data comes from",
            "source": "Live spaces come from the Transport Bureau (DSAT) car park "
                    "information, published via the Macau government open data "
                    "platform (data.gov.mo). Each car park card shows car spaces left, "
                    "motorcycle spaces and when the data was updated; where no live "
                    "count is available, we say so. With thanks to the Transport "
                    "Bureau of the Macao SAR Government via data.gov.mo.",
        },
    },
    "singapore": {
        "lat": 1.3521, "lon": 103.8198, "other": "hong-kong", "live": "live",
        "zh": {
            "name": "新加坡", "other_name": "香港",
            "title": "新加坡好泊車的洗手間｜Singapore Toilet with Parking Park & Pee",
            "desc": "在新加坡駕車急尿、烏節路一帶找不到泊車位？一鍵找新加坡好泊車的洗手間，"
                    "洗手間配對最近泊車位一起看，先決定再出發。",
            "h1": "🚻🅿️ 新加坡好泊車的洗手間",
            "pain": "新加坡市中心烏節路、濱海灣一帶車流密集，停車場入口常常排隊。"
                    "駕車途中突然急尿，知道洗手間在哪還不夠，車停不下來一樣白費。"
                    "這頁把洗手間與泊車一起看：哪間洗手間附近好泊車、泊車位距離多遠，"
                    "一次看清再出發。",
            "cta": "📍 用我的位置找新加坡好泊車的洗手間",
            "demo": "先看烏節路一帶的搜尋結果 →",
            "source_h": "新加坡即時車位資料狀態",
            "source": "新加坡 HDB 停車場即時空位來自 data.gov.sg 開放數據，"
                      "每分鐘更新，卡片標示剩餘車位與更新時間。商場與 URA 停車場"
                      "來自陸路交通管理局 LTA DataMall，需要申請 AccountKey，"
                      "接通前先顯示地圖位置並標明。感謝 Housing & Development Board "
                      "經 data.gov.sg 提供資料，依 Singapore Open Data Licence 使用。",
        },
        "en": {
            "name": "Singapore", "other_name": "Hong Kong",
            "title": "Singapore Toilet with Parking | Find Parking Near Restrooms",
            "desc": "Need a toilet while driving in Singapore? Find a Singapore toilet "
                    "with parking near Orchard Road and Marina Bay, paired with the "
                    "nearest parking, before you set off.",
            "h1": "🚻🅿️ Singapore toilet with parking",
            "pain": "Around Orchard Road and Marina Bay, traffic is dense and car park "
                    "entrances queue up. When you suddenly need a toilet mid-drive, "
                    "knowing where one is does not help if you cannot stop the car. "
                    "This page shows both together: which nearby toilets are easy to "
                    "park at, and how far the parking is, so you decide before driving over.",
            "cta": "📍 Find a Singapore toilet with parking near me",
            "demo": "See example results around Orchard Road →",
            "source_h": "Live vacancy data status",
            "source": "Live HDB car park vacancy comes from data.gov.sg open data, "
                    "updated every minute; cards show spaces left and update time. "
                    "Mall and URA car parks come from the Land Transport Authority's "
                    "LTA DataMall and need an AccountKey application; until connected "
                    "they show as map locations, clearly labelled. Contains "
                    "information from HDB Carpark Availability accessed from "
                    "data.gov.sg, made available under the Singapore Open Data "
                    "Licence version 1.0.",
        },
    },
    "tokyo": {
        "lat": 35.6812, "lon": 139.7671, "other": "osaka", "live": "none",
        "zh": {
            "name": "東京", "other_name": "大阪",
            "title": "東京好泊車的洗手間｜Tokyo Toilet with Parking Park & Pee",
            "desc": "在東京自駕急尿、找不到停車場？一鍵找東京好泊車的洗手間，"
                    "洗手間配對最近停車場一起看，先決定再出發。",
            "h1": "🚻🅿️ 東京好泊車的洗手間",
            "pain": "東京市區街道狹窄、停車場分散，自駕途中突然急尿最怕車停不下來。"
                    "這頁把洗手間與停車一起看：哪間洗手間附近好停車、停車場距離多遠，"
                    "一次看清再出發。日本即時空位目前由民間業者掌握，尚未接通，"
                    "頁面會老實標明沒有即時車位資料。",
            "cta": "📍 用我的位置找東京好泊車的洗手間",
            "demo": "先看東京站一帶的搜尋結果 →",
            "source_h": "日本即時車位資料狀態",
            "source": "日本停車場即時空位主要由民間業者掌握，目前沒有可接通的全國"
                      "即時來源；這頁先以地圖資料顯示洗手間、停車場與便利店位置，"
                      "並標明沒有即時車位資料。出發前請以現場標示為準。",
        },
        "en": {
            "name": "Tokyo", "other_name": "Osaka",
            "title": "Tokyo Toilet with Parking | Find Parking Near Restrooms in Tokyo",
            "desc": "Driving in Tokyo and need a toilet? Find a Tokyo toilet with "
                    "parking, paired with the nearest car park, before you set off.",
            "h1": "🚻🅿️ Tokyo toilet with parking",
            "pain": "Tokyo streets are narrow and car parks are scattered; mid-drive, "
                    "the hard part is stopping the car at all. This page shows toilets "
                    "and parking together: which nearby toilets are easy to park at and "
                    "how far the parking is. Live vacancy in Japan is held by private "
                    "operators and not connected yet, so cards say so clearly.",
            "cta": "📍 Find a Tokyo toilet with parking near me",
            "demo": "See example results around Tokyo Station →",
            "source_h": "Live vacancy data status",
            "source": "Live parking vacancy in Japan is mainly held by private "
                    "operators, with no nationwide free live source to connect yet. "
                    "This page shows toilets, car parks and convenience stores from "
                    "map data and labels cards as having no live count. Please rely "
                    "on signs on site.",
        },
    },
    "osaka": {
        "lat": 34.6937, "lon": 135.5023, "other": "tokyo", "live": "none",
        "zh": {
            "name": "大阪", "other_name": "東京",
            "title": "大阪好泊車的洗手間｜Osaka Toilet with Parking Park & Pee",
            "desc": "在大阪自駕急尿、梅田心齋橋找不到停車場？一鍵找大阪好泊車的洗手間，"
                    "洗手間配對最近停車場一起看，先決定再出發。",
            "h1": "🚻🅿️ 大阪好泊車的洗手間",
            "pain": "大阪梅田、心齋橋一帶車流人流擠在一起，停車場入口不好找。"
                    "自駕途中想找洗手間，光知道位置不夠，車停不下來一樣白費。"
                    "這頁把洗手間與停車一起看，先決定再出發。日本即時空位尚未接通，"
                    "頁面會老實標明。",
            "cta": "📍 用我的位置找大阪好泊車的洗手間",
            "demo": "先看梅田一帶的搜尋結果 →",
            "source_h": "日本即時車位資料狀態",
            "source": "日本停車場即時空位主要由民間業者掌握，目前沒有可接通的全國"
                      "即時來源；這頁先以地圖資料顯示位置並標明沒有即時車位資料，"
                      "出發前請以現場標示為準。",
        },
        "en": {
            "name": "Osaka", "other_name": "Tokyo",
            "title": "Osaka Toilet with Parking | Find Parking Near Restrooms in Osaka",
            "desc": "Driving in Osaka and need a toilet? Find an Osaka toilet with "
                    "parking near Umeda and Shinsaibashi, paired with the nearest car park.",
            "h1": "🚻🅿️ Osaka toilet with parking",
            "pain": "Around Umeda and Shinsaibashi, traffic and crowds squeeze together "
                    "and car park entrances are easy to miss. This page shows toilets "
                    "and parking together so you decide before driving over. Live "
                    "vacancy in Japan is not connected yet, and cards say so clearly.",
            "cta": "📍 Find an Osaka toilet with parking near me",
            "demo": "See example results around Umeda →",
            "source_h": "Live vacancy data status",
            "source": "Live parking vacancy in Japan is mainly held by private "
                    "operators, with no nationwide free live source to connect yet. "
                    "This page shows locations from map data and labels cards as "
                    "having no live count. Please rely on signs on site.",
        },
    },
    "los-angeles": {
        "lat": 34.0522, "lon": -118.2437, "other": "london", "live": "live",
        "zh": {
            "name": "洛杉磯", "other_name": "倫敦",
            "title": "洛杉磯好泊車的洗手間｜Los Angeles Toilet with Parking Park & Pee",
            "desc": "在洛杉磯駕車急尿、市中心找不到泊車位？一鍵找洛杉磯好泊車的洗手間，"
                    "路邊感測即時顯示有空位的咪錶位，先決定再出發。",
            "h1": "🚻🅿️ 洛杉磯好泊車的洗手間",
            "pain": "洛杉磯市中心車流密集，路邊咪錶位一位難求。駕車途中突然急尿，"
                    "知道洗手間在哪還不夠，車停不下來一樣白費。這頁把洗手間與泊車一起看，"
                    "「泊車位」搜尋更即時顯示感測器回報有空位的路邊位，附街道、時限與收費。",
            "cta": "📍 用我的位置找洛杉磯好泊車的洗手間",
            "demo": "先看市中心一帶的搜尋結果 →",
            "source_h": "洛杉磯即時車位資料來源",
            "source": "路邊感測空位來自洛杉磯交通局 LADOT 的 Parking Meter Occupancy "
                      "開放數據，經 data.lacity.org 提供，免金鑰即時更新；每張卡標示"
                      "感測器回報時間，感測狀態可能與現場有出入，出發前請以現場標示為準。",
        },
        "en": {
            "name": "Los Angeles", "other_name": "London",
            "title": "Los Angeles Toilet with Parking | Live Vacant Meter Spaces in LA",
            "desc": "Need a toilet while driving in Los Angeles? Find an LA toilet with "
                    "parking and live vacant meter spaces downtown from LADOT street "
                    "sensors, before you set off.",
            "h1": "🚻🅿️ Los Angeles toilet with parking",
            "pain": "Downtown Los Angeles traffic is dense and meter spaces are hard to "
                    "find. When you suddenly need a toilet mid-drive, knowing where one "
                    "is does not help if you cannot stop the car. This page shows toilets "
                    "and parking together, and the Parking spaces search shows live "
                    "sensor-reported vacant meter spaces with street, time limit and rates.",
            "cta": "📍 Find a Los Angeles toilet with parking near me",
            "demo": "See example results around Downtown LA →",
            "source_h": "Where the live vacancy data comes from",
            "source": "Live meter occupancy comes from the Los Angeles Department of "
                    "Transportation (LADOT) Parking Meter Occupancy open data via "
                    "data.lacity.org, updated in real time. Each card shows when the "
                    "sensor reported; conditions on site may differ, so please rely on "
                    "signs when you arrive.",
        },
    },
    "london": {
        "lat": 51.5390, "lon": -0.1426, "other": "los-angeles", "live": "connecting",
        "zh": {
            "name": "倫敦", "other_name": "洛杉磯",
            "title": "倫敦好泊車的洗手間｜London Toilet with Parking Park & Pee",
            "desc": "在倫敦駕車急尿、找不到停車場？一鍵找倫敦好泊車的洗手間，"
                    "洗手間配對最近停車場一起看，先決定再出發。",
            "h1": "🚻🅿️ 倫敦好泊車的洗手間",
            "pain": "倫敦市區街道繁忙、停車位緊張，駕車途中想找洗手間最怕車停不下來。"
                    "這頁把洗手間與停車一起看，並列出 TfL 車站停車場位置與容量；"
                    "TfL 即時車位需要註冊金鑰，接通前頁面會老實標明沒有即時數字。",
            "cta": "📍 用我的位置找倫敦好泊車的洗手間",
            "demo": "先看 Camden 一帶的搜尋結果 →",
            "source_h": "倫敦即時車位資料狀態",
            "source": "倫敦停車場位置來自 Transport for London（TfL）開放數據，"
                      "Powered by TfL Open Data，依 Open Government Licence 使用。"
                      "即時車位接口需要註冊 app_key，接通前先顯示位置與容量並標明，"
                      "出發前請以現場標示為準。",
        },
        "en": {
            "name": "London", "other_name": "Los Angeles",
            "title": "London Toilet with Parking | Find Parking Near Restrooms in London",
            "desc": "Driving in London and need a toilet? Find a London toilet with "
                    "parking, paired with the nearest car park including TfL station "
                    "car parks, before you set off.",
            "h1": "🚻🅿️ London toilet with parking",
            "pain": "London streets are busy and parking is tight; mid-drive, the hard "
                    "part is stopping the car at all. This page shows toilets and "
                    "parking together, including TfL station car parks with capacity. "
                    "Live TfL vacancy needs a free registered key, so until connected "
                    "cards say clearly that no live count is shown.",
            "cta": "📍 Find a London toilet with parking near me",
            "demo": "See example results around Camden →",
            "source_h": "Live vacancy data status",
            "source": "London car park locations come from Transport for London open "
                    "data — Powered by TfL Open Data, under the Open Government "
                    "Licence. The live occupancy feed needs a free registered app_key; "
                    "until connected we show locations and capacity, clearly labelled. "
                    "Please rely on signs on site.",
        },
    },
    "seoul": {
        "lat": 37.5636, "lon": 126.9826, "other": "london", "live": "connecting",
        "zh": {
            "name": "首爾", "other_name": "倫敦",
            "title": "首爾好泊車的洗手間｜Seoul Toilet with Parking Park & Pee",
            "desc": "在首爾駕車急尿、明洞一帶找不到停車場？一鍵找首爾好泊車的洗手間，"
                    "洗手間配對最近停車場一起看，先決定再出發。",
            "h1": "🚻🅿️ 首爾好泊車的洗手間",
            "pain": "首爾明洞、江南一帶車流密集，停車場入口常常排隊。駕車途中突然急尿，"
                    "知道洗手間在哪還不夠，車停不下來一樣白費。這頁把洗手間與停車一起看；"
                    "首爾公營停車場即時資料需要註冊金鑰，確認接通前頁面會老實標明。",
            "cta": "📍 用我的位置找首爾好泊車的洗手間",
            "demo": "先看明洞一帶的搜尋結果 →",
            "source_h": "首爾即時車位資料狀態",
            "source": "首爾即時車位來自首爾開放數據廣場的公營停車場資訊，需要註冊金鑰，"
                      "外國人註冊方式確認中；接通前先以地圖資料顯示洗手間、停車場與"
                      "便利店位置並標明沒有即時數字，出發前請以現場標示為準。",
        },
        "en": {
            "name": "Seoul", "other_name": "London",
            "title": "Seoul Toilet with Parking | Find Parking Near Restrooms in Seoul",
            "desc": "Driving in Seoul and need a toilet? Find a Seoul toilet with "
                    "parking near Myeongdong, paired with the nearest car park, "
                    "before you set off.",
            "h1": "🚻🅿️ Seoul toilet with parking",
            "pain": "Around Myeongdong and Gangnam, traffic is dense and car park "
                    "entrances queue up. When you suddenly need a toilet mid-drive, "
                    "knowing where one is does not help if you cannot stop the car. "
                    "This page shows toilets and parking together; live Seoul public "
                    "car park data needs a registered key, so until connected cards "
                    "say clearly that no live count is shown.",
            "cta": "📍 Find a Seoul toilet with parking near me",
            "demo": "See example results around Myeongdong →",
            "source_h": "Live vacancy data status",
            "source": "Live Seoul vacancy comes from the Seoul Open Data Plaza public "
                    "car park feed, which needs a registered key; registration for "
                    "overseas users is being confirmed. Until connected, this page "
                    "shows locations from map data, clearly labelled. Please rely on "
                    "signs on site.",
        },
    },
    "bangkok": {
        "lat": 13.7466, "lon": 100.5347, "other": "singapore", "live": "connecting",
        "zh": {
            "name": "曼谷", "other_name": "新加坡",
            "title": "曼谷好泊車的洗手間｜Bangkok Toilet with Parking Park & Pee",
            "desc": "在曼谷駕車急尿、素坤逸一帶塞車找不到停車場？一鍵找曼谷好泊車的洗手間，"
                    "洗手間配對最近停車場一起看，先決定再出發。",
            "h1": "🚻🅿️ 曼谷好泊車的洗手間",
            "pain": "曼谷素坤逸、是隆一帶塞車出名，駕車途中突然急尿，知道洗手間在哪還不夠，"
                    "車停不下來一樣白費。這頁把洗手間與停車一起看；曼谷暫無免費即時空位"
                    "資料來源，頁面會老實標明，出發前請以現場為準。",
            "cta": "📍 用我的位置找曼谷好泊車的洗手間",
            "demo": "先看素坤逸一帶的搜尋結果 →",
            "source_h": "曼谷即時車位資料狀態",
            "source": "查證（2026-12-30）：曼谷市政府 BMA 開放資料平台沒有即時停車空位"
                      "資料集，Smart Parking 平台為民間營運、無公開免費 API。接通前先以"
                      "地圖資料顯示洗手間、停車場與便利店位置並標明沒有即時數字。",
        },
        "en": {
            "name": "Bangkok", "other_name": "Singapore",
            "title": "Bangkok Toilet with Parking | Find Parking Near Restrooms in Bangkok",
            "desc": "Driving in Bangkok and need a toilet? Find a Bangkok toilet with "
                    "parking near Sukhumvit and Silom, paired with the nearest car park, "
                    "before you set off.",
            "h1": "🚻🅿️ Bangkok toilet with parking",
            "pain": "Sukhumvit and Silom traffic is famous for a reason. When you "
                    "suddenly need a toilet mid-drive, knowing where one is does not "
                    "help if you cannot stop the car. This page shows toilets and "
                    "parking together; Bangkok has no free live vacancy feed yet, so "
                    "cards say clearly that no live count is shown.",
            "cta": "📍 Find a Bangkok toilet with parking near me",
            "demo": "See example results around Sukhumvit →",
            "source_h": "Live vacancy data status",
            "source": "Checked 2026-12-30: the BMA open data portal publishes no live "
                    "parking vacancy dataset, and the Smart Parking platform is "
                    "privately operated with no public free API. Until a source is "
                    "connected, this page shows locations from map data, clearly "
                    "labelled. Please rely on signs on site.",
        },
        "th": {
            "name": "กรุงเทพฯ", "other_name": "สิงคโปร์",
            "title": "ห้องน้ำที่มีที่จอดรถในกรุงเทพฯ | ค้นหาที่จอดรถใกล้ห้องน้ำ Park & Pee",
            "desc": "ขับรถในกรุงเทพฯ แล้วปวดห้องน้ำ รถติดแถวสุขุมวิทหาที่จอดไม่ได้? "
                    "ค้นหาห้องน้ำที่มีที่จอดรถใกล้ ๆ พร้อมลานจอดรถที่ใกล้ที่สุดก่อนออกเดินทาง",
            "h1": "🚻🅿️ ห้องน้ำที่มีที่จอดรถในกรุงเทพฯ",
            "pain": "สุขุมวิทและสีลมรถติดหนัก ขับรถอยู่แล้วปวดห้องน้ำ รู้ว่าห้องน้ำอยู่ไหน"
                    "อย่างเดียวไม่พอ ถ้าจอดรถไม่ได้ก็ไปไม่ถึง หน้านี้แสดงห้องน้ำคู่กับ"
                    "ที่จอดรถให้เห็นพร้อมกัน กรุงเทพฯ ยังไม่มีข้อมูลที่จอดว่างแบบเรียลไทม์"
                    "ให้ใช้ฟรี การ์ดทุกใบจะระบุชัดเจนว่าไม่มีตัวเลขเรียลไทม์",
            "cta": "📍 ค้นหาห้องน้ำที่มีที่จอดรถใกล้ฉันในกรุงเทพฯ",
            "demo": "ดูตัวอย่างผลการค้นหาแถวสุขุมวิท →",
            "source_h": "สถานะข้อมูลที่จอดว่างแบบเรียลไทม์",
            "source": "ตรวจสอบเมื่อ 30 ธ.ค. 2026: พอร์ทัลข้อมูลเปิดของกรุงเทพมหานคร (BMA) "
                    "ไม่มีชุดข้อมูลที่จอดว่างแบบเรียลไทม์ และแพลตฟอร์ม Smart Parking "
                    "ดำเนินการโดยเอกชน ไม่มี API สาธารณะให้ใช้ฟรี ระหว่างนี้หน้านี้แสดง"
                    "ตำแหน่งห้องน้ำ ลานจอดรถ และร้านสะดวกซื้อจากข้อมูลแผนที่ "
                    "พร้อมระบุชัดเจนว่าไม่มีตัวเลขเรียลไทม์ โปรดยึดป้ายหน้างานเป็นหลัก",
        },
    },
    "seattle": {
        "lat": 47.6062, "lon": -122.3321, "other": "portland", "live": "none",
        "zh": {
            "name": "西雅圖", "other_name": "波特蘭",
            "title": "西雅圖好泊車的洗手間｜Seattle Toilet with Parking Park & Pee",
            "desc": "在西雅圖駕車急尿、派克市場一帶找不到泊車位？一鍵找西雅圖好泊車的洗手間，"
                    "洗手間配對最近停車場一起看，先決定再出發。",
            "h1": "🚻🅿️ 西雅圖好泊車的洗手間",
            "pain": "西雅圖市中心派克市場、水岸一帶車流人流擠在一起，停車場入口常常排隊。"
                    "駕車途中突然急尿，知道洗手間在哪還不夠，車停不下來一樣白費。"
                    "這頁把洗手間與停車一起看：哪間洗手間附近好停車、停車場距離多遠，"
                    "一次看清再出發；目前沒有即時車位數字，卡片會標明。",
            "cta": "📍 用我的位置找西雅圖好泊車的洗手間",
            "demo": "先看派克市場一帶的搜尋結果 →",
            "source_h": "西雅圖即時車位資料狀態",
            "source": "查證（2026-12-30）：西雅圖 e-Park 即時停車場資料已於 2020-07-01 停運，"
                      "市府付費停車佔用資料延遲 7 天發布；這頁先以地圖資料顯示洗手間、"
                      "停車場與便利店位置並標明沒有即時數字，出發前請以現場標示為準。",
        },
        "en": {
            "name": "Seattle", "other_name": "Portland",
            "title": "Seattle Toilet with Parking | Find Parking Near Restrooms in Seattle",
            "desc": "Driving in Seattle and need a toilet? Find a Seattle toilet with "
                    "parking near Pike Place Market, paired with the nearest car park, "
                    "before you set off.",
            "h1": "🚻🅿️ Seattle toilet with parking",
            "pain": "Around Pike Place Market and the waterfront, traffic and crowds "
                    "squeeze together and garage entrances queue up. When you suddenly "
                    "need a toilet mid-drive, knowing where one is does not help if you "
                    "cannot stop the car. This page shows toilets and parking together: "
                    "which nearby toilets are easy to park at and how far the parking "
                    "is. No live vacancy count is available yet, and cards say so.",
            "cta": "📍 Find a Seattle toilet with parking near me",
            "demo": "See example results around Pike Place Market →",
            "source_h": "Live vacancy data status",
            "source": "Checked 2026-12-30: Seattle's e-Park live garage feed ended on "
                    "2020-07-01 and the city's paid parking occupancy data is published "
                    "with a seven-day delay, so this page shows toilets, car parks and "
                    "convenience stores from map data, labelled as having no live "
                    "count. Please rely on signs on site.",
        },
    },
    "portland": {
        "lat": 45.5152, "lon": -122.6784, "other": "san-francisco", "live": "none",
        "zh": {
            "name": "波特蘭", "other_name": "舊金山",
            "title": "波特蘭好泊車的洗手間｜Portland Toilet with Parking Park & Pee",
            "desc": "在波特蘭駕車急尿、市中心找不到泊車位？一鍵找波特蘭好泊車的洗手間，"
                    "洗手間配對最近停車場一起看，先決定再出發。",
            "h1": "🚻🅿️ 波特蘭好泊車的洗手間",
            "pain": "波特蘭市中心街區短、路邊位搶手，駕車途中突然急尿最怕車停不下來。"
                    "這頁把洗手間與停車一起看：哪間洗手間附近好停車、停車場距離多遠，"
                    "一次看清再出發；目前沒有即時車位數字，卡片會標明。",
            "cta": "📍 用我的位置找波特蘭好泊車的洗手間",
            "demo": "先看市中心一帶的搜尋結果 →",
            "source_h": "波特蘭即時車位資料狀態",
            "source": "查證（2026-12-30）：波特蘭 SmartPark 五座市營停車場沒有公開即時接口，"
                      "PBOT_Parking 圖層為靜態位置資料；這頁先以地圖資料顯示洗手間、"
                      "停車場與便利店位置並標明沒有即時數字，出發前請以現場標示為準。",
        },
        "en": {
            "name": "Portland", "other_name": "San Francisco",
            "title": "Portland Toilet with Parking | Find Parking Near Restrooms in Portland",
            "desc": "Driving in Portland and need a toilet? Find a Portland toilet with "
                    "parking downtown, paired with the nearest car park, before you set off.",
            "h1": "🚻🅿️ Portland toilet with parking",
            "pain": "Downtown Portland blocks are short and curb spaces go fast; "
                    "mid-drive, the hard part is stopping the car at all. This page "
                    "shows toilets and parking together: which nearby toilets are easy "
                    "to park at and how far the parking is. No live vacancy count is "
                    "available yet, and cards say so.",
            "cta": "📍 Find a Portland toilet with parking near me",
            "demo": "See example results around Downtown Portland →",
            "source_h": "Live vacancy data status",
            "source": "Checked 2026-12-30: Portland's five city-run SmartPark garages "
                    "publish no public live feed and the PBOT_Parking layer is static "
                    "location data, so this page shows toilets, car parks and "
                    "convenience stores from map data, labelled as having no live "
                    "count. Please rely on signs on site.",
        },
    },
    "san-francisco": {
        "lat": 37.7749, "lon": -122.4194, "other": "los-angeles", "live": "none",
        "zh": {
            "name": "舊金山", "other_name": "洛杉磯",
            "title": "舊金山好泊車的洗手間｜San Francisco Toilet with Parking Park & Pee",
            "desc": "在舊金山駕車急尿、聯合廣場一帶找不到泊車位？一鍵找舊金山好泊車的洗手間，"
                    "洗手間配對最近停車場一起看，先決定再出發。",
            "h1": "🚻🅿️ 舊金山好泊車的洗手間",
            "pain": "舊金山市中心聯合廣場、市場街一帶車流密集、路邊位一位難求。"
                    "駕車途中突然急尿，知道洗手間在哪還不夠，車停不下來一樣白費。"
                    "這頁把洗手間與停車一起看：哪間洗手間附近好停車、停車場距離多遠，"
                    "一次看清再出發；目前沒有即時車位數字，卡片會標明。",
            "cta": "📍 用我的位置找舊金山好泊車的洗手間",
            "demo": "先看聯合廣場一帶的搜尋結果 →",
            "source_h": "舊金山即時車位資料狀態",
            "source": "查證（2026-12-30）：舊金山 SFpark 試點已結束，DataSF 的 SFMTA "
                      "路外停車資料為每月更新的靜態資料，511.org 涵蓋大眾運輸、交通與"
                      "收費道路而不含停車空位；這頁先以地圖資料顯示位置並標明沒有即時"
                      "數字，出發前請以現場標示為準。",
        },
        "en": {
            "name": "San Francisco", "other_name": "Los Angeles",
            "title": "San Francisco Toilet with Parking | Find Parking Near Restrooms in SF",
            "desc": "Driving in San Francisco and need a toilet? Find a San Francisco "
                    "toilet with parking near Union Square, paired with the nearest "
                    "car park, before you set off.",
            "h1": "🚻🅿️ San Francisco toilet with parking",
            "pain": "Around Union Square and Market Street, traffic is dense and curb "
                    "spaces are hard to find. When you suddenly need a toilet mid-drive, "
                    "knowing where one is does not help if you cannot stop the car. "
                    "This page shows toilets and parking together: which nearby toilets "
                    "are easy to park at and how far the parking is. No live vacancy "
                    "count is available yet, and cards say so.",
            "cta": "📍 Find a San Francisco toilet with parking near me",
            "demo": "See example results around Union Square →",
            "source_h": "Live vacancy data status",
            "source": "Checked 2026-12-30: the SFpark pilot has ended, DataSF's SFMTA "
                    "off-street parking data is a monthly static update, and 511.org "
                    "covers transit, traffic and tolls rather than parking vacancy, so "
                    "this page shows locations from map data, labelled as having no "
                    "live count. Please rely on signs on site.",
        },
    },
    "san-diego": {
        "lat": 32.7157, "lon": -117.1611, "other": "los-angeles", "live": "none",
        "zh": {
            "name": "聖地牙哥", "other_name": "洛杉磯",
            "title": "聖地牙哥好泊車的洗手間｜San Diego Toilet with Parking Park & Pee",
            "desc": "在聖地牙哥駕車急尿、瓦斯燈區一帶找不到泊車位？一鍵找聖地牙哥好泊車的洗手間，"
                    "洗手間配對最近停車場一起看，先決定再出發。",
            "h1": "🚻🅿️ 聖地牙哥好泊車的洗手間",
            "pain": "聖地牙哥市中心瓦斯燈區一到夜晚與活動日就塞車，停車場入口常常排隊。"
                    "駕車途中突然急尿，知道洗手間在哪還不夠，車停不下來一樣白費。"
                    "這頁把洗手間與停車一起看：哪間洗手間附近好停車、停車場距離多遠，"
                    "一次看清再出發；目前沒有即時車位數字，卡片會標明。",
            "cta": "📍 用我的位置找聖地牙哥好泊車的洗手間",
            "demo": "先看瓦斯燈區一帶的搜尋結果 →",
            "source_h": "聖地牙哥即時車位資料狀態",
            "source": "查證（2026-12-30）：data.sandiego.gov 只有停車咪錶位置與交易等"
                      "靜態資料，沒有即時空位；這頁先以地圖資料顯示洗手間、停車場與"
                      "便利店位置並標明沒有即時數字，出發前請以現場標示為準。",
        },
        "en": {
            "name": "San Diego", "other_name": "Los Angeles",
            "title": "San Diego Toilet with Parking | Find Parking Near Restrooms in San Diego",
            "desc": "Driving in San Diego and need a toilet? Find a San Diego toilet "
                    "with parking near the Gaslamp Quarter, paired with the nearest "
                    "car park, before you set off.",
            "h1": "🚻🅿️ San Diego toilet with parking",
            "pain": "Downtown San Diego around the Gaslamp Quarter jams up on event "
                    "nights and garage entrances queue. When you suddenly need a toilet "
                    "mid-drive, knowing where one is does not help if you cannot stop "
                    "the car. This page shows toilets and parking together: which "
                    "nearby toilets are easy to park at and how far the parking is. "
                    "No live vacancy count is available yet, and cards say so.",
            "cta": "📍 Find a San Diego toilet with parking near me",
            "demo": "See example results around the Gaslamp Quarter →",
            "source_h": "Live vacancy data status",
            "source": "Checked 2026-12-30: data.sandiego.gov publishes meter locations "
                    "and transactions as static data, with no live vacancy, so this "
                    "page shows toilets, car parks and convenience stores from map "
                    "data, labelled as having no live count. Please rely on signs "
                    "on site.",
        },
    },
    "las-vegas": {
        "lat": 36.1147, "lon": -115.1728, "other": "los-angeles", "live": "none",
        "zh": {
            "name": "拉斯維加斯", "other_name": "洛杉磯",
            "title": "拉斯維加斯好泊車的洗手間｜Las Vegas Toilet with Parking Park & Pee",
            "desc": "在拉斯維加斯駕車急尿、賭城大道一帶找不到泊車位？一鍵找拉斯維加斯好泊車的洗手間，"
                    "洗手間配對最近停車場一起看，先決定再出發。",
            "h1": "🚻🅿️ 拉斯維加斯好泊車的洗手間",
            "pain": "拉斯維加斯賭城大道一到夜晚與活動日就塞車，停車場入口常常排隊。"
                    "駕車途中突然急尿，知道洗手間在哪還不夠，車停不下來一樣白費。"
                    "這頁把洗手間與停車一起看：哪間洗手間附近好停車、停車場距離多遠，"
                    "一次看清再出發；目前沒有即時車位數字，卡片會標明。",
            "cta": "📍 用我的位置找拉斯維加斯好泊車的洗手間",
            "demo": "先看賭城大道一帶的搜尋結果 →",
            "source_h": "拉斯維加斯即時車位資料狀態",
            "source": "查證（2026-12-30）：拉斯維加斯市營停車場使用 Flash 系統，"
                      "沒有公開即時接口；這頁先以地圖資料顯示洗手間、停車場與"
                      "便利店位置並標明沒有即時數字，出發前請以現場標示為準。",
        },
        "en": {
            "name": "Las Vegas", "other_name": "Los Angeles",
            "title": "Las Vegas Toilet with Parking | Find Parking Near Restrooms in Las Vegas",
            "desc": "Driving in Las Vegas and need a toilet? Find a Las Vegas toilet "
                    "with parking near the Strip, paired with the nearest car park, "
                    "before you set off.",
            "h1": "🚻🅿️ Las Vegas toilet with parking",
            "pain": "The Las Vegas Strip jams up on event nights and garage entrances "
                    "queue. When you suddenly need a toilet mid-drive, knowing where "
                    "one is does not help if you cannot stop the car. This page shows "
                    "toilets and parking together: which nearby toilets are easy to "
                    "park at and how far the parking is. No live vacancy count is "
                    "available yet, and cards say so.",
            "cta": "📍 Find a Las Vegas toilet with parking near me",
            "demo": "See example results around the Strip →",
            "source_h": "Live vacancy data status",
            "source": "Checked 2026-12-30: Las Vegas city garages run on the Flash "
                    "system with no public live feed, so this page shows toilets, "
                    "car parks and convenience stores from map data, labelled as "
                    "having no live count. Please rely on signs on site.",
        },
    },
    "jakarta": {
        "lat": -6.1754, "lon": 106.8272, "other": "bangkok", "live": "none",
        "zh": {
            "name": "雅加達", "other_name": "曼谷",
            "title": "雅加達好泊車的洗手間｜Jakarta Toilet with Parking Park & Pee",
            "desc": "在雅加達駕車急尿、Monas 一帶塞車找不到停車場？一鍵找雅加達好泊車的洗手間，"
                    "洗手間配對最近停車場一起看，先決定再出發。",
            "h1": "🚻🅿️ 雅加達好泊車的洗手間",
            "pain": "雅加達塞車出名，駕車途中突然急尿，知道洗手間在哪還不夠，車停不下來一樣白費。"
                    "這頁把洗手間與停車一起看；目前沒有即時車位數字，卡片會標明，出發前請以現場為準。",
            "cta": "📍 用我的位置找雅加達好泊車的洗手間",
            "demo": "先看 Monas 一帶的搜尋結果 →",
            "source_h": "雅加達即時車位資料狀態",
            "source": "目前尚未接通雅加達即時停車空位資料；這頁先以地圖資料顯示洗手間、停車場、"
                      "便利店、充電站、藥局與診所位置並標明沒有即時數字，出發前請以現場標示為準。",
        },
        "en": {
            "name": "Jakarta", "other_name": "Bangkok",
            "title": "Jakarta Toilet with Parking | Find Parking Near Restrooms in Jakarta",
            "desc": "Driving in Jakarta and need a toilet? Find a Jakarta toilet with parking "
                    "near Monas, paired with the nearest car park, before you set off.",
            "h1": "🚻🅿️ Jakarta toilet with parking",
            "pain": "Jakarta traffic is famous for a reason. When you suddenly need a toilet "
                    "mid-drive, knowing where one is does not help if you cannot stop the car. "
                    "This page shows toilets and parking together; no live vacancy count is "
                    "available yet, and cards say so.",
            "cta": "📍 Find a Jakarta toilet with parking near me",
            "demo": "See example results around Monas →",
            "source_h": "Live vacancy data status",
            "source": "No live Jakarta parking vacancy feed is connected yet, so this page "
                    "shows toilets, car parks, minimarkets, EV charging, pharmacies and "
                    "clinics from map data, labelled as having no live count. Please rely "
                    "on signs on site.",
        },
        "id": {
            "name": "Jakarta", "other_name": "Bangkok",
            "title": "Toilet dengan parkir di Jakarta | Cari toilet dekat parkir Park & Pee",
            "desc": "Mengemudi di Jakarta dan butuh toilet, macet di sekitar Monas dan sulit "
                    "mencari parkir? Cari toilet dengan parkir di Jakarta, dipasangkan dengan "
                    "area parkir terdekat sebelum berangkat.",
            "h1": "🚻🅿️ Toilet dengan parkir di Jakarta",
            "pain": "Macet Jakarta terkenal. Saat mengemudi dan tiba-tiba butuh toilet, tahu "
                    "lokasinya saja tidak cukup kalau mobil tidak bisa berhenti. Halaman ini "
                    "menampilkan toilet dan parkir bersamaan; belum ada angka ketersediaan "
                    "langsung, dan kartu akan menyebutkannya. Ikuti tanda di lokasi.",
            "cta": "📍 Cari toilet dengan parkir di dekat saya di Jakarta",
            "demo": "Lihat contoh hasil di sekitar Monas →",
            "source_h": "Status data ketersediaan parkir langsung",
            "source": "Belum ada data ketersediaan parkir langsung Jakarta yang terhubung; "
                    "halaman ini menampilkan toilet, area parkir, minimarket, stasiun "
                    "pengisian EV, apotek dan klinik dari data peta, ditandai tanpa angka "
                    "langsung. Ikuti tanda di lokasi.",
        },
    },
    "ho-chi-minh-city": {
        "lat": 10.7725, "lon": 106.6980, "other": "hanoi", "live": "none",
        "zh": {
            "name": "胡志明市", "other_name": "河內",
            "title": "胡志明市好泊車的洗手間｜Ho Chi Minh City Toilet with Parking Park & Pee",
            "desc": "在胡志明市駕車急尿、濱城市場一帶找不到停車場？一鍵找胡志明市好泊車的洗手間，"
                    "洗手間配對最近停車場一起看，先決定再出發。",
            "h1": "🚻🅿️ 胡志明市好泊車的洗手間",
            "pain": "胡志明市第一郡車流密集，駕車途中突然急尿，知道洗手間在哪還不夠，車停不下來一樣白費。"
                    "這頁把洗手間與停車一起看；目前沒有即時車位數字，卡片會標明，出發前請以現場為準。",
            "cta": "📍 用我的位置找胡志明市好泊車的洗手間",
            "demo": "先看濱城市場一帶的搜尋結果 →",
            "source_h": "胡志明市即時車位資料狀態",
            "source": "目前尚未接通胡志明市即時停車空位資料；這頁先以地圖資料顯示洗手間、停車場、"
                      "便利店、充電站、藥局與診所位置並標明沒有即時數字，出發前請以現場標示為準。",
        },
        "en": {
            "name": "Ho Chi Minh City", "other_name": "Hanoi",
            "title": "Ho Chi Minh City Toilet with Parking | Find Parking Near Restrooms in Saigon",
            "desc": "Driving in Ho Chi Minh City and need a toilet? Find a toilet with parking "
                    "near Ben Thanh Market, paired with the nearest car park, before you set off.",
            "h1": "🚻🅿️ Ho Chi Minh City toilet with parking",
            "pain": "District 1 traffic is dense and stopping is the hard part. When you "
                    "suddenly need a toilet mid-drive, this page shows toilets and parking "
                    "together; no live vacancy count is available yet, and cards say so.",
            "cta": "📍 Find a Ho Chi Minh City toilet with parking near me",
            "demo": "See example results around Ben Thanh Market →",
            "source_h": "Live vacancy data status",
            "source": "No live Ho Chi Minh City parking vacancy feed is connected yet, so this "
                    "page shows locations from map data, labelled as having no live count. "
                    "Please rely on signs on site.",
        },
        "vi": {
            "name": "TP. Hồ Chí Minh", "other_name": "Hà Nội",
            "title": "Nhà vệ sinh có bãi đỗ xe tại TP. Hồ Chí Minh | Tìm nhà vệ sinh gần bãi đỗ xe Park & Pee",
            "desc": "Lái xe tại TP. Hồ Chí Minh và cần nhà vệ sinh, kẹt xe quanh chợ Bến Thành "
                    "không tìm được bãi đỗ? Tìm nhà vệ sinh có bãi đỗ xe, kèm bãi đỗ gần nhất "
                    "trước khi đi.",
            "h1": "🚻🅿️ Nhà vệ sinh có bãi đỗ xe tại TP. Hồ Chí Minh",
            "pain": "Quận 1 xe cộ đông đúc, khó nhất là dừng xe được. Khi đang lái mà cần nhà "
                    "vệ sinh gấp, trang này hiển thị nhà vệ sinh cùng bãi đỗ xe; chưa có số "
                    "chỗ trống trực tiếp và thẻ sẽ ghi rõ. Hãy theo biển báo tại chỗ.",
            "cta": "📍 Tìm nhà vệ sinh có bãi đỗ xe gần tôi tại TP. Hồ Chí Minh",
            "demo": "Xem kết quả mẫu quanh chợ Bến Thành →",
            "source_h": "Trạng thái dữ liệu chỗ trống trực tiếp",
            "source": "Chưa kết nối dữ liệu chỗ trống bãi đỗ trực tiếp tại TP. Hồ Chí Minh; "
                    "trang này hiển thị nhà vệ sinh, bãi đỗ xe, cửa hàng tiện lợi, trạm sạc "
                    "xe điện, nhà thuốc và phòng khám từ dữ liệu bản đồ, ghi rõ không có số "
                    "trực tiếp. Hãy theo biển báo tại chỗ.",
        },
    },
    "hanoi": {
        "lat": 21.0285, "lon": 105.8542, "other": "ho-chi-minh-city", "live": "none",
        "zh": {
            "name": "河內", "other_name": "胡志明市",
            "title": "河內好泊車的洗手間｜Hanoi Toilet with Parking Park & Pee",
            "desc": "在河內駕車急尿、還劍湖一帶找不到停車場？一鍵找河內好泊車的洗手間，"
                    "洗手間配對最近停車場一起看，先決定再出發。",
            "h1": "🚻🅿️ 河內好泊車的洗手間",
            "pain": "河內老城區街道窄、車流密集，駕車途中突然急尿最怕車停不下來。"
                    "這頁把洗手間與停車一起看；目前沒有即時車位數字，卡片會標明，出發前請以現場為準。",
            "cta": "📍 用我的位置找河內好泊車的洗手間",
            "demo": "先看還劍湖一帶的搜尋結果 →",
            "source_h": "河內即時車位資料狀態",
            "source": "目前尚未接通河內即時停車空位資料；這頁先以地圖資料顯示洗手間、停車場、"
                      "便利店、充電站、藥局與診所位置並標明沒有即時數字，出發前請以現場標示為準。",
        },
        "en": {
            "name": "Hanoi", "other_name": "Ho Chi Minh City",
            "title": "Hanoi Toilet with Parking | Find Parking Near Restrooms in Hanoi",
            "desc": "Driving in Hanoi and need a toilet? Find a Hanoi toilet with parking near "
                    "Hoan Kiem Lake, paired with the nearest car park, before you set off.",
            "h1": "🚻🅿️ Hanoi toilet with parking",
            "pain": "Old Quarter streets are narrow and busy; mid-drive, stopping the car is "
                    "the hard part. This page shows toilets and parking together; no live "
                    "vacancy count is available yet, and cards say so.",
            "cta": "📍 Find a Hanoi toilet with parking near me",
            "demo": "See example results around Hoan Kiem Lake →",
            "source_h": "Live vacancy data status",
            "source": "No live Hanoi parking vacancy feed is connected yet, so this page shows "
                    "locations from map data, labelled as having no live count. Please rely "
                    "on signs on site.",
        },
        "vi": {
            "name": "Hà Nội", "other_name": "TP. Hồ Chí Minh",
            "title": "Nhà vệ sinh có bãi đỗ xe tại Hà Nội | Tìm nhà vệ sinh gần bãi đỗ xe Park & Pee",
            "desc": "Lái xe tại Hà Nội và cần nhà vệ sinh, quanh hồ Hoàn Kiếm không tìm được bãi "
                    "đỗ? Tìm nhà vệ sinh có bãi đỗ xe, kèm bãi đỗ gần nhất trước khi đi.",
            "h1": "🚻🅿️ Nhà vệ sinh có bãi đỗ xe tại Hà Nội",
            "pain": "Phố cổ đường hẹp, xe cộ đông; đang lái mà cần nhà vệ sinh gấp thì khó nhất "
                    "là dừng xe. Trang này hiển thị nhà vệ sinh cùng bãi đỗ xe; chưa có số chỗ "
                    "trống trực tiếp và thẻ sẽ ghi rõ. Hãy theo biển báo tại chỗ.",
            "cta": "📍 Tìm nhà vệ sinh có bãi đỗ xe gần tôi tại Hà Nội",
            "demo": "Xem kết quả mẫu quanh hồ Hoàn Kiếm →",
            "source_h": "Trạng thái dữ liệu chỗ trống trực tiếp",
            "source": "Chưa kết nối dữ liệu chỗ trống bãi đỗ trực tiếp tại Hà Nội; trang này "
                    "hiển thị nhà vệ sinh, bãi đỗ xe, cửa hàng tiện lợi, trạm sạc xe điện, "
                    "nhà thuốc và phòng khám từ dữ liệu bản đồ, ghi rõ không có số trực tiếp. "
                    "Hãy theo biển báo tại chỗ.",
        },
    },
    "manila": {
        "lat": 14.5826, "lon": 120.9787, "other": "jakarta", "live": "none",
        "zh": {
            "name": "馬尼拉", "other_name": "雅加達",
            "title": "馬尼拉好泊車的洗手間｜Manila Toilet with Parking Park & Pee",
            "desc": "在馬尼拉駕車急尿、Ermita 一帶塞車找不到停車場？一鍵找馬尼拉好泊車的洗手間，"
                    "洗手間配對最近停車場一起看，先決定再出發。",
            "h1": "🚻🅿️ 馬尼拉好泊車的洗手間",
            "pain": "馬尼拉塞車出名，駕車途中突然急尿，知道洗手間在哪還不夠，車停不下來一樣白費。"
                    "這頁把洗手間與停車一起看；目前沒有即時車位數字，卡片會標明，出發前請以現場為準。",
            "cta": "📍 用我的位置找馬尼拉好泊車的洗手間",
            "demo": "先看 Ermita 一帶的搜尋結果 →",
            "source_h": "馬尼拉即時車位資料狀態",
            "source": "目前尚未接通馬尼拉即時停車空位資料；這頁先以地圖資料顯示洗手間、停車場、"
                      "便利店、充電站、藥局與診所位置並標明沒有即時數字，出發前請以現場標示為準。",
        },
        "en": {
            "name": "Manila", "other_name": "Jakarta",
            "title": "Manila Toilet with Parking | Find Parking Near Restrooms in Manila",
            "desc": "Driving in Manila and need a toilet? Find a Manila toilet with parking "
                    "near Ermita, paired with the nearest car park, before you set off.",
            "h1": "🚻🅿️ Manila toilet with parking",
            "pain": "Manila traffic is famous for a reason. When you suddenly need a toilet "
                    "mid-drive, knowing where one is does not help if you cannot stop the car. "
                    "This page shows toilets and parking together; no live vacancy count is "
                    "available yet, and cards say so.",
            "cta": "📍 Find a Manila toilet with parking near me",
            "demo": "See example results around Ermita →",
            "source_h": "Live vacancy data status",
            "source": "No live Manila parking vacancy feed is connected yet, so this page shows "
                    "locations from map data, labelled as having no live count. Please rely "
                    "on signs on site.",
        },
        "fil": {
            "name": "Maynila", "other_name": "Jakarta",
            "title": "Palikuran na may paradahan sa Maynila | Hanapin ang palikuran malapit sa paradahan Park & Pee",
            "desc": "Nagmamaneho sa Maynila at kailangang magpalikuran, trapik sa Ermita at "
                    "walang paradahan? Hanapin ang palikuran na may paradahan, kasama ang "
                    "pinakamalapit na paradahan bago umalis.",
            "h1": "🚻🅿️ Palikuran na may paradahan sa Maynila",
            "pain": "Kilala ang trapik sa Maynila. Kapag biglang kailangang magpalikuran "
                    "habang nagmamaneho, hindi sapat na alam mo kung nasaan ito kung hindi mo "
                    "maihinto ang kotse. Ipinapakita ng pahinang ito ang palikuran at "
                    "paradahan nang magkasama; wala pang live na bilang ng bakante at "
                    "nakasaad ito sa mga card. Sundan ang karatula sa lugar.",
            "cta": "📍 Hanapin ang palikuran na may paradahan malapit sa akin sa Maynila",
            "demo": "Tingnan ang halimbawang resulta sa Ermita →",
            "source_h": "Status ng live na datos ng bakante",
            "source": "Wala pang nakakonektang live na datos ng bakanteng paradahan sa Maynila; "
                    "ipinapakita ng pahinang ito ang palikuran, paradahan, convenience store, "
                    "EV charging, botika at klinika mula sa datos ng mapa, na may markang "
                    "walang live na bilang. Sundan ang karatula sa lugar.",
        },
    },
}

_FEATURES = {
    "zh": [("🚻 洗手間", "只列公廁及對外開放場所，學校等不對外開放者不列；須消費才可使用的會標明。"),
           ("🚻🅿️ 好泊車的洗手間", "核心功能：洗手間配對最近泊車位，標明泊車位距離洗手間多遠，附近停車場有即時車位資料會一併顯示剩餘車位。"),
           ("🅿️ 泊車位", "路邊泊車位，標示編號、車位數目、收費時段及停泊時限。"),
           ("🏢🅿️ 停車場", "標示政府／商業停車場及地址，香港、澳門附即時車位資料及更新時間；新加坡 HDB、洛杉磯路邊感測附即時；倫敦、首爾、日本與美國西岸城市先顯示位置並標明即時資料狀態。"),
           ("🏪 便利店", "品牌加分店或地址，急尿時也是可靠後備。"),
           ("⚡ 充電站", "急找區：品牌、功率、充電位數地圖有標就顯示；沒有即時充電狀態資料會老實標明。"),
           ("💊 藥局", "急找區：附近藥局，營業時間地圖有標就顯示。"),
           ("🏥 診所", "急找區：附近診所，營業時間地圖有標就顯示。")],
    "en": [("🚻 Toilets", "Public toilets and places open to the public only; schools and other restricted venues are excluded, and purchase-required toilets are labelled."),
           ("🚻🅿️ Toilet with parking", "The core search: each toilet paired with its nearest parking, the walking distance between them, and live spaces left where available."),
           ("🅿️ Parking spaces", "On-street spaces with bay numbers, capacity, paid hours and maximum stay where mapped."),
           ("🏢🅿️ Car parks", "Government or commercial, with address; Hong Kong and Macau include live vacancy and update time, Singapore HDB and Los Angeles meter sensors include live data; London, Seoul, Japan and the US West Coast cities show locations with live-data status labelled."),
           ("🏪 Convenience stores", "Brand plus branch or address — a reliable backup when you need one fast."),
           ("⚡ EV charging", "Urgent row: brand, power and bay count where mapped; no live charging status is labelled as such."),
           ("💊 Pharmacy", "Urgent row: pharmacies near you, opening hours where mapped."),
           ("🏥 Clinic", "Urgent row: clinics near you, opening hours where mapped.")],
    "th": [("🚻 ห้องน้ำ", "เฉพาะห้องน้ำสาธารณะและสถานที่ที่เปิดให้บุคคลทั่วไปเข้า โรงเรียนและสถานที่จำกัดสิทธิ์ไม่แสดง ห้องน้ำที่ต้องซื้อสินค้าจะระบุไว้"),
           ("🚻🅿️ ห้องน้ำที่มีที่จอดรถ", "ค้นหาหลัก: ห้องน้ำแต่ละแห่งคู่กับที่จอดรถใกล้ที่สุด บอกระยะเดินระหว่างกัน และที่จอดว่างแบบเรียลไทม์ในเมืองที่มีข้อมูล"),
           ("🅿️ ช่องจอดรถ", "ช่องจอดริมถนน พร้อมเลขช่อง จำนวนช่อง เวลาเก็บค่าจอด และเวลาจอดสูงสุดเท่าที่มีในแผนที่"),
           ("🏢🅿️ ลานจอดรถ", "ลานจอดของรัฐหรือเอกชนพร้อมที่อยู่ ฮ่องกงและมาเก๊ามีที่จอดว่างแบบเรียลไทม์ กรุงเทพฯ แสดงตำแหน่งพร้อมระบุสถานะข้อมูล"),
           ("🏪 ร้านสะดวกซื้อ", "ชื่อแบรนด์พร้อมสาขาหรือที่อยู่ ตัวช่วยสำรองเมื่อต้องการด่วน"),
           ("⚡ สถานีชาร์จรถยนต์ไฟฟ้า", "แถวด่วน: แบรนด์ กำลังไฟ และจำนวนช่องชาร์จเท่าที่มีในแผนที่ ไม่มีข้อมูลสถานะแบบเรียลไทม์จะระบุไว้"),
           ("💊 ร้านขายยา", "แถวด่วน: ร้านขายยาใกล้คุณ เวลาเปิดเท่าที่มีในแผนที่"),
           ("🏥 คลินิก", "แถวด่วน: คลินิกใกล้คุณ เวลาเปิดเท่าที่มีในแผนที่")],
    "id": [("🚻 Toilet", "Hanya toilet umum dan tempat yang terbuka untuk publik; sekolah dan tempat terbatas tidak ditampilkan, toilet yang harus membeli ditandai."),
           ("🚻🅿️ Toilet dengan parkir", "Pencarian utama: tiap toilet dipasangkan dengan parkir terdekat dan jarak jalannya, plus sisa tempat langsung di kota yang punya data."),
           ("🅿️ Tempat parkir", "Tempat parkir tepi jalan dengan nomor, kapasitas, jam berbayar dan batas waktu bila ada di peta."),
           ("🏢🅿️ Area parkir", "Area parkir pemerintah atau komersial beserta alamat; Jakarta menampilkan lokasi dengan status data langsung ditandai."),
           ("🏪 Minimarket", "Merek plus cabang atau alamat — cadangan andal saat butuh cepat."),
           ("⚡ Stasiun pengisian EV", "Baris darurat: merek, daya dan jumlah tempat bila ada di peta; tanpa status langsung akan ditandai."),
           ("💊 Apotek", "Baris darurat: apotek di dekat Anda, jam buka bila ada di peta."),
           ("🏥 Klinik", "Baris darurat: klinik di dekat Anda, jam buka bila ada di peta.")],
    "vi": [("🚻 Nhà vệ sinh", "Chỉ nhà vệ sinh công cộng và nơi mở cho công chúng; trường học và nơi hạn chế không hiển thị, nhà vệ sinh cần mua hàng sẽ được ghi rõ."),
           ("🚻🅿️ Nhà vệ sinh có bãi đỗ xe", "Tìm kiếm chính: mỗi nhà vệ sinh kèm bãi đỗ gần nhất và khoảng cách đi bộ, cùng số chỗ trống trực tiếp ở thành phố có dữ liệu."),
           ("🅿️ Chỗ đỗ xe", "Chỗ đỗ ven đường với số chỗ, sức chứa, giờ thu phí và thời gian đỗ tối đa nếu có trên bản đồ."),
           ("🏢🅿️ Bãi đỗ xe", "Bãi đỗ công hoặc thương mại kèm địa chỉ; TP.HCM và Hà Nội hiển thị vị trí với trạng thái dữ liệu trực tiếp được ghi rõ."),
           ("🏪 Cửa hàng tiện lợi", "Thương hiệu kèm chi nhánh hoặc địa chỉ — phương án dự phòng đáng tin khi cần gấp."),
           ("⚡ Trạm sạc xe điện", "Hàng cần ngay: thương hiệu, công suất và số chỗ sạc nếu có trên bản đồ; không có trạng thái trực tiếp sẽ ghi rõ."),
           ("💊 Nhà thuốc", "Hàng cần ngay: nhà thuốc gần bạn, giờ mở cửa nếu có trên bản đồ."),
           ("🏥 Phòng khám", "Hàng cần ngay: phòng khám gần bạn, giờ mở cửa nếu có trên bản đồ.")],
    "fil": [("🚻 Palikuran", "Pampublikong palikuran at lugar na bukas sa publiko lamang; hindi kasama ang paaralan at limitadong lugar, at may marka ang kailangang bumili."),
            ("🚻🅿️ Palikuran na may paradahan", "Pangunahing paghahanap: bawat palikuran kasama ang pinakamalapit na paradahan at layo ng lakad, plus live na bakante sa mga lungsod na may datos."),
            ("🅿️ Espasyo sa paradahan", "Espasyo sa gilid ng kalsada na may numero, kapasidad, oras na may bayad at pinakamahabang paradahan kung nasa mapa."),
            ("🏢🅿️ Lugar ng paradahan", "Pampubliko o komersyal na paradahan kasama ang address; ipinapakita ng Maynila ang lokasyon na may markang status ng live na datos."),
            ("🏪 Convenience store", "Brand plus sangay o address — maaasahang reserba kapag nagmamadali."),
            ("⚡ Istasyon ng pag-charge ng EV", "Hanay na kailangan ngayon: brand, lakas at bilang ng puwesto kung nasa mapa; walang live na status ay mamarkahan."),
            ("💊 Botika", "Hanay na kailangan ngayon: botika malapit sa iyo, oras ng bukas kung nasa mapa."),
            ("🏥 Klinika", "Hanay na kailangan ngayon: klinika malapit sa iyo, oras ng bukas kung nasa mapa.")],
}


def render_city(city, lang="zh"):
    """港澳落地頁：痛點、五功能、即時空位來源致謝、連回首頁查詢、email 名單。"""
    c = CITIES[city]
    zh = lang == "zh"
    local = lang in ("th", "id", "vi", "fil") and lang in c
    if lang in ("th", "id", "vi", "fil") and not local:
        lang = "en"
    t = c[lang if lang in c else "en"]
    path = "/" + city
    feats = "".join(f"<li><strong>{h}</strong> — {d}</li>" for h, d in _FEATURES[lang])
    email_h = {"zh": "新城市推出時通知我", "th": "แจ้งเตือนเมื่อเปิดเมืองใหม่", "id": "Beri tahu saya saat kota baru dibuka", "vi": "Thông báo khi có thành phố mới", "fil": "Sabihan ako pag may bagong lungsod"}.get(lang, "Tell me when new cities launch")
    city_keywords = None
    _local_kw = {
        ("bangkok", "th"): "ห้องน้ำที่มีที่จอดรถ กรุงเทพฯ,หาห้องน้ำใกล้ที่จอดรถ,ที่จอดรถกรุงเทพฯ,ลานจอดรถสุขุมวิท,ห้องน้ำสาธารณะกรุงเทพฯ,ร้านสะดวกซื้อใกล้ฉัน",
        ("jakarta", "id"): "toilet dengan parkir Jakarta,cari toilet dekat parkir,parkir Jakarta,area parkir Monas,toilet umum Jakarta,minimarket terdekat,apotek terdekat,stasiun pengisian EV Jakarta",
        ("ho-chi-minh-city", "vi"): "nhà vệ sinh có bãi đỗ xe TP.HCM,tìm nhà vệ sinh gần bãi đỗ xe,bãi đỗ xe quận 1,nhà vệ sinh công cộng Sài Gòn,cửa hàng tiện lợi gần đây,nhà thuốc gần đây,trạm sạc xe điện TP.HCM",
        ("hanoi", "vi"): "nhà vệ sinh có bãi đỗ xe Hà Nội,tìm nhà vệ sinh gần bãi đỗ xe,bãi đỗ xe Hoàn Kiếm,nhà vệ sinh công cộng Hà Nội,cửa hàng tiện lợi gần đây,nhà thuốc gần đây,trạm sạc xe điện Hà Nội",
        ("manila", "fil"): "palikuran na may paradahan Maynila,hanapin palikuran malapit sa paradahan,paradahan Maynila,pampublikong palikuran,convenience store malapit,botika malapit,EV charging Maynila",
    }
    if local:
        city_keywords = _local_kw.get((city, lang))
    elif not zh:
        _kw = {
            "hong-kong": "Hong Kong toilet with parking,find toilet with parking Hong Kong,parking near restroom Hong Kong,Hong Kong parking vacancy,Hong Kong car park vacancy,live parking spaces Hong Kong",
            "macau": "Macau toilet with parking,find toilet with parking Macau,parking near restroom Macau,Macau parking vacancy,Macau car park vacancy,live parking spaces Macau",
            "singapore": "Singapore toilet with parking,find toilet with parking Singapore,parking near restroom Singapore,Singapore car park availability,Orchard Road parking",
            "tokyo": "Tokyo toilet with parking,find toilet with parking Tokyo,parking near restroom Tokyo,Tokyo car park",
            "osaka": "Osaka toilet with parking,find toilet with parking Osaka,parking near restroom Osaka,Osaka car park",
            "los-angeles": "Los Angeles toilet with parking,find toilet with parking Los Angeles,parking near restroom Los Angeles,downtown LA parking,vacant meter parking Los Angeles",
            "london": "London toilet with parking,find toilet with parking London,parking near restroom London,London car park,TfL car park",
            "seoul": "Seoul toilet with parking,find toilet with parking Seoul,parking near restroom Seoul,Seoul parking",
            "bangkok": "Bangkok toilet with parking,find toilet with parking Bangkok,parking near restroom Bangkok,Bangkok car park,Sukhumvit parking",
            "seattle": "Seattle toilet with parking,find toilet with parking Seattle,parking near restroom Seattle,Pike Place parking,Seattle car park",
            "portland": "Portland toilet with parking,find toilet with parking Portland,parking near restroom Portland,downtown Portland parking,Portland car park",
            "san-francisco": "San Francisco toilet with parking,find toilet with parking San Francisco,parking near restroom San Francisco,Union Square parking,San Francisco car park",
            "san-diego": "San Diego toilet with parking,find toilet with parking San Diego,parking near restroom San Diego,Gaslamp Quarter parking,San Diego car park",
            "las-vegas": "Las Vegas toilet with parking,find toilet with parking Las Vegas,parking near restroom Las Vegas,Las Vegas Strip parking,Las Vegas car park",
            "jakarta": "Jakarta toilet with parking,find toilet with parking Jakarta,parking near restroom Jakarta,Jakarta car park,Monas parking",
            "ho-chi-minh-city": "Ho Chi Minh City toilet with parking,find toilet with parking Saigon,parking near restroom Ho Chi Minh City,Ben Thanh parking,Saigon car park",
            "hanoi": "Hanoi toilet with parking,find toilet with parking Hanoi,parking near restroom Hanoi,Hoan Kiem parking,Hanoi car park",
            "manila": "Manila toilet with parking,find toilet with parking Manila,parking near restroom Manila,Ermita parking,Manila car park",
        }
        city_keywords = _kw.get(city)
    return f"""<!DOCTYPE html>
<html lang="{HTML_LANG.get(lang, 'en')}"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
{seo_head(path, lang, t['title'], t['desc'], keywords=city_keywords)}
<style>
*{{box-sizing:border-box}}body{{margin:0;font-family:-apple-system,'PingFang TC','Microsoft JhengHei',sans-serif;background:#f6f7f9;color:#1c2430}}
button,.cta,.citylinks a,.nav,.press{{transition:transform .12s ease,box-shadow .12s ease}}
button:active,.cta:active,.citylinks a:active,.nav:active,.press:active{{transform:scale(.98);box-shadow:none}}
button:disabled{{background:#e5e7eb;color:#374151;cursor:default;transform:none}}
header{{background:#0f766e;color:#fff;padding:18px 16px 14px}}
header h1{{margin:0;font-size:26px;line-height:1.35}}
.lang{{float:right;color:#fff;border:1px solid #ffffff88;border-radius:999px;padding:4px 12px;font-size:14px}}
.lang a{{color:#fff;text-decoration:none}}
main{{max-width:640px;margin:0 auto;padding:16px;line-height:1.75;font-size:17px}}
.cta{{display:flex;align-items:center;justify-content:center;text-align:center;margin:16px 0 8px;padding:16px;min-height:64px;font-size:19px;font-weight:700;border-radius:16px;background:#0f766e;color:#fff;text-decoration:none}}
.demo{{display:block;text-align:center;padding:10px;color:#0f766e;font-weight:700}}
section.box{{background:#fff;border-radius:16px;padding:16px;margin:18px 0}}
section.box input{{width:100%;padding:13px;min-height:64px;font-size:17px;border:1px solid #d5dbe3;border-radius:8px;margin:8px 0}}
section.box button{{width:100%;padding:13px;min-height:64px;font-size:17px;font-weight:700;border:0;border-radius:8px;background:#1c2430;color:#fff;cursor:pointer}}
.meta{{color:#52606d;font-size:15px}}
ul{{padding-left:20px}}li{{margin:8px 0}}
footer{{color:#444444;font-size:12.5px;line-height:1.6;padding:8px 16px 28px;max-width:640px;margin:0 auto}}
footer a{{color:#374151}}
</style></head><body>
<header>{lang_toggle(path, lang)}
<h1>{t['h1']}</h1></header>
<main>
<p>{t['pain']}</p>
<a class="cta" href="/?lang={lang}">{t['cta']}</a>
<a class="demo" href="/?lang={lang}&amp;lat={c['lat']}&amp;lon={c['lon']}">{t['demo']}</a>
<h2>{dict(zh='五種搜尋＋急找區，一次找齊', th='ค้นหา 5 แบบ + แถวด่วนในที่เดียว', id='Lima pencarian + baris darurat', vi='Năm tìm kiếm + hàng cần ngay', fil='Limang paghahanap + hanay na kailangan ngayon').get(lang, 'Five searches plus an urgent row')}</h2>
<ul>{feats}</ul>
<h2>{t['source_h']}</h2>
<p>{t['source']}</p>
<p>{dict(zh='每張結果卡都有紅色「報告錯誤」鍵，如發現資料與現場不符，按一下報告，我們查證後會修正。', th='การ์ดผลลัพธ์ทุกใบมีปุ่มแจ้งข้อมูลผิดสีแดง หากหน้างานไม่ตรงกับข้อมูล กดแจ้งได้เลย เราจะตรวจสอบและแก้ไขให้', id='Setiap kartu hasil punya tombol laporan merah — ketuk bila kondisi di lokasi tidak sesuai, kami akan periksa dan perbaiki.', vi='Mỗi thẻ kết quả có nút báo lỗi màu đỏ — chạm vào nếu tại chỗ không khớp, chúng tôi sẽ kiểm tra và sửa.', fil='Bawat card ng resulta ay may pulang report button — pindutin kung hindi tugma sa lugar, susuriin at aayusin namin.').get(lang, 'Every result card has a red report button — tap it if something on site does not match, and we will check and fix it.')}</p>
{('<h2>' + ('分區洗手間' if zh else 'Toilets by district') + '</h2><p>' + ' · '.join(
    f'<a href="{district_path(s2)}?lang={lang}">{DISTRICTS[s2][1 if zh else 2]}</a>'
    for s2 in PUBLISHED_DISTRICTS if DISTRICTS[s2][0] == city) + '</p>')
  if city in ('hong-kong', 'macau') and not local else ''}
<section class="box"><strong>✉️ {email_h}</strong>
<input id="email" type="email" placeholder="{dict(zh='你的電郵地址', th='อีเมลของคุณ', id='Email Anda', vi='Email của bạn', fil='Email mo').get(lang, 'Your email')}" autocomplete="email">
<button id="emailBtn">{dict(zh='通知我', th='แจ้งเตือนฉัน', id='Beri tahu saya', vi='Thông báo cho tôi', fil='Sabihan ako').get(lang, 'Notify me')}</button><div id="emailMsg" class="meta"></div></section>
<p><a href="/?lang={lang}">← {dict(zh='返回首頁搜尋', th='กลับไปค้นหา', id='Kembali ke pencarian', vi='Quay lại tìm kiếm', fil='Bumalik sa paghahanap').get(lang, 'Back to search')}</a> ·
<a href="/{c['other']}?lang={lang if lang in ('zh','en') or lang == CITY_LOCAL_LANG.get('/' + c['other']) else 'en'}">{t['other_name']}{dict(zh='專頁', th='', id='', vi='', fil='').get(lang, ' page')}</a> ·
<a href="/advertise?lang={lang if lang in ('zh','en') else 'en'}">{dict(zh='廣告 / 合作', th='โฆษณา / ร่วมมือ', id='Iklan / Kemitraan', vi='Quảng cáo / Hợp tác', fil='Advertise / Partner').get(lang, 'Advertise / Partner')}</a> ·
{twpark_link(lang)}</p>
{share_button(lang)}
</main>
<footer>
停靠站 PitStop by AMRIE — Park &amp; Pee is a PitStop by AMRIE tool.<br>
地圖資料 © OpenStreetMap contributors（ODbL）。香港停車場即時車位資料來源：香港特別行政區政府運輸署／數字政策辦公室，經 DATA.GOV.HK 提供；知識產權屬香港特區政府及相關機構所有。澳門停車場即時車位資料來源：澳門特別行政區政府交通事務局（DSAT），經 data.gov.mo 開放數據平台提供。洛杉磯路邊感測資料來源：LADOT，經 data.lacity.org 提供。倫敦停車場資料：Powered by TfL Open Data。資料按現況提供，出發前請以現場為準。<br>
Map data © OpenStreetMap contributors (ODbL). Hong Kong live parking vacancy data: Transport Department / Digital Policy Office, Government of the HKSAR, via DATA.GOV.HK; intellectual property rights belong to the Government of the HKSAR and the relevant organisations. Macau live parking vacancy data: Transport Bureau (DSAT), Macao SAR Government, via data.gov.mo. Los Angeles meter sensor data: LADOT via data.lacity.org. London car park data: Powered by TfL Open Data. Data provided as-is; please rely on conditions on site.
</footer>
<script>{SHARE_JS}
document.getElementById('emailBtn').onclick=async()=>{{
  const email=document.getElementById('email').value;
  const _src=new URLSearchParams(location.search).get('src');
  const r=await fetch('/api/subscribe',{{method:'POST',headers:{{'Content-Type':'application/json'}},
    body:JSON.stringify({{email:email,lang:"{lang}",source:"{city}"+(_src?":"+_src:"")}})}});
  document.getElementById('emailMsg').textContent=r.ok?
    "{dict(zh='好，新城市推出時電郵通知你', th='เรียบร้อย จะอีเมลแจ้งเมื่อเปิดเมืองใหม่', id='Siap — kami akan email saat dibuka', vi='Xong — chúng tôi sẽ gửi email khi mở', fil='Ayos — mag-eemail kami pag bukas na').get(lang, 'Done — we will email you at launch')}":
    "{dict(zh='電郵格式似乎不正確，請再檢查', th='รูปแบบอีเมลไม่ถูกต้อง โปรดตรวจสอบ', id='Format email sepertinya salah; periksa lagi', vi='Email có vẻ chưa đúng; kiểm tra lại', fil='Mukhang mali ang email; pakisuri').get(lang, 'That email looks off; please check it')}";
}};
</script></body></html>"""


# ---------------- SEO 分區資料頁（Ken哥 2026-12-30 定版） ----------------
# 港澳照分區（香港18區/澳門堂區，關鍵字洗手間）、其他城市分區找廁所頁，
# 語言跟當地；每天發布一批、一週回報（併每日統計排程）。
# DISTRICTS 為全清單，PUBLISHED_DISTRICTS 為已上線批次；每日批次只把下一批
# slug 加進 PUBLISHED_DISTRICTS、測試、部署、驗證，不改模板。
# 每頁真資料：分區中心座標直接進五查詢工具（lat/lon/kind），即時車位城市
# 標來源致謝；業務信箱 airi@amrie.tw；文案不提免費。
DISTRICTS = {
    # 香港 18 區：slug: (城市, 中文名, English, lat, lon, 地標/熱點 zh, en)
    "yau-tsim-mong": ("hong-kong","油尖旺區","Yau Tsim Mong",22.3130,114.1720,"尖沙咀、旺角、油麻地","Tsim Sha Tsui, Mong Kok and Yau Ma Tei"),
    "central-western": ("hong-kong","中西區","Central and Western",22.2860,114.1490,"中環、上環、西營盤","Central, Sheung Wan and Sai Ying Pun"),
    "wan-chai": ("hong-kong","灣仔區","Wan Chai",22.2770,114.1730,"銅鑼灣、灣仔、跑馬地","Causeway Bay, Wan Chai and Happy Valley"),
    "kowloon-city": ("hong-kong","九龍城區","Kowloon City",22.3280,114.1910,"九龍城、土瓜灣、何文田","Kowloon City, To Kwa Wan and Ho Man Tin"),
    "sha-tin": ("hong-kong","沙田區","Sha Tin",22.3810,114.1870,"沙田、大圍、馬鞍山","Sha Tin, Tai Wai and Ma On Shan"),
    "yuen-long": ("hong-kong","元朗區","Yuen Long",22.4440,114.0220,"元朗、天水圍","Yuen Long and Tin Shui Wai"),
    "eastern": ("hong-kong","東區","Eastern",22.2840,114.2220,"北角、鰂魚涌、筲箕灣","North Point, Quarry Bay and Shau Kei Wan"),
    "southern": ("hong-kong","南區","Southern",22.2470,114.1580,"香港仔、鴨脷洲、赤柱","Aberdeen, Ap Lei Chau and Stanley"),
    "sham-shui-po": ("hong-kong","深水埗區","Sham Shui Po",22.3300,114.1620,"深水埗、長沙灣、荔枝角","Sham Shui Po, Cheung Sha Wan and Lai Chi Kok"),
    "wong-tai-sin": ("hong-kong","黃大仙區","Wong Tai Sin",22.3420,114.1930,"黃大仙、鑽石山、慈雲山","Wong Tai Sin, Diamond Hill and Tsz Wan Shan"),
    "kwun-tong": ("hong-kong","觀塘區","Kwun Tong",22.3120,114.2260,"觀塘、九龍灣、牛頭角","Kwun Tong, Kowloon Bay and Ngau Tau Kok"),
    "kwai-tsing": ("hong-kong","葵青區","Kwai Tsing",22.3570,114.1280,"葵涌、青衣","Kwai Chung and Tsing Yi"),
    "tsuen-wan": ("hong-kong","荃灣區","Tsuen Wan",22.3700,114.1130,"荃灣、深井","Tsuen Wan and Sham Tseng"),
    "tuen-mun": ("hong-kong","屯門區","Tuen Mun",22.3910,113.9770,"屯門、掃管笏","Tuen Mun and So Kwun Wat"),
    "north": ("hong-kong","北區","North",22.4960,114.1280,"上水、粉嶺","Sheung Shui and Fanling"),
    "tai-po": ("hong-kong","大埔區","Tai Po",22.4500,114.1650,"大埔、太和","Tai Po and Tai Wo"),
    "sai-kung": ("hong-kong","西貢區","Sai Kung",22.3210,114.2650,"將軍澳、西貢市","Tseung Kwan O and Sai Kung Town"),
    "islands": ("hong-kong","離島區","Islands",22.2610,113.9450,"東涌、愉景灣、長洲","Tung Chung, Discovery Bay and Cheung Chau"),
    # 澳門堂區
    "se": ("macau","大堂區","Sé",22.1937,113.5399,"議事亭前地、大三巴、南灣","Senado Square, Ruins of St. Paul's and Praia Grande"),
    "nossa-senhora-do-carmo": ("macau","嘉模堂區","Nossa Senhora do Carmo",22.1520,113.5560,"氹仔舊城區、官也街","Taipa old town and Rua do Cunha"),
    "fatima": ("macau","花地瑪堂區","Nossa Senhora de Fátima",22.2120,113.5430,"黑沙環、台山、關閘","Areia Preta, Toi San and Border Gate"),
    "santo-antonio": ("macau","聖安多尼堂區","Santo António",22.2020,113.5380,"白鴿巢、沙梨頭","Jardim Luís de Camões and Patane"),
    "sao-lazaro": ("macau","望德堂區","São Lázaro",22.1980,113.5460,"荷蘭園、塔石","Horta da Mitra and Tap Seac"),
    "sao-lourenco": ("macau","風順堂區","São Lourenço",22.1860,113.5350,"媽閣、下環","Barra and Praia do Manduco"),
    "sao-francisco-xavier": ("macau","聖方濟各堂區","São Francisco Xavier",22.1200,113.5520,"路環市區、黑沙海灘","Coloane village and Hac Sa Beach"),
    "cotai": ("macau","路氹城","Cotai",22.1430,113.5600,"路氹金光大道一帶","Cotai Strip"),
}
# 首批（2026-12-30）：港 6 區＋澳 2 堂區；其餘照佇列每日一批
PUBLISHED_DISTRICTS = ["yau-tsim-mong", "central-western", "wan-chai",
                       "kowloon-city", "sha-tin", "yuen-long",
                       "se", "nossa-senhora-do-carmo",
                       # 第二批（2026-12-31）：香港東/南/深水埗/黃大仙/觀塘/葵青
                       "eastern", "southern", "sham-shui-po",
                       "wong-tai-sin", "kwun-tong", "kwai-tsing",
                       # 第三批（2027-01-01）：香港荃灣/屯門/北區/大埔/西貢/離島（18區完成）
                       "tsuen-wan", "tuen-mun", "north",
                       "tai-po", "sai-kung", "islands",
                       # 第四批（2027-01-02）：澳門花地瑪/聖安多尼/望德/風順/聖方濟各/路氹城（堂區完成）
                       "fatima", "santo-antonio", "sao-lazaro",
                       "sao-lourenco", "sao-francisco-xavier", "cotai"]


def district_path(slug):
    city = DISTRICTS[slug][0]
    return f"/{city}/{slug}"


def render_district(slug, lang="zh"):
    """分區 SEO 資料頁：{區}洗手間關鍵字、真資料五查詢入口、內部連結、
    業務信箱、來源致謝；不提免費。"""
    city, zh_name, en_name, lat, lon, hot_zh, hot_en = DISTRICTS[slug]
    zh = lang == "zh"
    city_zh = "香港" if city == "hong-kong" else "澳門"
    city_en = "Hong Kong" if city == "hong-kong" else "Macau"
    name = zh_name if zh else en_name
    path = district_path(slug)
    if zh:
        title = f"{zh_name}洗手間｜{city_zh}{zh_name}好泊車的洗手間・停車場剩餘車位"
        desc = (f"在{city_zh}{zh_name}（{hot_zh}）駕車急尿、找不到泊車位？"
                f"一鍵找{zh_name}洗手間，連同最近泊車位與停車場即時剩餘車位一起看，"
                f"先選好再出發，少兜圈。")
        h1 = f"🚻🅿️ {zh_name}好泊車的洗手間"
        pain = (f"{zh_name}一帶（{hot_zh}）車流密集，繁忙時間停車場常常一位難求。"
                f"駕車途中突然急尿，知道{zh_name}洗手間在哪還不夠，車停不下來一樣白費。"
                f"這頁把洗手間與泊車一起看：哪間洗手間附近好泊車、泊車位距離多遠、"
                f"停車場即時剩餘車位多少，一次看清再出發。")
        kw = (f"{zh_name}洗手間,{city_zh}{zh_name}洗手間,{zh_name}公廁,{zh_name}停車場,"
              f"{zh_name}泊車位,{zh_name}剩餘車位,{city_zh}好泊車的洗手間")
    else:
        title = f"{en_name} Toilet with Parking | {city_en} {en_name} Car Park Vacancy"
        desc = (f"Need a toilet while driving in {en_name}, {city_en} ({hot_en})? "
                f"Find an {en_name} toilet with parking, paired with the nearest "
                f"parking and live car park vacancy, before you set off.")
        h1 = f"🚻🅿️ {en_name} toilet with parking"
        pain = (f"Around {hot_en} in {en_name}, {city_en}, traffic is dense and car "
                f"parks fill up at peak hours. When you suddenly need a toilet "
                f"mid-drive, knowing where one is does not help if you cannot stop "
                f"the car. This page shows both together: which {en_name} toilets "
                f"are easy to park at, how far the parking is, and how many live "
                f"spaces each car park has left.")
        kw = (f"{en_name} toilet,{en_name} toilet with parking,{city_en} {en_name} parking,"
              f"{en_name} car park vacancy,parking near restroom {en_name}")
    kind_links = "".join(
        f'<a class="cta" href="/?lang={lang}&amp;lat={lat}&amp;lon={lon}&amp;kind={k}">'
        f'{KIND_LABEL[k][0]} {KIND_LABEL[k][1 if zh else 2]}</a>'
        for k in KINDS)
    siblings = "".join(
        f'<a href="{district_path(s2)}?lang={lang}">{DISTRICTS[s2][1 if zh else 2]}</a> · '
        for s2 in PUBLISHED_DISTRICTS
        if DISTRICTS[s2][0] == city and s2 != slug)
    feats = "".join(f"<li><strong>{h}</strong> — {d}</li>"
                    for h, d in _FEATURES["zh" if zh else "en"])
    src_zh = ("即時車位資料來源：香港特別行政區政府運輸署／數字政策辦公室，經 DATA.GOV.HK 提供，"
              "知識產權屬香港特區政府及相關機構所有。" if city == "hong-kong" else
              "即時車位資料來源：澳門特別行政區政府交通事務局（DSAT），經 data.gov.mo 開放數據平台提供。")
    src_en = ("Live vacancy data: Transport Department / Digital Policy Office, Government of "
              "the HKSAR, via DATA.GOV.HK; intellectual property rights belong to the "
              "Government of the HKSAR and the relevant organisations."
              if city == "hong-kong" else
              "Live vacancy data: Transport Bureau (DSAT), Macao SAR Government, via data.gov.mo.")
    return f"""<!DOCTYPE html>
<html lang="{'zh-Hant' if zh else 'en'}"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
{seo_head(path, lang, title, desc, keywords=kw)}
<style>
*{{box-sizing:border-box}}body{{margin:0;font-family:-apple-system,'PingFang TC','Microsoft JhengHei',sans-serif;background:#f6f7f9;color:#1c2430}}
button,.cta,.citylinks a,.nav,.press{{transition:transform .12s ease,box-shadow .12s ease}}
button:active,.cta:active,.citylinks a:active,.nav:active,.press:active{{transform:scale(.98);box-shadow:none}}
button:disabled{{background:#e5e7eb;color:#374151;cursor:default;transform:none}}
header{{background:#0f766e;color:#fff;padding:18px 16px 14px}}
header h1{{margin:0;font-size:26px;line-height:1.35}}
.lang{{float:right;color:#fff;border:1px solid #ffffff88;border-radius:999px;padding:4px 12px;font-size:14px}}
.lang a{{color:#fff;text-decoration:none}}
main{{max-width:640px;margin:0 auto;padding:16px;line-height:1.75;font-size:17px}}
.cta{{display:flex;align-items:center;justify-content:center;text-align:center;margin:10px 0;padding:15px;min-height:64px;font-size:19px;font-weight:700;border-radius:16px;background:#0f766e;color:#fff;text-decoration:none}}
.cta.alt{{background:#fff;color:#0f766e;border:2px solid #0f766e}}
section.box{{background:#fff;border-radius:16px;padding:16px;margin:18px 0}}
ul{{padding-left:20px}}li{{margin:8px 0}}
footer{{color:#444444;font-size:12.5px;line-height:1.6;padding:8px 16px 28px;max-width:640px;margin:0 auto}}
footer a{{color:#374151}}
</style></head><body>
<header>{lang_toggle(path, lang)}
<h1>{h1}</h1></header>
<main>
<p>{pain}</p>
<h2>{'在' + zh_name + '找什麼？點它' if zh else 'What are you looking for in ' + en_name + '?'}</h2>
{kind_links}
<h2>{'五種搜尋，一次找齊' if zh else 'Five searches in one place'}</h2>
<ul>{feats}</ul>
<p>{'每張結果卡都有紅色「報告錯誤」鍵，如發現資料與現場不符，按一下報告，我們查證後會修正。' if zh else 'Every result card has a red report button — tap it if something on site does not match, and we will check and fix it.'}</p>
{share_button(lang)}
<section class="box"><strong>✉️ {'新城市開通，第一時間通知你' if zh else 'Get notified when new cities launch'}</strong>
<input id="email" type="email" placeholder="{'你的電郵地址' if zh else 'Your email'}" autocomplete="email" style="width:100%;padding:13px;font-size:17px;border:1px solid #d5dbe3;border-radius:8px;margin:8px 0;min-height:64px;box-sizing:border-box">
<button id="emailBtn" style="width:100%;padding:13px;min-height:64px;font-size:17px;font-weight:700;border:0;border-radius:8px;background:#1c2430;color:#fff;cursor:pointer">{'通知我' if zh else 'Notify me'}</button><div id="emailMsg" style="color:#52606d;font-size:15px"></div></section>
<section class="box"><strong>📣 {'廣告 / 合作' if zh else 'Advertise / Partner'}</strong>
<p>{'停車場、商場、油站商戶洽談置頂合作，電郵至' if zh else 'Car parks, malls and petrol stations: email'}
<a href="mailto:airi@amrie.tw">airi@amrie.tw</a>{'即可。' if zh else ' to discuss sponsored placement.'}</p></section>
<p>{'其他已推出分區：' if zh else 'More districts: '}{siblings}</p>
<p><a href="/{city}?lang={lang}">← {city_zh + '專頁' if zh else city_en + ' page'}</a> ·
<a href="/?lang={lang}">{'返回首頁搜尋' if zh else 'Back to search'}</a> ·
<a href="/advertise?lang={lang}">{'廣告 / 合作' if zh else 'Advertise / Partner'}</a> ·
{twpark_link(lang)}</p>
</main>
<footer>停靠站 PitStop by AMRIE — Park &amp; Pee is a PitStop by AMRIE tool.<br>地圖資料 © OpenStreetMap contributors（ODbL）。{src_zh}資料按現況提供，出發前請以現場為準。<br>
Map data © OpenStreetMap contributors (ODbL). {src_en} Data provided as-is; please rely on conditions on site.</footer>
<script>{SHARE_JS}
document.getElementById('emailBtn').onclick=async()=>{{
  const email=document.getElementById('email').value;
  const _src=new URLSearchParams(location.search).get('src');
  const r=await fetch('/api/subscribe',{{method:'POST',headers:{{'Content-Type':'application/json'}},
    body:JSON.stringify({{email:email,lang:"{lang}",source:"district:{slug}"+(_src?":"+_src:"")}})}});
  document.getElementById('emailMsg').textContent=r.ok?
    "{'好，新城市推出時電郵通知你' if zh else 'Done — we will email you at launch'}":
    "{'電郵格式似乎不正確，請再檢查' if zh else 'That email looks off; please check it'}";
}};
</script></body></html>"""


def render_advertise(lang="en"):
    # Ken哥 2026-12-29 23:58 定版：先只留業務合作聯絡信箱，
    # 不做自助置頂結帳、不放價格方案，金流等有人用再說。
    zh = lang == "zh"
    if zh:
        body = """<h1>📣 廣告 / 合作｜停靠站 PitStop by AMRIE</h1>
<p>停靠站 PitStop by AMRIE 是給駕車族的生活資訊站，Park &amp; Pee
（好泊車的洗手間）是旗下工具，另外還有充電站、藥局、診所等急著找的搜尋。
歡迎停車場、充電營運商、藥局診所連鎖、商場、油站等商戶洽談置頂合作，
讓開車途中急著找地方停、找充電、找藥局的人先看到你。電郵至
<a href="mailto:airi@amrie.tw">airi@amrie.tw</a> 即可，我們會回覆你。</p>
<p>付費置頂會標示「Sponsored」，不會混入一般搜尋結果。</p>"""
    else:
        body = """<h1>📣 Advertise / Partner | PitStop by AMRIE</h1>
<p>PitStop by AMRIE is the stop-and-go life information station for drivers.
Park &amp; Pee (toilet with parking) is one of its tools, alongside urgent
searches for EV charging, pharmacies and clinics. Car park operators, EV
charging networks, pharmacy and clinic chains, malls and petrol stations are
welcome to discuss sponsored placement: reach drivers who need to stop,
charge, or find a pharmacy right now. Just email
<a href="mailto:airi@amrie.tw">airi@amrie.tw</a> and we will get back to you.</p>
<p>Paid placements are labelled “Sponsored” and never disguised as organic results.</p>"""
    seo_title = ("廣告 / 合作｜停靠站 PitStop by AMRIE" if zh else
                 "Advertise / Partner | PitStop by AMRIE")
    seo_desc = ("停靠站 PitStop by AMRIE 業配合作：停車場、充電營運商、藥局診所連鎖、商場、油站，"
                "讓開車途中急著找洗手間、泊車位、充電站、藥局的人先看到你。" if zh else
                "Sponsored placement on PitStop by AMRIE for car park operators, EV "
                "charging networks, pharmacy and clinic chains, malls and petrol "
                "stations: reach drivers searching for parking, charging and pharmacies.")
    return f"""<!DOCTYPE html>
<html lang="{'zh-Hant' if zh else 'en'}"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
{seo_head("/advertise", lang, seo_title, seo_desc)}
<style>body{{margin:0;font-family:-apple-system,'PingFang TC','Microsoft JhengHei',sans-serif;background:#f6f7f9;color:#1c2430}}
button,.press{{transition:transform .12s ease,box-shadow .12s ease}}
button:active,.press:active{{transform:scale(.98);box-shadow:none}}
button:disabled{{background:#e5e7eb;color:#374151;cursor:default;transform:none}}
main{{max-width:640px;margin:0 auto;padding:20px 16px;line-height:1.7}}
a{{color:#0f766e}}h1{{font-size:26px}}</style></head>
<body><main>{body}
<p><a href="/?lang={lang}">← {'返回首頁' if zh else 'Back to home'}</a> ·
<a href="/hong-kong?lang={lang}">{'香港專頁' if zh else 'Hong Kong page'}</a> ·
<a href="/macau?lang={lang}">{'澳門專頁' if zh else 'Macau page'}</a> ·
<a href="/advertise?lang={'en' if zh else 'zh'}">{'English' if zh else '繁體中文'}</a></p>
<footer style="color:#444444;font-size:12.5px">停靠站 PitStop by AMRIE — Park &amp; Pee is a PitStop by AMRIE tool.</footer>
</main></body></html>"""


# ---------------- Pro 額度 / 啟用碼 / 收藏同步 / 離線包 ----------------
_pro_lock = threading.Lock()

def _pro_state():
    try:
        with open(PRO_STATE_FILE, encoding="utf-8") as f:
            d = json.load(f)
            return d if isinstance(d, dict) else {}
    except (OSError, ValueError):
        return {}

def _pro_save(state):
    try:
        tmp = PRO_STATE_FILE + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(state, f, ensure_ascii=False)
        os.replace(tmp, PRO_STATE_FILE)
        os.chmod(PRO_STATE_FILE, 0o600)
    except OSError:
        pass

def _pro_secret(state):
    if not state.get("secret"):
        state["secret"] = secrets.token_hex(32)
        _pro_save(state)
    return state["secret"]

def _device_id(handler):
    cookie = handler.headers.get("Cookie") or ""
    for part in cookie.split(";"):
        k, _, v = part.strip().partition("=")
        if k == "pp_vid" and v:
            return v[:80], False
    return secrets.token_urlsafe(24), True

def _pro_cookie_value(code_hash, expires_at, secret):
    msg = f"{code_hash}.{expires_at}"
    sig = hmac.new(secret.encode(), msg.encode(), hashlib.sha256).hexdigest()
    return f"{msg}.{sig}"

def _is_pro(handler):
    cookie = handler.headers.get("Cookie") or ""
    val = ""
    for part in cookie.split(";"):
        k, _, v = part.strip().partition("=")
        if k == "pp_pro":
            val = v
    if not val:
        return False, ""
    bits = val.rsplit(".", 2)
    if len(bits) != 3:
        return False, ""
    code_hash, expires_at, sig = bits
    try:
        if int(expires_at) < int(time.time()):
            return False, ""
    except ValueError:
        return False, ""
    with _pro_lock:
        secret = _pro_secret(_pro_state())
    expect = hmac.new(secret.encode(), f"{code_hash}.{expires_at}".encode(),
                      hashlib.sha256).hexdigest()
    return hmac.compare_digest(sig, expect), code_hash

def quota_check(handler, kind):
    """回 (allowed, remaining, device_id, is_new_device)。急用與 Pro 不限次。"""
    device, is_new = _device_id(handler)
    if kind in URGENT_KINDS:
        return True, None, device, is_new
    pro, _ = _is_pro(handler)
    if pro:
        return True, None, device, is_new
    today = datetime.now(HKT).strftime("%Y-%m-%d")
    key = hashlib.sha256(device.encode()).hexdigest()[:32]
    with _pro_lock:
        state = _pro_state()
        quota = state.setdefault("quota", {})
        # 只留今天，避免檔案無限長
        for old in [k for k in quota if not k.endswith(":" + today)]:
            del quota[old]
        used = int(quota.get(key + ":" + today, 0))
        if used >= FREE_DAILY_LIMIT:
            _pro_save(state)
            return False, 0, device, is_new
        quota[key + ":" + today] = used + 1
        _pro_save(state)
        return True, FREE_DAILY_LIMIT - used - 1, device, is_new

def verify_activation_code(code, device):
    """對接台灣 gateway 驗證同一啟用碼；未設定回 (None, {}) 表示未開通。"""
    if not PRO_GATEWAY_URL:
        return None, {}
    payload = json.dumps({"code": code,
                          "device_hash": hashlib.sha256(device.encode()).hexdigest(),
                          "platform": "global"}).encode()
    req = urllib.request.Request(PRO_GATEWAY_URL, data=payload,
                                 headers={"Content-Type": "application/json",
                                          "User-Agent": USER_AGENT})
    try:
        with urllib.request.urlopen(req, timeout=8) as r:
            data = json.loads(r.read().decode("utf-8"))
    except Exception:
        return False, {}
    return bool(data.get("ok")), data

PRO_TEXT = {
 "en": ("PitStop Pro", "NT$60/month. Toilets and toilet-with-parking searches are always unlimited. Other searches: 10 free per day, unlimited with Pro. Pro also adds favourite sync, offline packs, and family sharing on up to 5 devices. One activation code works in Taiwan and Global.",
        "Buy on Gumroad", "Checkout opening soon", "Already have a code?", "Activate", "Activation code",
        "Business / advertising: airi@amrie.tw", "Back to home"),
 "zh": ("停靠站 Pro", "NT$60／月。洗手間與好泊車的洗手間搜尋永遠不限次；其他搜尋免費每天 10 次，Pro 不限次。Pro 另含收藏同步、離線包、家人 5 台裝置共用。同一組啟用碼台灣版與 Global 版都能用。",
        "到 Gumroad 購買", "結帳即將推出", "已經有啟用碼？", "啟用", "啟用碼",
        "業務合作：airi@amrie.tw", "返回首頁"),
 "th": ("PitStop Pro", "NT$60/เดือน ค้นหาห้องน้ำและห้องน้ำที่มีที่จอดรถไม่จำกัดเสมอ การค้นหาอื่นฟรีวันละ 10 ครั้ง Pro ไม่จำกัด พร้อมซิงก์รายการโปรด แพ็กออฟไลน์ และใช้ร่วมกันในครอบครัวสูงสุด 5 เครื่อง รหัสเดียวกันใช้ได้ทั้งไต้หวันและ Global",
        "ซื้อที่ Gumroad", "ช่องทางชำระเงินเร็ว ๆ นี้", "มีรหัสแล้ว?", "เปิดใช้งาน", "รหัสเปิดใช้งาน",
        "ธุรกิจ / โฆษณา: airi@amrie.tw", "กลับหน้าแรก"),
 "id": ("PitStop Pro", "NT$60/bulan. Pencarian toilet dan toilet dengan parkir selalu tanpa batas. Pencarian lain gratis 10 kali per hari, Pro tanpa batas, plus sinkron favorit, paket offline, dan berbagi keluarga hingga 5 perangkat. Satu kode berlaku di Taiwan dan Global.",
        "Beli di Gumroad", "Pembayaran segera dibuka", "Sudah punya kode?", "Aktifkan", "Kode aktivasi",
        "Bisnis / iklan: airi@amrie.tw", "Kembali ke beranda"),
 "vi": ("PitStop Pro", "NT$60/tháng. Tìm nhà vệ sinh và nhà vệ sinh có bãi đỗ xe luôn không giới hạn. Tìm kiếm khác miễn phí 10 lần/ngày, Pro không giới hạn, kèm đồng bộ mục yêu thích, gói ngoại tuyến và chia sẻ gia đình tối đa 5 thiết bị. Một mã dùng được ở Đài Loan và Global.",
        "Mua trên Gumroad", "Thanh toán sắp mở", "Đã có mã?", "Kích hoạt", "Mã kích hoạt",
        "Kinh doanh / quảng cáo: airi@amrie.tw", "Về trang chủ"),
 "fil": ("PitStop Pro", "NT$60/buwan. Laging walang limitasyon ang paghahanap ng palikuran at palikuran na may paradahan. Ibang paghahanap: libre 10 kada araw, walang limitasyon sa Pro, kasama ang favourite sync, offline pack, at family sharing hanggang 5 device. Isang code para sa Taiwan at Global.",
        "Bilhin sa Gumroad", "Malapit nang magbukas ang checkout", "May code ka na?", "I-activate", "Activation code",
        "Negosyo / advertising: airi@amrie.tw", "Bumalik sa home"),
}

def render_pro(lang="en"):
    t = PRO_TEXT.get(lang, PRO_TEXT["en"])
    buy = (f'<p><a href="{html.escape(GUMROAD_PRO_URL, quote=True)}" style="display:inline-block;background:#0f766e;color:#fff;'
           f'padding:14px 22px;border-radius:8px;font-weight:700;text-decoration:none">{t[2]}</a></p>'
           if GUMROAD_PRO_URL else f"<p><strong>{t[3]}</strong></p>")
    return f"""<!DOCTYPE html>
<html lang="{lang}"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>{t[0]} | PitStop by AMRIE</title>
<meta name="description" content="{html.escape(t[1][:150], quote=True)}">
<link rel="canonical" href="{SITE_URL}/pro">
<style>body{{margin:0;font-family:-apple-system,'PingFang TC','Microsoft JhengHei',sans-serif;background:#f6f7f9;color:#1c2430}}
main{{max-width:640px;margin:0 auto;padding:20px 16px;line-height:1.7}}a{{color:#0f766e}}
input{{font-size:17px;padding:12px;border:1px solid #cbd5e1;border-radius:8px;width:100%;box-sizing:border-box}}
button{{font-size:17px;padding:12px 20px;border:0;border-radius:8px;background:#0f766e;color:#fff;font-weight:700;min-height:64px}}
button:active{{transform:scale(.98)}}</style></head>
<body><main><h1>⭐ {t[0]}</h1><p>{t[1]}</p>{buy}
<h2>{t[4]}</h2>
<p><input id="code" placeholder="{t[5]}" autocomplete="off"></p>
<p><button id="act">{t[6]}</button></p><p id="msg"></p>
<p><a href="mailto:airi@amrie.tw">{t[7]}</a></p>
<p><a href="/">← {t[8]}</a> · <a href="/advertise">Advertise</a> ·
<a href="/pro?lang=en">EN</a> · <a href="/pro?lang=zh">繁體中文</a></p>
<footer style="color:#444444;font-size:12.5px">停靠站 PitStop by AMRIE — Park &amp; Pee is a PitStop by AMRIE tool.</footer>
</main><script>
document.getElementById('act').onclick=async()=>{{
 const code=document.getElementById('code').value.trim();
 const r=await fetch('/api/pro/activate',{{method:'POST',headers:{{'Content-Type':'application/json'}},body:JSON.stringify({{code:code}})}});
 const d=await r.json().catch(()=>({{}}));
 document.getElementById('msg').textContent=d.ok?'⭐ Pro OK':(d.error||'Error');
}};
</script></body></html>"""


# ---------------- HTTP server ----------------
class Handler(BaseHTTPRequestHandler):
    server_version = "park-and-pee-global/" + VERSION

    def log_message(self, fmt, *args):  # 安靜一點，micro 日誌別爆
        pass

    def _send(self, code, body, ctype="application/json; charset=utf-8", headers=None):
        data = body if isinstance(body, bytes) else body.encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        for k, v in (headers or []):
            self.send_header(k, v)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(data)

    def do_HEAD(self):
        self.do_GET()

    def _json(self, code, obj, headers=None):
        self._send(code, json.dumps(obj, ensure_ascii=False), headers=headers)

    def do_GET(self):
        u = urllib.parse.urlparse(self.path)
        q = urllib.parse.parse_qs(u.query)
        _lang = q.get("lang", [""])[0]
        lang = _lang if _lang in ("en", "th", "zh", "id", "vi", "fil") else default_lang(u.path)
        if u.path in ("/", "/en", "/zh", "/hong-kong", "/macau", "/singapore", "/tokyo", "/osaka", "/los-angeles", "/london", "/seoul", "/bangkok", "/seattle", "/portland", "/san-francisco", "/san-diego", "/las-vegas", "/jakarta", "/ho-chi-minh-city", "/hanoi", "/manila", "/advertise"):
            record_src(u.path, clean_src(q.get("src", [""])[0]))
        if u.path == "/en":
            self._send(200, render_home("en"), "text/html; charset=utf-8")
        elif u.path == "/zh":
            self._send(200, render_home("zh"), "text/html; charset=utf-8")
        elif u.path == "/":
            self._send(200, render_home(lang), "text/html; charset=utf-8")
        elif u.path in ("/hong-kong", "/macau", "/singapore", "/tokyo", "/osaka", "/los-angeles", "/london", "/seoul", "/bangkok", "/seattle", "/portland", "/san-francisco", "/san-diego", "/las-vegas", "/jakarta", "/ho-chi-minh-city", "/hanoi", "/manila"):
            self._send(200, render_city(u.path[1:], lang), "text/html; charset=utf-8")
        elif any(u.path == district_path(slug) for slug in PUBLISHED_DISTRICTS):
            slug = u.path.rsplit("/", 1)[1]
            record_src(u.path, clean_src(q.get("src", [""])[0]))
            self._send(200, render_district(slug, lang if lang in ("zh", "en") else "zh"),
                       "text/html; charset=utf-8")
        elif u.path == "/advertise":
            self._send(200, render_advertise(lang), "text/html; charset=utf-8")
        elif u.path == "/pro":
            self._send(200, render_pro(lang), "text/html; charset=utf-8")
        elif u.path == "/api/pro/status":
            pro, _ = _is_pro(self)
            self._json(200, {"pro": pro, "price_twd": PRO_PRICE_TWD,
                             "free_daily_limit": FREE_DAILY_LIMIT,
                             "urgent_unlimited": list(URGENT_KINDS),
                             "checkout_ready": bool(GUMROAD_PRO_URL),
                             "activation_ready": bool(PRO_GATEWAY_URL)})
        elif u.path == "/api/pro/favorites":
            pro, code_hash = _is_pro(self)
            if not pro:
                return self._json(403, {"error": "pro required", "pro_url": "/pro"})
            with _pro_lock:
                favs = _pro_state().get("favorites", {}).get(code_hash, [])
            self._json(200, {"favorites": favs})
        elif u.path == "/api/pro/offline":
            pro, _ = _is_pro(self)
            if not pro:
                return self._json(403, {"error": "pro required", "pro_url": "/pro"})
            try:
                lat = float(q["lat"][0]); lon = float(q["lon"][0])
            except (KeyError, ValueError):
                return self._json(400, {"error": "lat/lon required"})
            pack = {k: nearby(lat, lon, k, lang, 3000, False) for k in ALL_KINDS}
            self._json(200, {"offline_pack": pack, "lat": lat, "lon": lon,
                             "generated_at": int(time.time())})
        elif u.path == "/robots.txt":
            self._send(200, render_robots(), "text/plain; charset=utf-8")
        elif u.path == "/sitemap.xml":
            self._send(200, render_sitemap(), "application/xml; charset=utf-8")
        elif u.path == "/health":
            self._json(200, {"ok": True, "version": VERSION,
                             "kinds": ALL_KINDS, "hk_live_vacancy": True})
        elif u.path == "/api/nearby":
            try:
                lat = float(q["lat"][0]); lon = float(q["lon"][0])
                assert -90 <= lat <= 90 and -180 <= lon <= 180
            except (KeyError, ValueError, AssertionError):
                return self._json(400, {"error": "lat/lon required"})
            kind = q.get("kind", ["toilet_parking"])[0]
            radius = q.get("radius", ["1200"])[0]
            try:
                radius = int(radius)
            except ValueError:
                radius = 1200
            accessible = q.get("accessible", [""])[0] in ("1", "true", "yes")
            allowed, remaining, device, is_new = quota_check(self, kind)
            headers = []
            if is_new:
                headers.append(("Set-Cookie", f"pp_vid={device}; Path=/; Max-Age=31536000; HttpOnly; Secure; SameSite=Lax"))
            if not allowed:
                return self._json(429, {"error": "free daily limit reached",
                                        "free_daily_limit": FREE_DAILY_LIMIT,
                                        "urgent_unlimited": list(URGENT_KINDS),
                                        "pro_url": "/pro"}, headers=headers)
            result = nearby(lat, lon, kind, lang, radius, accessible)
            if remaining is not None:
                result["free_remaining_today"] = remaining
            self._json(200, result, headers=headers)
        else:
            self._json(404, {"error": "not found"})

    def do_POST(self):
        u = urllib.parse.urlparse(self.path)
        length = min(int(self.headers.get("Content-Length") or 0), 16384)
        try:
            payload = json.loads(self.rfile.read(length) or b"{}")
        except (ValueError, UnicodeDecodeError):
            return self._json(400, {"error": "bad json"})
        if u.path == "/api/report":
            # 先進本地佇列；查證後修正自家網頁並回饋 OSM（見 README 流程）
            append_queue(REPORT_QUEUE, {
                "type": "report",
                "id": str(payload.get("id", ""))[:200],
                "kind": str(payload.get("kind", ""))[:50],
                "reason": str(payload.get("reason", ""))[:500],
                "lat": payload.get("lat"), "lon": payload.get("lon"),
            })
            self._json(200, {"ok": True})
        elif u.path == "/api/subscribe":
            email = str(payload.get("email", "")).strip()
            if not valid_email(email):
                return self._json(400, {"error": "invalid email"})
            append_queue(EMAIL_QUEUE, {"type": "subscribe", "email": email,
                                       "lang": str(payload.get("lang", "zh"))[:10],
                                       "source": str(payload.get("source", "home"))[:60]})
            self._json(200, {"ok": True})
        elif u.path == "/api/pro/activate":
            code = str(payload.get("code", "")).strip()[:200]
            if not code:
                return self._json(400, {"error": "code required"})
            device, is_new = _device_id(self)
            ok, data = verify_activation_code(code, device)
            if ok is None:
                return self._json(503, {"error": "activation opening soon",
                                        "checkout_ready": bool(GUMROAD_PRO_URL)})
            if not ok:
                return self._json(403, {"error": "invalid or expired code"})
            expires_at = int(data.get("expires_at") or (time.time() + 31 * 86400))
            code_hash = hashlib.sha256(code.encode()).hexdigest()
            with _pro_lock:
                secret = _pro_secret(_pro_state())
            val = _pro_cookie_value(code_hash, expires_at, secret)
            headers = [("Set-Cookie", f"pp_pro={val}; Path=/; Max-Age={max(0, expires_at - int(time.time()))}; HttpOnly; Secure; SameSite=Lax")]
            if is_new:
                headers.append(("Set-Cookie", f"pp_vid={device}; Path=/; Max-Age=31536000; HttpOnly; Secure; SameSite=Lax"))
            self._json(200, {"ok": True, "expires_at": expires_at,
                             "devices_used": data.get("devices_used"),
                             "devices_max": data.get("devices_max", 5)}, headers=headers)
        elif u.path == "/api/pro/favorites":
            pro, code_hash = _is_pro(self)
            if not pro:
                return self._json(403, {"error": "pro required", "pro_url": "/pro"})
            favs = payload.get("favorites")
            if not isinstance(favs, list) or len(favs) > 200:
                return self._json(400, {"error": "favorites list required (max 200)"})
            clean = []
            for f in favs:
                if isinstance(f, dict):
                    clean.append({k: str(f.get(k, ""))[:200] for k in ("name", "kind", "lat", "lon")})
            with _pro_lock:
                state = _pro_state()
                state.setdefault("favorites", {})[code_hash] = clean
                _pro_save(state)
            self._json(200, {"ok": True, "count": len(clean)})
        else:
            self._json(404, {"error": "not found"})


def main():
    threading.Thread(target=lambda: cached(
        ("hdb_info",), 86400,
        lambda: http_get_json(HDB_INFO_API, timeout=20).get(
            "result", {}).get("records", [])), daemon=True).start()
    srv = ThreadingHTTPServer(("0.0.0.0", PORT), Handler)
    print(f"park-and-pee-global {VERSION} listening on :{PORT}", flush=True)
    srv.serve_forever()


if __name__ == "__main__":
    main()
