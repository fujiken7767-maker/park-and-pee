#!/usr/bin/env python3
"""park-and-pee TDX setup+gateway for Antigravity Apps (Cloud Run, free Starter).

TDX API Client Id/Secret are persisted as Cloud Run environment variables
TDX_CLIENT_ID / TDX_CLIENT_SECRET on the service config (set in Antigravity
service settings, preserved on every redeploy). Firestore persistence was
dropped 2026-12-29: the runtime service account gets 403 PERMISSION_DENIED
creating/using the (default) database, so keys silently fell back to
memory-only and vanished on restart. /tdx-setup remains only as a validator:
it proves pasted values via official form-body token exchange
(client_secret_post, no base64/Basic); memory fallback is temporary and
health reports persistent:false honestly. Setup auto-disables once env vars
are configured. Secrets never logged/returned.

Endpoints:
  GET  /tdx-setup?token=...  one-time setup form
  POST /tdx-setup            validate + save
  GET  /tdx-health           {"configured":bool,"token_ok":bool}
  GET  /tdx-parking?city=Kaohsiung
  GET  /tdx-carparks?lat=..&lon=..&radius=1000
"""
import base64, hashlib, hmac, html, json, math, os, re, threading, time, urllib.parse, urllib.request
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

SETUP_HASH = os.environ.get("PARKPEE_SETUP_HASH", "")
HOST = "tdx.transportdata.tw"
TOKEN_URL = f"https://{HOST}/auth/realms/TDXConnect/protocol/openid-connect/token"
CITIES = {"Taipei","NewTaipei","Taoyuan","Taichung","Tainan","Kaohsiung","Keelung",
 "Hsinchu","HsinchuCounty","MiaoliCounty","ChanghuaCounty","NantouCounty",
 "YunlinCounty","Chiayi","ChiayiCounty","PingtungCounty","YilanCounty",
 "HualienCounty","TaitungCounty","KinmenCounty","PenghuCounty","LienchiangCounty"}
_mem = {}   # cid, sec, token, exp, cache
_cache = {}
_diag = {"storage": "none"}  # env | memory-only | none; no secrets

def env_creds():
    return (os.environ.get("TDX_CLIENT_ID", "").strip(),
            os.environ.get("TDX_CLIENT_SECRET", "").strip())

def load_creds():
    # 1) Env vars on the service config: the ONLY persistent store.
    #    Set in Antigravity service settings; preserved on redeploy.
    ecid, esec = env_creds()
    if ecid and esec:
        _diag["storage"] = "env"
        return ecid, esec
    # 2) Memory only (validated via /tdx-setup; lost on redeploy/restart;
    #    honest status via health). Firestore dropped: runtime SA = 403.
    if _mem.get("cid"):
        _diag["storage"] = "memory-only"
        return _mem["cid"], _mem["sec"]
    _diag["storage"] = "none"
    return "", ""

def save_creds(cid, sec):
    """Returns (persisted: bool, detail: str). Persistent ONLY when the
    same values are already in service env vars. A container cannot write
    its own service env vars (and the runtime SA is 403 on Firestore), so
    a setup-form paste alone is memory-only and must never claim ✅."""
    _mem.update(cid=cid, sec=sec)
    ecid, esec = env_creds()
    if ecid == cid and esec == sec:
        _diag["storage"] = "env"
        return True, "env"
    _diag["storage"] = "memory-only"
    return False, "memory-only:env-vars-not-set"

def exchange(cid, sec):
    body = urllib.parse.urlencode({"grant_type": "client_credentials",
        "client_id": cid, "client_secret": sec}).encode()
    req = urllib.request.Request(TOKEN_URL, data=body,
        headers={"Content-Type": "application/x-www-form-urlencoded"})
    with urllib.request.urlopen(req, timeout=8) as r:
        d = json.load(r)
    return d["access_token"], int(d.get("expires_in", 3600))

def token():
    if _mem.get("token") and _mem.get("exp", 0) > time.time() + 60:
        return _mem["token"]
    cid, sec = load_creds()
    tok, exp = exchange(cid, sec)
    _mem.update(token=tok, exp=time.time() + exp)
    return tok

GATEWAY = os.environ.get("PARKPEE_TDX_URL", "https://example.com").rstrip("/")

def gateway_health():
    try:
        with urllib.request.urlopen(GATEWAY + "/tdx-health", timeout=8) as r:
            return json.load(r)
    except Exception:
        return {}

# TDX 併發上限：gateway 單執行緒時並行請求會在它那邊排隊吃掉逾時，
# 在這邊排隊則不計入 urlopen timeout；也避免觸發 TDX 限流。
_tdx_sem = threading.Semaphore(2)

def api_get(path, params):
    cid, _ = load_creds()
    if cid:
        url = f"https://{HOST}{path}?" + urllib.parse.urlencode(params)
        req = urllib.request.Request(url, headers={"Authorization": f"Bearer {token()}"})
    else:
        # Oracle gateway holds the TDX keys persistently (/etc/parkpee/tdx.env
        # on tokyo-a1); Cloud Run never stores them. Parking data only.
        _diag["storage"] = "oracle-gateway"
        qs = urllib.parse.urlencode(dict(params, path=path))
        req = urllib.request.Request(f"{GATEWAY}/tdx-proxy?{qs}")
    with _tdx_sem:
        with urllib.request.urlopen(req, timeout=8) as r:
            return json.load(r)

_cache_locks = {}
_cache_locks_guard = threading.Lock()
def cached(key, fn, ttl=60):
    hit = _cache.get(key)
    if hit and time.time() - hit[0] < ttl:
        return hit[1]
    # 同 key 併發只讓一支打上游，其餘等結果（防 cache stampede 打爆 Overpass/TDX）
    with _cache_locks_guard:
        lock = _cache_locks.setdefault(key, threading.Lock())
    with lock:
        hit = _cache.get(key)
        if hit and time.time() - hit[0] < ttl:
            return hit[1]
        data = fn(); _cache[key] = (time.time(), data); return data

def setup_ok(tok):
    # Disabled only once creds are PERSISTENT (env vars). Memory-only
    # creds vanish on redeploy, so setup must stay usable until truly saved.
    if load_creds()[0] and _diag["storage"] == "env":
        return False
    return hmac.compare_digest(hashlib.sha256(tok.encode()).hexdigest(), SETUP_HASH)

# ---- v2: mobile page + AI one-click + nearby API (2026-12-29) ----
BASE = os.environ.get("PARKPEE_BASE", "https://park-pee-tdx-dm6lkz44oa-el.a.run.app")
KINDS = {"toilet": ('nwr["amenity"="toilets"]', "廁所"),
         "parking_space": ('nwr["amenity"="parking_space"]', "停車位"),
         "parking": ('nwr["amenity"="parking"]', "停車場"),
         "convenience": ('nwr["shop"="convenience"]', "超商"),
         "fuel": ('nwr["amenity"="fuel"]', "加油站")}
# 停車位 = 路邊/單格車位；停車場 = 場站式停車場（兩者分開，不混）
STREET_PARKING = {"street_side", "lane", "on_street", "street"}
# 22 縣市 rough bbox（TDX City 代碼）；順序重要：小/被包住的先判，
# 否則宜蘭會被新北框吃掉、南投被彰化吃掉（2026-12-29 逐縣市驗證根因之一）。
# 框外（國外）回 None：TDX 即時停車老實無資料，不再預設高雄亂查。
CITY_BOX = [
    ("Keelung", 25.05, 25.20, 121.68, 121.82),
    ("Taipei", 24.95, 25.22, 121.48, 121.67),
    ("YilanCounty", 24.35, 24.95, 121.45, 122.05),
    ("NewTaipei", 24.65, 25.30, 121.35, 122.02),
    ("Taoyuan", 24.75, 25.12, 121.05, 121.45),
    ("Hsinchu", 24.75, 24.88, 120.88, 121.00),
    ("HsinchuCounty", 24.35, 24.95, 120.95, 121.35),
    ("MiaoliCounty", 24.25, 24.75, 120.65, 121.05),
    ("ChanghuaCounty", 23.80, 24.12, 120.30, 120.65),
    ("Taichung", 24.05, 24.45, 120.50, 121.35),
    ("NantouCounty", 23.45, 24.25, 120.65, 121.35),
    ("YunlinCounty", 23.55, 23.85, 120.15, 120.75),
    ("Chiayi", 23.43, 23.52, 120.38, 120.50),
    ("ChiayiCounty", 23.20, 23.65, 120.10, 120.85),
    ("Tainan", 22.85, 23.42, 120.05, 120.65),
    ("PingtungCounty", 21.90, 22.75, 120.35, 120.95),
    ("Kaohsiung", 22.45, 23.05, 120.15, 120.95),
    ("HualienCounty", 23.05, 24.45, 121.25, 121.85),
    ("TaitungCounty", 22.20, 23.45, 120.75, 121.55),
    ("PenghuCounty", 23.15, 23.85, 119.25, 119.75),
    ("KinmenCounty", 24.35, 24.55, 118.15, 118.55),
    ("LienchiangCounty", 25.95, 26.40, 119.85, 120.55)]

def _hav(a, b, c, d):
    r = 6371000; p = math.radians
    x = math.sin(p(c-a)/2)**2 + math.cos(p(a))*math.cos(p(c))*math.sin(p(d-b)/2)**2
    return 2*r*math.asin(math.sqrt(x))


BRANDS=[("全家","FamilyMart"),("FamilyMart","FamilyMart"),("7-ELEVEN","7-ELEVEN"),("7-11","7-ELEVEN"),("統一超商","7-ELEVEN"),("萊爾富","Hi-Life"),("Hi-Life","Hi-Life"),("OK便利","OKmart"),("中油","CPC"),("台灣中油","CPC"),("台塑","Formosa"),("全國加油","NPC")]
def _brand(t):
    txt=" ".join(str(t.get(k,"")) for k in ("name","brand","operator"))
    for k,v in BRANDS:
        if k.lower() in txt.lower(): return v
    return t.get("brand") or ""
# 超商品牌中文顯示名：brand 標籤優先（name 有時寫錯品牌，如 OK 店 name=FamilyMart）
_STORE_BRANDS=[(("7-eleven","7-11","統一超商"),"7-ELEVEN"),
               (("全家","familymart"),"全家便利商店"),
               (("萊爾富","hi-life"),"萊爾富"),
               (("ok超商","ok mart","ok便利","okmart"),"OK超商")]
def _store_name(t):
    """超商完整店名：品牌＋分店名。OSM 的 name 常只有品牌（7-Eleven/全家），
    分店名在 branch 欄位；沒有 branch 就用地址（路名門牌）辨認是哪一家，
    再沒有就誠實標分店名未建檔，不讓人只看到一排一樣的品牌名。"""
    probe=" ".join(str(t.get(k,"")) for k in ("brand","brand:zh","name","alt_name","operator")).lower()
    brand=""
    # 先看 brand 標籤本身，再看全部欄位，避免 name 寫錯品牌時誤判
    for src in (str(t.get("brand",""))+" "+str(t.get("brand:zh","")), probe):
        for keys, disp in _STORE_BRANDS:
            if any(k in src.lower() for k in keys): brand=disp; break
        if brand: break
    if not brand:
        brand=t.get("brand:zh") or t.get("brand") or t.get("name") or "便利商店"
    branch=(t.get("branch") or "").strip()
    if not branch:
        # alt_name 有時是「統一超商卡娜赫拉崛星門市」這種全名，抽出分店部分
        alt=(t.get("alt_name") or "").strip()
        for pre in ("統一超商","全家便利商店","萊爾富","OK超商"):
            if alt.startswith(pre) and len(alt)>len(pre)+1:
                branch=alt[len(pre):]; break
    if not branch:
        # name 本身已含分店（如「全家便利商店高雄樂活店」）時抽出後綴
        nm=(t.get("name") or "").strip()
        for pre in ("7-Eleven","7-ELEVEN","全家便利商店","全家","萊爾富","OK超商","FamilyMart"):
            if nm.startswith(pre) and len(nm)>len(pre)+1:
                cand=nm[len(pre):].strip(" -")
                if cand not in ("便利商店","超商","門市","店"):
                    branch=cand; break
    addr=(t.get("addr:full") or "").strip()
    if addr[:3].isdigit():  # 去掉開頭郵遞區號
        addr=addr.lstrip("0123456789")
    if not addr:
        addr="".join(str(t.get(k,"")) for k in ("addr:city","addr:district","addr:street"))
        if t.get("addr:housenumber"): addr+=str(t["addr:housenumber"])+"號"
    street_addr=((t.get("addr:street") or "")+
                 ((str(t["addr:housenumber"])+"號") if t.get("addr:housenumber") else ""))
    if branch:
        disp=brand+" "+branch if branch not in brand else brand
    elif street_addr:
        disp=f"{brand}（{street_addr}）"
    elif addr:
        disp=f"{brand}（{addr}）"
    else:
        disp=f"{brand}（分店名未建檔）"
    return disp, brand, branch or None, addr or None
# ---- 只列公廁（2026-12-29 Ken哥明令）----
# 學校廁所未必開放、福利社是校內/公司內部設施，這種不能列入；
# 廁所搜尋只列對外開放的公廁（公園/車站/市場/警局/加油站/超商等
# 一般人進得去借得到的）。實測案例：高雄車站旁 492m「福利社廁所」
# 其實在雄中校園內（access=yes、indoor=yes，離校舍僅 33m），
# 只看 access 擋不掉，必須連附近校園場所一起判斷。
_EDU_AMENITY = {"school", "university", "college", "kindergarten",
                "language_school", "music_school", "driving_school"}
_EDU_BUILDING = {"school", "university", "college", "kindergarten"}
_RESTRICTED_ACCESS = {"private", "no", "permit", "members", "employees",
                      "staff", "students", "residents", "military"}
_RESTRICTED_WORDS = ("福利社", "學校", "國民小學", "國民中學", "國小", "國中",
                     "高中", "高職", "中學", "小學", "大學", "學院", "幼稚園", "幼兒園",
                     "托兒所", "補習班", "安親班", "校內", "校園",
                     "員工專用", "職員專用", "教職員", "學生專用",
                     "內部專用", "辦公室專用", "宿舍專用",
                     "school", "university", "kindergarten", "staff only",
                     "students only", "private toilet")
_PUBLIC_WORDS = ("公廁", "公共廁所", "公園", "車站", "捷運", "市場",
                 "派出所", "警察局", "加油站", "圖書館", "public toilet")
def _is_restricted_venue(vt):
    if vt.get("amenity") in _EDU_AMENITY or vt.get("building") in _EDU_BUILDING:
        return True
    nm = (vt.get("name") or "").lower()
    return "福利社" in nm or any(w in nm for w in
           ("學校", "國民小學", "國民中學", "幼稚園", "幼兒園", "托兒所"))
def _is_public_venue(vt):
    if _is_restricted_venue(vt):
        return False
    return (vt.get("amenity") in ("fuel", "police", "library", "marketplace",
                                  "cafe", "restaurant", "fast_food", "bar")
            or vt.get("shop") in ("convenience", "supermarket",
                                  "department_store", "mall")
            or vt.get("railway") == "station" or vt.get("leisure") == "park")
def _is_public_toilet(t, venues, lat, lon):
    """只列公廁：access 私人/專用、名稱是學校/福利社/員工專用、
    或緊貼校園場所（≤90m 且沒有更近的對外場所、名稱也沒明寫公廁）
    一律排除。名稱明寫公廁/公園/車站等對外場所者保留
    （如「大學路公廁」「六合公園廁所」不因路名/鄰校被誤刪）。"""
    access = str(t.get("access") or "").strip().lower()
    if access in _RESTRICTED_ACCESS or "private" in access:
        return False
    name = t.get("name") or ""
    probe = " ".join(str(t.get(k) or "") for k in
                     ("name", "operator", "brand", "description")).lower()
    explicit_public = any(w in name.lower() for w in _PUBLIC_WORDS)
    if any(w in probe for w in _RESTRICTED_WORDS):
        # 明寫公廁且不是福利社/專用類，才放行（路名含「大學」等情況）
        hard = ("福利社", "員工專用", "職員專用", "教職員", "學生專用",
                "內部專用", "校內", "staff only", "students only")
        if not explicit_public or any(w in probe for w in hard):
            return False
    d_restricted = d_public = None
    for v in venues:
        d = _hav(lat, lon, v["lat"], v["lon"])
        if d > 120:
            continue
        vt = v["tags"]
        if "福利社" in (vt.get("name") or ""):
            return False   # 福利社的廁所是內部設施，不是公廁
        if _is_restricted_venue(vt):
            d_restricted = d if d_restricted is None else min(d_restricted, d)
        elif _is_public_venue(vt):
            d_public = d if d_public is None else min(d_public, d)
    if d_restricted is not None and d_restricted <= 90 and not explicit_public:
        if d_public is None or d_restricted < d_public:
            return False   # 校園內的廁所，未必對外開放
    return True
PUBLIC_AGENCY_KEYS = ("圖書館","警察局","派出所","分局","公所","市政府","縣政府",
    "戶政","地政","衛生所","消防局","消防隊","郵局","監理站","稅務","法院",
    "檢察署","文化中心","活動中心","行政中心","政府機關","公立","國立","市立","縣立")
def _is_public_agency(*texts):
    """公家機關設施（Ken 2026-12-30）：圖書館/公所/派出所等公部門
    廁所基本上不需消費，直接標不需消費，overlay 需消費不生效。"""
    probe = " ".join(str(x or "") for x in texts)
    return any(k in probe for k in PUBLIC_AGENCY_KEYS)

# ---- 親子廁所/尿布台（Ken 2026-12-30 拍板，下一版）----
# 只認 OSM 明確標記或名稱明寫，查不到就老實標未建檔，不編造：
# changing_table=yes/limited、family=yes、toilets:access=family、
# 名稱含親子廁所/家庭廁所/哺乳室；場所（百貨/圖書館等）標記
# 尿布台時信心較低，標 venue_tag 讓前端/AI 知道是場所層級資料。
_FAMILY_NAME_WORDS = ("親子廁所", "家庭廁所", "親子洗手間", "家庭洗手間",
                      "哺乳室", "育嬰室", "family toilet", "baby changing")
_CHANGING_KEYS = ("changing_table", "toilets:changing_table", "baby_change",
                  "diaper_changing_table")
def _family_info(t, venues, lat, lon):
    feats, conf, explicit_no = [], None, False
    def _scan(tags, source):
        nonlocal conf, explicit_no
        for k in _CHANGING_KEYS:
            v = str(tags.get(k) or "").strip().lower()
            if v in ("yes", "limited", "designated", "room"):
                if "尿布台" not in feats: feats.append("尿布台")
                conf = conf or source
            elif v == "no" and source == "osm_tag":
                explicit_no = True
        if str(tags.get("family") or "").strip().lower() == "yes" \
                or str(tags.get("toilets:access") or "").strip().lower() == "family" \
                or str(tags.get("toilets:family") or "").strip().lower() == "yes":
            if "親子廁所" not in feats: feats.append("親子廁所")
            conf = conf or source
        if str(tags.get("nursing_room") or "").strip().lower() in ("yes", "designated"):
            if "哺乳室" not in feats: feats.append("哺乳室")
            conf = conf or source
    _scan(t, "osm_tag")
    name_probe = " ".join(str(t.get(k) or "") for k in ("name", "description")).lower()
    if any(w in name_probe for w in _FAMILY_NAME_WORDS):
        if "親子廁所" not in feats: feats.append("親子廁所")
        conf = conf or "name"
    if not feats:
        # 廁所本身沒標記時，看 80m 內場所（百貨/車站/圖書館）有無尿布台標記
        for v in venues or []:
            if _hav(lat, lon, v["lat"], v["lon"]) <= 80:
                _scan(v["tags"], "venue_tag")
                if feats: break
    if feats:
        src_zh = {"osm_tag": "OSM 標記", "venue_tag": "場所 OSM 標記",
                  "name": "名稱明寫"}.get(conf, "OSM")
        return {"family_friendly": True, "family_features": feats,
                "family_confidence": conf,
                "family_desc": "👶 有" + "、".join(feats),
                "family_desc_en": "👶 Family facilities: " + ", ".join(feats)
                                  + " (OSM data; check on site)"}
    if explicit_no:
        return {"family_friendly": False, "family_features": [],
                "family_confidence": "osm_tag_no",
                "family_desc": "👶 無尿布台標記，現場確認",
                "family_desc_en": "👶 No changing table marked; check on site"}
    return {"family_friendly": None, "family_features": [],
            "family_confidence": "unknown",
            "family_desc": "👶 親子設施未標記，現場確認",
            "family_desc_en": "👶 Family facilities not marked; check on site"}

# ---- 無障礙廁所（Ken 家人建議 2026-12-30）----
# OSM wheelchair=yes/designated/limited 或 toilets:wheelchair 同值，
# 名稱明寫無障礙/身障廁所；場所 80m 內 wheelchair 標記信心較低。
# 全台實測 939/5976（15.7%）有標記；查不到老實標未建檔不編造，
# 台灣公廁多數依法應有無障礙設施，未標記不代表現場沒有。
_WC_NAME_WORDS = ("無障礙廁所", "身障廁所", "無障礙洗手間", "accessible toilet",
                  "wheelchair toilet", "disabled toilet")
def _wheelchair_info(t, venues, lat, lon):
    conf, explicit_no, limited = None, False, False
    def _scan(tags, source):
        nonlocal conf, explicit_no, limited
        for k in ("toilets:wheelchair", "wheelchair"):
            v = str(tags.get(k) or "").strip().lower()
            if v in ("yes", "designated"):
                conf = conf or source
            elif v == "limited":
                conf = conf or source; limited = True
            elif v == "no" and source == "osm_tag":
                explicit_no = True
    _scan(t, "osm_tag")
    name_probe = " ".join(str(t.get(k) or "") for k in ("name", "description")).lower()
    if any(w in name_probe for w in _WC_NAME_WORDS):
        conf = conf or "name"
    if not conf:
        for v in venues or []:
            if _hav(lat, lon, v["lat"], v["lon"]) <= 80:
                _scan(v["tags"], "venue_tag")
                if conf: break
    if conf:
        return {"wheelchair_accessible": True,
                "wheelchair_confidence": conf,
                "wheelchair_desc": "♿ 有無障礙廁所" + ("（部分無障礙，現場確認）" if limited else ""),
                "wheelchair_desc_en": "♿ Wheelchair-accessible toilet" + (" (limited access; check on site)" if limited else "")}
    if explicit_no:
        return {"wheelchair_accessible": False, "wheelchair_confidence": "osm_tag_no",
                "wheelchair_desc": "♿ 標記無無障礙設施，現場確認",
                "wheelchair_desc_en": "♿ Marked not wheelchair-accessible; check on site"}
    return {"wheelchair_accessible": None, "wheelchair_confidence": "unknown",
            "wheelchair_desc": "♿ 無障礙設施未標記，現場確認",
            "wheelchair_desc_en": "♿ Accessibility not marked; check on site"}
def _venue_desc(t, venues, lat, lon):
    """廁所類型說明：全家/加油站/警局/公廁…，讓人到現場知道怎麼找。"""
    name=t.get("name") or ""
    cand=[]
    for v in venues:
        if _is_restricted_venue(v["tags"]):
            continue   # 校園/福利社不是公廁場所，不可拿來命名說明
        d=_hav(lat,lon,v["lat"],v["lon"])
        if d<=120: cand.append((d,v))
    cand.sort(key=lambda x:x[0])
    v=cand[0][1] if cand else None
    vt=v["tags"] if v else {}
    vname=(vt.get("name") or vt.get("brand") or "") if v else ""
    brand=_brand(vt) if v else _brand(t)
    amen=vt.get("amenity",""); shop=vt.get("shop","")
    # 名稱本身已含場所時優先
    probe=name+" "+vname+" "+brand
    if shop=="convenience" or any(k in probe for k in ("全家","FamilyMart","7-ELEVEN","7-11","萊爾富","Hi-Life","OK便利")):
        # 品牌＋分店名（如 7-ELEVEN 新球庭店），不要只寫品牌讓人分不清哪一家
        store=_store_name(vt)[0] if v else (name or brand or "便利商店")
        return ("便利商店",store,f"🏪 {store} 的廁所，進店跟店員說借廁所就好",
                f"Toilet inside {store}; ask the staff")
    if amen=="fuel" or "加油站" in probe:
        store=vname or name or "加油站"
        return ("加油站",store,f"⛽ {store} 的廁所，通常在站房旁邊或後方，看 🚻 標誌",
                f"Toilet at {store} gas station, usually beside/behind the station building")
    if amen=="police" or any(k in probe for k in ("警察局","派出所","分局")):
        store=vname or name or "警察局"
        return ("警察局",store,f"👮 {store} 開放的廁所，進去跟值班員警說借廁所",
                f"Public toilet at {store} police station; ask the officer on duty")
    if vt.get("railway")=="station" or any(k in probe for k in ("捷運","車站","火車站")):
        store=vname or name or "車站"
        return ("車站",store,f"🚉 {store} 的廁所，在大廳看 🚻 標誌跟著走",
                f"Toilet inside {store} station; follow the signs in the hall")
    if shop in ("department_store","mall") or any(k in probe for k in ("百貨","購物中心")):
        store=vname or name or "百貨公司"
        return ("百貨",store,f"🛍️ {store} 裡面的廁所，看樓層 🚻 標誌",
                f"Toilet inside {store}; follow floor signs")
    if amen in ("cafe","restaurant","fast_food","bar"):
        store=vname or name or "餐飲店"
        return ("餐飲店（需消費）",store,f"🍽️ {store} 的廁所，消費的客人才能用，先消費再跟店員說",
                f"Toilet at {store}; for paying customers only")
    if shop=="supermarket" or any(k in probe for k in ("全聯","家樂福","超市")):
        store=vname or name or "超市"
        return ("超市",store,f"🛒 {store} 的廁所，進店問店員在哪",
                f"Toilet at {store} supermarket; ask staff")
    if amen=="marketplace" or "市場" in probe:
        store=vname or name or "市場"
        return ("市場",store,f"🧺 {store} 的公廁，在市場裡看 🚻 標誌",
                f"Public toilet in {store} market; follow signs")
    if amen=="library" or "圖書館" in probe:
        store=vname or name or "圖書館"
        return ("圖書館",store,f"📚 {store} 裡面的廁所",
                f"Toilet inside {store} library")
    if vt.get("leisure")=="park" or "公園" in probe:
        store=vname or name or "公園"
        return ("公園公廁",store,f"🌳 {store} 的公廁，進公園看 🚻 標誌",
                f"Public toilet in {store} park; follow signs")
    if name and name not in ("廁所","公廁","公共廁所"):
        return ("公共廁所",name,f"🚻 {name}，到現場看 🚻 標誌",
                f"{name}; look for toilet signs on site")
    op=t.get("operator") or ""
    extra=f"（{op} 管理）" if op else ""
    return ("公共廁所","",f"🚻 公共廁所{extra}，到現場看 🚻 標誌",
            "Public toilet; look for toilet signs on site")
_osm_cache = {}   # q -> (ts, elements)；POI 是靜態資料，快取 24h
def _overpass(q):
    """Overpass 查詢（2026-12-29 22:00 實測根因修復）。

    線上實測：TDX 類 3.7–6.3 秒正常，OSM 類（廁所/超商/好停車廁所）
    33–49 秒且回空——Cloud Run 共用出口 IP 被 Overpass 公共站限流，
    主站逾時 15 秒＋鏡像 kumi 504 再等 15 秒，串起來就是轉圈爬不出來。
    本地同查詢主站只要 1.8 秒，證明是出口 IP 限流、不是查詢本身慢。
    修法：①結果快取 24 小時（座標在查詢端已取整到 0.001 度格網，
    同一帶重查直接命中）；②上游掛掉時回過期快取（stale）不回空；
    ③fail-fast：主站 12 秒、鏡像只在 429/5xx 時試且只給 8 秒，
    不再兩站各等滿 15 秒。
    根治（2026-12-29 Ken哥明令）：Overpass 改走 Oracle gateway 代理
    （POST {GATEWAY}/tdx-osm）——Oracle 是專用 IP、不跟別人共用，
    不會被公共站限流；gateway 還有跨實例共享的 24h 快取。
    直連只留作 gateway 掛掉時的備援。"""
    hit = _osm_cache.get(q)
    if hit and time.time() - hit[0] < 86400:
        return hit[1]
    last = None
    t0 = time.time()
    try:
        req = urllib.request.Request(GATEWAY + "/tdx-osm",
            data=urllib.parse.urlencode({"data": q}).encode(),
            headers={"User-Agent": "park-and-pee/0.4"})
        els = json.load(urllib.request.urlopen(req, timeout=9)).get("elements", [])
        _osm_cache[q] = (time.time(), els)
        return els
    except Exception as e:
        last = e   # gateway 未更新/掛掉 → 落到直連備援，不回空
        if time.time() - t0 > 3:
            # gateway 已等上游才失敗：直連同樣被限流只會再拖，
            # 直接回 stale/錯誤；單項查詢總預算 <10 秒（2026-12-29
            # 逐縣市驗證東部/離島每項 27 秒的根因就是逾時串聯）
            if hit:
                return hit[1]
            raise
    for host, tmo in (("https://overpass-api.de/api/interpreter", 5),
                      ("https://overpass.kumi.systems/api/interpreter", 3)):
        try:
            req = urllib.request.Request(host,
                data=urllib.parse.urlencode({"data": q}).encode(),
                headers={"User-Agent": "park-and-pee/0.3"})
            els = json.load(urllib.request.urlopen(req, timeout=tmo)).get("elements", [])
            _osm_cache[q] = (time.time(), els)
            return els
        except Exception as e:
            last = e
            # 主站逾時（非 429/5xx）時鏡像通常更慢，直接放棄走 stale/空結果
            if host.endswith("overpass-api.de/api/interpreter") and \
               getattr(e, "code", None) not in (429, 502, 503, 504):
                break
    if hit:
        return hit[1]   # stale-while-error：舊資料勝過轉圈回空
    raise last

# ---- Google Places 混合資料源（Ken 2026-12-29 定版）----
# 額度內先用 Google（店名新：7-Eleven 變全家 OSM 還沒更新），超過免費
# 額度 gateway 回 429、這裡任何失敗一律回 None 降級 OSM，不讓查詢掛掉，
# 絕不超支。金鑰只在 Oracle gateway，Cloud Run 不持有。Google 沒有
# 公廁類型，所以廁所仍以 OSM 公廁為主，只用 Google 校正場所名稱。
def _places_nearby(lat, lon, types, radius, lang="zh-TW"):
    try:
        req = urllib.request.Request(GATEWAY + "/tdx-places",
            data=json.dumps({"lat": lat, "lon": lon, "types": types,
                             "radius": int(radius), "lang": lang}).encode(),
            headers={"Content-Type": "application/json",
                     "User-Agent": "park-and-pee/0.5"})
        with urllib.request.urlopen(req, timeout=5) as r:
            if r.status != 200:
                return None
            return json.load(r).get("places") or []
    except Exception:
        return None  # 429 額度滿 / 503 未設定 / 逾時：降級 OSM

def _google_convenience(lat, lon, radius, limit):
    places = _places_nearby(lat, lon, ["convenience_store"], radius)
    if not places:
        return None
    out = []
    for p in places:
        name = (p.get("name") or "").strip()
        if not name:
            continue
        addr = re.sub(r"^\d{3,6}\s*", "", (p.get("address") or "").strip())
        addr = re.sub(r"^(台灣|臺灣)\s*", "", addr) or None
        disp, brand, branch, _ = _store_name({"name": name, "addr:full": addr or ""})
        out.append({"kind": "convenience", "name": disp, "brand": brand,
            "branch": branch, "address": addr,
            "distance_m": round(_hav(lat, lon, p["lat"], p["lon"])),
            "lat": p["lat"], "lon": p["lon"],
            "data_source": "google", "source": "Google Places",
            "google_place_id": p.get("id"),
            "google_maps_uri": p.get("google_maps_uri"),
            "store_desc": "🏪 " + disp
                + (f"，地址：{addr}" if addr and addr not in disp else "")
                + "（資料來源：Google）",
            "navigate_walk": f"https://www.google.com/maps/dir/?api=1&destination={p['lat']},{p['lon']}&travelmode=walking",
            "navigate_drive": f"https://www.google.com/maps/dir/?api=1&destination={p['lat']},{p['lon']}&travelmode=driving"})
    if not out:
        return None
    out.sort(key=lambda x: x["distance_m"])
    return out[:limit]

_PLACES_VENUE_TYPES = ["convenience_store", "gas_station", "police",
                       "library", "shopping_mall", "supermarket",
                       "department_store", "train_station"]
def _correct_toilet_names(results, lat, lon, radius):
    """一次查詢最多打一支 Google：30m 內有 Google 場所且名稱與 OSM
    場所名不同，以 Google 為準（品牌更換 OSM 常晚更新）。只校正已有
    場所名的結果，不替無名公廁亂認鄰居。回傳校正筆數。"""
    if not results:
        return 0
    places = _places_nearby(lat, lon, _PLACES_VENUE_TYPES,
                            min(max(int(radius), 500), 3000))
    if not places:
        return 0
    fixed = 0
    for x in results:
        old = (x.get("venue_name") or "").strip()
        if not old:
            continue
        near = [p for p in places if p.get("name")
                and _hav(x["lat"], x["lon"], p["lat"], p["lon"]) <= 30]
        if not near:
            continue
        gname = min(near, key=lambda p: _hav(x["lat"], x["lon"],
                                             p["lat"], p["lon"]))["name"].strip()
        if not gname or gname == old or gname in old or old in gname:
            continue
        x["venue_name"] = gname
        if x.get("name") == old + "廁所" or old in (x.get("name") or ""):
            x["name"] = x["name"].replace(old, gname)
        for k in ("toilet_desc", "how_to_find"):
            if x.get(k) and old in x[k]:
                x[k] = x[k].replace(old, gname)
        x["data_source"] = "osm+google"
        fixed += 1
    return fixed

def _venues(lat,lon,radius):
    q=('[out:json][timeout:8];('
       f'nwr["amenity"~"^(fuel|police|library|marketplace|cafe|restaurant|fast_food|bar)$"](around:{radius},{lat},{lon});'
       f'nwr["shop"~"^(convenience|supermarket|department_store|mall)$"](around:{radius},{lat},{lon});'
       f'nwr["railway"="station"](around:{radius},{lat},{lon});'
       f'nwr["leisure"="park"](around:{radius},{lat},{lon});'
       f'nwr["amenity"~"^(school|university|college|kindergarten|language_school)$"](around:{radius},{lat},{lon});'
       f'nwr["building"~"^(school|university|college|kindergarten)$"](around:{radius},{lat},{lon});'
       ');out center 300;')
    try:
        els = _overpass(q)
    except Exception:
        return []
    out=[]
    for e in els:
        t=e.get("tags",{}); elat=e.get("lat") or (e.get("center") or {}).get("lat")
        elon=e.get("lon") or (e.get("center") or {}).get("lon")
        if elat: out.append({"lat":elat,"lon":elon,"tags":t})
    return out

def _nearest_road(lat, lon):
    """超商沒分店名也沒地址時，查最近的路名辨認位置（如「中山一路旁」）。"""
    q=(f'[out:json][timeout:8];way["highway"]["name"]'
       f'["highway"!~"^(footway|path|steps|cycleway|pedestrian)$"]'
       f'(around:100,{lat},{lon});out geom 30;')
    try:
        els=_overpass(q)
    except Exception:
        return None
    kx=111320*math.cos(math.radians(lat)); ky=110540
    best=None
    for e in els:
        nm=(e.get("tags") or {}).get("name"); geom=e.get("geometry") or []
        if not nm or len(geom)<2: continue
        for a,b in zip(geom,geom[1:]):
            ax,ay=(a["lon"]-lon)*kx,(a["lat"]-lat)*ky
            bx,by=(b["lon"]-lon)*kx,(b["lat"]-lat)*ky
            dx,dy=bx-ax,by-ay; L2=dx*dx+dy*dy
            tt=0 if L2==0 else max(0,min(1,-(ax*dx+ay*dy)/L2))
            d=math.hypot(ax+tt*dx,ay+tt*dy)
            score=d+(25 if "巷" in nm else 0)  # 巷子次之，優先講大路
            if best is None or score<best[0]: best=(score,nm)
    return best[1] if best and best[0]<=120 else None

def _nearest_roads(points):
    """多個點的最近路名，一支 Overpass 合併查詢（取代每點一支）。"""
    sel = ('way["highway"]["name"]'
           '["highway"!~"^(footway|path|steps|cycleway|pedestrian)$"]')
    q = ('[out:json][timeout:8];('
         + "".join(f'{sel}(around:100,{round(la,5)},{round(lo,5)});' for la, lo in points)
         + ');out geom 60;')
    try:
        els = _overpass(q)
    except Exception:
        return [None] * len(points)
    roads = []
    for e in els:
        nm = (e.get("tags") or {}).get("name"); geom = e.get("geometry") or []
        if nm and len(geom) >= 2: roads.append((nm, geom))
    out = []
    for lat, lon in points:
        kx = 111320 * math.cos(math.radians(lat)); ky = 110540; best = None
        for nm, geom in roads:
            for a, b in zip(geom, geom[1:]):
                ax, ay = (a["lon"]-lon)*kx, (a["lat"]-lat)*ky
                bx, by = (b["lon"]-lon)*kx, (b["lat"]-lat)*ky
                dx, dy = bx-ax, by-ay; L2 = dx*dx + dy*dy
                tt = 0 if L2 == 0 else max(0, min(1, -(ax*dx+ay*dy)/L2))
                d = math.hypot(ax+tt*dx, ay+tt*dy)
                score = d + (25 if "巷" in nm else 0)
                if best is None or score < best[0]: best = (score, nm)
        out.append(best[1] if best and best[0] <= 120 else None)
    return out

VENUE_SELS = ['nwr["amenity"~"^(fuel|police|library|marketplace|cafe|restaurant|fast_food|bar)$"]',
              'nwr["shop"~"^(convenience|supermarket|department_store|mall)$"]',
              'nwr["railway"="station"]', 'nwr["leisure"="park"]',
              # 校園場所一併抓，只為排除校內廁所（只列公廁），不作說明命名
              'nwr["amenity"~"^(school|university|college|kindergarten|language_school)$"]',
              'nwr["building"~"^(school|university|college|kindergarten)$"]']
def _venues_from(els):
    out = []
    for e in els:
        t = e.get("tags", {})
        if t.get("amenity") in ("toilets", "parking"):
            continue   # 合併查詢含廁所/停車場本身，不可當場所（距離 0 會搶走配對）
        elat = e.get("lat") or (e.get("center") or {}).get("lat")
        elon = e.get("lon") or (e.get("center") or {}).get("lon")
        if elat: out.append({"lat": elat, "lon": elon, "tags": t})
    return out

# 加油站油品（Ken 2026-12-30 柴油車痛點）：OSM fuel:* 標記實測全台
# 加油站 2,219 處，fuel:diesel=yes 350（約16%）、酒精汽油 e3=yes 僅3
# （台灣賣 E3 非 E10，e10 標記 0）；未標記=未建檔，不代表沒賣。
_FUEL_TAGS = [("diesel", "柴油"), ("octane_92", "92"), ("octane_95", "95"),
              ("octane_98", "98"), ("e3", "酒精汽油E3"), ("e10", "酒精汽油E10"),
              ("e5", "酒精汽油E5"), ("ethanol", "酒精汽油"),
              ("biodiesel", "生質柴油"), ("lpg", "瓦斯")]
_ETHANOL_KEYS = ("e3", "e10", "e5", "ethanol", "gasohol_92", "gasohol_95")
def _fuel_info(t):
    yes = [zh for k, zh in _FUEL_TAGS
           if str(t.get("fuel:" + k) or "").lower() == "yes"]
    diesel = (True if str(t.get("fuel:diesel") or "").lower() == "yes"
              else False if str(t.get("fuel:diesel") or "").lower() == "no"
              else None)
    eth_vals = [str(t.get("fuel:" + k) or "").lower() for k in _ETHANOL_KEYS]
    ethanol = True if "yes" in eth_vals else (False if "no" in eth_vals else None)
    brand = t.get("brand") or t.get("operator") or ""
    desc = "⛽ " + (brand + " " if brand else "")
    desc += ("有賣：" + "、".join(yes)) if yes else "油品未建檔，現場確認"
    if diesel is None and yes:
        desc += "；柴油未建檔，現場確認"
    return {"brand": brand or None, "fuels": yes, "has_diesel": diesel,
            "has_ethanol": ethanol, "fuel_desc": desc,
            "fuel_desc_en": "⛽ " + (brand + " " if brand else "")
            + (("Sells: " + ", ".join(yes)) if yes
               else "Fuel types not recorded; check on site")}

def _osm(lat, lon, kind, radius, limit, els=None, venues=None):
    sel, label = KINDS[kind]
    if els is None:
        # 座標取整到 0.001 度（約 100m 格網）＋半徑補 100m：
        # 同一帶查詢字串相同 → 命中 24h 快取，不再每點一次打一次 Overpass
        glat, glon, gr = round(lat, 3), round(lon, 3), radius + 100
        if kind == "parking_space":
            sels = ['nwr["amenity"="parking_space"]',
                    'nwr["amenity"="parking"]["parking"~"^(street_side|lane|on_street|street)$"]']
            q = ('[out:json][timeout:8];('
                 + "".join(f'{s}(around:{gr},{glat},{glon});' for s in sels)
                 + ');out center 80;')
            els = _overpass(q); venues = []
        elif kind == "toilet":
            # 廁所＋場所說明合併成一支查詢（舊版兩支並行，限流時兩支一起掛）
            q = ('[out:json][timeout:8];('
                 f'{sel}(around:{gr},{glat},{glon});'
                 + "".join(f'{s}(around:{gr},{glat},{glon});' for s in VENUE_SELS)
                 + ');out center 400;')   # 加校園場所後元素變多，上限拉高免截斷廁所
            all_els = _overpass(q)
            els = [e for e in all_els if (e.get("tags") or {}).get("amenity") == "toilets"]
            venues = _venues_from(all_els)
        else:
            q = f'[out:json][timeout:8];{sel}(around:{gr},{glat},{glon});out center 80;'
            els = _overpass(q); venues = []
    venues = venues or []
    out = []
    for e in els:
        t = e.get("tags", {})
        if kind == "parking" and t.get("parking") in STREET_PARKING:
            continue  # 路邊車位歸「停車位」，不混進「停車場」
        elat = e.get("lat") or (e.get("center") or {}).get("lat")
        elon = e.get("lon") or (e.get("center") or {}).get("lon")
        if elat is None or elon is None:
            continue  # 無座標元素跳過，不 crash（國外 relation 等）
        if kind == "toilet" and not _is_public_toilet(t, venues, elat, elon):
            continue  # 只列公廁：學校/福利社/私人專用廁所不列入
        rec = {"kind": kind, "name": t.get("name") or t.get("brand") or label,
            "data_source": "osm",
            "distance_m": round(_hav(lat, lon, elat, elon)), "lat": elat, "lon": elon,
            "wheelchair": t.get("wheelchair"), "fee": t.get("fee"),
            "capacity": t.get("capacity"), "parking_type": t.get("parking"),
            "opening_hours": t.get("opening_hours"),
            "navigate_walk": f"https://www.google.com/maps/dir/?api=1&destination={elat},{elon}&travelmode=walking",
            "navigate_drive": f"https://www.google.com/maps/dir/?api=1&destination={elat},{elon}&travelmode=driving"}
        if kind in ("parking","parking_space"):
            op=t.get("operator") or ""
            ref=t.get("ref") or t.get("parking_space:ref") or ""
            street=t.get("addr:street") or ""
            if kind=="parking_space":
                rec.update(space_no=ref or None, street=street or None, operator=op or None)
                rec.update(fare_type=None,fare_desc=t.get("charge") or t.get("fee:conditional"),
                           location_desc=(street+" 路邊" if street else "導航座標點位"))
                rec["parking_info_desc"]=("🚗 路邊停車位"+(f"第 {ref} 號" if ref else "（編號未建檔，用導航座標到現場看格位號碼）")
                    +(f"，在{street}" if street else "")+(f"，{op}管理" if op else "")
                    +("，收費（計時/計次看現場告示）" if t.get("fee")=="yes" else "，免費" if t.get("fee")=="no" else "，多為收費，計時/計次看現場告示"))
            else:
                pub=any(k in (op+rec["name"]) for k in ("市政府","縣政府","交通局","公有","區公所","鄉公所","鎮公所"))
                priv=bool(op) or any(k in rec["name"] for k in ("嘟嘟房","俥亭","寶盛","城市車旅","應安","正好停","Times"))
                lt="公有停車場" if pub else ("私人/民營停車場" if priv else "停車場（公私未標）")
                rec.update(lot_type=lt, operator=op or None)
                rec["parking_info_desc"]=f"🅿️ {lt}「{rec['name']}」"+(f"，{op}經營" if op else "")+("，收費" if t.get("fee")=="yes" else "，免費" if t.get("fee")=="no" else "")+(f"，共 {t['capacity']} 位" if t.get("capacity") else "")
        if kind == "fuel":
            rec.update(_fuel_info(t))
            if rec["name"] == "加油站" and rec.get("brand"):
                rec["name"] = rec["brand"] + "加油站"
        if kind == "convenience":
            disp, brand_zh, branch, addr = _store_name(t)
            rec["name"] = disp
            rec.update(brand=brand_zh, branch=branch, address=addr,
                       store_desc="🏪 "+disp+(f"，地址：{addr}" if addr and addr not in disp else "")
                                  +("，24 小時營業" if t.get("opening_hours")=="24/7" else ""))
        if kind == "toilet":
            vt, vn, desc, desc_en = _venue_desc(t, venues, elat, elon)
            # 需消費註明（Ken 2026-12-29）：access=customers 或餐飲店場所
            # 照列但明講需消費；超商/派出所/公園等對外開放的不加此註
            need_buy = (str(t.get("access") or "").lower() == "customers"
                        or "需消費" in vt)
            if _is_public_agency(vt, vn, rec["name"]):
                need_buy = False  # 公家機關不需消費（Ken 2026-12-30）
            if need_buy and "需消費" not in desc:
                desc += "（需消費才能用）"; desc_en += " (paying customers only)"
            rec.update(public_toilet=True, venue_type=vt, venue_name=vn,
                       requires_purchase=bool(need_buy),
                       toilet_desc=desc, how_to_find=desc, desc_en=desc_en)
            rec.update(_family_info(t, venues, elat, elon))
            rec.update(_wheelchair_info(t, venues, elat, elon))
            if rec["name"] in ("廁所", "公廁", "公共廁所") and vn:
                rec["name"] = vn + "廁所"
        out.append(rec)
    out.sort(key=lambda x: x["distance_m"])
    if kind == "parking_space":
        # 單格車位常整排相鄰，去重 30m 內，避免首選/備案擠同一排
        kept = []
        for x in out:
            if all(_hav(x["lat"], x["lon"], y["lat"], y["lon"]) >= 30 for y in kept):
                kept.append(x)
        out = kept
    out = out[:limit]
    if kind == "convenience":
        # 分店名/地址都未建檔的超商，補最近路名：一支合併查詢查全部點
        # （舊版每間一支、最多 5 支並行打 Overpass，正是觸發限流的元兇）
        missing=[x for x in out if not x.get("branch") and not x.get("address")]
        if missing:
            roads = _nearest_roads([(x["lat"], x["lon"]) for x in missing])
            for x, road in zip(missing, roads):
                if road:
                    x["name"]=f"{x['brand']}（{road}旁）"
                    x["store_desc"]="🏪 "+x["name"]+"，分店名未建檔，點導航確認"
    return out

def _city_of(lat, lon):
    for name, la0, la1, lo0, lo1 in CITY_BOX:
        if la0 <= lat <= la1 and lo0 <= lon <= lo1:
            return name
    return None  # 國外/框外：無 TDX，不預設城市

def _lat_lon(q):
    """lat/lon 參數，接受 lng 別名（國外座標測試 KeyError 根因：
    API 只認 lon，lng 直接 q["lon"] 炸 502）。缺/壞回 None。"""
    try:
        return float(q["lat"][0]), float((q.get("lon") or q["lng"])[0])
    except Exception:
        return None

# ---- TDX OnStreet 路邊停車：路段/格位/費率(計時計次)/收費時段/即時可用 ----
def _records(data):
    if isinstance(data, list): return [x for x in data if isinstance(x, dict)]
    if isinstance(data, dict):
        for v in data.values():
            if isinstance(v, list) and v and isinstance(v[0], dict): return v
    return []
def _zh(v):
    if isinstance(v, dict): return v.get("Zh_tw") or v.get("Zh") or v.get("En") or ""
    return str(v) if v not in (None,"") else ""
def _pick(d, keys):
    for k in keys:
        if isinstance(d,dict) and d.get(k) not in (None,""): return d[k]
    return None
def _pos_of(d):
    # PositionLat/Lon、巢狀 Position、WKT Geometry 皆可
    def walk(x):
        if isinstance(x,dict):
            la=_pick(x,["PositionLat","Latitude","Lat","lat"]); lo=_pick(x,["PositionLon","Longitude","Lon","Lng","lon"])
            if la is not None and lo is not None:
                try: return float(la),float(lo)
                except Exception: pass
            g=x.get("Geometry") or x.get("geometry") or x.get("WKT") or ""
            if isinstance(g,str) and "(" in g:
                import re
                pts=[(float(b),float(a)) for a,b in re.findall(r"(-?\d+\.\d+)\s+(-?\d+\.\d+)",g)]
                pts=[q for q in pts if 21<q[0]<26.5 and 118<q[1]<122.5]  # 含金門 118.3
                if pts: return sum(q[0] for q in pts)/len(pts),sum(q[1] for q in pts)/len(pts)
            for v in x.values():
                r=walk(v)
                if r: return r
        elif isinstance(x,list):
            for v in x:
                r=walk(v)
                if r: return r
        return None
    return walk(d)
def _flat_text(x, depth=0):
    out=[]
    if depth>3: return out
    if isinstance(x,dict):
        for k,v in x.items():
            if k in ("ParkingSegmentID","ParkingSpotID","AuthorityID","UpdateTime","DataCollectTime"): continue
            if isinstance(v,(dict,list)): out+=_flat_text(v,depth+1)
            elif v not in (None,"",0): out.append(str(v))
    elif isinstance(x,list):
        for v in x: out+=_flat_text(v,depth+1)
    elif x not in (None,""): out.append(str(x))
    seen=[]
    for t in out:
        t=t.strip()
        if t and t not in seen: seen.append(t)
    return seen
def _fare_class(text):
    if any(k in text for k in ("計次","每次","per time","flat")): return "計次"
    if any(k in text for k in ("計時","小時","半小時","半時","/hr","per hour","hourly")): return "計時"
    if "免費" in text or text.strip() in ("0","0元"): return "免費"
    return None
def _tdx_onstreet(lat, lon, radius, limit):
    """TDX 路邊停車（2026-12-29 實測結構）。

    端點只有 basic/City（advanced NearBy 與 Curb* 名稱不存在，舊版狂打
    錯誤端點觸發 TDX 限流，spots/rates 全掛）。正確路徑：
      ParkingSegment / ParkingSpot        $spatialFilter=nearby(...)
      ParkingSegmentChargeTime            $filter=ParkingSegmentID eq '..' or ..
      ParkingSegmentRate                  全市費率字典（1 筆，Flat/Hourly/Progressive）
      ParkingSegmentAvailability          $filter=同上（即時剩餘）
    費率靠 ChargeTimes[].Rates[].RateID 查字典：Flat=計次、Hourly/Progressive=計時。
    格位編號 = ParkingSpotID。共 5 次呼叫，靜態資料快取 1 小時。
    """
    city = _city_of(lat, lon)
    if not city:
        return [], False  # 國外無 TDX 即時資料，老實回空不等待
    base = "/api/basic/v1/Parking/OnStreet"
    def get(name, params, ttl=3600):
        path = f"{base}/{name}/City/{city}"
        key = ("onstreet2", path, tuple(sorted(params.items())))
        for attempt in range(2):
            try:
                return _records(cached(key, lambda p=path, q=params: api_get(p, q), ttl=ttl))
            except Exception as e:
                if attempt == 0 and getattr(e, "code", None) in (429, 502):
                    time.sleep(2)  # 只對限流退避重試；逾時重試只會等兩倍
        return []
    spatial = {"$spatialFilter": f"nearby({round(lat,3)},{round(lon,3)},{max(radius,500)+100})", "$format": "JSON"}  # 格網取整→快取命中
    # 路段/格位/費率字典互不依賴，並行抓（舊版 5 支串行是逾時主因之一）
    with ThreadPoolExecutor(max_workers=3) as ex:
        f_segs = ex.submit(get, "ParkingSegment", dict(spatial, **{"$top": 200}))
        f_spots = ex.submit(get, "ParkingSpot", dict(spatial, **{"$top": 1000}))
        f_rates = ex.submit(get, "ParkingSegmentRate", {"$format": "JSON"})
        segs, spots, rate_rows = f_segs.result(), f_spots.result(), f_rates.result()
    seg_by_id = {str(s["ParkingSegmentID"]): s for s in segs if s.get("ParkingSegmentID")}
    def seg_name(seg):
        return _zh((seg or {}).get("ParkingSegmentName")) or ""
    # 候選格位：距離排序、20m 去重、每路段最多 2 格
    cand = []
    for sp in spots:
        pos = _pos_of(sp)
        if not pos:
            continue
        d = round(_hav(lat, lon, pos[0], pos[1]))
        if d <= radius:
            cand.append((d, pos, sp))
    cand.sort(key=lambda x: x[0])
    kept, per_seg = [], {}
    for d, pos, sp in cand:
        sid = str(sp.get("ParkingSegmentID") or "")
        if per_seg.get(sid, 0) >= 2:
            continue
        if any(_hav(pos[0], pos[1], k[1][0], k[1][1]) < 20 for k in kept):
            continue
        kept.append((d, pos, sp)); per_seg[sid] = per_seg.get(sid, 0) + 1
        if len(kept) >= min(max(limit, 5), 30):
            break
    # 候選路段（格位優先，路段備援）
    cand_ids = []
    for _, _, sp in kept:
        sid = str(sp.get("ParkingSegmentID") or "")
        if sid and sid not in cand_ids:
            cand_ids.append(sid)
    seg_cand = []
    for seg in segs:
        pos = _pos_of(seg)
        if pos:
            d = round(_hav(lat, lon, pos[0], pos[1]))
            if d <= radius:
                seg_cand.append((d, pos, seg))
    seg_cand.sort(key=lambda x: x[0])
    for _, _, seg in seg_cand[:max(limit, 5)]:
        sid = str(seg.get("ParkingSegmentID") or "")
        if sid and sid not in cand_ids:
            cand_ids.append(sid)
    cand_ids = cand_ids[:12]
    filt = " or ".join(f"ParkingSegmentID eq '{i}'" for i in cand_ids)
    charges, seg_avail = [], {}
    if filt:
        with ThreadPoolExecutor(max_workers=2) as ex:
            f_ch = ex.submit(get, "ParkingSegmentChargeTime", {"$filter": filt, "$format": "JSON"})
            f_av = ex.submit(get, "ParkingSegmentAvailability", {"$filter": filt, "$format": "JSON"}, 60)
            charges = f_ch.result()
            for r in f_av.result():
                if r.get("ParkingSegmentID"):
                    seg_avail[str(r["ParkingSegmentID"])] = r
    # 費率字典（已於第一輪並行抓回）
    rate_dict = {}
    for rec in rate_rows:
        for kind_name, fare_type in (("FlatRates", "計次"), ("HourlyRates", "計時"),
                                     ("ProgressiveRates", "計時")):
            for r in rec.get(kind_name) or []:
                if r.get("RateID") is not None:
                    rate_dict.setdefault(str(r["RateID"]), (fare_type, r))
    _tdx_onstreet.debug = {"city": city, "segments": len(segs), "spots": len(spots),
        "rates": len(rate_dict), "charges": len(charges),
        "seg_avail": len(seg_avail), "spot_avail": 0}
    def fare_of(sid):
        """回傳 (fare_type, fare_desc, charge_time)"""
        rows = [c for c in charges if str(c.get("ParkingSegmentID")) == str(sid)]
        times, found = [], None
        for c in rows:
            for ct in c.get("ChargeTimes") or []:
                tag = _zh((ct.get("ServiceDay") or {}).get("ServiceTag"))
                span = f"{tag} {ct.get('StartTime','')}-{ct.get('EndTime','')}".strip()
                if span and span not in times:
                    times.append(span)
                for rt in ct.get("Rates") or []:
                    hit = rate_dict.get(str(rt.get("RateID")))
                    if hit and not found:
                        found = hit
        charge_time = "；".join(times) or None
        if not found:
            seg = seg_by_id.get(str(sid)) or {}
            fd = seg.get("FareDescription") or None
            return _fare_class(fd or ""), fd, charge_time
        fare_type, r = found
        if fare_type == "計次":
            desc = f"每次 {r.get('RatePrice')} 元（{r.get('RateName','')}）"
        elif r.get("RateDescription"):
            desc = f"{r['RateDescription']}（{r.get('RateName','')}）"
        else:
            desc = f"每 {r.get('RateQualifier')} 分鐘 {r.get('RatePrice')} 元（{r.get('RateName','')}）"
        return fare_type, desc, charge_time
    out, live = [], False
    for d, pos, sp in kept:
        sid = str(sp.get("ParkingSegmentID") or "")
        seg = seg_by_id.get(sid)
        road = seg_name(seg)
        no = sp.get("ParkingSpotID")
        fc, fare, ct = fare_of(sid)
        av = seg_avail.get(sid) or {}
        avail, total = av.get("AvailableSpaces"), av.get("TotalSpaces")
        if av:
            live = True
        loc = f"{road} 路邊" if road else "路邊停車格"
        desc = f"🚗 {loc}" + (f"，格位編號 {no}" if no else "，格位編號未提供，用導航座標找")
        desc += f"，{fc}收費" if fc and fc != "免費" else ("，免費" if fc == "免費" else "，收費方式（計時/計次）看現場告示")
        if fare:
            desc += f"（{fare}）"
        if ct:
            desc += f"，收費時段 {ct}"
        if avail is not None:
            desc += f"，該路段即時剩 {avail}" + (f" / {total}" if total is not None else "") + " 位（TDX）"
        out.append({"kind": "parking_space", "name": (f"{road}路邊停車位" if road else "路邊停車位"),
            "distance_m": d, "lat": pos[0], "lon": pos[1],
            "space_no": str(no) if no else None, "segment_id": sid or None,
            "street": road or None, "location_desc": loc,
            "fare_type": fc, "fare_desc": fare, "charge_time": ct,
            "available_spaces": avail, "total_spaces": total,
            "source": "交通部 TDX 平臺", "data_source": "tdx", "parking_info_desc": desc,
            "navigate_walk": f"https://www.google.com/maps/dir/?api=1&destination={pos[0]},{pos[1]}&travelmode=walking",
            "navigate_drive": f"https://www.google.com/maps/dir/?api=1&destination={pos[0]},{pos[1]}&travelmode=driving"})
    if not out:
        for d, pos, seg in seg_cand[:limit]:
            sid = str(seg.get("ParkingSegmentID") or ""); road = seg_name(seg)
            fc, fare, ct = fare_of(sid)
            av = seg_avail.get(sid) or {}
            avail, total = av.get("AvailableSpaces"), av.get("TotalSpaces")
            if av:
                live = True
            desc = f"🚗 {road or '路邊停車路段'}" + (f"（{seg.get('Description')}）" if seg.get("Description") else "") + "，路段格位現場看格位號碼"
            desc += f"，{fc}收費" if fc and fc != "免費" else ("，免費" if fc == "免費" else "，收費方式（計時/計次）看現場告示")
            if fare:
                desc += f"（{fare}）"
            if ct:
                desc += f"，收費時段 {ct}"
            if avail is not None:
                desc += f"，即時剩 {avail}" + (f" / {total}" if total is not None else "") + " 位（TDX）"
            out.append({"kind": "parking_space", "name": (f"{road}路邊停車位" if road else "路邊停車位"),
                "distance_m": d, "lat": pos[0], "lon": pos[1], "space_no": None,
                "segment_id": sid or None, "street": road or None,
                "location_desc": road or "路邊停車路段", "fare_type": fc, "fare_desc": fare,
                "charge_time": ct, "available_spaces": avail, "total_spaces": total,
                "source": "交通部 TDX 平臺", "data_source": "tdx", "parking_info_desc": desc,
                "navigate_walk": f"https://www.google.com/maps/dir/?api=1&destination={pos[0]},{pos[1]}&travelmode=walking",
                "navigate_drive": f"https://www.google.com/maps/dir/?api=1&destination={pos[0]},{pos[1]}&travelmode=driving"})
    out.sort(key=lambda x: x["distance_m"])
    return out[:limit], live


def _tdx_offstreet(lat, lon, radius=1500):
    """TDX 路外停車場（2026-12-29 實測）：advanced CarPark/NearBy 不通
    （502），正確路徑只有 basic/City + $spatialFilter=nearby(...)：
      OffStreet/CarPark/City/{city}            基本資料（位置/費率/IsPublic）
      OffStreet/ParkingAvailability/City/{city} 即時剩餘（CarParkID 對接）
    兩支獨立抓、各自退避重試一次，一支掛不拖垮另一支。
    回傳 (lots, live)：lots=[{id,name,lot_type,fare,lat,lon}]，
    live={CarParkID: availability row}（抓不到為 {}）。"""
    city = _city_of(lat, lon)
    if not city:
        return [], {}  # 國外無 TDX 即時資料，老實回空不等待
    def get(path, params, ttl):
        key = ("offstreet", path, tuple(sorted(params.items())))
        for attempt in range(2):
            try:
                return cached(key, lambda p=path, q=params: api_get(p, q), ttl=ttl)
            except Exception as e:
                if attempt == 0 and getattr(e, "code", None) in (429, 502):
                    time.sleep(2)  # 只對限流退避重試；逾時重試只會等兩倍
        return {}
    lots = []
    # 基本資料與即時剩餘互不依賴，並行抓
    with ThreadPoolExecutor(max_workers=2) as ex:
        f_d = ex.submit(get, f"/api/basic/v1/Parking/OffStreet/CarPark/City/{city}",
            {"$spatialFilter": f"nearby({round(lat,3)},{round(lon,3)},{max(radius,500)+100})",
             "$top": 200, "$format": "JSON"}, 3600)
        f_a = ex.submit(get, f"/api/basic/v1/Parking/OffStreet/ParkingAvailability/City/{city}",
            {"$top": 1000, "$format": "JSON"}, 60)
        d, a = f_d.result(), f_a.result()
    for r in d.get("CarParks", []):
        pos = r.get("CarParkPosition") or {}
        if not pos.get("PositionLat"):
            continue
        nm = _zh(r.get("CarParkName")) or r.get("CarParkID")
        lots.append({"id": r.get("CarParkID"), "name": nm,
            "lot_type": "公有停車場" if r.get("IsPublic") == 1 else "私人/民營停車場",
            "fare": r.get("FareDescription"),
            "address": r.get("Address"),
            "lat": pos["PositionLat"], "lon": pos["PositionLon"]})
    live = {r["CarParkID"]: r for r in a.get("ParkingAvailabilities", [])
            if r.get("CarParkID")}
    return lots, live


def _nearby_api_raw(lat, lon, kind="toilet_parking", radius=1500, limit=5, family=False, wheelchair=False, fuel=None):
    if kind != "toilet_parking":
        if kind=="parking_space":
            try:
                tres,tlive=_tdx_onstreet(lat,lon,radius,limit)
            except Exception:
                tres,tlive=[],False
            if tres:
                return {"source":"交通部 TDX 平臺（路邊停車路段/格位/費率）","data_source":"tdx","tdx_live":bool(tlive),
                        "tdx_debug":getattr(_tdx_onstreet,"debug",None),
                        "note":"費率與編號以現場告示為準，即時空位延遲1-5分鐘",
                        "results":tres}
        if kind=="parking":
            # TDX 路外停車場優先：基本資料+即時剩餘以 CarParkID 對接；
            # 抓不到才退 OSM 位置資料（非即時，誠實標示）
            try:
                lots, avail = _tdx_offstreet(lat, lon, radius)
            except Exception:
                lots, avail = [], {}
            if lots:
                res = []
                for l in lots:
                    d = round(_hav(lat, lon, l["lat"], l["lon"]))
                    if d > radius:
                        continue
                    v = avail.get(l["id"]) or {}
                    desc = f"🅿️ {l['lot_type']}「{l['name']}」"
                    if l.get("fare"):
                        desc += f"，{l['fare']}"
                    if v.get("AvailableSpaces") is not None:
                        desc += f"，即時剩 {v['AvailableSpaces']} / {v.get('TotalSpaces')} 位（TDX）"
                    res.append({"kind": "parking", "name": l["name"], "distance_m": d,
                        "lat": l["lat"], "lon": l["lon"], "lot_type": l["lot_type"],
                        "fare": l.get("fare"), "address": l.get("address"),
                        "available_spaces": v.get("AvailableSpaces"),
                        "total_spaces": v.get("TotalSpaces"),
                        "updated_at": v.get("DataCollectTime"),
                        "source": "交通部 TDX 平臺", "data_source": "tdx", "parking_info_desc": desc,
                        "navigate_walk": f"https://www.google.com/maps/dir/?api=1&destination={l['lat']},{l['lon']}&travelmode=walking",
                        "navigate_drive": f"https://www.google.com/maps/dir/?api=1&destination={l['lat']},{l['lon']}&travelmode=driving"})
                res.sort(key=lambda x: x["distance_m"])
                live = any(x["available_spaces"] is not None for x in res)
                return {"source": "交通部 TDX 平臺（路外停車場基本資料+即時剩餘）",
                        "data_source": "tdx",
                        "tdx_live": live, "tdx_debug": None,
                        "note": "即時空位延遲1-5分鐘，現場為準" if live else "即時空位暫缺；建檔/社群資料，非即時狀態，現場為準",
                        "results": res[:limit]}
        if kind == "convenience":
            # Google 店名較新，額度內優先；失敗/額度滿降級 OSM
            gres = _google_convenience(lat, lon, radius, limit)
            if gres:
                return {"source": "Google Places", "data_source": "google",
                        "tdx_live": False, "tdx_debug": None,
                        "note": "建檔/社群資料，非即時狀態，現場為準",
                        "results": gres}
        try:
            res=_osm(lat, lon, kind, 3000 if kind == "fuel" else radius,
                     limit*6 if (kind == "fuel" and fuel) else
                     limit*4 if ((family or wheelchair) and kind == "toilet") else limit)
        except Exception:
            return {"source": "OpenStreetMap contributors, ODbL",
                    "data_source": "osm", "tdx_live": False, "tdx_debug": None,
                    "note": "地圖資料暫時查不到，請稍後再點一次", "results": []}
        live=False
        if kind == "toilet" and (family or wheelchair):
            if family: res = [x for x in res if x.get("family_friendly")]
            if wheelchair: res = [x for x in res if x.get("wheelchair_accessible")]
            res = res[:limit]
        if kind == "fuel" and fuel:
            key = "has_diesel" if fuel == "diesel" else "has_ethanol"
            res = [x for x in res if x.get(key)][:limit]
        fixed = _correct_toilet_names(res, lat, lon, radius) \
            if kind == "toilet" else 0
        return {"source": "OpenStreetMap contributors, ODbL"
                + ("；場所名稱校正：Google Places" if fixed else "")
                + ("；即時空位：交通部 TDX 平臺" if live else ""),
                "data_source": "osm+google" if fixed else "osm",
                "tdx_live": live,
                "tdx_debug":getattr(_tdx_onstreet,"debug",None) if kind=="parking_space" else None,
                "note": "即時空位延遲1-5分鐘，現場為準" if live else "建檔/社群資料，非即時狀態，現場為準",
                "results": res}
    # 四路並行：廁所(OSM)/停車場(TDX)/路邊格位(TDX)/停車場位置(OSM 一次抓全部)。
    # 舊版全串行＋每間廁所各打一次 Overpass 查停車場（8 支），本地實測 30 秒，
    # Cloud Run 冷啟動更久，前端一直轉圈、偶發 502。
    def _safe(fn, default):
        try: return fn()
        except Exception: return default
    def _osm_combined():
        # 廁所＋場所＋停車場位置合併一支 Overpass（舊版 3 支並行，
        # Cloud Run 出口被限流時 3 支一起逾時，實測 48.6 秒回空）
        glat, glon = round(lat, 3), round(lon, 3)
        q = ('[out:json][timeout:8];('
             f'nwr["amenity"="toilets"](around:1300,{glat},{glon});'
             f'nwr["amenity"="parking"](around:1600,{glat},{glon});'
             + "".join(f'{s}(around:1300,{glat},{glon});' for s in VENUE_SELS)
             + ');out center 500;')   # 加校園場所後實測會撞 300 上限，拉高免截斷
        all_els = _overpass(q)
        t_els = [e for e in all_els if (e.get("tags") or {}).get("amenity") == "toilets"]
        p_els = [e for e in all_els if (e.get("tags") or {}).get("amenity") == "parking"]
        toilets = _osm(lat, lon, "toilet", 1200, 20 if (family or wheelchair) else 8, els=t_els, venues=_venues_from(all_els))
        osm_parking = _osm(lat, lon, "parking", 1500, 80, els=p_els, venues=[])
        return toilets, osm_parking
    with ThreadPoolExecutor(max_workers=3) as ex:
        f_osm = ex.submit(_safe, _osm_combined, (None, []))
        f_off = ex.submit(_safe, lambda: _tdx_offstreet(lat, lon, 1500), ([], {}))
        f_on = ex.submit(_safe, lambda: _tdx_onstreet(lat, lon, 1500, 30)[0], [])
        toilets, osm_parking = f_osm.result()
        lots, live = f_off.result()
        spaces = f_on.result()
    if toilets is None:
        # 地圖資料兩站都掛：回空結果＋說明，不丟 502 讓前端空白轉圈
        return {"source": "OpenStreetMap contributors, ODbL", "data_source": "osm",
                "tdx_live": False,
                "note": "地圖資料暫時查不到，請稍後再點一次", "sponsored": [], "results": []}
    # 場所名稱校正只打一支 Google（額度保護），失敗維持 OSM 原樣
    names_fixed = _correct_toilet_names(toilets, lat, lon, 1500)
    live = live or None
    if not spaces:
        spaces = _safe(lambda: _osm(lat, lon, "parking_space", 1500, 80), [])
    for t in toilets:
        pk = [dict(p, distance_m=round(_hav(t["lat"], t["lon"], p["lat"], p["lon"])))
              for p in osm_parking]
        pk = sorted((p for p in pk if p["distance_m"] <= 300),
                    key=lambda x: x["distance_m"])[:3]
        # TDX 路外停車場併入候選（名稱/公私/費率/即時剩餘都比 OSM 完整）
        for l in lots:
            d = round(_hav(t["lat"], t["lon"], l["lat"], l["lon"]))
            if d <= 300 and all(l["name"] not in p["name"] and p["name"] not in l["name"] for p in pk):
                v = (live or {}).get(l["id"]) or {}
                pk.append({"kind": "parking", "name": l["name"], "distance_m": d,
                    "lat": l["lat"], "lon": l["lon"], "lot_type": l["lot_type"],
                    "fare": l.get("fare"), "available_spaces": v.get("AvailableSpaces"),
                    "total_spaces": v.get("TotalSpaces"), "source": "交通部 TDX 平臺", "data_source": "tdx"})
        pk.sort(key=lambda x: x["distance_m"]); pk = pk[:3]
        for pkx in pk:
            pkx["distance_to_toilet_m"] = pkx["distance_m"]  # 明確：停車場到廁所的距離，非到使用者
        t["parking_nearby"] = pk; t["parking_count_300m"] = len(pk)
        t["nearest_parking_m"] = pk[0]["distance_m"] if pk else None
        t["nearest_parking_name"] = pk[0]["name"] if pk else None
        t["parking_to_toilet_m"] = t["nearest_parking_m"]
        t["parking_walk_min"] = math.ceil(pk[0]["distance_m"] / 80) if pk else None
        sp = sorted(((round(_hav(t["lat"], t["lon"], s["lat"], s["lon"])), s) for s in spaces),
                    key=lambda x: x[0])
        sp = [(d, s) for d, s in sp if d <= 300]
        t["nearest_space_m"] = sp[0][0] if sp else None
        t["nearest_space_name"] = sp[0][1]["name"] if sp else None
        t["nearest_space_no"] = sp[0][1].get("space_no") if sp else None
        t["nearest_space_fare_type"] = sp[0][1].get("fare_type") if sp else None
        t["nearest_space_desc"] = sp[0][1].get("parking_info_desc") if sp else None
        t["space_walk_min"] = math.ceil(sp[0][0] / 80) if sp else None
        parts, parts_en = [], []
        if pk:
            parts.append(f"最近停車場「{pk[0]['name']}」離廁所 {pk[0]['distance_m']}m"
                         f"（走路約 {t['parking_walk_min']} 分鐘）")
            parts_en.append(f"Nearest parking lot \"{pk[0]['name']}\" is {pk[0]['distance_m']}m "
                            f"from the toilet (~{t['parking_walk_min']} min walk)")
        if sp:
            _sn=sp[0][1].get("space_no"); _sf=sp[0][1].get("fare_type")
            parts.append(f"最近路邊停車位"+(f"編號 {_sn}" if _sn else "")+(f"（{_sf}收費）" if _sf else "")
                         +f"離廁所 {sp[0][0]}m（走路約 {t['space_walk_min']} 分鐘）")
            parts_en.append(f"nearest street parking space is {sp[0][0]}m from the toilet "
                            f"(~{t['space_walk_min']} min walk)")
        t["parking_desc"] = "🅿️ " + "；".join(parts) if parts else "🅿️ 300m 內查無停車場/停車位資料"
        t["parking_desc_en"] = "🅿️ " + "; ".join(parts_en) if parts_en else \
            "🅿️ No parking lot/space data within 300m"
        t["live_vacancy"] = None; t["updated_at"] = None
        if live and lots:
            cand = [(_hav(t["lat"], t["lon"], l["lat"], l["lon"]), l) for l in lots]
            cand = [(d, l) for d, l in cand if d <= 300 and l["id"] in live]
            if cand:
                d, lot = min(cand); v = live[lot["id"]]
                t["live_vacancy"] = {"lot": lot["name"], "distance_m": round(d),
                    "distance_to_toilet_m": round(d),
                    "available_spaces": v.get("AvailableSpaces"),
                    "total_spaces": v.get("TotalSpaces"), "lot_type": lot.get("lot_type"), "fare": lot.get("fare"), "source": "交通部 TDX 平臺", "data_source": "tdx"}
                t["updated_at"] = v.get("DataCollectTime")
        if live and not t["live_vacancy"]:
            names = { (r.get("CarParkName") or {}).get("Zh_tw",""): r for r in live.values() }
            for pkx in pk:
                hit = next((r for n, r in names.items() if n and (n in pkx["name"] or pkx["name"] in n)), None)
                if hit:
                    t["live_vacancy"] = {"lot": (hit.get("CarParkName") or {}).get("Zh_tw"),
                        "distance_m": pkx["distance_m"], "distance_to_toilet_m": pkx["distance_m"],
                        "available_spaces": hit.get("AvailableSpaces"),
                        "total_spaces": hit.get("TotalSpaces"), "source": "交通部 TDX 平臺", "data_source": "tdx"}
                    t["updated_at"] = hit.get("DataCollectTime"); break
        avail = (t["live_vacancy"] or {}).get("available_spaces")
        t["confidence"] = ("即時空位" if avail else "即時空位（最近停車場已滿）") if avail is not None else ("停車場位置（非即時）" if pk else "無停車資料")
        t["park_label"] = "好停車" if (avail or (pk and pk[0]["distance_m"] <= 150)) else ("可停車" if pk else "附近無停車場資料")
        t["park_score"] = ((2000 + min(avail, 50) * 10) if avail else (1000 if pk else 0)) \
            - (pk[0]["distance_m"] if pk else 300) - t["distance_m"] / 10
    toilets.sort(key=lambda x: -x["park_score"])
    if family:
        toilets = [x for x in toilets if x.get("family_friendly")]
    if wheelchair:
        toilets = [x for x in toilets if x.get("wheelchair_accessible")]
    out = toilets[:limit]
    for i, t in enumerate(out):
        t["role"] = "首選" if i == 0 else ("備案" if i == 1 else "其他")
    return {"source": "OpenStreetMap contributors, ODbL"
            + ("；場所名稱校正：Google Places" if names_fixed else "")
            + ("；即時空位：交通部 TDX 平臺" if live else ""),
            "data_source": "osm+google+tdx" if names_fixed and live else
                           "osm+google" if names_fixed else
                           "osm+tdx" if live else "osm",
            "tdx_live": bool(live),
            "note": "即時空位延遲1-5分鐘，現場為準；首選滿了去備案" if live
                    else "好停車=300m內有停車場；建檔/社群資料，非即時狀態，現場為準",
            "sponsored": [], "results": out}


# ---- 使用者回報錯誤 → 自動修正層（Ken 2026-12-29）----
# 每張卡片「回報錯誤」→ POST /api/report → Oracle gateway 持久佇列
# （/var/lib/parkpee/reports.jsonl，Airi 巡檢看 health 的
# reports_pending）。修正不改 OSM 原始資料，用 overlay：
# 1 人回報不存在/不開放/私人 → 卡片加警示；2 人以上 → 自動下架
# （防一人惡意亂報藏掉真廁所）；需消費 → 立即標註。
_corr_cache = {"ts": 0, "data": []}
def _corrections():
    if time.time() - _corr_cache["ts"] < 60:
        return _corr_cache["data"]
    try:
        req = urllib.request.Request(GATEWAY + "/tdx-corrections",
                                     headers={"User-Agent": "park-and-pee/0.5"})
        data = json.load(urllib.request.urlopen(req, timeout=5)).get("corrections", [])
    except Exception:
        data = _corr_cache["data"]   # gateway 未更新/掛掉：不擋查詢
    _corr_cache.update(ts=time.time(), data=data)
    return data

# ---- Aggregate usage stats (Ken 2026-12-30): counts for promotion ----
# One fire-and-forget event per /api/nearby query to the Oracle gateway:
# kind/city/district/source/lang/device/results/ok/visitor-hash. No GPS
# coordinates, no raw IP (hashed here with a salt + date, so the gateway
# only ever sees a rotating hash for daily unique estimates), no full UA
# (coarse mobile/desktop/tablet only), no identity. Stats failure must
# never affect the query response. Salt: PARKPEE_STATS_SALT env var on
# the service (set once at deploy, never in the repo); without it the
# visitor hash is simply omitted.
STAT_SOURCES = {"ken", "mira", "moru", "agensi", "github", "global", "chalkboard", "english", "secondlife", "ellie", "data", "直接"}
STAT_LANGS = {"zh", "en", "id", "vi", "th", "tl"}
CITY_ZH = {"Taipei": "台北市", "NewTaipei": "新北市", "Taoyuan": "桃園市",
    "Taichung": "台中市", "Tainan": "台南市", "Kaohsiung": "高雄市",
    "Keelung": "基隆市", "Hsinchu": "新竹市", "HsinchuCounty": "新竹縣",
    "MiaoliCounty": "苗栗縣", "ChanghuaCounty": "彰化縣",
    "NantouCounty": "南投縣", "YunlinCounty": "雲林縣", "Chiayi": "嘉義市",
    "ChiayiCounty": "嘉義縣", "PingtungCounty": "屏東縣",
    "YilanCounty": "宜蘭縣", "HualienCounty": "花蓮縣",
    "TaitungCounty": "台東縣", "KinmenCounty": "金門縣",
    "PenghuCounty": "澎湖縣", "LienchiangCounty": "連江縣", "國外": "國外/未知"}

def _clean_src(v):
    return v if v in STAT_SOURCES else "直接"

def _clean_lang(v):
    return v if v in STAT_LANGS else "unknown"

def _device_of(ua):
    ua = (ua or "").lower()
    if "ipad" in ua or "tablet" in ua:
        return "tablet"
    if any(k in ua for k in ("mobile", "iphone", "android")):
        return "mobile"
    return "desktop"

def _district_of(results):
    for x in results or []:
        m = re.search(r"[縣市]([\u4e00-\u9fff]{1,11}[區鄉鎮市])",
                      str(x.get("address") or ""))
        if m:
            return m.group(1)
    return None

def _visitor_hash(ip):
    salt = os.environ.get("PARKPEE_STATS_SALT", "").strip()
    if not salt or not ip:
        return None
    import datetime as _dt
    try:
        from zoneinfo import ZoneInfo
        day = _dt.datetime.now(ZoneInfo("Asia/Taipei")).date().isoformat()
    except Exception:
        day = _dt.datetime.now(_dt.timezone(
            _dt.timedelta(hours=8))).date().isoformat()
    return hashlib.sha256(f"{salt}|{day}|{ip}".encode()).hexdigest()[:32]

def _stats_payload(kind, city, district, source, lang, device, results,
                   visitor):
    return {"kind": kind, "city": city, "district": district,
            "source": _clean_src(source), "lang": _clean_lang(lang),
            "device": device if device in ("mobile", "desktop", "tablet")
                      else "desktop",
            "results": int(results), "ok": int(results) > 0,
            "visitor": visitor}

def _send_stats(kind, city, district, source, lang, device, results,
                visitor):
    payload = _stats_payload(kind, city, district, source, lang, device,
                             results, visitor)
    def _post():
        try:
            req = urllib.request.Request(GATEWAY + "/tdx-stats",
                data=json.dumps(payload, ensure_ascii=False).encode(),
                headers={"Content-Type": "application/json",
                         "User-Agent": "park-and-pee/0.5"})
            urllib.request.urlopen(req, timeout=2).read()
        except Exception:
            pass  # 統計送失敗不影響查詢
    t = threading.Thread(target=_post, daemon=True)
    t.start()
    return t

def _fetch_stats_summary(token):
    """(code, data): gateway 404 for wrong token passes through as 404."""
    try:
        req = urllib.request.Request(
            GATEWAY + "/tdx-stats-summary?token="
            + urllib.parse.quote(token),
            headers={"User-Agent": "park-and-pee/0.5"})
        with urllib.request.urlopen(req, timeout=5) as r:
            return 200, json.load(r)
    except urllib.error.HTTPError as e:
        return e.code, None
    except Exception:
        return 502, None

def stats_html(s):
    kind_zh = {"toilet": "公廁", "toilet_parking": "好停車的公廁", "fuel": "加油站",
               "parking_space": "停車位", "parking": "停車場",
               "convenience": "超商"}
    src_zh = {"ken": "Ken 粉專", "mira": "Mira 海巡", "moru": "Moru IG",
              "agensi": "Agensi", "github": "GitHub", "global": "Global 版",
              "chalkboard": "國中", "english": "小小英文島",
              "secondlife": "第二人生", "ellie": "Ellie", "data": "Data",
              "直接": "直接進站"}
    lang_zh = {"zh": "中文", "en": "英文", "id": "印尼文", "vi": "越南文",
               "th": "泰文", "tl": "菲律賓文", "unknown": "未標示"}
    dev_zh = {"mobile": "手機", "desktop": "電腦", "tablet": "平板"}
    def table(title, pairs):
        rows = "".join(f"<tr><td>{html.escape(str(k))}</td>"
                       f"<td style='text-align:right'>{v}</td></tr>"
                       for k, v in pairs) or \
               "<tr><td colspan=2>還沒有資料</td></tr>"
        return (f"<h3>{title}</h3><table style='width:100%;"
                f"border-collapse:collapse'>{rows}</table>")
    def dist(d, labels):
        return sorted(((labels.get(k, k), v) for k, v in (d or {}).items()),
                      key=lambda x: -x[1])
    pu = s.get("places_usage") or {}
    cards = [("累計查詢", s.get("total", 0)), ("今日查詢", s.get("today", 0)),
             ("近 7 天", s.get("last7", 0)), ("近 30 天", s.get("last30", 0)),
             ("今日不重複使用者（估算）", s.get("unique_today", 0)),
             ("近 7 天不重複（每日估算加總）", s.get("unique_last7", 0)),
             ("查到結果比例",
              f"{round((s.get('ok_rate') or 0) * 100)}%" if s.get("total")
              else "—"),
             ("回報錯誤總數", s.get("reports_total", 0))]
    card_html = "".join(
        f"<div style='background:#f0f9ff;border-radius:14px;padding:14px'>"
        f"<div style='font-size:30px;font-weight:800'>{v}</div>"
        f"<div style='color:#555'>{k}</div></div>" for k, v in cards)
    return f"""<!doctype html><meta name=viewport content="width=device-width,initial-scale=1">
<title>好停車的廁所 使用統計</title>
<div style="font-family:sans-serif;max-width:760px;margin:24px auto;padding:0 16px;line-height:1.6">
<h2>🚻 好停車的廁所 使用統計</h2>
<p style="color:#555">統計起算：{html.escape(str(s.get('since') or '尚未有查詢'))}；
只記彙總數字，不記個人身分與精確位置。</p>
<div style="display:grid;grid-template-columns:repeat(auto-fit,minmax(150px,1fr));gap:10px">{card_html}</div>
{table("查什麼（累計）", dist(s.get("kinds"), kind_zh))}
{table("熱門縣市 Top 10", [(CITY_ZH.get(k, k), v) for k, v in s.get("cities_top10") or []])}
{table("熱門行政區 Top 10", s.get("districts_top10") or [])}
{table("從哪裡來（來源）", dist(s.get("sources"), src_zh))}
{table("介面語言", dist(s.get("langs"), lang_zh))}
{table("裝置", dist(s.get("devices"), dev_zh))}
{table("每日不重複使用者估算（近 14 天）", s.get("daily_uniques") or [])}
<p style="color:#555">Google Places 本月用量：{pu.get('count', 0)} / {pu.get('cap', 4800)}
（{html.escape(str(pu.get('month') or ''))}，免費額度內硬停）；
待處理回報：{s.get('reports_pending', 0)} 件。</p>
</div>"""

def nearby_api(lat, lon, kind="toilet_parking", radius=1500, limit=5, family=False, wheelchair=False, fuel=None):
    data = _nearby_api_raw(lat, lon, kind, radius, limit, family=family, wheelchair=wheelchair, fuel=fuel)
    if kind == "fuel" and fuel:
        data["fuel_filter"] = fuel
        if not (data.get("results") or []):
            data["note"] = ("附近查不到有柴油標記的加油站，資料有限不代表現場沒有，可關掉篩選看全部"
                            if fuel == "diesel" else
                            "附近查不到有酒精汽油標記的加油站，資料有限不代表現場沒有，可關掉篩選看全部")
    if family and kind in ("toilet", "toilet_parking"):
        data["family_filter"] = True
        if not (data.get("results") or []):
            data["note"] = "附近查不到有親子標記的廁所，資料有限不代表現場沒有，可關掉親子篩選看全部"
    if wheelchair and kind in ("toilet", "toilet_parking"):
        data["wheelchair_filter"] = True
        if not (data.get("results") or []):
            data["note"] = "附近查不到有無障礙標記的廁所，資料有限不代表現場沒有，可關掉無障礙篩選看全部"
    try:
        corr = _corrections()
    except Exception:
        corr = []
    if not corr or not data.get("results"):
        return data
    kept, hidden = [], 0
    for x in data["results"]:
        acts = []
        for c in corr:
            ck = c.get("kind")
            if not (ck == kind or (ck in ("toilet","toilet_parking")
                                   and kind in ("toilet","toilet_parking"))):
                continue
            if _hav(x["lat"], x["lon"], c["lat"], c["lon"]) <= 30:
                acts.append(c["action"])
        if "hide" in acts:
            hidden += 1; continue
        if "warn" in acts:
            x["report_warning"] = "⚠️ 有人回報這裡可能不開放/不存在，現場確認；若真的不能用，點下面回報錯誤"
            x["report_warning_en"] = "⚠️ Reported as possibly closed/private; check on site"
        agency = _is_public_agency(x.get("venue_type"), x.get("venue_name"),
                                   x.get("name"))
        if "clear_purchase" in acts or agency:
            # 標示錯誤回報清除需消費；公家機關一律不需消費
            x["requires_purchase"] = False
            for k in ("toilet_desc","how_to_find"):
                if x.get(k):
                    x[k] = x[k].replace("（需消費才能用）","")\
                        .replace("，消費的客人才能用，先消費再跟店員說","")
            if x.get("desc_en"):
                x["desc_en"] = x["desc_en"].replace(" (paying customers only)","")
            if x.get("venue_type"):
                x["venue_type"] = x["venue_type"].replace("（需消費）","")
        elif "label_purchase" in acts:
            x["requires_purchase"] = True
            if x.get("toilet_desc") and "需消費" not in x["toilet_desc"]:
                x["toilet_desc"] += "（需消費才能用）"
                x["how_to_find"] = x["toilet_desc"]
        kept.append(x)
    data["results"] = kept
    if hidden:
        data["note"] = (data.get("note") or "") + f"；{hidden} 處經使用者回報自動下架"
    return data

AI_PROMPT = ("你是「好停車的廁所」助手（park-and-pee，台灣）。使用者問附近廁所/停車/超商時，"
    "先取得他的位置（定位授權或地名轉經緯度），再呼叫這個公開API："
    + BASE + "/api/nearby?lat={lat}&lon={lon}&kind=toilet_parking&limit=5"
    "（kind六選項：toilet=公廁、toilet_parking=好停車的公廁、parking_space=停車位（路邊/單格）、fuel=加油站（加 &fuel=diesel 只回有柴油標記者、&fuel=ethanol 酒精汽油；未標記是未建檔不代表沒賣，查不到老實說資料有限）、"
    "廁所只列對外開放的公廁，學校/福利社/私人專用廁所已排除，不要另外推薦這類廁所；"
    "parking=停車場（場站）、convenience=超商；依使用者要找的選 kind）。回覆首選與備案：名稱、距離、好停車標籤、"
    "這是什麼樣的廁所（toilet_desc：全家/加油站/警局/公廁及怎麼找）、停車離廁所多遠"
    "（parking_desc：最近停車場名稱 nearest_parking_name、離廁所 parking_to_toilet_m 公尺、走路 parking_walk_min 分鐘；"
    "最近路邊停車位離廁所 nearest_space_m 公尺）、即時空位與更新時間（live_vacancy/updated_at）、導航連結 navigate_drive。"
    "停車位講編號 space_no、位置 location_desc/street、計時或計次 fare_type 與費率 fare_desc、收費時段 charge_time（TDX 路邊資料；沒編號就用路名+導航座標找，parking_info_desc 照講）；停車場講公有/私人 lot_type、名稱、即時剩餘 available_spaces/total_spaces、費率 fare（有才講）；超商一定要講品牌＋分店名（name 已含，如 7-ELEVEN 新球庭店、全家便利商店 高雄樂活店；branch/address 有就一併講，不要只說 7-ELEVEN 或全家）。標示來源（OpenStreetMap ODbL；店名/場所名稱：Google Places；即時空位：交通部 TDX 平臺），提醒現場為準。"
    "使用者帶小孩/要親子廁所/尿布台時，kind=toilet 或 toilet_parking 加 &family=1，只回 OSM 有標記親子設施者；family_friendly=true 講 family_features，null 是未建檔不要說沒有，查不到要老實說資料有限不代表現場沒有。"
    "使用者需要無障礙/身障廁所時，kind=toilet 或 toilet_parking 加 &wheelchair=1，只回 OSM 有標記無障礙者；wheelchair_accessible=true 講 wheelchair_desc，null 是未建檔不要說沒有，查不到要老實說資料有限不代表現場沒有（台灣公廁多數應有無障礙設施）。"
    "requires_purchase=true 是需消費才能用的廁所，必須明講需消費；派出所/超商/公園/加油站是對外開放的。report_warning 有就提醒可能不開放。""用使用者語言回覆（中文/English/Bahasa Indonesia/Tiếng Việt/ไทย/Filipino）。")

def openapi_doc():
    return {"openapi": "3.1.0",
        "info": {"title": "park-and-pee 好停車的廁所", "version": "0.2.0",
                 "description": "Taiwan nearby toilets, toilets with easy parking (TDX live vacancy), parking spaces (street-side), parking lots, convenience stores."},
        "servers": [{"url": BASE}],
        "paths": {"/api/nearby": {"get": {
            "operationId": "nearbyToiletParking",
            "summary": "Find nearby toilet, toilet with easy parking, parking space, parking lot or convenience store in Taiwan",
            "parameters": [
                {"name": "lat", "in": "query", "required": True, "schema": {"type": "number"}},
                {"name": "lon", "in": "query", "required": True, "schema": {"type": "number"}},
                {"name": "kind", "in": "query", "schema": {"type": "string",
                    "enum": ["toilet", "toilet_parking", "parking_space", "parking", "convenience", "fuel"], "default": "toilet_parking"}},
                {"name": "fuel", "in": "query", "schema": {"type": "string",
                    "enum": ["diesel", "ethanol"]},
                 "description": "kind=fuel only: diesel/ethanol = only stations OSM-tagged as selling it; unrecorded excluded, absence in data does not mean not sold on site"},
                {"name": "limit", "in": "query", "schema": {"type": "integer", "default": 5}},
                {"name": "family", "in": "query", "schema": {"type": "string",
                    "enum": ["0", "1"], "default": "0"},
                 "description": "1 = only toilets with OSM-tagged family toilet / baby changing table (kind toilet or toilet_parking); unrecorded places are excluded, absence in data does not mean absence on site"},
                {"name": "wheelchair", "in": "query", "schema": {"type": "string",
                    "enum": ["0", "1"], "default": "0"},
                 "description": "1 = only toilets with OSM-tagged wheelchair accessibility (kind toilet or toilet_parking); unrecorded places are excluded, absence in data does not mean absence on site"}],
            "responses": {"200": {"description": "Ranked results with distance, park label, live vacancy, navigation links"}}}},
        "/api/report": {"post": {
            "operationId": "reportError",
            "summary": "Report a wrong result (not exist / not open / private / requires purchase / no purchase needed (wrong label) / name or parking wrong). Stored on Oracle, auto-correction overlay applies.",
            "requestBody": {"required": True, "content": {"application/json": {"schema": {
                "type": "object", "required": ["kind","reason","lat","lon"],
                "properties": {"kind": {"type":"string"}, "reason": {"type":"string",
                    "enum":["not_exist","not_open","private_school","requires_purchase","no_purchase_needed","name_wrong","parking_wrong","other"]},
                    "name": {"type":"string"}, "lat": {"type":"number"}, "lon": {"type":"number"},
                    "note": {"type":"string"}}}}}},
            "responses": {"200": {"description": "Report received, auto-correction action"}}}}}}

# ---- Share preview image /og.png 1200x630 (PIL generated, Noto Sans CJK TC) ----
OG_PNG_B64 = (
"iVBORw0KGgoAAAANSUhEUgAABLAAAAJ2CAIAAADAIuwLAACv8UlEQVR42uzdd3hTVQPH8ZukTUe691600LL33sjeQ0QQHOAeIIo4"
"QBQXLhBFRRAXQwRFBGTvvfdeLS1ddO+V8f5R3xCStLlt0/39vD7vk96c3CT3nnu5v5xzz5EUvOYhAAAAAADqHymbAAAAAAAIhAAA"
"AAAAAiEAAAAAgEAIAAAAACAQAgAAAAAIhAAAAAAAAiEAAAAAgEAIAAAAACAQAgAAAAAIhAAAAAAAAiEAAAAAgEAIAAAAACAQAgAA"
"AAAIhAAAAAAAAiEAAAAAgEAIAAAAACAQAgAAAAAIhAAAAACACpBo8lLYCgAAAABQD9FCCAAAAAAEQgAAAAAAgRAAAAAAQCAEAAAA"
"ABAIAQAAAAAEQgAAAAAAgRAAAAAAQCAEAAAAABAIAQAAAAAEQgAAAAAAgRAAAAAAQCAEAAAAABAIAQAAAAAEQgAAAAAAgRAAAAAA"
"QCAEAAAAABAIAQAAAAAEQgAAAAAAgRAAAAAAQCAEAAAAABAIAQAAAAAEQgAAAAAAgRAAAAAAQCAEAAAAAAIhAAAAAIBACAAAAAAg"
"EAIAAAAACIQAAAAAAAIhAAAAAIBACAAAAAAgEAIAAAAACIQAAAAAAAIhAAAAAIBACAAAAAAgEAIAAAAACIQAAAAAAAIhAAAAAIBA"
"CAAAAAAgEAIAAAAACIQAAAAAAAIhAAAAAIBACAAAAAAgEAIAAAAACIQAAAAAAAIhAAAAAIBACAAAAAAgEAIAAAAAgZBNAAAAAAAE"
"QgAAAAAAgRAAAAAAQCAEAAAAABAIAQAAAAAEQgAAAAAAgRAAAAAAQCAEAAAAABAIAQAAAAAEQgAAAAAAgRAAAAAAQCAEAAAAABAI"
"AQAAAAAEQgAAAAAAgRAAAAAAQCAEAAAAABAIAQAAAAAEQgAAAAAAgRAAAAAAQCAEAAAAABAIAQAAAAAEQgAAAAAAgRAAAAAAQCAE"
"AAAAAAIhAAAAAIBACAAAAAAgEAIAAAAACIQAAAAAAAIhAAAAAIBACAAAAAAgEAIAAAAACIQAAAAAAAIhAAAAAIBACAAAAAAgEAIA"
"AAAACIQAAAAAAAIhAAAAAIBACAAAAAAgEAIAAAAACIQAAAAAAAIhAAAAAIBACAAAAAAgEAIAAAAACIQAAAAAAAIhAAAAAIBACAAA"
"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"
"Hh2HD+xZOYFQXhnnDRmBsKZSqVVsBIBAiFpDEtTeYtw3FV+P+uYhQVXE9qwC95JT7yWnll7G3dXZy8O11EBoosuov6+nRCIp/nf9"
"VlRMFXwvjUZTkTcq6S6mF58au+af7VUz88ToIX1aNQuvmdWmfesmHDv1U9Pw0A0rFrq5OhX/GRUT99GCH3fsPWpYcva8b9u3buLt"
"6W72QGhjU+YWQrWoLqMEwpoaCFWMUAoQCFFb0qBXuOXk5YKltRkC4ak1bM+qcV5Ef9GWpc46nZySbvIazt/Xq25sLl9vj7HD+q5a"
"t8Xos/Z2iqxss81L0bNL255d2lJFIUZqemZQ60FV817FPw9l5+R+8+Pqn1atLyoy/vtIZlbOa+/OX7n4Y0lZRpzOz883WYYuo/Uv"
"ENJCCJQZZzRUR7Vr3M/i2T8FGyczrCsnVX2BXnlVRMwNhC2aNizlWcOxBw0F1JVAKAjC808+bLRr2ZOPDg8PDaJGoT5Iz8jqOWLK"
"D7/+WVIaLHb4xLllK9eXac25eZXSQlj65yxmUZZBZVC1gZAWQqDMaCFE1bJ1shj+kbTNGLOd+k/+QX/RKnP6/BXTgbBJaS2EZy5e"
"Mx0I/epOIPT39erfu/PmnQd1F4aHBr059cnHnnuHGoX6wMnRfkDvLivW/muy5OeLfu3RuU1YSIDoQGi6hdDGusz9UIpEdPO2tma+"
"+/tq1HwZShEthL7eHof+/aWUAtdv3en38PMm17Nx5dfNIkKpAKgDaCFEFZE4est6T7WccdCMaVBQFakP/8K2rRpqteb0hasmizVv"
"HFbKs2dFBEJ/H6+6tN2enjjqgetIK/nXn8y0knM1iXrkrVee8vEyfX9gQWHha+9+qRTd5S9PVCAscwthYWFRZay2TgfCGtQoJ2b3"
"KWxt2GuALloIUclsnKRhXaXtxkkb9RakZu5jozq6XJMSxTauGtduRubk5JVeJjjAp/T5xM6KiJQB/t51abu1ahbepkXEqXP/Na6+"
"O+PZhg0Cy7eq/UdOTXpxdp3ZMu+8OkUvLaOuUihs5s1+RUztPX/5xrfL/pj6zHgxq83JyzNZpnjqi7IliiLTicKqLLcmdmzbfPWS"
"eSaLhbYbqqyd97/VqJkesnNyK6NWAARCwBSphWBlJ7G2E6wdBGt7ia2TxCtc4ttc4tdc4hJQWW9akKPe8SXbvspoI00pWpQ6osyd"
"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"
"/Ib4kXvEcLC3G2OqY7AgCM6OTNCKOkKiyUthK2gVzoqoM99F2nq0xfjvKrIGzb0bRZ91pVZUAfmHV2rdZ87OyS3rEA7QdfzMxYyM"
"0mbE9vf1DA8LZkNVpZV/bs4UMbncM5NGV9ngSagWefkFi5atNjqYp55zl64/+cqc0UP6THtmgnlbLMtnx76jT78613C5jbVV8c9k"
"bi5ODYL8GgT5NwjyaxYRZt6+nd//vOaREf3FTEphFhqNZtVfWx4Z2b9MI/cAIBASCAmEBEIAgNkUFSnLPddOZXyY+HvJMqlUKpXK"
"ZFKpRGphIbOzsyUyASgFXUYBAADKqeakweIPE1CB8WwA1E90egEAAAAAAiEAAAAAgEAIAAAAACAQAgAAAAAIhAAAAAAAAiEAAAAA"
"gEBYpzAdHKh1AAAAqD+Yh7DOUp/+q/D0X2wHAAAAACWhhRAAAAAACIQAAAAAAAIhAAAAAIBAWO8wwgeobwAAACAQAgAAAAAIhAAA"
"AAAAAiEAAAAAgEBYZ3FbF6hpAAAAIBACAAAAAAiE9QxNN6COAQAAgEAIAPVaZmz0se8+jTm6j00B1E/K/Ly8tBS2A4C6yoJNAKDc"
"dr03LSs2WneJe0TzLtPfE5Oyrm/5S2+hZ9PW/h176C0syMqwsnes+q+mUauiD++9sn5VzPEDgkZzffOfo37aoPDwrpP7UaNWS6T8"
"PigIgnD4q7m5KUm6S2xd3TtPe7eeb5bYU4cj9261tFHIFfaWtgpLW4VcYefbrotcYV+za7bm0rrl/h17OvgGlOO1KTev3D1+8O7x"
"gwkXTno2aTXkm5XV+FVO/7Io6cp5vYXtn3/DOSiUwxYAgbCyyD+8Ujgrgu2ASqpddeOLpEXeSLt9/YGvZifqAjE3+d6ZX7/TW9hk"
"9ES9QHht09qjiz5pNu6p1k+8VMWXv/s/eSs7MU67JD8jfdecqUMW/S6VyWrCZo/avyNi+DhrJ5eKrCcjOvLWrk03d270a9et87TZ"
"HJiCIMQc2595947uEge/QDZL4oUzV9b/rrfw0T/31fBAGHv6yOGvPhCED1zDIoJ7DAju2d8psIGYF55dvvjCmp/z01O1S+LPHo8+"
"vCegc6/q+i5JV85HH96jt7DlY89SOQEQCAHUzlOPtbXhQlVBgfZxVkLsgU/fjj15WBCEU8sWyizlLSY8U2Ufzz28mUat0r8mvnjm"
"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"
"dMwkQRDuXTpjmIe1k8GM+mmDyXf5dWCbwuxMvYWPbz0tV9gLAAACIYCaw9EvyM7TJzsxTuR1uWfT1n7tu/l36OYaGiGUMBd8Mbfw"
"Zrf3bNFbmHjpzPnVy5T5eYblu0x/z+SU9CVdqZfSxa665iE0YwthdmK84UKrGtOJLi81efecqbqTJVraKhoOHlPbD428FP3UZMYh"
"VU4s+VLvlktBENwaNtG20ZXuxtb12sdZcTHX4mKu/ftnl+nvNR45weRrrR2dnEMapt2+rl9j1eojCz/IuRff4fk3og7sNHxhtbQQ"
"1g1pUTcur1tR0rNZxm7Yjty7rZS5PVTGpnkEAAIhgHLyadPpurHGCj3uEc0HL1wufqpxd4NpzQRBuLL+d8PrYEEQGg152Ke12AFC"
"yhQIq4sZJw80GtetHWpEC2Hy9Uu750zLfTA7NRv7pN4NabWR/maXSEoPhDFH9uo1k5ZEmZ9nOG5qccg3OhGLHrVKZXSElZTrl0/8"
"8IXhcq+W7XVniLF2chny9cotrz2ZfO2iYeHzv/+Yk5SQdPWCYYx0adCwtuw7hYd3j7fnmWttu2a/UpCVUZE1JF48k3jxTJlecmHN"
"z/zbBIBACKCK+LbtIiYQyhV24tOgIAhujZoKEone7AtG06Cjf3DnqWWYgbogM10/ENa8Ef/yDfq1llumwXRwFlbWVvYO1fsFi/Jy"
"L/21/NRPC9VFDzRWOAeHtZr0Qh04LvQCocLNo/RbVePOHDv/+48VecfYE4diTxwq98uvblpjdHlLgylDrR2dBi9cvnXGlMQLpwzL"
"39q5yXBhUPf+tWiqT0sbGzHj+ohU0wasAgACIQBzB8I2/zXNye0cvFu292nTybd1x11zpqZF3azIauUKe6eAEMPbCPVILSx6z5lf"
"0qQRIrOWjXMNDIRGbvx7ZPUuB9+yTe1dkJmRnRCrH6EDQkrvr1upcpISLqz+6dq/fxbmZOk9ZWXv2Oe9r6rllj/zKszO1LvX1Dk4"
"rC4d9XKF3aD5P29/6znDuUCNavDQYE6VAEAgBFA32bi4dZvxgWtYY7dGTe43AkilZoiabTubDITtnnlNbwI0ERmpDF1Gq2sewgJj"
"LYTlaMk02q+vesNJRkyU0f5slja2A75Y5hzSsA4cFHKF/aif/ok5uv/usf2JF0+rVSrn4IZ17MC3sLbp/9nSne+8GH1kr8lThHfL"
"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"
"33oBXfq2frps97pc37Ra/MVKTdbmubdubvtT20fuwsrvIkY/qfDw0W0hFDnPO0dlbTwqOUb0OPgFaR9nxd5Rq5S6Y13qthm6hbcQ"
"JBLqT/2sP1lxd7Li/psbKfHcsZRrF44umK1bIDMmUu9W6lL3kKSLsU4xdb7+6P4cLKu+cNXyiWkajSYr7s7dI7uPf/O+0QHM9Qz8"
"eq1fp9618V8TEAjrEI1m35wX9EZTbPfiLPcHf4D0atkxuM8w3dGobvz7R1DPIUE9B5W++oKM9PuXngYd2Dyathm2bIv2z80vjY47"
"cYB9IlLDIY9aWNvsmfWs2tgQ28G9h1bLOOMpNy7d3Lq2TC9JPH+8buwRW1eP5o+9pI3lcgennHvxVg7OuhPTW9rZc1TWc/XnGNFt"
"9FMri7Lioh3970/lknrj/pDIns3bUTHqT/3JuRd374LxIU8u/rE05fpFvblSy8TawblWzLFhdrozGGXfizPMyZY6raaVd+u4wtO3"
"65tfnPj2A92bTgECYU137rev9X449OvUu/mEFw1Ldp7xadyJ/bpnnEOfvu7TpkvpM0flJt8fM8raYLptQSLRnZlKIpGyR8ok5KER"
"MkurnW89ZTiRq+EctVUjas+mqD2bzLtOp6Cw0kNO2u1ruvcj+bTtWnrPSQffoEr6+s3GP3/x98WF2ZmNhk3oOO0Dub1jdsLdBy5W"
"HJ05Kuu5+nOM2D047U1G1A1tIFTm5+l+Ho9mBMK6X3/UyqKYQzuv/rMi5tCOkiJf0qXTFfwuVk71dFoO3X8IMu7cTLxwQjf12Xv5"
"G05MDxAIIQiCEH/q0InvPtJdYuvm2fO974123bF19egwde7+D17RuaxMPPb1nG7vfFXavyK3rmof27joD8ihzMtN0fmRuHhqb5RJ"
"YI+B/b5csXPGJN1mKEEQshNiquwzNH54snZUutNLPzu15NMyvTy4z7CH5v1cWu7tO7L0fHty8ce6A9x1nP5RdQ1hL7dzaPv8O05B"
"Yb7/a+/O46Kq9z+OnzkzDDMDwzpsAooIiiIKLoi5pbngct1y6WpadvWWFla2mjfJrF+/ezWz1Puzbmn3WqlXM+u6kplmueYVl9Rc"
"cQHZBAFhQGDm98focNgXB2RmXs/HfdwHDIs038/nO+d95pzvN/ruPTb6rIxyByu17SFGV9ok++wRl/KBMO9G2aSUdeG0dIlRH4su"
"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"
"BhN5CmoPzffqmPtibWCmYDQBuhLUD6gf6oc0CALh/dY3bOCZZDQBuhLUD6gf6odnkkCI2klPb1Dllp0pmv7UEaMJ0JWgfkD9UD+2"
"N5ogEDJfMFMwmgBdCeqH+qF+qB/SIAiEzBfMFIwmQFeC+gH1Q/2QBkEgZL5gpmA0AboS1A+oH+qHNAgCIfMFMwWjCdCVoH5A/VA/"
"pEFIKp99CBtY+pLNTAW2r6nzNNE8ZwpGE3QlXQnqB9QP9WN7o4m64B3Chibp8hXPaSSrnikYTdCVdCWoH1A/1A9p0E5zDe8Q3m8z"
"cBrJhqYJRhN0JV0J6gfUD/VDFCQQ4r7mC6aMyufSrGimYDRBV9KVoH5A/VA/tjeaIBAyZTBNMJrgxZuuBPVD/VA/1A9REATCJpwv"
"7GTWqO7yequeKex2NEFX0pWgfkD9UD82PJogED6wKcPGJo6a77G2mWnCTkYTdCVdCeqH+qF+qB+7Gk0QCB/8rGGb9WS7c4Qdjibo"
"SroS1A+oH+qHHEggBLMGcwTHEKAr6Urqh/oB9cMxHgiEYOJgguAwAnQlXUn9UD+gfjjGA4EQAAAAAGDtRJ4CAAAAACAQAgAAAAAI"
"hAAAAAAAAiEAAAAAgEAIAAAAACAQAgAAAAAIhAAAAAAAAiEAAAAAgEAIAAAAACAQAgAAAAAIhAAAAAAAAiEAAAAAgEAIAAAAACAQ"
"AgAAAAAIhAAAAAAAAiEAAAAAgEAIAAAAACAQAgAAAAAIhAAAAAAAAiEAAAAAgEAIAAAAACAQAgAAAAAIhAAAAAAAAiEAAAAAEAgB"
"AAAAAARCAAAAAACBEAAAAABAIAQAAAAAEAgBAAAAAARCAAAAAACBEAAAAABAIAQAAAAAEAgBAAAAAARCAAAAAACBEAAAAABAIAQA"
"AAAAEAgBAAAAAARCAAAAAACBEAAAAABAIAQAAAAAEAgBAAAAAARCAAAAAACBEAAAAABAIAQAAAAAEAgBAAAAAARCAAAAAACBEAAA"
"AAAIhAAAAAAAAiEAAAAAgEAIAAAAACAQAgAAAAAIhAAAAAAAAiEAAAAAgEAIAAAAACAQAgAAAAAIhAAAAAAAAiEAAAAAgEAIAAAA"
"ACAQAgAAAAAIhAAAAAAAAiEAAAAAgEAIAAAAACAQAgAAAAAIhAAAAAAAAiEAAAAAgEAIAAAAACAQAgAAAAAIhAAAAAAAAiEAAAAA"
"gEAIAAAAACAQAgAAAACBEAAAAABAIAQAAAAAEAgBAAAAAARCAAAAAACBEAAAAABAIAQAAAAAEAgBAAAAAARCAAAAAACBEAAAAADQ"
"TP0/1OBgvtUTQa8AAAAASUVORK5CYII=")

MOBILE_HTML = """<!doctype html><html lang="zh-Hant"><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>好停車的廁所 park-and-pee</title>
<meta name="description" content="找附近公廁、好停車的廁所、停車位、停車場、超商，即時空位＋回報修正。">
<meta property="og:title" content="好停車的廁所 park-and-pee｜找廁所也要好停車">
<meta property="og:description" content="找附近公廁、好停車的廁所、停車位、停車場、超商，即時空位＋回報修正。">
<meta property="og:type" content="website">
<meta property="og:url" content="__BASE__/">
<meta property="og:image" content="__BASE__/og.png">
<meta property="og:image:width" content="1200">
<meta property="og:image:height" content="630">
<meta name="twitter:card" content="summary_large_image">
<meta name="twitter:title" content="好停車的廁所 park-and-pee｜找廁所也要好停車">
<meta name="twitter:description" content="找附近公廁、好停車的廁所、停車位、停車場、超商，即時空位＋回報修正。">
<meta name="twitter:image" content="__BASE__/og.png">
<link rel="canonical" href="__BASE__/">
<script type="application/ld+json">{"@context":"https://schema.org","@type":"WebApplication","name":"好停車的廁所 park-and-pee","url":"__BASE__/","applicationCategory":"TravelApplication","operatingSystem":"Web","inLanguage":["zh-Hant","en","id","vi","th","tl"],"description":"找附近公廁、好停車的廁所、停車位、停車場、超商，即時空位＋回報修正。"}</script>
<style>
*{box-sizing:border-box}body{font-family:system-ui,-apple-system,"PingFang TC","Microsoft JhengHei",sans-serif;
margin:0;background:#fff7ed;color:#1f2937}
.wrap{max-width:560px;margin:0 auto;padding:24px 18px 44px;text-align:center}
.hero{font-size:76px;line-height:1.1;margin:6px 0 2px}
h1{font-size:34px;line-height:1.35;margin:6px 0 8px}
.sub{font-size:19px;color:#4b5563;line-height:1.6;margin:0 0 6px}
.badges{display:flex;gap:8px;justify-content:center;flex-wrap:wrap;margin:14px 0 18px}
.badges span{background:#fff;border:2px solid #fed7aa;color:#9a3412;font-weight:700;
padding:7px 14px;border-radius:999px;font-size:16px}
.langs{display:flex;gap:8px;flex-wrap:wrap;justify-content:center;margin:0 0 18px}
.langs button{border:2px solid #fed7aa;background:#fff;color:#9a3412;font-size:16px;font-weight:700;
padding:10px 16px;border-radius:999px;cursor:pointer}
.langs button.on{background:#f97316;border-color:#f97316;color:#fff}
.pick{font-size:22px;font-weight:800;margin:0 0 12px}
.kinds{display:grid;grid-template-columns:repeat(12,1fr);gap:10px;margin:0 0 16px}
.kind{border:3px solid transparent;background:#fff;border-radius:24px;padding:16px 4px 12px;
cursor:pointer;box-shadow:0 2px 10px #00000014;font-family:inherit;min-height:104px}
.kind.wide{grid-column:span 6}.kind.narrow{grid-column:span 3}
.kind .e{font-size:40px;line-height:1.2;display:block}
.kind b{font-size:19px;line-height:1.35;display:block;margin-top:4px;color:#1f2937}
.kind.on{border-color:#f97316;background:#ffedd5}
.fam{width:100%;margin:0 0 14px;background:#fff;color:#9d174d;border:3px solid #f9a8d4;
border-radius:24px;cursor:pointer;font-size:22px;font-weight:800;padding:18px;
font-family:inherit}
.fam.on{background:#fdf2f8;border-color:#db2777;box-shadow:0 4px 14px #db277755}
.fuelrow{display:none;gap:10px;margin:0 0 14px}
.fuelrow.show{display:flex}
.fuelrow button{flex:1;background:#fff;color:#92400e;border:3px solid #fcd34d;
border-radius:24px;cursor:pointer;font-size:20px;font-weight:800;padding:16px 4px;
font-family:inherit}
.fuelrow button.on{background:#fffbeb;border-color:#d97706;box-shadow:0 4px 14px #d9770655}
.fuelbadge{display:inline-block;background:#fffbeb;color:#92400e;border:2px solid #fcd34d;
font-weight:800;font-size:17px;padding:6px 14px;border-radius:999px;margin-top:10px}
.fam.wc{color:#1d4ed8;border-color:#93c5fd}
.fam.wc.on{background:#eff6ff;border-color:#2563eb;box-shadow:0 4px 14px #2563eb55}
.wcbadge{display:inline-block;background:#eff6ff;color:#1d4ed8;border:2px solid #93c5fd;border-radius:999px;padding:4px 12px;font-weight:800;margin:6px 6px 0 0}
.fambadge{display:inline-block;background:#fdf2f8;color:#9d174d;border:2px solid #f9a8d4;
font-weight:800;font-size:17px;padding:6px 14px;border-radius:999px;margin-top:10px}
.big{width:100%;background:#22c55e;color:#fff;border:0;border-radius:24px;cursor:pointer;
font-size:26px;font-weight:800;padding:24px 18px;box-shadow:0 6px 18px #22c55e55;font-family:inherit}
.big:active{transform:scale(.98)}
.hint{font-size:16px;color:#6b7280;margin:12px 0 0;line-height:1.6}
.card{background:#fff;border-radius:24px;padding:20px 18px;margin:16px 0 0;text-align:left;
box-shadow:0 2px 12px #00000014}
.card.first{border:3px solid #22c55e}
.role{display:inline-block;background:#facc15;color:#713f12;font-weight:800;font-size:16px;
padding:5px 14px;border-radius:999px}
.role.backup{background:#e0f2fe;color:#075985}.role.other{background:#f3f4f6;color:#4b5563}
.name{font-size:25px;font-weight:800;line-height:1.4;margin:10px 0 2px}
.dist{font-size:20px;color:#4b5563}.desc{background:#fff7ed;border:2px solid #fed7aa;border-radius:16px;padding:12px 14px;margin-top:10px;font-size:19px;font-weight:700;line-height:1.6}
.park{display:inline-block;background:#dcfce7;color:#166534;font-weight:800;font-size:18px;
padding:6px 14px;border-radius:999px;margin-top:10px}
.vac{background:#f0fdf4;border-radius:16px;padding:14px 16px;margin-top:12px;font-size:18px;line-height:1.6}
.vac b{font-size:30px;color:#15803d}
.small{color:#6b7280;font-size:14px;line-height:1.7}
.nav{display:flex;gap:10px;margin-top:16px}
.nav a{flex:1;text-align:center;text-decoration:none;font-size:20px;font-weight:800;
padding:18px 8px;border-radius:18px}
.drive{background:#0284c7;color:#fff}.walk{background:#e0f2fe;color:#075985}
.warn{background:#fef3c7;border:2px solid #f59e0b;border-radius:16px;padding:12px 14px;margin-top:10px;font-size:17px;font-weight:700;line-height:1.6;color:#92400e}
.buy{display:inline-block;background:#fce7f3;color:#9d174d;font-weight:800;font-size:17px;padding:6px 14px;border-radius:999px;margin-top:10px}
.report{width:100%;margin-top:14px;background:#fef2f2;border:3px solid #dc2626;color:#b91c1c;font-size:19px;font-weight:800;padding:16px;border-radius:16px;cursor:pointer;font-family:inherit}
.rbanner{margin:14px 0 0;background:#fef2f2;border:3px solid #dc2626;color:#b91c1c;border-radius:16px;padding:14px 16px;font-size:17px;font-weight:800;line-height:1.6;text-align:left}
.rbox{display:none;margin-top:12px;background:#fff7ed;border:2px solid #fed7aa;border-radius:16px;padding:14px}
.rbox.open{display:block}
.rbox p{margin:0 0 10px;font-size:18px;font-weight:800}
.reasons{display:flex;flex-wrap:wrap;gap:8px}
.reasons button{border:2px solid #fed7aa;background:#fff;color:#9a3412;font-size:16px;font-weight:700;padding:10px 13px;border-radius:999px;cursor:pointer;font-family:inherit}
.reasons button.on{background:#dc2626;border-color:#dc2626;color:#fff}
.rbox input{width:100%;margin-top:12px;padding:13px;border:2px solid #fed7aa;border-radius:14px;font-size:17px;font-family:inherit}
.rsend{width:100%;margin-top:12px;background:#dc2626;color:#fff;border:0;border-radius:16px;font-size:19px;font-weight:800;padding:16px;cursor:pointer;font-family:inherit}
.rsend:disabled{background:#9ca3af}
.rdone{margin-top:12px;font-size:17px;font-weight:800;color:#166534;line-height:1.6}
.msg{background:#fff;border-radius:20px;padding:22px 18px;margin-top:16px;font-size:20px;font-weight:700;
box-shadow:0 2px 10px #00000014;line-height:1.6}
.ai{display:flex;align-items:center;gap:14px;text-align:left;color:#fff;text-decoration:none;
background:#7c3aed;border-radius:24px;padding:20px 18px;margin:26px 0 0;min-height:96px;
box-shadow:0 6px 18px #00000026}
.ai .ico{font-size:44px;background:#ffffff33;border-radius:50%;width:72px;height:72px;flex:0 0 72px;
display:flex;align-items:center;justify-content:center}
.ai b{display:block;font-size:24px;line-height:1.3}.ai small{font-size:16px;opacity:.92}
.ai .go{margin-left:auto;font-size:18px;font-weight:800;background:#fff;color:#1f2937;
padding:10px 13px;border-radius:999px;white-space:nowrap}
.global{background:#0f766e;margin-top:14px}
.foot{margin-top:22px}
@media(max-width:420px){.hero{font-size:64px}h1{font-size:30px}.kind b{font-size:16px}
.kind .e{font-size:34px}.kind{min-height:96px}.ai .go{display:none}}
</style>
<div class="wrap">
<div class="hero">🚻🅿️</div>
<h1 id="title">好停車的廁所</h1>
<p class="sub" id="sub">急著找廁所，又怕沒地方停車？<br>點一下，馬上告訴你去哪</p>
<div class="badges"><span>✅ 打開就能用</span><span>✅ 不用下載</span><span>✅ 即時空位</span></div>
<div class="langs" id="langs">
<button data-lang="zh" class="on">中文</button><button data-lang="en">English</button>
<button data-lang="id">Indonesia</button><button data-lang="vi">Tiếng Việt</button>
<button data-lang="th">ไทย</button><button data-lang="tl">Filipino</button></div>
<p class="pick" id="pick">👇 你要找什麼？點它</p>
<div class="kinds">
<button class="kind wide" data-k="toilet"><span class="e">🚻</span><b id="k1">公廁</b></button>
<button class="kind wide on" data-k="toilet_parking"><span class="e">🚻🅿️</span><b id="k2">好停車的公廁</b></button>
<button class="kind narrow" data-k="parking_space"><span class="e">🚗</span><b id="k3">停車位</b></button>
<button class="kind narrow" data-k="parking"><span class="e">🅿️</span><b id="k4">停車場</b></button>
<button class="kind narrow" data-k="convenience"><span class="e">🏪</span><b id="k5">超商</b></button>
<button class="kind narrow" data-k="fuel"><span class="e">⛽</span><b id="k6">加油站</b></button>
</div>
<div class="fuelrow" id="fuelRow"><button data-fuel="" class="on" id="fAll">全部</button><button data-fuel="diesel" id="fDiesel">🛢️ 有柴油</button></div>
<button class="fam" id="famBtn" aria-pressed="false">👶 <span id="famT">親子廁所／尿布台</span></button>
<button class="fam wc" id="wcBtn" aria-pressed="false">♿ <span id="wcT">無障礙廁所</span></button>
<button class="big" id="go">📍 用我現在的位置找</button>
<p class="hint" id="hint">點了會問你要不要分享位置，按「允許」就好</p>
<div class="rbanner" id="rbanner">⚠️ 查到的資料有錯？查詢後每張卡片最下面都有紅色「回報錯誤」鍵，點它就會自動修正</div>
<div id="out"></div>
<a class="ai" href="/ai"><span class="ico">🤖</span>
<span><b id="aiT">用 AI 問更快</b><small id="aiS">ChatGPT / Claude / Gemini 一鍵載入</small></span>
<span class="go">點我 ›</span></a>
<a class="ai global" href="https://global.amrie.tw/?src=tw"><span class="ico">✈️</span>
<span><b id="globalT">要出國旅遊嗎？</b><small id="globalS">我們有全球版，點我去看</small></span>
<span class="go">›</span></a>
<p class="small foot">資料：© OpenStreetMap contributors (ODbL)；店名/場所名稱：Google Places；即時空位：交通部 TDX 平臺，延遲1-5分鐘，現場為準。<br><span id="dataNote">建檔/社群資料，非即時狀態，現場為準</span><br>
<a href="https://github.com/fujiken7767-maker/park-and-pee" style="color:#0369a1">GitHub 下載</a>；資料有錯，點卡片上的「回報錯誤」就會自動修正。<br>
<a href="/seo" style="color:#0369a1">找廁所：各區附近公廁整理</a><br>
<span id="biz">業務合作</span>：<a href="mailto:airi@amrie.tw" style="color:#0369a1">airi@amrie.tw</a><br>
<span id="privacy">為改善服務與統計使用情形，會記錄查詢類型、概略地區與來源，不記錄個人身分。</span></p>
</div>
<script>
let kind='toilet_parking',pos=null,cur='zh',lastRes=[],selReason={},family=false,wheelchair=false,fuelSel='';
const SRC=new URLSearchParams(location.search).get('src')||'';
const esc=v=>String(v==null?'':v).replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
function toggleReport(i){document.getElementById('rb'+i).classList.toggle('open')}
function pickReason(i,r,btn){selReason[i]=r;btn.parentNode.querySelectorAll('button').forEach(b=>b.classList.toggle('on',b===btn))}
async function sendReport(i,btn){const x=lastRes[i],t=L();
 if(!selReason[i]){btn.textContent=t.rq;return}
 btn.disabled=true;btn.textContent='…';
 try{const r=await fetch('/api/report',{method:'POST',headers:{'Content-Type':'application/json'},
  body:JSON.stringify({kind:kind,reason:selReason[i],name:x.name,lat:x.lat,lon:x.lon,
   venue_type:x.venue_type||'',note:document.getElementById('rn'+i).value,lang:cur})});
  const d=await r.json();
  document.getElementById('rd'+i).textContent=(r.ok&&d.ok)?t.rdone:t.rfail;
  if(r.ok&&d.ok)btn.style.display='none';else btn.disabled=false;
 }catch(e){document.getElementById('rd'+i).textContent=t.rfail;btn.disabled=false}}
const T={
zh:{title:'好停車的廁所',sub:'急著找廁所，又怕沒地方停車？<br>點一下，馬上告訴你去哪',pick:'👇 你要找什麼？點它',k1:'公廁',k2:'好停車的公廁',k3:'停車位',k4:'停車場',k5:'超商',k6:'加油站',fAll:'全部',fDiesel:'🛢️ 有柴油',fuelNone:'附近查不到有油品標記的加油站，資料有限不代表現場沒有，可關掉篩選看全部',cap:'個車位',go:'📍 用我現在的位置找',hint:'點了會問你要不要分享位置，按「允許」就好',wait:'📍 定位中…',load:'🔍 查詢中…',first:'⭐ 首選',backup:'備案',other:'其他',drive:'🚗 開車導航',walk:'🚶 走路導航',spaces:'即時空位',upd:'更新',lot:'停車場',err:'😢 定位失敗<br>請允許分享位置，再點一次',report:'⚠️ 資料有錯？回報錯誤',rq:'哪裡錯了？點一個',rsend:'送出回報',rnote:'補充說明（可不填）',rdone:'✅ 回報已送到客服，系統會自動修正，謝謝你！',rfail:'😢 回報送不出去，請稍後再試',buy:'🍽️ 需消費才能用',fam:'親子廁所／尿布台',famYes:'👶 有親子設施',wc:'無障礙廁所',wcYes:'♿ 有無障礙廁所',wcNone:'附近查不到有無障礙標記的廁所，資料有限不代表現場沒有，可關掉無障礙篩選看全部',famNone:'附近查不到有親子標記的廁所，資料有限不代表現場沒有，可關掉親子篩選看全部',dataNote:'建檔/社群資料，非即時狀態，現場為準',reasons:{not_exist:'不存在',not_open:'不開放/進不去',private_school:'學校/私人專用',requires_purchase:'需消費才可用',no_purchase_needed:'不需消費/標示錯誤',name_wrong:'店名/名稱錯誤',parking_wrong:'停車資訊錯誤',other:'其他錯誤'},rbanner:'⚠️ 查到的資料有錯？查詢後每張卡片最下面都有紅色「回報錯誤」鍵，點它就會自動修正',aiT:'用 AI 問更快',aiS:'ChatGPT / Claude / Gemini 一鍵載入',globalT:'要出國旅遊嗎？',globalS:'我們有全球版，點我去看',biz:'業務合作',privacy:'為改善服務與統計使用情形，會記錄查詢類型、概略地區與來源，不記錄個人身分。'},
en:{title:'Toilets with Easy Parking',sub:'Need a toilet but worried about parking?<br>One tap tells you where to go',pick:'👇 What are you looking for?',k1:'Public Toilet',k2:'Public Toilet + Parking',k3:'Parking Space',k4:'Parking Lot',k5:'Store',k6:'Gas Station',fAll:'All',fDiesel:'🛢️ Diesel',fuelNone:'No fuel-marked gas stations found nearby — data is limited, so that does not mean none on site. Turn off the filter to see all',cap:'spaces',go:'📍 Find near me',hint:'Tap Allow when asked to share your location',wait:'📍 Locating…',load:'🔍 Searching…',first:'⭐ Best',backup:'Backup',other:'More',drive:'🚗 Drive',walk:'🚶 Walk',spaces:'Live spaces',upd:'Updated',lot:'parking',err:'😢 Location failed<br>Please allow location and tap again',report:'⚠️ Wrong info? Report it',rq:'What is wrong? Tap one',rsend:'Send report',rnote:'Note (optional)',rdone:'✅ Report sent to customer support; auto-fix will apply. Thank you!',rfail:'😢 Report failed, try again later',buy:'🍽️ Paying customers only',fam:'Family toilet / baby changing',famYes:'👶 Family facilities',wc:'Wheelchair-accessible toilet',wcYes:'♿ Wheelchair-accessible',wcNone:'No accessibility-marked toilets found nearby — data is limited, so that does not mean none on site. Turn off the accessibility filter to see all',famNone:'No family-marked toilets found nearby — data is limited, so that does not mean none on site. Turn off the family filter to see all',dataNote:'Listed/community data, not live status — check on site',reasons:{not_exist:'Does not exist',not_open:'Closed / cannot enter',private_school:'School / private only',requires_purchase:'Purchase required',no_purchase_needed:'No purchase needed / wrong label',name_wrong:'Wrong name',parking_wrong:'Wrong parking info',other:'Other'},rbanner:'⚠️ Wrong info? After searching, every card has a red Report button at the bottom — tap it to auto-fix',aiT:'Ask AI instead',aiS:'One-tap load for ChatGPT / Claude / Gemini',globalT:'Traveling abroad?',globalS:'Try our Global version',biz:'Business inquiries',privacy:'To improve the service and count usage, we record query type, rough area and source — never your identity.'},
id:{title:'Toilet Mudah Parkir',sub:'Butuh toilet tapi khawatir parkir?<br>Satu ketukan, langsung tahu ke mana',pick:'👇 Mau cari apa? Ketuk',k1:'Toilet Umum',k2:'Toilet Umum + Parkir',k3:'Petak Parkir',k4:'Area Parkir',k5:'Minimarket',k6:'SPBU',fAll:'Semua',fDiesel:'🛢️ Solar/Diesel',fuelNone:'Tidak ada SPBU bertanda bahan bakar di dekat sini — data terbatas, bukan berarti tidak ada. Matikan filter untuk melihat semua',cap:'petak',go:'📍 Cari di dekat saya',hint:'Ketuk Izinkan saat diminta berbagi lokasi',wait:'📍 Mencari lokasi…',load:'🔍 Mencari…',first:'⭐ Terbaik',backup:'Cadangan',other:'Lainnya',drive:'🚗 Navigasi mobil',walk:'🚶 Jalan kaki',spaces:'Tempat kosong',upd:'Diperbarui',lot:'parkir',err:'😢 Lokasi gagal<br>Izinkan lokasi lalu ketuk lagi',report:'⚠️ Info salah? Laporkan',rq:'Apa yang salah? Ketuk satu',rsend:'Kirim laporan',rnote:'Catatan (opsional)',rdone:'✅ Laporan terkirim ke layanan pelanggan, akan diperbaiki otomatis. Terima kasih!',rfail:'😢 Gagal terkirim, coba lagi nanti',buy:'🍽️ Khusus pembeli',fam:'Toilet keluarga / meja ganti bayi',famYes:'👶 Fasilitas keluarga',wc:'Toilet akses kursi roda',wcYes:'♿ Akses kursi roda',wcNone:'Tidak ada toilet bertanda aksesibilitas di dekat sini — data terbatas, bukan berarti tidak ada di lokasi. Matikan filter aksesibilitas untuk melihat semua',famNone:'Tidak ada toilet bertanda keluarga di dekat sini — data terbatas, bukan berarti tidak ada di lokasi. Matikan filter keluarga untuk melihat semua',dataNote:'Data tercatat/komunitas, bukan status langsung — cek di lokasi',reasons:{not_exist:'Tidak ada',not_open:'Tutup / tidak bisa masuk',private_school:'Sekolah / khusus pribadi',requires_purchase:'Harus membeli',no_purchase_needed:'Tidak perlu membeli / label salah',name_wrong:'Nama salah',parking_wrong:'Info parkir salah',other:'Lainnya'},rbanner:'⚠️ Info salah? Setelah mencari, setiap kartu punya tombol merah Laporkan di bawah — ketuk untuk perbaikan otomatis',aiT:'Tanya AI lebih cepat',aiS:'ChatGPT / Claude / Gemini satu ketukan',globalT:'Mau bepergian ke luar negeri?',globalS:'Kami punya versi Global',biz:'Kemitraan bisnis',privacy:'Untuk meningkatkan layanan dan menghitung penggunaan, kami mencatat jenis pencarian, area kasar dan sumber — bukan identitas Anda.'},
vi:{title:'Nhà vệ sinh dễ đậu xe',sub:'Cần nhà vệ sinh nhưng lo chỗ đậu?<br>Chạm một cái, biết ngay đi đâu',pick:'👇 Bạn tìm gì? Chạm vào',k1:'WC công cộng',k2:'WC công cộng + Đậu xe',k3:'Chỗ đậu xe',k4:'Bãi đậu xe',k5:'Cửa hàng',k6:'Trạm xăng',fAll:'Tất cả',fDiesel:'🛢️ Dầu diesel',fuelNone:'Không tìm thấy trạm xăng có nhãn nhiên liệu gần đây — dữ liệu hạn chế, không có nghĩa là tại chỗ không có. Tắt lọc để xem tất cả',cap:'chỗ',go:'📍 Tìm gần tôi',hint:'Chạm Cho phép khi được hỏi chia sẻ vị trí',wait:'📍 Đang định vị…',load:'🔍 Đang tìm…',first:'⭐ Tốt nhất',backup:'Dự phòng',other:'Khác',drive:'🚗 Lái xe',walk:'🚶 Đi bộ',spaces:'Chỗ trống',upd:'Cập nhật',lot:'bãi xe',err:'😢 Định vị thất bại<br>Hãy cho phép vị trí rồi chạm lại',report:'⚠️ Thông tin sai? Báo lỗi',rq:'Sai ở đâu? Chạm một mục',rsend:'Gửi báo cáo',rnote:'Ghi chú (không bắt buộc)',rdone:'✅ Đã gửi cho bộ phận hỗ trợ, hệ thống sẽ tự sửa. Cảm ơn bạn!',rfail:'😢 Gửi thất bại, thử lại sau',buy:'🍽️ Chỉ khách mua hàng',fam:'WC gia đình / bàn thay tã',famYes:'👶 Có tiện ích gia đình',wc:'WC cho người khuyết tật',wcYes:'♿ Có lối cho xe lăn',wcNone:'Không tìm thấy nhà vệ sinh có nhãn tiếp cận gần đây — dữ liệu còn hạn chế, không có nghĩa là tại chỗ không có. Tắt lọc tiếp cận để xem tất cả',famNone:'Không tìm thấy nhà vệ sinh có nhãn gia đình gần đây — dữ liệu còn hạn chế, không có nghĩa là tại chỗ không có. Tắt lọc gia đình để xem tất cả',dataNote:'Dữ liệu đã ghi/cộng đồng, không phải trạng thái trực tiếp — kiểm tra tại chỗ',reasons:{not_exist:'Không tồn tại',not_open:'Đóng cửa / không vào được',private_school:'Trường học / riêng tư',requires_purchase:'Phải mua hàng',no_purchase_needed:'Không cần mua / nhãn sai',name_wrong:'Tên sai',parking_wrong:'Thông tin đậu xe sai',other:'Khác'},rbanner:'⚠️ Thông tin sai? Sau khi tìm, mỗi thẻ có nút đỏ Báo lỗi ở dưới — chạm để tự sửa',aiT:'Hỏi AI nhanh hơn',aiS:'ChatGPT / Claude / Gemini một chạm',globalT:'Đi du lịch nước ngoài?',globalS:'Chúng tôi có bản Global',biz:'Hợp tác kinh doanh',privacy:'Để cải thiện dịch vụ và thống kê lượt dùng, chúng tôi ghi loại tìm kiếm, khu vực gần đúng và nguồn — không ghi danh tính.'},
th:{title:'ห้องน้ำจอดง่าย',sub:'ปวดห้องน้ำแต่กลัวไม่มีที่จอด?<br>แตะครั้งเดียว รู้เลยไปไหน',pick:'👇 หาอะไรอยู่? แตะเลย',k1:'ห้องน้ำสาธารณะ',k2:'ห้องน้ำสาธารณะจอดง่าย',k3:'ช่องจอด',k4:'ลานจอด',k5:'ร้านสะดวกซื้อ',k6:'ปั๊มน้ำมัน',fAll:'ทั้งหมด',fDiesel:'🛢️ ดีเซล',fuelNone:'ไม่พบปั๊มที่มีป้ายน้ำมันใกล้ ๆ ข้อมูลมีจำกัด ไม่ได้แปลว่าไม่มีจริง ปิดตัวกรองเพื่อดูทั้งหมด',cap:'ช่อง',go:'📍 ค้นหาใกล้ฉัน',hint:'แตะ อนุญาต เมื่อถามแชร์ตำแหน่ง',wait:'📍 กำลังระบุตำแหน่ง…',load:'🔍 กำลังค้นหา…',first:'⭐ ดีที่สุด',backup:'สำรอง',other:'อื่น ๆ',drive:'🚗 ขับรถ',walk:'🚶 เดิน',spaces:'ที่ว่าง',upd:'อัปเดต',lot:'ที่จอด',err:'😢 ระบุตำแหน่งไม่สำเร็จ<br>โปรดอนุญาตแล้วแตะอีกครั้ง',report:'⚠️ ข้อมูลผิด? แจ้งเลย',rq:'ผิดตรงไหน? แตะหนึ่งข้อ',rsend:'ส่งรายงาน',rnote:'หมายเหตุ (ไม่บังคับ)',rdone:'✅ ส่งให้ฝ่ายบริการลูกค้าแล้ว ระบบจะแก้ไขอัตโนมัติ ขอบคุณ!',rfail:'😢 ส่งไม่สำเร็จ ลองใหม่ภายหลัง',buy:'🍽️ เฉพาะลูกค้าที่ซื้อ',fam:'ห้องน้ำครอบครัว / ที่เปลี่ยนผ้าอ้อม',famYes:'👶 มีสิ่งอำนวยความสะดวกครอบครัว',wc:'ห้องน้ำผู้พิการ',wcYes:'♿ รองรับวีลแชร์',wcNone:'ไม่พบห้องน้ำที่มีป้ายการเข้าถึงใกล้ ๆ ข้อมูลมีจำกัด ไม่ได้แปลว่าไม่มีจริง ปิดตัวกรองการเข้าถึงเพื่อดูทั้งหมด',famNone:'ไม่พบห้องน้ำที่มีป้ายครอบครัวใกล้ ๆ ข้อมูลมีจำกัด ไม่ได้แปลว่าไม่มีจริง ปิดตัวกรองครอบครัวเพื่อดูทั้งหมด',dataNote:'ข้อมูลที่บันทึก/ชุมชน ไม่ใช่สถานะเรียลไทม์ โปรดดูหน้างาน',reasons:{not_exist:'ไม่มีอยู่จริง',not_open:'ปิด / เข้าไม่ได้',private_school:'โรงเรียน / ส่วนตัว',requires_purchase:'ต้องซื้อก่อน',no_purchase_needed:'ไม่ต้องซื้อ / ป้ายผิด',name_wrong:'ชื่อผิด',parking_wrong:'ข้อมูลที่จอดผิด',other:'อื่น ๆ'},rbanner:'⚠️ ข้อมูลผิด? หลังค้นหา ทุกการ์ดมีปุ่มสีแดงแจ้งข้อผิดพลาดด้านล่าง แตะเพื่อแก้ไขอัตโนมัติ',aiT:'ถาม AI เร็วกว่า',aiS:'ChatGPT / Claude / Gemini แตะเดียว',globalT:'จะไปเที่ยวต่างประเทศไหม?',globalS:'เรามีเวอร์ชัน Global',biz:'ติดต่อธุรกิจ',privacy:'เพื่อปรับปรุงบริการและนับการใช้งาน เราบันทึกประเภทการค้นหา พื้นที่โดยประมาณและแหล่งที่มา ไม่บันทึกตัวตนของคุณ'},
tl:{title:'CR na Madaling Paradahan',sub:'Kailangan ng CR pero takot walang parking?<br>Isang tap, alam mo agad saan pupunta',pick:'👇 Ano ang hanap mo? I-tap',k1:'Public CR',k2:'Public CR + Parking',k3:'Parking Space',k4:'Parking Lot',k5:'Tindahan',k6:'Gasolinahan',fAll:'Lahat',fDiesel:'🛢️ Diesel',fuelNone:'Walang nakitang gasolinahan na may fuel marking malapit — limitado ang data, hindi ibig sabihing wala. Patayin ang filter para makita lahat',cap:'puwesto',go:'📍 Hanapin malapit sa akin',hint:'I-tap ang Allow kapag humingi ng lokasyon',wait:'📍 Hinahanap ang lokasyon…',load:'🔍 Naghahanap…',first:'⭐ Pinakamahusay',backup:'Backup',other:'Iba pa',drive:'🚗 Magmaneho',walk:'🚶 Maglakad',spaces:'Bakanteng puwesto',upd:'Na-update',lot:'parking',err:'😢 Nabigo ang lokasyon<br>Payagan ang lokasyon at i-tap ulit',report:'⚠️ Mali ang info? I-report',rq:'Ano ang mali? I-tap ang isa',rsend:'Ipadala ang report',rnote:'Note (opsyonal)',rdone:'✅ Naipadala sa customer support; awtomatikong aayusin. Salamat!',rfail:'😢 Hindi naipadala, subukan ulit',buy:'🍽️ Para sa bumibili lang',fam:'CR pang-pamilya / changing table',famYes:'👶 May family facilities',wc:'CR para sa wheelchair',wcYes:'♿ Wheelchair-accessible',wcNone:'Walang nakitang CR na may accessibility marking malapit — limitado ang data, hindi ibig sabihing wala sa lugar. Patayin ang accessibility filter para makita lahat',famNone:'Walang nakitang CR na may family marking malapit — limitado ang data, hindi ibig sabihing wala sa lugar. Patayin ang family filter para makita lahat',dataNote:'Listed/community data, hindi live status — tingnan sa lugar',reasons:{not_exist:'Wala ito',not_open:'Sarado / hindi makapasok',private_school:'Paaralan / pribado lang',requires_purchase:'Kailangang bumili',no_purchase_needed:'Hindi kailangang bumili / maling label',name_wrong:'Maling pangalan',parking_wrong:'Maling parking info',other:'Iba pa'},rbanner:'⚠️ Mali ang info? Pagkatapos maghanap, bawat card ay may pulang Report button sa ibaba — i-tap para awtomatikong ayusin',aiT:'Magtanong sa AI',aiS:'ChatGPT / Claude / Gemini isang tap',globalT:'Magbibiyahe abroad?',globalS:'May Global version kami',biz:'Para sa business inquiries',privacy:'Para mapabuti ang serbisyo at mabilang ang paggamit, nire-record namin ang uri ng hanap, tinatayang lugar at source — hindi ang iyong pagkakakilanlan.'}};
const $=id=>document.getElementById(id), L=()=>T[cur]||T.zh;
const PD={zh:{lot:(n,m)=>'最近停車場「'+n+'」離廁所 '+m+'m',space:m=>'最近路邊停車位離廁所 '+m+'m',walk:min=>'走路約 '+min+' 分鐘',none:'300m 內查無停車場/停車位資料'},
en:{lot:(n,m)=>'Nearest parking lot "'+n+'" is '+m+'m from the toilet',space:m=>'nearest street parking space is '+m+'m from the toilet',walk:min=>'~'+min+' min walk',none:'No parking lot/space data within 300m'},
id:{lot:(n,m)=>'Area parkir terdekat "'+n+'" berjarak '+m+'m dari toilet',space:m=>'petak parkir pinggir jalan terdekat '+m+'m dari toilet',walk:min=>'jalan kaki ~'+min+' menit',none:'Tidak ada data parkir dalam 300m'},
vi:{lot:(n,m)=>'Bãi đậu xe gần nhất "'+n+'" cách nhà vệ sinh '+m+'m',space:m=>'chỗ đậu ven đường gần nhất cách '+m+'m',walk:min=>'đi bộ ~'+min+' phút',none:'Không có dữ liệu bãi đậu trong 300m'},
th:{lot:(n,m)=>'ลานจอดใกล้สุด "'+n+'" ห่างจากห้องน้ำ '+m+'m',space:m=>'ช่องจอดริมถนนใกล้สุดห่าง '+m+'m',walk:min=>'เดิน ~'+min+' นาที',none:'ไม่มีข้อมูลที่จอดใน 300m'},
tl:{lot:(n,m)=>'Pinakamalapit na parking lot "'+n+'" ay '+m+'m mula sa CR',space:m=>'pinakamalapit na street parking ay '+m+'m mula sa CR',walk:min=>'~'+min+' minutong lakad',none:'Walang parking data sa loob ng 300m'}};
function parkDesc(x){const p=PD[cur]||PD.en,parts=[];
 if(x.nearest_parking_m!=null)parts.push(p.lot(x.nearest_parking_name||'',x.nearest_parking_m)+'（'+p.walk(x.parking_walk_min)+'）');
 if(x.nearest_space_m!=null)parts.push(p.space(x.nearest_space_m)+'（'+p.walk(x.space_walk_min)+'）');
 return '🅿️ '+(parts.length?parts.join('；'):p.none)}
function applyLang(){const t=L();$('title').textContent=t.title;$('sub').innerHTML=t.sub;
 $('pick').textContent=t.pick;$('k1').textContent=t.k1;$('k2').textContent=t.k2;$('k3').textContent=t.k3;$('k4').textContent=t.k4;$('k5').textContent=t.k5;$('k6').textContent=t.k6;$('fAll').textContent=t.fAll;$('fDiesel').textContent=t.fDiesel;
 $('famT').textContent=t.fam;$('wcT').textContent=t.wc||'無障礙廁所';$('go').textContent=t.go;$('hint').textContent=t.hint;$('rbanner').textContent=t.rbanner||'';$('aiT').textContent=t.aiT;$('aiS').textContent=t.aiS;$('globalT').textContent=t.globalT||'';$('globalS').textContent=t.globalS||'';$('biz').textContent=t.biz||'業務合作';$('privacy').textContent=t.privacy||'';$('dataNote').textContent=t.dataNote||''}
document.querySelectorAll('[data-lang]').forEach(b=>b.onclick=()=>{
 document.querySelectorAll('[data-lang]').forEach(x=>x.classList.toggle('on',x===b));
 cur=b.dataset.lang;applyLang();if(pos)query()});
$('famBtn').onclick=()=>{family=!family;$('famBtn').classList.toggle('on',family);
 $('famBtn').setAttribute('aria-pressed',family);if(pos)query()};
$('wcBtn').onclick=()=>{wheelchair=!wheelchair;$('wcBtn').classList.toggle('on',wheelchair);
 $('wcBtn').setAttribute('aria-pressed',wheelchair);if(pos)query()};
document.querySelectorAll('[data-k]').forEach(b=>b.onclick=()=>{
 document.querySelectorAll('[data-k]').forEach(x=>x.classList.toggle('on',x===b));
 kind=b.dataset.k;$('fuelRow').classList.toggle('show',kind==='fuel');if(pos)query()});
document.querySelectorAll('[data-fuel]').forEach(b=>b.onclick=()=>{
 document.querySelectorAll('[data-fuel]').forEach(x=>x.classList.toggle('on',x===b));
 fuelSel=b.dataset.fuel;if(pos)query()});
$('go').onclick=()=>{$('out').innerHTML='<div class="msg">'+L().wait+'</div>';
 navigator.geolocation.getCurrentPosition(p=>{pos=p.coords;query()},
 ()=>{$('out').innerHTML='<div class="msg">'+L().err+'</div>'},{enableHighAccuracy:false,timeout:8000,maximumAge:60000})};
async function query(){$('out').innerHTML='<div class="msg">'+L().load+'</div>';
 let d;try{const r=await fetch(`/api/nearby?lat=${pos.latitude}&lon=${pos.longitude}&kind=${kind}&limit=5${family?'&family=1':''}${wheelchair?'&wheelchair=1':''}${kind==='fuel'&&fuelSel?'&fuel='+fuelSel:''}&src=${encodeURIComponent(SRC)}&lang=${cur}`);
 d=await r.json()}catch(e){d={results:[],note:'😢 查詢失敗，請再點一次 / Search failed, tap again'}}
 const t=L(),role={首選:[t.first,''],備案:[t.backup,'backup'],其他:[t.other,'other']};
 if(!(d.results||[]).length){$('out').innerHTML='<div class="msg">'+((kind==='fuel'&&fuelSel&&t.fuelNone)?t.fuelNone:(wheelchair&&t.wcNone)?t.wcNone:(family&&t.famNone)?t.famNone:(d.note||'😢 附近查不到，換個位置再試 / Nothing found nearby'))+'</div>';return}
 lastRes=d.results||[];selReason={};
 $('out').innerHTML=lastRes.map((x,i)=>`<div class="card${x.role==='首選'?' first':''}">
 ${x.role?`<span class="role ${role[x.role][1]}">${role[x.role][0]}</span>`:''}
 <div class="name">${esc(x.name)}</div><div class="dist">📍 ${x.distance_m}m</div>${x.requires_purchase?`<span class="buy">${t.buy}</span>`:''}${x.family_friendly?`<span class="fambadge">${t.famYes}${x.family_features&&x.family_features.length?'：'+esc(x.family_features.join('、')):''}</span>`:''}${x.wheelchair_accessible?`<span class="wcbadge">${t.wcYes||'♿ 有無障礙廁所'}</span>`:''}${x.report_warning?`<div class="warn">${esc(cur==='zh'?x.report_warning:(x.report_warning_en||x.report_warning))}</div>`:''}${x.toilet_desc?`<div class="desc">${esc(cur==='zh'?x.toilet_desc:(x.desc_en||x.toilet_desc))}</div>`:``}
 ${x.park_label?`<span class="park">🅿️ ${x.park_label}</span><div class="desc">${parkDesc(x)}</div>`:''}
 ${x.store_desc?`<div class="desc">${esc(x.store_desc)}</div>`:''}${x.fuel_desc?`<div class="desc">${esc(cur==='zh'?x.fuel_desc:(x.fuel_desc_en||x.fuel_desc))}</div>`:''}${x.has_diesel?`<span class="fuelbadge">🛢️ ${t.fDiesel}</span>`:''}
 ${x.parking_info_desc?`<div class="desc">${esc(x.parking_info_desc)}</div>`:''}${x.available_spaces!=null?`<div class="vac">${t.spaces} <b>${x.available_spaces}</b> / ${x.total_spaces}<br><span class="small">${t.upd} ${x.updated_at||''}</span></div>`:''}${x.capacity?`<span class="park">🚗 ${x.capacity} ${t.cap}</span>`:''}
 ${x.live_vacancy?`<div class="vac">${t.spaces} <b>${x.live_vacancy.available_spaces}</b> / ${x.live_vacancy.total_spaces}<br>${x.live_vacancy.lot}<br><span class="small">${t.upd} ${x.updated_at||''}</span></div>`:''}
 <div class="nav"><a class="drive" href="${x.navigate_drive}">${t.drive}</a><a class="walk" href="${x.navigate_walk}">${t.walk}</a></div>
 <button class="report" onclick="toggleReport(${i})">${t.report}</button>
 <div class="rbox" id="rb${i}"><p>${t.rq}</p><div class="reasons">${Object.entries(t.reasons).map(([r,label])=>`<button onclick="pickReason(${i},'${r}',this)">${label}</button>`).join('')}</div>
 <input id="rn${i}" maxlength="200" placeholder="${t.rnote}">
 <button class="rsend" onclick="sendReport(${i},this)">${t.rsend}</button><div class="rdone" id="rd${i}"></div></div></div>`).join('')
 +`<p class="small" style="margin-top:14px">${d.note||''}</p>`}
</script></html>"""

def ai_html():
    import urllib.parse as up
    q = up.quote(AI_PROMPT)
    cards = [
        ("ChatGPT", f"https://chatgpt.com/?q={q}", "💬", "#10a37f", "OpenAI 的 AI"),
        ("Claude", f"https://claude.ai/new?q={q}", "🧡", "#d97757", "溫柔好聊的 AI"),
        ("Gemini", f"https://gemini.google.com/app?q={q}", "✨", "#4285f4", "Google 的 AI"),
    ]
    btns = "".join(
        f'<a class="card" href="{u}" style="background:{c}">'
        f'<span class="ico">{i}</span><span class="txt"><b>{n}</b><small>{d}</small></span>'
        f'<span class="go">點我開始 ›</span></a>'
        for n, u, i, c, d in cards)
    return f"""<!doctype html><html lang="zh-Hant"><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>問 AI 找好停車的廁所</title>
<style>
*{{box-sizing:border-box}}body{{font-family:system-ui,-apple-system,"PingFang TC","Microsoft JhengHei",sans-serif;
margin:0;background:#fff7ed;color:#1f2937}}
.wrap{{max-width:560px;margin:0 auto;padding:24px 18px 44px;text-align:center}}
.hero{{font-size:76px;line-height:1.1;margin:6px 0 2px}}
h1{{font-size:32px;line-height:1.35;margin:6px 0 8px}}
.sub{{font-size:19px;color:#4b5563;line-height:1.6;margin:0 0 6px}}
.badges{{display:flex;gap:8px;justify-content:center;flex-wrap:wrap;margin:14px 0 20px}}
.badges span{{background:#fff;border:2px solid #fed7aa;color:#9a3412;font-weight:700;
padding:7px 14px;border-radius:999px;font-size:16px}}
.steps{{display:flex;gap:8px;justify-content:space-between;margin:4px 0 22px}}
.step{{flex:1;background:#fff;border-radius:20px;padding:14px 4px 12px;box-shadow:0 2px 10px #00000014}}
.step .n{{width:34px;height:34px;line-height:34px;margin:0 auto 6px;border-radius:50%;
background:#f97316;color:#fff;font-weight:800;font-size:18px}}
.step .e{{font-size:34px;line-height:1.2}}
.step p{{margin:4px 0 0;font-size:16px;font-weight:700;line-height:1.4}}
.pick{{font-size:22px;font-weight:800;margin:0 0 12px}}
.card{{display:flex;align-items:center;gap:14px;text-align:left;color:#fff;text-decoration:none;
border-radius:24px;padding:20px 18px;margin:0 0 14px;min-height:96px;
box-shadow:0 6px 18px #00000026}}
.card:active{{transform:scale(.98)}}
.ico{{font-size:46px;background:#ffffff33;border-radius:50%;width:72px;height:72px;flex:0 0 72px;
display:flex;align-items:center;justify-content:center}}
.txt{{flex:1}}.txt b{{display:block;font-size:29px;line-height:1.2}}
.txt small{{font-size:16px;opacity:.92}}
.go{{font-size:18px;font-weight:800;background:#ffffff;color:#1f2937;
padding:10px 13px;border-radius:999px;white-space:nowrap}}
.bubble{{background:#fff;border-radius:24px;padding:18px;margin:22px 0 8px;
box-shadow:0 2px 10px #00000014;text-align:left}}
.bubble p{{margin:0 0 8px;font-size:17px;color:#6b7280}}
.bubble b{{font-size:23px;line-height:1.5}}
details{{margin-top:20px;text-align:left;background:#ffffffaa;border-radius:16px;padding:14px 16px}}
summary{{font-size:17px;font-weight:700;cursor:pointer;color:#9a3412}}
details p{{font-size:15px;color:#4b5563;line-height:1.7}}
textarea{{width:100%;height:110px;border-radius:12px;padding:12px;font-size:14px}}
.copy{{width:100%;padding:15px;border:0;border-radius:14px;background:#f97316;color:#fff;
font-size:18px;font-weight:800;margin-top:10px}}
code{{word-break:break-all;color:#0369a1}}
.back{{display:inline-block;margin-top:22px;font-size:18px;font-weight:700;color:#0369a1}}
@media(max-width:420px){{.go{{display:none}}.hero{{font-size:64px}}h1{{font-size:28px}}}}
</style>
<div class="wrap">
<div class="hero">🚻🅿️</div>
<h1>問 AI：<br>哪裡有好停車的廁所？</h1>
<p class="sub">不用下載 App、不用註冊<br>點一下下面的 AI 就好</p>
<div class="badges"><span>✅ 打開就能用</span><span>✅ 30 秒完成</span><span>✅ 不用下載</span></div>
<div class="steps">
<div class="step"><div class="n">1</div><div class="e">👆</div><p>點你的 AI</p></div>
<div class="step"><div class="n">2</div><div class="e">➤</div><p>按送出</p></div>
<div class="step"><div class="n">3</div><div class="e">🚻</div><p>問廁所在哪</p></div>
</div>
<p class="pick">👇 你平常用哪一個 AI？點它</p>
{btns}
<div class="bubble"><p>💬 之後這樣問它就可以：</p>
<b>「我附近哪裡有<br>好停車的廁所？」</b></div>
<details><summary>🙋 點了沒反應？點這裡看</summary>
<p>如果 AI 沒有自動出現文字，把下面這段複製起來，貼給 AI 送出就好。</p>
<textarea id="p" readonly>{html.escape(AI_PROMPT)}</textarea>
<button class="copy" onclick="navigator.clipboard.writeText(document.getElementById('p').value);this.textContent='✅ 複製好了，去貼給 AI'">📋 複製這段話</button>
</details>
<details><summary>🛠️ 給懂電腦的人（一般人不用看）</summary>
<p>自建 GPT 的 Actions 匯入：<br><code>{BASE}/openapi.json</code><br>
Muse / MCP 下載：<a href="https://github.com/fujiken7767-maker/park-and-pee">GitHub park-and-pee</a></p>
</details>
<p class="small" style="color:#6b7280;font-size:15px;margin-top:22px">業務合作：<a href="mailto:airi@amrie.tw" style="color:#0369a1">airi@amrie.tw</a></p>
<a class="back" href="/">← 不用 AI，直接在這裡找廁所</a>
</div></html>"""


# ---- SEO 資料頁（Ken 2026-12-30）：縣市×行政區「好停車的廁所」----
# 每頁真實資料彙總（OSM 收錄數＋清單＋停車距離＋親子標記），不做薄內容農場：
# 資料太少（中心1.6km內公廁<3）自動 noindex；每日放行一批（預設5頁/天，
# PARKPEE_SEO_START 起算、PARKPEE_SEO_PER_DAY 可調），未放行 404 不進 sitemap。
# 即時空位不寫死在頁面（會過期），導回首頁即時查詢；頁面資料快取6小時。
SEO_CITIES = {
 "kaohsiung": ("高雄市", [
  ("苓雅區","lingya",22.621,120.315),("三民區","sanmin",22.648,120.322),
  ("左營區","zuoying",22.687,120.295),("鳳山區","fengshan",22.626,120.356),
  ("鼓山區","gushan",22.653,120.276),("前鎮區","qianzhen",22.595,120.316),
  ("新興區","xinxing",22.632,120.300),("楠梓區","nanzi",22.727,120.324),
  ("小港區","xiaogang",22.565,120.337),("前金區","qianjin",22.626,120.288),
  ("鹽埕區","yancheng",22.626,120.282),("旗津區","qijin",22.607,120.270),
  ("仁武區","renwu",22.692,120.347),("大寮區","daliao",22.601,120.393),
  ("鳥松區","niaosong",22.654,120.360),("岡山區","gangshan",22.797,120.295),
  ("大社區","dashe",22.730,120.355),("橋頭區","qiaotou",22.758,120.305),
  ("大樹區","dashu",22.694,120.421),("林園區","linyuan",22.506,120.410),
  ("路竹區","luzhu",22.857,120.262),("燕巢區","yanchao",22.793,120.356),
  ("梓官區","ziguan",22.752,120.262),("湖內區","hunei",22.895,120.216),
  ("茄萣區","qieding",22.910,120.185),("阿蓮區","alian",22.882,120.328),
  ("旗山區","qishan",22.889,120.482),("美濃區","meinong",22.898,120.545),
  ("彌陀區","mituo",22.775,120.247),("永安區","yongan",22.822,120.238),
  ("田寮區","tianliao",22.887,120.369),("內門區","neimen",22.968,120.470),
  ("六龜區","liugui",23.002,120.633),("杉林區","shanlin",23.074,120.537),
  ("甲仙區","jiaxian",23.082,120.591),("桃源區","taoyuan",23.159,120.771),
  ("那瑪夏區","namaxia",23.263,120.696),("茂林區","maolin",22.888,120.659)]),
 "taipei": ("台北市", [
  ("中正區","zhongzheng",25.032,121.519),("大安區","daan",25.026,121.543),
  ("信義區","xinyi",25.033,121.564),("中山區","zhongshan",25.064,121.526),
  ("松山區","songshan",25.060,121.557),("萬華區","wanhua",25.032,121.500),
  ("大同區","datong",25.063,121.513),("士林區","shilin",25.093,121.525),
  ("北投區","beitou",25.132,121.501),("內湖區","neihu",25.083,121.589),
  ("南港區","nangang",25.055,121.607),("文山區","wenshan",24.989,121.570)]),
}
def _seo_order():
    """放行順序：高雄/台北交錯（Ken 在高雄先行、台北流量大），
    核心區在前（清單已依人口/熱鬧度排），每天放行一批。"""
    kh = [("kaohsiung", d) for d in SEO_CITIES["kaohsiung"][1]]
    tp = [("taipei", d) for d in SEO_CITIES["taipei"][1]]
    out = []
    while kh or tp:
        for src in (kh, tp):
            if src: out.append(src.pop(0))
    return out
def _seo_release():
    """(已放行 set[(city,slug)], {key: 放行日期iso})；env 可覆寫供測試。"""
    import datetime as _dt
    try:
        from zoneinfo import ZoneInfo
        today = _dt.datetime.now(ZoneInfo("Asia/Taipei")).date()
    except Exception:
        today = _dt.datetime.now(_dt.timezone(_dt.timedelta(hours=8))).date()
    if os.environ.get("PARKPEE_SEO_TODAY"):
        today = _dt.date.fromisoformat(os.environ["PARKPEE_SEO_TODAY"])
    start = _dt.date.fromisoformat(os.environ.get("PARKPEE_SEO_START", "2026-12-31"))
    per = max(1, int(os.environ.get("PARKPEE_SEO_PER_DAY", "5")))
    order = _seo_order(); dates = {}
    for i, (city, d) in enumerate(order):
        dates[(city, d[1])] = (start + _dt.timedelta(days=i // per)).isoformat()
    if os.environ.get("PARKPEE_SEO_RELEASE_ALL") == "1":
        return set(dates), dates
    return {k for k, v in dates.items() if v <= today.isoformat()}, dates
def _seo_data(lat, lon):
    """區中心1.6km真實彙總：一支 Overpass（走 gateway 24h快取）算
    公廁/停車場/超商/親子標記數＋好停車清單。不打 Google Places（護額度）、
    不寫死即時空位（過期資料傷 SEO 與信任），即時查詢導回首頁。"""
    glat, glon = round(lat, 3), round(lon, 3)
    # 場所只抓命名/排除需要的（不抓餐飲，市區會塞爆上限截斷廁所，2026-12-30 實測）
    venue_sels = ['nwr["amenity"~"^(fuel|police|library|marketplace)$"]',
                  'nwr["shop"~"^(convenience|supermarket|department_store|mall)$"]',
                  'nwr["railway"="station"]', 'nwr["leisure"="park"]',
                  'nwr["amenity"~"^(school|university|college|kindergarten|language_school)$"]',
                  'nwr["building"~"^(school|university|college|kindergarten)$"]']
    q = ('[out:json][timeout:8];('
         f'nwr["amenity"="toilets"](around:1600,{glat},{glon});'
         f'nwr["amenity"="parking"](around:1600,{glat},{glon});'
         + "".join(f'{s}(around:1600,{glat},{glon});' for s in venue_sels)
         + ');out center 800;')
    els = _overpass(q)
    t_els = [e for e in els if (e.get("tags") or {}).get("amenity") == "toilets"]
    p_els = [e for e in els if (e.get("tags") or {}).get("amenity") == "parking"
             and (e.get("tags") or {}).get("parking") not in STREET_PARKING]
    c_els = [e for e in els if (e.get("tags") or {}).get("shop") == "convenience"]
    venues = _venues_from(els)
    toilets = _osm(lat, lon, "toilet", 1600, 300, els=t_els, venues=venues)
    parking = _osm(lat, lon, "parking", 1600, 400, els=p_els, venues=[])
    for t in toilets:
        pk = sorted(((round(_hav(t["lat"], t["lon"], p["lat"], p["lon"])), p)
                    for p in parking), key=lambda x: x[0])
        pk = [(d, p) for d, p in pk if d <= 300]
        t["nearest_parking_m"] = pk[0][0] if pk else None
        t["nearest_parking_name"] = pk[0][1]["name"] if pk else None
    toilets.sort(key=lambda x: (x["nearest_parking_m"] is None,
                                x["nearest_parking_m"] or 9999, x["distance_m"]))
    return {"toilets_n": len(toilets), "parking_n": len(parking),
            "convenience_n": len(c_els),
            "family_n": sum(1 for t in toilets if t.get("family_friendly")),
            "good_n": sum(1 for t in toilets
                          if t["nearest_parking_m"] is not None
                          and t["nearest_parking_m"] <= 150),
            "items": toilets[:10]}
def _seo_page(city, slug):
    released, dates = _seo_release()
    if (city, slug) not in released:
        return None
    city_zh, districts = SEO_CITIES[city]
    dist = next((d for d in districts if d[1] == slug), None)
    if not dist:
        return None
    dzh, _, lat, lon = dist
    try:
        data = cached(("seo", city, slug), lambda: _seo_data(lat, lon), ttl=21600)
    except Exception:
        data = {"toilets_n": 0, "parking_n": 0, "convenience_n": 0,
                "family_n": 0, "good_n": 0, "items": []}
    thin = data["toilets_n"] < 3   # 資料太少不硬上索引，避免薄內容
    url = f"{BASE}/seo/{city}/{slug}"
    title = f"{city_zh}{dzh}找廁所｜附近公廁・親子廁所・停車場廁所整理"
    desc = (f"{city_zh}{dzh}找廁所：附近廁所、公廁、親子廁所與停車場廁所整理。{dzh}中心周邊1.6公里收錄 {data['toilets_n']} 處公廁、"
            f"{data['parking_n']} 處停車場，其中 {data['good_n']} 處廁所300公尺內好停車、"
            f"{data['family_n']} 處有親子廁所/尿布台標記。點進來用你的位置查即時空位。")
    rows = ""
    for t in data["items"]:
        pk = (f"最近停車場「{html.escape(str(t['nearest_parking_name']))}」"
              f"離廁所 {t['nearest_parking_m']} 公尺" if t.get("nearest_parking_m") is not None
              else "300公尺內查無停車場資料")
        fam = f"<br>{html.escape(t.get('family_desc') or '')}" if t.get("family_friendly") else ""
        rows += (f"<li><b>{html.escape(str(t['name']))}</b>（離{dzh}中心約 "
                 f"{t['distance_m']} 公尺）<br>{html.escape(t.get('toilet_desc') or '')}"
                 f"<br>🅿️ {pk}{fam} "
                 f"<a href=\"{html.escape(t['navigate_drive'], quote=True)}\">開車導航</a></li>")
    if not rows:
        rows = "<li>這一區目前收錄資料較少，建議直接用首頁以你的位置即時查詢。</li>"
    siblings = "".join(
        f'<a href="/seo/{city}/{d[1]}">{city_zh}{d[0]}</a> '
        for d in districts if d[1] != slug and (city, d[1]) in released)
    ld = {"@context": "https://schema.org", "@type": "WebPage",
          "name": title, "description": desc, "url": url,
          "inLanguage": "zh-Hant",
          "about": {"@type": "Place", "name": f"{city_zh}{dzh}",
                    "geo": {"@type": "GeoCoordinates", "latitude": lat,
                            "longitude": lon}},
          "mainEntity": {"@type": "ItemList",
              "itemListElement": [{"@type": "ListItem", "position": i + 1,
                  "name": t["name"]} for i, t in enumerate(data["items"])]}}
    faq = {"@context": "https://schema.org", "@type": "FAQPage",
      "mainEntity": [
        {"@type": "Question", "name": f"{city_zh}{dzh}附近廁所哪裡找？哪裡有公廁？",
         "acceptedAnswer": {"@type": "Answer", "text":
           f"本頁整理{dzh}中心周邊1.6公里 {data['toilets_n']} 處公廁，"
           f"其中 {data['good_n']} 處300公尺內有停車場；即時空位請用首頁以你的位置查詢。"}},
        {"@type": "Question", "name": f"{dzh}有親子廁所或尿布台嗎？",
         "acceptedAnswer": {"@type": "Answer", "text":
           f"目前有 {data['family_n']} 處親子標記；附近查不到有親子標記的廁所，資料有限不代表現場沒有，可關掉親子篩選看全部。"}}]}
    return f"""<!doctype html><html lang="zh-Hant"><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>{html.escape(title)}｜好停車的廁所 park-and-pee</title>
<meta name="description" content="{html.escape(desc, quote=True)}">
<link rel="canonical" href="{url}">
{'<meta name="robots" content="noindex,follow">' if thin else ''}
<meta property="og:title" content="{html.escape(title, quote=True)}">
<meta property="og:description" content="{html.escape(desc, quote=True)}">
<meta property="og:type" content="website"><meta property="og:url" content="{url}">
<meta property="og:image" content="{BASE}/og.png">
<script type="application/ld+json">{json.dumps(ld, ensure_ascii=False)}</script>
<script type="application/ld+json">{json.dumps(faq, ensure_ascii=False)}</script>
<style>body{{font-family:system-ui,"PingFang TC","Microsoft JhengHei",sans-serif;
margin:0;background:#fff7ed;color:#1f2937;line-height:1.7}}
.wrap{{max-width:720px;margin:0 auto;padding:24px 18px 44px}}
h1{{font-size:30px;line-height:1.4}}li{{margin:0 0 16px;font-size:18px}}
.cta{{display:block;text-align:center;background:#22c55e;color:#fff;font-size:24px;
font-weight:800;text-decoration:none;padding:20px;border-radius:20px;margin:22px 0}}
.small{{color:#6b7280;font-size:14px}}.stats{{display:flex;gap:10px;flex-wrap:wrap}}
.stats div{{background:#fff;border:2px solid #fed7aa;border-radius:16px;padding:12px 16px;
font-weight:800;font-size:18px}}</style>
<div class="wrap"><p><a href="/">🚻🅿️ 好停車的廁所</a> › <a href="/seo">各區整理</a>
› {city_zh}{dzh}</p>
<h1>{city_zh}{dzh}找廁所</h1>
<p>{city_zh}{dzh}附近廁所、公廁、親子廁所與停車場廁所整理。開車經過{dzh}突然想上廁所，最怕找得到廁所卻停不了車。這頁整理{dzh}中心
周邊 1.6 公里的公廁與停車場距離，數字來自 OpenStreetMap 社群收錄，
{dates.get((city, slug), '')} 上線、資料每 6 小時更新彙總。</p>
<div class="stats"><div>🚻 公廁 {data['toilets_n']} 處</div>
<div>🅿️ 停車場 {data['parking_n']} 處</div>
<div>✅ 好停車 {data['good_n']} 處</div>
<div>👶 親子標記 {data['family_n']} 處</div>
<div>🏪 超商 {data['convenience_n']} 間</div></div>
<a class="cta" href="/?src=seo">📍 用我現在的位置查即時空位</a>
<h2>{dzh}附近公廁清單（依停車方便度排）</h2><ol>{rows}</ol>
<p>親子標記 {data['family_n']} 處。附近查不到有親子標記的廁所，資料有限不代表現場沒有，可關掉親子篩選看全部。</p>
<h2>其他區</h2><p>{siblings or '陸續上線中'}</p>
<p class="small">資料：© OpenStreetMap contributors (ODbL)；即時空位：交通部 TDX 平臺
（首頁查詢，延遲1-5分鐘，現場為準）。建檔/社群資料，非即時狀態，現場為準。業務合作：
<a href="mailto:airi@amrie.tw">airi@amrie.tw</a></p></div></html>"""
def _seo_index():
    released, dates = _seo_release()
    secs = ""
    for city, (city_zh, districts) in SEO_CITIES.items():
        links = "".join(f'<li><a href="/seo/{city}/{d[1]}">{city_zh}{d[0]}找廁所</a></li>'
                        for d in districts if (city, d[1]) in released)
        if links:
            secs += f"<h2>{city_zh}</h2><ul>{links}</ul>"
    return f"""<!doctype html><html lang="zh-Hant"><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>找廁所｜各縣市附近公廁・親子廁所整理｜好停車的廁所 park-and-pee</title>
<meta name="description" content="找廁所、附近廁所、公廁、親子廁所、停車場廁所：依縣市行政區整理高雄、台北各區附近公廁與停車場，點進來用你的位置查即時空位。">
<link rel="canonical" href="{BASE}/seo">
<meta property="og:title" content="找廁所｜各縣市附近公廁整理">
<meta property="og:type" content="website"><meta property="og:url" content="{BASE}/seo">
<meta property="og:image" content="{BASE}/og.png">
<style>body{{font-family:system-ui,"PingFang TC",sans-serif;margin:0;background:#fff7ed;
color:#1f2937;line-height:1.8}}.wrap{{max-width:720px;margin:0 auto;padding:24px 18px 44px}}
li{{font-size:19px}}</style>
<div class="wrap"><p><a href="/">🚻🅿️ 好停車的廁所</a></p>
<h1>找廁所：各縣市附近公廁整理</h1>
<p>找廁所、附近廁所、公廁、親子廁所、停車場廁所，依行政區整理，每天新增一批區。急著找廁所，
直接回首頁用你的位置查即時空位最快。</p>{secs or '<p>陸續上線中。</p>'}
<p>業務合作：<a href="mailto:airi@amrie.tw">airi@amrie.tw</a></p></div></html>"""
def _sitemap_xml():
    released, dates = _seo_release()
    urls = [(BASE + "/", None, "daily"), (BASE + "/ai", None, "weekly"),
            (BASE + "/seo", None, "daily")]
    for city, slug in sorted(released, key=lambda k: dates[k]):
        urls.append((f"{BASE}/seo/{city}/{slug}", dates[(city, slug)], "weekly"))
    body = "".join("<url><loc>" + html.escape(u) + "</loc>"
                   + (f"<lastmod>{d}</lastmod>" if d else "")
                   + f"<changefreq>{f}</changefreq></url>" for u, d, f in urls)
    return ('<?xml version="1.0" encoding="UTF-8"?>'
            '<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">'
            + body + "</urlset>")
ROBOTS_TXT = ("User-agent: *\nAllow: /\nDisallow: /stats\nDisallow: /tdx-\n"
              f"Sitemap: {BASE}/sitemap.xml\n")


LLMS_TXT = ("# park-and-pee 好停車的廁所\n"
    "Taiwan nearby toilet / toilet with easy parking / parking space (street-side) / "
    "parking lot / convenience store, TDX live parking vacancy. Free public API, no key:\n"
    f"GET {BASE}/api/nearby?lat={{lat}}&lon={{lon}}&kind=toilet_parking&limit=5\n"
    "kind: toilet | toilet_parking | parking_space | parking | convenience\n"
    f"OpenAPI: {BASE}/openapi.json\nMobile: {BASE}/  AI load: {BASE}/ai\n"
    f"District pages (Kaohsiung/Taipei): {BASE}/seo  Sitemap: {BASE}/sitemap.xml\n"
    "Attribution: OpenStreetMap contributors ODbL; store/venue names: Google Places; live vacancy: 交通部 TDX 平臺. "
    "Vacancy lags 1-5 min, on-site conditions prevail.\n"
    "Business inquiries: airi@amrie.tw\n")

class H(BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass
    def reply(self, code, body, ctype="application/json", cache="no-store"):
        b = body.encode() if isinstance(body, str) else body
        self.send_response(code)
        self.send_header("Content-Type",
                         ctype if ctype.startswith("image/") else ctype + "; charset=utf-8")
        self.send_header("Cache-Control", cache)
        self.send_header("Access-Control-Allow-Origin", "*")
        self.end_headers(); self.wfile.write(b)
    def do_GET(self):
        u = urllib.parse.urlparse(self.path); q = urllib.parse.parse_qs(u.query)
        try:
            if u.path == "/tdx-setup":
                tok = q.get("token", [""])[0]
                if load_creds()[0] and _diag["storage"] == "env":
                    return self.reply(200, "✅ TDX 已用環境變數永久保存，之後全自動。", "text/plain")
                if not setup_ok(tok):
                    return self.reply(410, "設定連結不完整，請用 Airi 給的完整連結。", "text/plain")
                form = f"""<!doctype html><meta name=viewport content="width=device-width,initial-scale=1">
<title>TDX 設定</title><div style="font-family:sans-serif;max-width:560px;margin:40px auto;padding:0 16px">
<h2>TDX 設定驗證</h2>
<p>貼 TDX「API 金鑰內容」那組 Client Id 和 Client Secret（不要 MQTT 那組）。
這頁只驗證金鑰通不通；永久保存改用服務環境變數（Airi 設定），
設好後這頁自動失效，之後全自動。</p>
<form method=post action=/tdx-setup>
<input type=hidden name=token value="{html.escape(tok, quote=True)}">
<p>Client Id<br><input name=client_id style="width:100%;padding:10px" autocomplete=off required></p>
<p>Client Secret<br><input name=client_secret type=password style="width:100%;padding:10px" autocomplete=off required></p>
<button style="padding:12px 28px;font-size:16px">送出並驗證</button></form></div>"""
                return self.reply(200, form, "text/html")
            if u.path == "/tdx-health":
                cid, _ = load_creds(); ok = False
                if cid:
                    try: token(); ok = True
                    except Exception: ok = False
                ecid, esec = env_creds()
                gw = {} if cid else gateway_health()
                gw_ok = bool(gw.get("configured") and gw.get("token_ok"))
                storage = _diag["storage"] if cid else ("oracle-gateway" if gw_ok else "none")
                return self.reply(200, json.dumps({
                    "configured": bool(cid) or gw_ok, "token_ok": ok or gw_ok,
                    "storage": storage,
                    "persistent": storage in ("env", "oracle-gateway"),
                    "env_configured": bool(ecid and esec),
                    "gateway_configured": gw_ok,
                    "setup_needed": not (bool(cid) or gw_ok)}))
            if u.path == "/tdx-parking":
                city = q.get("city", ["Kaohsiung"])[0]
                if city not in CITIES: return self.reply(400, '{"error":"bad city"}')
                data = cached(("parking", city), lambda: api_get(
                    f"/api/basic/v1/Parking/OffStreet/ParkingAvailability/City/{city}",
                    {"$top": 1000, "$format": "JSON"}))
                return self.reply(200, json.dumps(data, ensure_ascii=False))
            if u.path == "/tdx-carparks":
                ll = _lat_lon(q)
                if ll is None: return self.reply(400, '{"error":"bad lat/lon"}')
                lat, lon = ll
                radius = min(int(q.get("radius", ["1000"])[0]), 3000)
                city = q.get("city", [_city_of(lat, lon)])[0]
                if city not in CITIES: return self.reply(400, '{"error":"bad city"}')
                key = ("carparks", city, round(lat, 3), round(lon, 3), radius)
                data = cached(key, lambda: api_get(
                    f"/api/basic/v1/Parking/OffStreet/CarPark/City/{city}",
                    {"$spatialFilter": f"nearby({lat},{lon},{radius})", "$top": 200, "$format": "JSON"}),
                    ttl=3600)
                return self.reply(200, json.dumps(data, ensure_ascii=False))
            if u.path == "/stats":
                tok = q.get("token", [""])[0]
                if not tok:
                    return self.reply(404, '{"error":"not found"}')
                code, summary = _fetch_stats_summary(tok)
                if code != 200 or summary is None:
                    return self.reply(404 if code == 404 else 502,
                                      '{"error":"not found"}')
                return self.reply(200, stats_html(summary), "text/html")
            if u.path == "/":
                return self.reply(200, MOBILE_HTML.replace("__BASE__", BASE), "text/html")
            if u.path == "/og.png":
                return self.reply(200, base64.b64decode(OG_PNG_B64), "image/png",
                                  cache="public, max-age=86400")
            if u.path == "/ai":
                return self.reply(200, ai_html(), "text/html")
            if u.path == "/openapi.json":
                return self.reply(200, json.dumps(openapi_doc(), ensure_ascii=False))
            if u.path == "/robots.txt":
                return self.reply(200, ROBOTS_TXT, "text/plain",
                                  cache="public, max-age=86400")
            if u.path == "/sitemap.xml":
                return self.reply(200, _sitemap_xml(), "application/xml",
                                  cache="public, max-age=3600")
            if u.path == "/seo":
                return self.reply(200, _seo_index(), "text/html",
                                  cache="public, max-age=3600")
            if u.path.startswith("/seo/"):
                parts = u.path.strip("/").split("/")
                page = _seo_page(parts[1], parts[2]) if len(parts) == 3 else None
                if page is None:
                    return self.reply(404, '{"error":"not found"}')
                return self.reply(200, page, "text/html",
                                  cache="public, max-age=21600")
            if u.path == "/llms.txt":
                return self.reply(200, LLMS_TXT, "text/plain")
            if u.path == "/api/nearby":
                ll = _lat_lon(q)
                if ll is None: return self.reply(400, '{"error":"bad lat/lon"}')
                lat, lon = ll
                kind = q.get("kind", ["toilet_parking"])[0]
                if kind not in list(KINDS)+["toilet_parking"]:
                    return self.reply(400, '{"error":"bad kind"}')
                limit = min(int(q.get("limit", ["5"])[0]), 10)
                family = q.get("family", ["0"])[0].lower() in ("1", "true", "yes")
                fuel = q.get("fuel", [""])[0].lower()
                fuel = fuel if fuel in ("diesel", "ethanol") else None
                wheelchair = q.get("wheelchair", ["0"])[0].lower() in ("1", "true", "yes")
                try:
                    data = cached(("nearby", round(lat,3), round(lon,3), kind, limit, family, wheelchair, fuel),
                                  lambda: nearby_api(lat, lon, kind, 1500, limit, family=family, wheelchair=wheelchair, fuel=fuel), ttl=180)
                except Exception:
                    # 上游暫時掛掉回空結果＋說明（不快取失敗），不丟 502
                    data = {"source": "OpenStreetMap contributors, ODbL", "tdx_live": False,
                            "note": "資料暫時查不到，請稍後再點一次", "results": []}
                try:  # 彙總統計 fire-and-forget，失敗不影響回應
                    _send_stats(kind, _city_of(lat, lon),
                                _district_of(data.get("results")),
                                q.get("src", [""])[0],
                                q.get("lang", [""])[0],
                                _device_of(self.headers.get("User-Agent", "")),
                                len(data.get("results") or []),
                                _visitor_hash(
                                    self.headers.get("X-Forwarded-For", "")
                                    .split(",")[0].strip()
                                    or self.client_address[0]))
                except Exception:
                    pass
                return self.reply(200, json.dumps(data, ensure_ascii=False))
            return self.reply(404, '{"error":"not found"}')
        except Exception as e:
            return self.reply(502, json.dumps({"error": type(e).__name__}))
    def do_POST(self):
        u = urllib.parse.urlparse(self.path)
        if u.path == "/api/report":
            n = min(int(self.headers.get("Content-Length", 0)), 8192)
            try:
                d = json.loads(self.rfile.read(n).decode() or "{}")
            except Exception:
                return self.reply(400, '{"error":"bad json"}')
            d["reporter_ip"] = (self.headers.get("X-Forwarded-For","").split(",")[0].strip()
                                or self.client_address[0])
            d["reporter_ua"] = self.headers.get("User-Agent","")
            try:
                req = urllib.request.Request(GATEWAY + "/tdx-report",
                    data=json.dumps(d).encode(),
                    headers={"Content-Type":"application/json",
                             "User-Agent":"park-and-pee/0.5"})
                with urllib.request.urlopen(req, timeout=8) as r:
                    out = r.read().decode(); code = r.status
            except urllib.error.HTTPError as e:
                out, code = e.read().decode(), e.code
            except Exception:
                return self.reply(502, json.dumps({"ok":False,
                    "message":"回報暫時送不出去，請稍後再試"}, ensure_ascii=False))
            if code == 200:
                _corr_cache["ts"] = 0; _cache.clear()  # 修正盡快生效
            return self.reply(code, out)
        if u.path != "/tdx-setup":
            return self.reply(404, '{"error":"not found"}')
        n = min(int(self.headers.get("Content-Length", 0)), 8192)
        form = urllib.parse.parse_qs(self.rfile.read(n).decode())
        tok = form.get("token", [""])[0]
        cid = form.get("client_id", [""])[0].strip()
        sec = form.get("client_secret", [""])[0].strip()
        if not setup_ok(tok):
            return self.reply(410, "設定連結已失效或已完成設定。", "text/plain")
        if not cid or not sec:
            return self.reply(400, "Id 和 Secret 都要貼。", "text/plain")
        try:
            exchange(cid, sec)
        except Exception:
            return self.reply(400, "驗證失敗（invalid）：沒存任何東西。確認是 API 那組（不要 MQTT）、沒多空白，再試一次。", "text/plain")
        persisted, where = save_creds(cid, sec)
        _mem.pop("token", None); _cache.clear()
        if persisted:
            return self.reply(200, "✅ TDX 設定完成，驗證通過並已用環境變數永久保存，"
                                   "之後部署/重啟都不會掉，可以關掉這頁。", "text/plain")
        return self.reply(200, "⚠️ 金鑰驗證通過、現在可以用，但還沒永久保存"
                               f"（{where}），部署或重啟後會掉。"
                               "不用再貼，Airi 改用服務環境變數保存並驗證。", "text/plain")

if __name__ == "__main__":
    port = int(os.environ.get("PORT", "8080"))
    ThreadingHTTPServer(("0.0.0.0", port), H).serve_forever()
