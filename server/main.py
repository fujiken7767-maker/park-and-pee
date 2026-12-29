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
import hashlib, hmac, html, json, math, os, re, threading, time, urllib.parse, urllib.request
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
    with urllib.request.urlopen(req, timeout=20) as r:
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
        with urllib.request.urlopen(req, timeout=18) as r:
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
         "convenience": ('nwr["shop"="convenience"]', "超商")}
# 停車位 = 路邊/單格車位；停車場 = 場站式停車場（兩者分開，不混）
STREET_PARKING = {"street_side", "lane", "on_street", "street"}
CITY_BOX = [  # rough bbox city guess for TDX availability
    ("Kaohsiung", 22.4, 23.0, 120.1, 120.7), ("Tainan", 22.8, 23.4, 120.0, 120.6),
    ("Taichung", 24.0, 24.5, 120.4, 121.0), ("Taipei", 24.9, 25.3, 121.4, 121.7),
    ("NewTaipei", 24.7, 25.3, 121.2, 122.0), ("Taoyuan", 24.7, 25.1, 121.0, 121.5),
    ("Hsinchu", 24.7, 24.9, 120.9, 121.1), ("Chiayi", 23.4, 23.6, 120.3, 120.6),
    ("PingtungCounty", 21.9, 22.8, 120.3, 120.9), ("YilanCounty", 24.4, 24.9, 121.5, 122.0),
    ("Keelung", 25.0, 25.2, 121.7, 121.8), ("ChanghuaCounty", 23.8, 24.2, 120.3, 120.7)]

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
        els = json.load(urllib.request.urlopen(req, timeout=22)).get("elements", [])
        _osm_cache[q] = (time.time(), els)
        return els
    except Exception as e:
        last = e   # gateway 未更新/掛掉 → 落到直連備援，不回空
        if time.time() - t0 > 10:
            # gateway 已等滿上游逾時才失敗：直連同樣被限流只會再拖
            # 12–20 秒，直接回 stale/錯誤，不讓使用者轉圈等兩輪
            if hit:
                return hit[1]
            raise
    for host, tmo in (("https://overpass-api.de/api/interpreter", 12),
                      ("https://overpass.kumi.systems/api/interpreter", 8)):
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
        with urllib.request.urlopen(req, timeout=8) as r:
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
    q=('[out:json][timeout:12];('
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
    q=(f'[out:json][timeout:10];way["highway"]["name"]'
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
    q = ('[out:json][timeout:10];('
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

def _osm(lat, lon, kind, radius, limit, els=None, venues=None):
    sel, label = KINDS[kind]
    if els is None:
        # 座標取整到 0.001 度（約 100m 格網）＋半徑補 100m：
        # 同一帶查詢字串相同 → 命中 24h 快取，不再每點一次打一次 Overpass
        glat, glon, gr = round(lat, 3), round(lon, 3), radius + 100
        if kind == "parking_space":
            sels = ['nwr["amenity"="parking_space"]',
                    'nwr["amenity"="parking"]["parking"~"^(street_side|lane|on_street|street)$"]']
            q = ('[out:json][timeout:10];('
                 + "".join(f'{s}(around:{gr},{glat},{glon});' for s in sels)
                 + ');out center 80;')
            els = _overpass(q); venues = []
        elif kind == "toilet":
            # 廁所＋場所說明合併成一支查詢（舊版兩支並行，限流時兩支一起掛）
            q = ('[out:json][timeout:10];('
                 f'{sel}(around:{gr},{glat},{glon});'
                 + "".join(f'{s}(around:{gr},{glat},{glon});' for s in VENUE_SELS)
                 + ');out center 400;')   # 加校園場所後元素變多，上限拉高免截斷廁所
            all_els = _overpass(q)
            els = [e for e in all_els if (e.get("tags") or {}).get("amenity") == "toilets"]
            venues = _venues_from(all_els)
        else:
            q = f'[out:json][timeout:10];{sel}(around:{gr},{glat},{glon});out center 80;'
            els = _overpass(q); venues = []
    venues = venues or []
    out = []
    for e in els:
        t = e.get("tags", {})
        if kind == "parking" and t.get("parking") in STREET_PARKING:
            continue  # 路邊車位歸「停車位」，不混進「停車場」
        elat = e.get("lat") or e["center"]["lat"]; elon = e.get("lon") or e["center"]["lon"]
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
            if need_buy and "需消費" not in desc:
                desc += "（需消費才能用）"; desc_en += " (paying customers only)"
            rec.update(public_toilet=True, venue_type=vt, venue_name=vn,
                       requires_purchase=bool(need_buy),
                       toilet_desc=desc, how_to_find=desc, desc_en=desc_en)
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
    return "Kaohsiung"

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
                pts=[q for q in pts if 21<q[0]<26.5 and 119<q[1]<122.5]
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


def _nearby_api_raw(lat, lon, kind="toilet_parking", radius=1500, limit=5):
    if kind != "toilet_parking":
        if kind=="parking_space":
            try:
                tres,tlive=_tdx_onstreet(lat,lon,radius,limit)
            except Exception:
                tres,tlive=[],False
            if tres:
                return {"source":"交通部 TDX 平臺（路邊停車路段/格位/費率）","data_source":"tdx","tdx_live":bool(tlive),
                        "tdx_debug":getattr(_tdx_onstreet,"debug",None),
                        "note":"計時/計次與費率以 TDX 路段費率為準，格位編號/路名找位置，即時空位延遲1-5分鐘，現場告示為準",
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
                        "note": "即時空位延遲1-5分鐘，看updated_at，現場為準" if live else "停車場位置/費率資料，即時空位暫缺，現場為準",
                        "results": res[:limit]}
        if kind == "convenience":
            # Google 店名較新，額度內優先；失敗/額度滿降級 OSM
            gres = _google_convenience(lat, lon, radius, limit)
            if gres:
                return {"source": "Google Places", "data_source": "google",
                        "tdx_live": False, "tdx_debug": None,
                        "note": "店名/地址資料來源：Google，現場為準",
                        "results": gres}
        res=_osm(lat, lon, kind, radius, limit); live=False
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
        q = ('[out:json][timeout:10];('
             f'nwr["amenity"="toilets"](around:1300,{glat},{glon});'
             f'nwr["amenity"="parking"](around:1600,{glat},{glon});'
             + "".join(f'{s}(around:1300,{glat},{glon});' for s in VENUE_SELS)
             + ');out center 500;')   # 加校園場所後實測會撞 300 上限，拉高免截斷
        all_els = _overpass(q)
        t_els = [e for e in all_els if (e.get("tags") or {}).get("amenity") == "toilets"]
        p_els = [e for e in all_els if (e.get("tags") or {}).get("amenity") == "parking"]
        toilets = _osm(lat, lon, "toilet", 1200, 8, els=t_els, venues=_venues_from(all_els))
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
            "note": "即時空位延遲1-5分鐘，看updated_at，現場為準；首選滿了直接去備案" if live
                    else "停車為位置資料非即時空位；好停車=300m內有停車場，現場為準",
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

def nearby_api(lat, lon, kind="toilet_parking", radius=1500, limit=5):
    data = _nearby_api_raw(lat, lon, kind, radius, limit)
    try:
        corr = _corrections()
    except Exception:
        corr = []
    if not corr or not data.get("results"):
        return data
    kept, hidden = [], 0
    for x in data["results"]:
        act = None
        for c in corr:
            ck = c.get("kind")
            if not (ck == kind or (ck in ("toilet","toilet_parking")
                                   and kind in ("toilet","toilet_parking"))):
                continue
            if _hav(x["lat"], x["lon"], c["lat"], c["lon"]) <= 30:
                act = c; break
        if act and act["action"] == "hide":
            hidden += 1; continue
        if act and act["action"] == "warn":
            x["report_warning"] = "⚠️ 有人回報這裡可能不開放/不存在，現場確認；若真的不能用，點下面回報錯誤"
            x["report_warning_en"] = "⚠️ Reported as possibly closed/private; check on site"
        if act and act["action"] == "label_purchase":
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
    "（kind五選項：toilet=公廁、toilet_parking=好停車的公廁、parking_space=停車位（路邊/單格）、"
    "廁所只列對外開放的公廁，學校/福利社/私人專用廁所已排除，不要另外推薦這類廁所；"
    "parking=停車場（場站）、convenience=超商；依使用者要找的選 kind）。回覆首選與備案：名稱、距離、好停車標籤、"
    "這是什麼樣的廁所（toilet_desc：全家/加油站/警局/公廁及怎麼找）、停車離廁所多遠"
    "（parking_desc：最近停車場名稱 nearest_parking_name、離廁所 parking_to_toilet_m 公尺、走路 parking_walk_min 分鐘；"
    "最近路邊停車位離廁所 nearest_space_m 公尺）、即時空位與更新時間（live_vacancy/updated_at）、導航連結 navigate_drive。"
    "停車位講編號 space_no、位置 location_desc/street、計時或計次 fare_type 與費率 fare_desc、收費時段 charge_time（TDX 路邊資料；沒編號就用路名+導航座標找，parking_info_desc 照講）；停車場講公有/私人 lot_type、名稱、即時剩餘 available_spaces/total_spaces、費率 fare（有才講）；超商一定要講品牌＋分店名（name 已含，如 7-ELEVEN 新球庭店、全家便利商店 高雄樂活店；branch/address 有就一併講，不要只說 7-ELEVEN 或全家）。標示來源（OpenStreetMap ODbL；店名/場所名稱：Google Places；即時空位：交通部 TDX 平臺），提醒現場為準。"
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
                    "enum": ["toilet", "toilet_parking", "parking_space", "parking", "convenience"], "default": "toilet_parking"}},
                {"name": "limit", "in": "query", "schema": {"type": "integer", "default": 5}}],
            "responses": {"200": {"description": "Ranked results with distance, park label, live vacancy, navigation links"}}}},
        "/api/report": {"post": {
            "operationId": "reportError",
            "summary": "Report a wrong result (not exist / not open / private / requires purchase / name or parking wrong). Stored on Oracle, auto-correction overlay applies.",
            "requestBody": {"required": True, "content": {"application/json": {"schema": {
                "type": "object", "required": ["kind","reason","lat","lon"],
                "properties": {"kind": {"type":"string"}, "reason": {"type":"string",
                    "enum":["not_exist","not_open","private_school","requires_purchase","name_wrong","parking_wrong","other"]},
                    "name": {"type":"string"}, "lat": {"type":"number"}, "lon": {"type":"number"},
                    "note": {"type":"string"}}}}}},
            "responses": {"200": {"description": "Report received, auto-correction action"}}}}}}

MOBILE_HTML = """<!doctype html><html lang="zh-Hant"><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>好停車的廁所 park-and-pee</title>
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
.kinds{display:grid;grid-template-columns:repeat(6,1fr);gap:10px;margin:0 0 16px}
.kind{border:3px solid transparent;background:#fff;border-radius:24px;padding:16px 4px 12px;
cursor:pointer;box-shadow:0 2px 10px #00000014;font-family:inherit;min-height:104px}
.kind.wide{grid-column:span 3}.kind.narrow{grid-column:span 2}
.kind .e{font-size:40px;line-height:1.2;display:block}
.kind b{font-size:19px;line-height:1.35;display:block;margin-top:4px;color:#1f2937}
.kind.on{border-color:#f97316;background:#ffedd5}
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
.foot{margin-top:22px}
@media(max-width:420px){.hero{font-size:64px}h1{font-size:30px}.kind b{font-size:16px}
.kind .e{font-size:34px}.kind{min-height:96px}.ai .go{display:none}}
</style>
<div class="wrap">
<div class="hero">🚻🅿️</div>
<h1 id="title">好停車的廁所</h1>
<p class="sub" id="sub">急著找廁所，又怕沒地方停車？<br>點一下，馬上告訴你去哪</p>
<div class="badges"><span>✅ 免費</span><span>✅ 不用下載</span><span>✅ 即時空位</span></div>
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
</div>
<button class="big" id="go">📍 用我現在的位置找</button>
<p class="hint" id="hint">點了會問你要不要分享位置，按「允許」就好</p>
<div class="rbanner" id="rbanner">⚠️ 查到的資料有錯？查詢後每張卡片最下面都有紅色「回報錯誤」鍵，點它就會自動修正</div>
<div id="out"></div>
<a class="ai" href="/ai"><span class="ico">🤖</span>
<span><b id="aiT">用 AI 問更快</b><small id="aiS">ChatGPT / Claude / Gemini 一鍵載入</small></span>
<span class="go">點我 ›</span></a>
<p class="small foot">資料：© OpenStreetMap contributors (ODbL)；店名/場所名稱：Google Places；即時空位：交通部 TDX 平臺，延遲1-5分鐘，現場為準。<br>
<a href="https://github.com/fujiken7767-maker/park-and-pee" style="color:#0369a1">GitHub 免費下載</a>；資料有錯，點卡片上的「回報錯誤」就會自動修正。</p>
</div>
<script>
let kind='toilet_parking',pos=null,cur='zh',lastRes=[],selReason={};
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
zh:{title:'好停車的廁所',sub:'急著找廁所，又怕沒地方停車？<br>點一下，馬上告訴你去哪',pick:'👇 你要找什麼？點它',k1:'公廁',k2:'好停車的公廁',k3:'停車位',k4:'停車場',k5:'超商',cap:'個車位',go:'📍 用我現在的位置找',hint:'點了會問你要不要分享位置，按「允許」就好',wait:'📍 定位中…',load:'🔍 查詢中…',first:'⭐ 首選',backup:'備案',other:'其他',drive:'🚗 開車導航',walk:'🚶 走路導航',spaces:'即時空位',upd:'更新',lot:'停車場',err:'😢 定位失敗<br>請允許分享位置，再點一次',report:'⚠️ 資料有錯？回報錯誤',rq:'哪裡錯了？點一個',rsend:'送出回報',rnote:'補充說明（可不填）',rdone:'✅ 回報已送到 Airi，系統會自動修正，謝謝你！',rfail:'😢 回報送不出去，請稍後再試',buy:'🍽️ 需消費才能用',reasons:{not_exist:'不存在',not_open:'不開放/進不去',private_school:'學校/私人專用',requires_purchase:'需消費才可用',name_wrong:'店名/名稱錯誤',parking_wrong:'停車資訊錯誤',other:'其他錯誤'},rbanner:'⚠️ 查到的資料有錯？查詢後每張卡片最下面都有紅色「回報錯誤」鍵，點它就會自動修正',aiT:'用 AI 問更快',aiS:'ChatGPT / Claude / Gemini 一鍵載入'},
en:{title:'Toilets with Easy Parking',sub:'Need a toilet but worried about parking?<br>One tap tells you where to go',pick:'👇 What are you looking for?',k1:'Public Toilet',k2:'Public Toilet + Parking',k3:'Parking Space',k4:'Parking Lot',k5:'Store',cap:'spaces',go:'📍 Find near me',hint:'Tap Allow when asked to share your location',wait:'📍 Locating…',load:'🔍 Searching…',first:'⭐ Best',backup:'Backup',other:'More',drive:'🚗 Drive',walk:'🚶 Walk',spaces:'Live spaces',upd:'Updated',lot:'parking',err:'😢 Location failed<br>Please allow location and tap again',report:'⚠️ Wrong info? Report it',rq:'What is wrong? Tap one',rsend:'Send report',rnote:'Note (optional)',rdone:'✅ Report sent to Airi; auto-fix will apply. Thank you!',rfail:'😢 Report failed, try again later',buy:'🍽️ Paying customers only',reasons:{not_exist:'Does not exist',not_open:'Closed / cannot enter',private_school:'School / private only',requires_purchase:'Purchase required',name_wrong:'Wrong name',parking_wrong:'Wrong parking info',other:'Other'},rbanner:'⚠️ Wrong info? After searching, every card has a red Report button at the bottom — tap it to auto-fix',aiT:'Ask AI instead',aiS:'One-tap load for ChatGPT / Claude / Gemini'},
id:{title:'Toilet Mudah Parkir',sub:'Butuh toilet tapi khawatir parkir?<br>Satu ketukan, langsung tahu ke mana',pick:'👇 Mau cari apa? Ketuk',k1:'Toilet Umum',k2:'Toilet Umum + Parkir',k3:'Petak Parkir',k4:'Area Parkir',k5:'Minimarket',cap:'petak',go:'📍 Cari di dekat saya',hint:'Ketuk Izinkan saat diminta berbagi lokasi',wait:'📍 Mencari lokasi…',load:'🔍 Mencari…',first:'⭐ Terbaik',backup:'Cadangan',other:'Lainnya',drive:'🚗 Navigasi mobil',walk:'🚶 Jalan kaki',spaces:'Tempat kosong',upd:'Diperbarui',lot:'parkir',err:'😢 Lokasi gagal<br>Izinkan lokasi lalu ketuk lagi',report:'⚠️ Info salah? Laporkan',rq:'Apa yang salah? Ketuk satu',rsend:'Kirim laporan',rnote:'Catatan (opsional)',rdone:'✅ Laporan terkirim ke Airi, akan diperbaiki otomatis. Terima kasih!',rfail:'😢 Gagal terkirim, coba lagi nanti',buy:'🍽️ Khusus pembeli',reasons:{not_exist:'Tidak ada',not_open:'Tutup / tidak bisa masuk',private_school:'Sekolah / khusus pribadi',requires_purchase:'Harus membeli',name_wrong:'Nama salah',parking_wrong:'Info parkir salah',other:'Lainnya'},rbanner:'⚠️ Info salah? Setelah mencari, setiap kartu punya tombol merah Laporkan di bawah — ketuk untuk perbaikan otomatis',aiT:'Tanya AI lebih cepat',aiS:'ChatGPT / Claude / Gemini satu ketukan'},
vi:{title:'Nhà vệ sinh dễ đậu xe',sub:'Cần nhà vệ sinh nhưng lo chỗ đậu?<br>Chạm một cái, biết ngay đi đâu',pick:'👇 Bạn tìm gì? Chạm vào',k1:'WC công cộng',k2:'WC công cộng + Đậu xe',k3:'Chỗ đậu xe',k4:'Bãi đậu xe',k5:'Cửa hàng',cap:'chỗ',go:'📍 Tìm gần tôi',hint:'Chạm Cho phép khi được hỏi chia sẻ vị trí',wait:'📍 Đang định vị…',load:'🔍 Đang tìm…',first:'⭐ Tốt nhất',backup:'Dự phòng',other:'Khác',drive:'🚗 Lái xe',walk:'🚶 Đi bộ',spaces:'Chỗ trống',upd:'Cập nhật',lot:'bãi xe',err:'😢 Định vị thất bại<br>Hãy cho phép vị trí rồi chạm lại',report:'⚠️ Thông tin sai? Báo lỗi',rq:'Sai ở đâu? Chạm một mục',rsend:'Gửi báo cáo',rnote:'Ghi chú (không bắt buộc)',rdone:'✅ Đã gửi cho Airi, hệ thống sẽ tự sửa. Cảm ơn bạn!',rfail:'😢 Gửi thất bại, thử lại sau',buy:'🍽️ Chỉ khách mua hàng',reasons:{not_exist:'Không tồn tại',not_open:'Đóng cửa / không vào được',private_school:'Trường học / riêng tư',requires_purchase:'Phải mua hàng',name_wrong:'Tên sai',parking_wrong:'Thông tin đậu xe sai',other:'Khác'},rbanner:'⚠️ Thông tin sai? Sau khi tìm, mỗi thẻ có nút đỏ Báo lỗi ở dưới — chạm để tự sửa',aiT:'Hỏi AI nhanh hơn',aiS:'ChatGPT / Claude / Gemini một chạm'},
th:{title:'ห้องน้ำจอดง่าย',sub:'ปวดห้องน้ำแต่กลัวไม่มีที่จอด?<br>แตะครั้งเดียว รู้เลยไปไหน',pick:'👇 หาอะไรอยู่? แตะเลย',k1:'ห้องน้ำสาธารณะ',k2:'ห้องน้ำสาธารณะจอดง่าย',k3:'ช่องจอด',k4:'ลานจอด',k5:'ร้านสะดวกซื้อ',cap:'ช่อง',go:'📍 ค้นหาใกล้ฉัน',hint:'แตะ อนุญาต เมื่อถามแชร์ตำแหน่ง',wait:'📍 กำลังระบุตำแหน่ง…',load:'🔍 กำลังค้นหา…',first:'⭐ ดีที่สุด',backup:'สำรอง',other:'อื่น ๆ',drive:'🚗 ขับรถ',walk:'🚶 เดิน',spaces:'ที่ว่าง',upd:'อัปเดต',lot:'ที่จอด',err:'😢 ระบุตำแหน่งไม่สำเร็จ<br>โปรดอนุญาตแล้วแตะอีกครั้ง',report:'⚠️ ข้อมูลผิด? แจ้งเลย',rq:'ผิดตรงไหน? แตะหนึ่งข้อ',rsend:'ส่งรายงาน',rnote:'หมายเหตุ (ไม่บังคับ)',rdone:'✅ ส่งให้ Airi แล้ว ระบบจะแก้ไขอัตโนมัติ ขอบคุณ!',rfail:'😢 ส่งไม่สำเร็จ ลองใหม่ภายหลัง',buy:'🍽️ เฉพาะลูกค้าที่ซื้อ',reasons:{not_exist:'ไม่มีอยู่จริง',not_open:'ปิด / เข้าไม่ได้',private_school:'โรงเรียน / ส่วนตัว',requires_purchase:'ต้องซื้อก่อน',name_wrong:'ชื่อผิด',parking_wrong:'ข้อมูลที่จอดผิด',other:'อื่น ๆ'},rbanner:'⚠️ ข้อมูลผิด? หลังค้นหา ทุกการ์ดมีปุ่มสีแดงแจ้งข้อผิดพลาดด้านล่าง แตะเพื่อแก้ไขอัตโนมัติ',aiT:'ถาม AI เร็วกว่า',aiS:'ChatGPT / Claude / Gemini แตะเดียว'},
tl:{title:'CR na Madaling Paradahan',sub:'Kailangan ng CR pero takot walang parking?<br>Isang tap, alam mo agad saan pupunta',pick:'👇 Ano ang hanap mo? I-tap',k1:'Public CR',k2:'Public CR + Parking',k3:'Parking Space',k4:'Parking Lot',k5:'Tindahan',cap:'puwesto',go:'📍 Hanapin malapit sa akin',hint:'I-tap ang Allow kapag humingi ng lokasyon',wait:'📍 Hinahanap ang lokasyon…',load:'🔍 Naghahanap…',first:'⭐ Pinakamahusay',backup:'Backup',other:'Iba pa',drive:'🚗 Magmaneho',walk:'🚶 Maglakad',spaces:'Bakanteng puwesto',upd:'Na-update',lot:'parking',err:'😢 Nabigo ang lokasyon<br>Payagan ang lokasyon at i-tap ulit',report:'⚠️ Mali ang info? I-report',rq:'Ano ang mali? I-tap ang isa',rsend:'Ipadala ang report',rnote:'Note (opsyonal)',rdone:'✅ Naipadala kay Airi; awtomatikong aayusin. Salamat!',rfail:'😢 Hindi naipadala, subukan ulit',buy:'🍽️ Para sa bumibili lang',reasons:{not_exist:'Wala ito',not_open:'Sarado / hindi makapasok',private_school:'Paaralan / pribado lang',requires_purchase:'Kailangang bumili',name_wrong:'Maling pangalan',parking_wrong:'Maling parking info',other:'Iba pa'},rbanner:'⚠️ Mali ang info? Pagkatapos maghanap, bawat card ay may pulang Report button sa ibaba — i-tap para awtomatikong ayusin',aiT:'Magtanong sa AI',aiS:'ChatGPT / Claude / Gemini isang tap'}};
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
 $('pick').textContent=t.pick;$('k1').textContent=t.k1;$('k2').textContent=t.k2;$('k3').textContent=t.k3;$('k4').textContent=t.k4;$('k5').textContent=t.k5;
 $('go').textContent=t.go;$('hint').textContent=t.hint;$('rbanner').textContent=t.rbanner||'';$('aiT').textContent=t.aiT;$('aiS').textContent=t.aiS}
document.querySelectorAll('[data-lang]').forEach(b=>b.onclick=()=>{
 document.querySelectorAll('[data-lang]').forEach(x=>x.classList.toggle('on',x===b));
 cur=b.dataset.lang;applyLang();if(pos)query()});
document.querySelectorAll('[data-k]').forEach(b=>b.onclick=()=>{
 document.querySelectorAll('[data-k]').forEach(x=>x.classList.toggle('on',x===b));
 kind=b.dataset.k;if(pos)query()});
$('go').onclick=()=>{$('out').innerHTML='<div class="msg">'+L().wait+'</div>';
 navigator.geolocation.getCurrentPosition(p=>{pos=p.coords;query()},
 ()=>{$('out').innerHTML='<div class="msg">'+L().err+'</div>'},{enableHighAccuracy:false,timeout:8000,maximumAge:60000})};
async function query(){$('out').innerHTML='<div class="msg">'+L().load+'</div>';
 let d;try{const r=await fetch(`/api/nearby?lat=${pos.latitude}&lon=${pos.longitude}&kind=${kind}&limit=5`);
 d=await r.json()}catch(e){d={results:[],note:'😢 查詢失敗，請再點一次 / Search failed, tap again'}}
 const t=L(),role={首選:[t.first,''],備案:[t.backup,'backup'],其他:[t.other,'other']};
 if(!(d.results||[]).length){$('out').innerHTML='<div class="msg">'+(d.note||'😢 附近查不到，換個位置再試 / Nothing found nearby')+'</div>';return}
 lastRes=d.results||[];selReason={};
 $('out').innerHTML=lastRes.map((x,i)=>`<div class="card${x.role==='首選'?' first':''}">
 ${x.role?`<span class="role ${role[x.role][1]}">${role[x.role][0]}</span>`:''}
 <div class="name">${esc(x.name)}</div><div class="dist">📍 ${x.distance_m}m</div>${x.requires_purchase?`<span class="buy">${t.buy}</span>`:''}${x.report_warning?`<div class="warn">${esc(cur==='zh'?x.report_warning:(x.report_warning_en||x.report_warning))}</div>`:''}${x.toilet_desc?`<div class="desc">${esc(cur==='zh'?x.toilet_desc:(x.desc_en||x.toilet_desc))}</div>`:``}
 ${x.park_label?`<span class="park">🅿️ ${x.park_label}</span><div class="desc">${parkDesc(x)}</div>`:''}
 ${x.store_desc?`<div class="desc">${esc(x.store_desc)}</div>`:''}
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
<div class="badges"><span>✅ 免費</span><span>✅ 30 秒完成</span><span>✅ 不用下載</span></div>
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
Muse / MCP 免費下載：<a href="https://github.com/fujiken7767-maker/park-and-pee">GitHub park-and-pee</a></p>
</details>
<a class="back" href="/">← 不用 AI，直接在這裡找廁所</a>
</div></html>"""


LLMS_TXT = ("# park-and-pee 好停車的廁所\n"
    "Taiwan nearby toilet / toilet with easy parking / parking space (street-side) / "
    "parking lot / convenience store, TDX live parking vacancy. Free public API, no key:\n"
    f"GET {BASE}/api/nearby?lat={{lat}}&lon={{lon}}&kind=toilet_parking&limit=5\n"
    "kind: toilet | toilet_parking | parking_space | parking | convenience\n"
    f"OpenAPI: {BASE}/openapi.json\nMobile: {BASE}/  AI load: {BASE}/ai\n"
    "Attribution: OpenStreetMap contributors ODbL; store/venue names: Google Places; live vacancy: 交通部 TDX 平臺. "
    "Vacancy lags 1-5 min, on-site conditions prevail.\n")

class H(BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass
    def reply(self, code, body, ctype="application/json"):
        b = body.encode() if isinstance(body, str) else body
        self.send_response(code)
        self.send_header("Content-Type", ctype + "; charset=utf-8")
        self.send_header("Cache-Control", "no-store")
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
                lat, lon = float(q["lat"][0]), float(q["lon"][0])
                radius = min(int(q.get("radius", ["1000"])[0]), 3000)
                city = q.get("city", [_city_of(lat, lon)])[0]
                if city not in CITIES: return self.reply(400, '{"error":"bad city"}')
                key = ("carparks", city, round(lat, 3), round(lon, 3), radius)
                data = cached(key, lambda: api_get(
                    f"/api/basic/v1/Parking/OffStreet/CarPark/City/{city}",
                    {"$spatialFilter": f"nearby({lat},{lon},{radius})", "$top": 200, "$format": "JSON"}),
                    ttl=3600)
                return self.reply(200, json.dumps(data, ensure_ascii=False))
            if u.path == "/":
                return self.reply(200, MOBILE_HTML, "text/html")
            if u.path == "/ai":
                return self.reply(200, ai_html(), "text/html")
            if u.path == "/openapi.json":
                return self.reply(200, json.dumps(openapi_doc(), ensure_ascii=False))
            if u.path == "/llms.txt":
                return self.reply(200, LLMS_TXT, "text/plain")
            if u.path == "/api/nearby":
                lat, lon = float(q["lat"][0]), float(q["lon"][0])
                kind = q.get("kind", ["toilet_parking"])[0]
                if kind not in list(KINDS)+["toilet_parking"]:
                    return self.reply(400, '{"error":"bad kind"}')
                limit = min(int(q.get("limit", ["5"])[0]), 10)
                try:
                    data = cached(("nearby", round(lat,3), round(lon,3), kind, limit),
                                  lambda: nearby_api(lat, lon, kind, 1500, limit), ttl=180)
                except Exception:
                    # 上游暫時掛掉回空結果＋說明（不快取失敗），不丟 502
                    data = {"source": "OpenStreetMap contributors, ODbL", "tdx_live": False,
                            "note": "資料暫時查不到，請稍後再點一次", "results": []}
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
