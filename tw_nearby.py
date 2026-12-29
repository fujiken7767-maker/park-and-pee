#!/usr/bin/env python3
"""Taiwan nearby toilets / parking / convenience stores.
Prototype: OpenStreetMap Overpass (ODbL, attribution required).
Official layers to plug in next: MOENV FAC_P_07/FAC_P_17 toilets,
TDX parking availability (OAuth, points). See README.md.
Usage:
  python3 tw_nearby.py --lat 22.6110 --lon 120.3005 --kind toilet
  python3 tw_nearby.py --place 高雄85大樓 --kind parking
  python3 tw_nearby.py --mcp   # stdio MCP server (JSON-RPC)
"""
import argparse, json, math, sys, urllib.parse, urllib.request

KINDS = {
    "toilet": ('nwr["amenity"="toilets"]', "公廁"),
    "parking_space": ('nwr["amenity"="parking_space"]', "停車位"),
    "parking": ('nwr["amenity"="parking"]', "停車場"),
    "convenience": ('nwr["shop"="convenience"]', "超商"),
}
PLACES = {  # small built-in gazetteer for prototype; replace with geocoder later
    "高雄85大樓": (22.6110, 120.3005), "獅甲站": (22.5955, 120.3066),
    "高雄車站": (22.6398, 120.3021), "台北車站": (25.0478, 121.5170),
}

def haversine(a, b, c, d):
    r = 6371000; p = math.radians
    x = math.sin(p(c-a)/2)**2 + math.cos(p(a))*math.cos(p(c))*math.sin(p(d-b)/2)**2
    return 2*r*math.asin(math.sqrt(x))

# 只列公廁（2026-12-29 Ken哥明令）：學校/福利社/私人專用廁所不列入，
# 學校廁所未必開放。與 server/main.py 同規則。
_RESTRICTED_ACCESS = {"private", "no", "permit", "members", "employees",
                      "staff", "students", "residents", "military"}
_RESTRICTED_WORDS = ("福利社", "學校", "國民小學", "國民中學", "國小", "國中",
                     "高中", "高職", "中學", "小學", "大學", "學院", "幼稚園",
                     "幼兒園", "托兒所", "補習班", "校內", "校園", "員工專用",
                     "職員專用", "教職員", "學生專用", "內部專用",
                     "school", "university", "kindergarten", "staff only")
_PUBLIC_WORDS = ("公廁", "公共廁所", "公園", "車站", "捷運", "市場",
                 "派出所", "警察局", "加油站", "圖書館", "public toilet")
def _is_public_toilet(t, restricted_pts, lat, lon):
    access = str(t.get("access") or "").strip().lower()
    if access in _RESTRICTED_ACCESS or "private" in access:
        return False
    name = t.get("name") or ""
    probe = " ".join(str(t.get(k) or "") for k in
                     ("name", "operator", "brand", "description")).lower()
    explicit_public = any(w in name.lower() for w in _PUBLIC_WORDS)
    if any(w in probe for w in _RESTRICTED_WORDS):
        hard = ("福利社", "員工專用", "職員專用", "教職員", "學生專用",
                "內部專用", "校內", "staff only")
        if not explicit_public or any(w in probe for w in hard):
            return False
    for rlat, rlon, rname in restricted_pts:
        d = haversine(lat, lon, rlat, rlon)
        if "福利社" in rname and d <= 120:
            return False
        if d <= 90 and not explicit_public:
            return False   # 緊貼校園場所：校內廁所，未必對外開放
    return True

def nearby(lat, lon, kind="toilet", radius=1500, limit=5):
    sel, label = KINDS[kind]
    if kind == "toilet":
        # 廁所＋校園/福利社場所合併查，只為排除校內廁所（只列公廁）
        q = ('[out:json][timeout:25];('
             f'{sel}(around:{radius},{lat},{lon});'
             f'nwr["amenity"~"^(school|university|college|kindergarten|language_school)$"](around:{radius},{lat},{lon});'
             f'nwr["building"~"^(school|university|college|kindergarten)$"](around:{radius},{lat},{lon});'
             f'nwr["shop"="convenience"]["name"~"福利社"](around:{radius},{lat},{lon});'
             ');out center 400;')
    elif kind == "parking_space":
        sels = ['nwr["amenity"="parking_space"]',
                'nwr["amenity"="parking"]["parking"~"^(street_side|lane|on_street|street)$"]']
        q = ('[out:json][timeout:25];('
             + "".join(f'{x}(around:{radius},{lat},{lon});' for x in sels)
             + ');out center 80;')
    else:
        q = f'[out:json][timeout:25];{sel}(around:{radius},{lat},{lon});out center 80;'
    data = urllib.parse.urlencode({"data": q}).encode()
    req = urllib.request.Request("https://overpass-api.de/api/interpreter", data=data,
                                 headers={"User-Agent": "tw-nearby-prototype/0.1"})
    els = json.load(urllib.request.urlopen(req, timeout=30)).get("elements", [])
    restricted_pts = []
    if kind == "toilet":
        kept = []
        for e in els:
            t = e.get("tags", {})
            elat = e.get("lat") or (e.get("center") or {}).get("lat")
            elon = e.get("lon") or (e.get("center") or {}).get("lon")
            if t.get("amenity") == "toilets":
                kept.append(e)
            elif elat:
                restricted_pts.append((elat, elon, t.get("name") or ""))
        els = kept
    out = []
    for e in els:
        t = e.get("tags", {})
        if kind == "parking" and t.get("parking") in {"street_side","lane","on_street","street"}:
            continue
        elat,elon=(e.get("lat") or e["center"]["lat"], e.get("lon") or e["center"]["lon"])
        if kind == "toilet" and not _is_public_toilet(t, restricted_pts, elat, elon):
            continue  # 只列公廁：學校/福利社/私人專用不列入
        dist = haversine(lat, lon, elat, elon)
        name = t.get("name") or t.get("brand") or label
        extra = {"public_toilet": True,
                 # 需消費註明：access=customers 照列但明講需消費
                 "requires_purchase": str(t.get("access") or "").lower() == "customers"} \
                if kind == "toilet" else {}
        if kind == "convenience":
            # 品牌＋分店名（OSM name 常只有品牌，分店在 branch；沒有就用地址）
            brand = t.get("brand:zh") or t.get("brand") or name
            branch = (t.get("branch") or "").strip()
            addr = (t.get("addr:full") or "").lstrip("0123456789")
            if not addr and t.get("addr:street"):
                addr = t["addr:street"] + ((t["addr:housenumber"] + "號") if t.get("addr:housenumber") else "")
            name = f"{brand} {branch}" if branch else (f"{brand}（{addr}）" if addr else f"{brand}（分店名未建檔）")
            extra = {"brand": brand, "branch": branch or None, "address": addr or None}
        out.append({
            "kind": kind, "label": label,
            "name": name, **extra,
            "distance_m": round(dist), "lat": elat, "lon": elon,
            "wheelchair": t.get("wheelchair"), "fee": t.get("fee"),
            "opening_hours": t.get("opening_hours"),
            "navigate": f"https://www.google.com/maps/dir/?api=1&destination={elat},{elon}&travelmode=walking",
        })
    out.sort(key=lambda x: x["distance_m"])
    return {"source": "OpenStreetMap contributors, ODbL",
            "note": "建檔/社群資料，非即時開放或空位狀態，現場為準",
            "results": out[:limit]}

def toilet_with_parking(lat, lon, radius=1200, limit=5, city="Kaohsiung"):
    """好停車的廁所: parkable first; TDX live vacancy when available.

    Each result carries parking_nearby (OSM), live_vacancy (TDX, may be
    None), updated_at, confidence, and the list itself is the backup route:
    results[0] 首選, results[1] 備案 (no re-query needed if full/gone).
    """
    toilets = nearby(lat, lon, "toilet", radius, 8)["results"]
    live = None
    try:
        import tdx_parking
        live = tdx_parking.availability_by_city(city)
        tdx_lots = tdx_parking.carparks_nearby(lat, lon, max(radius, 1000)) or []
    except Exception:
        tdx_lots = []
    for t in toilets:
        pk = nearby(t["lat"], t["lon"], "parking", 300, 3)["results"]
        # attach TDX live vacancy to nearest TDX lot within 300m of toilet
        t["live_vacancy"] = None; t["updated_at"] = None
        if live:
            cand = [(haversine(t["lat"], t["lon"], l["lat"], l["lon"]), l) for l in tdx_lots]
            cand = [(d, l) for d, l in cand if d <= 300 and l["id"] in live]
            if cand:
                d, lot = min(cand)
                v = live[lot["id"]]
                t["live_vacancy"] = {"lot": lot["name"], "distance_m": round(d),
                                     "available_spaces": v["available_spaces"],
                                     "total_spaces": v["total_spaces"],
                                     "source": v["source"]}
                t["updated_at"] = v["updated_at"]
        t["parking_nearby"] = pk
        t["parking_count_300m"] = len(pk)
        t["nearest_parking_m"] = pk[0]["distance_m"] if pk else None
        avail = (t["live_vacancy"] or {}).get("available_spaces")
        t["confidence"] = ("即時空位" if avail else
                           "停車場位置（非即時）" if pk else "無停車資料")
        # score: live spaces > parkable > close parking > close toilet
        t["park_score"] = ((2000 + min(avail, 50) * 10) if avail else
                           (1000 if pk else 0)) - (pk[0]["distance_m"] if pk else 300) - t["distance_m"]/10
        t["park_label"] = "好停車" if (avail or (pk and pk[0]["distance_m"]<=150)) else ("可停車" if pk else "附近無停車場資料")
    toilets.sort(key=lambda x: -x["park_score"])
    out = toilets[:limit]
    for i, t in enumerate(out):
        t["role"] = "首選" if i == 0 else ("備案" if i == 1 else "其他")
    return {"source": "OpenStreetMap contributors, ODbL" + ("；即時空位：交通部 TDX 平臺" if live else ""),
            "tdx_live": bool(live),
            "note": ("即時空位更新延遲1-5分鐘，看updated_at，現場為準；首選滿了直接去備案不用重查"
                     if live else "停車為停車場位置資料，非即時空位；好停車=廁所300m內有停車場，現場為準"),
            "results": out}

def handle_mcp():
    tools = [{"name": "tw_nearby", "description": "找台灣附近廁所/停車場/超商，輸入經緯度或地名，回傳最近結果含距離與導航連結",
              "inputSchema": {"type": "object", "properties": {
                  "lat": {"type": "number"}, "lon": {"type": "number"},
                  "place": {"type": "string"},
                  "kind": {"type": "string", "enum": list(KINDS)+["toilet_parking"]},
                  "radius": {"type": "integer"}, "limit": {"type": "integer"}}}}]
    for line in sys.stdin:
        if not line.strip(): continue
        m = json.loads(line); mid = m.get("id"); method = m.get("method")
        if method == "initialize":
            r = {"protocolVersion": "2024-11-05", "capabilities": {"tools": {}},
                 "serverInfo": {"name": "tw-nearby", "version": "0.1"}}
        elif method == "tools/list":
            r = {"tools": tools}
        elif method == "tools/call":
            a = m["params"].get("arguments", {})
            lat, lon = (a.get("lat"), a.get("lon"))
            if lat is None and a.get("place") in PLACES:
                lat, lon = PLACES[a["place"]]
            res = toilet_with_parking(lat, lon, a.get("radius", 2000), a.get("limit", 5)) if a.get("kind")=="toilet_parking" else nearby(lat, lon, a.get("kind", "toilet"), a.get("radius", 1500), a.get("limit", 5))
            r = {"content": [{"type": "text", "text": json.dumps(res, ensure_ascii=False)}]}
        else:
            continue
        print(json.dumps({"jsonrpc": "2.0", "id": mid, "result": r}, ensure_ascii=False), flush=True)

if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--lat", type=float); ap.add_argument("--lon", type=float)
    ap.add_argument("--place"); ap.add_argument("--kind", default="toilet_parking", choices=list(KINDS)+["toilet_parking"])
    ap.add_argument("--radius", type=int, default=1500); ap.add_argument("--limit", type=int, default=5)
    ap.add_argument("--mcp", action="store_true")
    a = ap.parse_args()
    if a.mcp: handle_mcp()
    else:
        lat, lon = (a.lat, a.lon)
        if lat is None: lat, lon = PLACES[a.place]
        print(json.dumps(toilet_with_parking(lat, lon, a.radius if a.radius!=1500 else 1200, a.limit) if a.kind=="toilet_parking" else nearby(lat, lon, a.kind, a.radius, a.limit), ensure_ascii=False, indent=2))
