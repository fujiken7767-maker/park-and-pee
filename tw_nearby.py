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
    "toilet": ('nwr["amenity"="toilets"]', "廁所"),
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

def nearby(lat, lon, kind="toilet", radius=1500, limit=5):
    sel, label = KINDS[kind]
    if kind == "parking_space":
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
    out = []
    for e in els:
        t = e.get("tags", {})
        if kind == "parking" and t.get("parking") in {"street_side","lane","on_street","street"}:
            continue
        elat,elon=(e.get("lat") or e["center"]["lat"], e.get("lon") or e["center"]["lon"])
        dist = haversine(lat, lon, elat, elon)
        out.append({
            "kind": kind, "label": label,
            "name": t.get("name") or t.get("brand") or label,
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
