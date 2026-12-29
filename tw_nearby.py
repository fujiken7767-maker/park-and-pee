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
    q = f'[out:json][timeout:25];{sel}(around:{radius},{lat},{lon});out center 80;'
    data = urllib.parse.urlencode({"data": q}).encode()
    req = urllib.request.Request("https://overpass-api.de/api/interpreter", data=data,
                                 headers={"User-Agent": "park-and-pee/0.1"})
    els = json.load(urllib.request.urlopen(req, timeout=30)).get("elements", [])
    out = []
    for e in els:
        t = e.get("tags", {})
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

def toilet_with_parking(lat, lon, radius=1200, limit=5):
    """Toilets ranked by parkability: parking within 300m of toilet first."""
    toilets = nearby(lat, lon, "toilet", radius, 8)["results"]
    for t in toilets:
        pk = nearby(t["lat"], t["lon"], "parking", 300, 3)["results"]
        t["parking_nearby"] = pk
        t["parking_count_300m"] = len(pk)
        t["nearest_parking_m"] = pk[0]["distance_m"] if pk else None
        # score: parkable first, then close parking, then close toilet
        t["park_score"] = (1000 if pk else 0) - (pk[0]["distance_m"] if pk else 300) - t["distance_m"]/10
        t["park_label"] = "好停車" if pk and pk[0]["distance_m"]<=150 else ("可停車" if pk else "附近無停車場資料")
    toilets.sort(key=lambda x: -x["park_score"])
    return {"source": "OpenStreetMap contributors, ODbL",
            "note": "停車為停車場位置資料，非即時空位；好停車=廁所300m內有停車場，現場為準",
            "results": toilets[:limit]}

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
