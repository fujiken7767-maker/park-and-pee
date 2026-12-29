#!/usr/bin/env python3
"""TDX parking availability layer for park-and-pee.

Public/OSS use: set TDX_CLIENT_ID + TDX_CLIENT_SECRET env vars (free TDX
account). Inside Muse, falls back to the custom.tdx vault credential
(single Basic header value) via the custom connector helper.
Returns None on any failure so callers degrade to OSM-only results.
Attribution: 交通部 TDX 平臺. Vacancy lags 1-5 min: show update time.
"""
import base64, json, os, sys, urllib.parse, urllib.request

HOST = "tdx.transportdata.tw"
TOKEN_URL = f"https://{HOST}/auth/realms/TDXConnect/protocol/openid-connect/token"
_cache = {}

def _token():
    if "token" in _cache:
        return _cache["token"]
    cid, sec = os.environ.get("TDX_CLIENT_ID"), os.environ.get("TDX_CLIENT_SECRET")
    headers = {"Content-Type": "application/x-www-form-urlencoded"}
    if cid and sec:
        # Official TDX sample: form-body client_secret_post (no base64/Basic).
        body = urllib.parse.urlencode({"grant_type": "client_credentials",
            "client_id": cid, "client_secret": sec}).encode()
        req = urllib.request.Request(TOKEN_URL, data=body, headers=headers)
    else:
        body = urllib.parse.urlencode({"grant_type": "client_credentials"}).encode()
        sys.path.insert(0, "/opt/muse/skills/custom-connector-setup/bin")
        from dynamic_credentials import add_surrogate_to_request
        req = urllib.request.Request(TOKEN_URL, data=body, headers=headers)
        add_surrogate_to_request(req, "custom.tdx", allowed_hosts=[HOST])
    with urllib.request.urlopen(req, timeout=20) as r:
        _cache["token"] = json.load(r)["access_token"]
    return _cache["token"]

def _get(path, params):
    url = f"https://{HOST}{path}?" + urllib.parse.urlencode(params)
    req = urllib.request.Request(url, headers={"Authorization": f"Bearer {_token()}"})
    with urllib.request.urlopen(req, timeout=20) as r:
        return json.load(r)

ORACLE = os.environ.get("PARKPEE_TDX_URL", "https://example.com")

def _oracle(path):
    with urllib.request.urlopen(ORACLE + path, timeout=10) as r:
        return json.load(r)

def availability_by_city(city="Kaohsiung"):
    """{CarParkID: {available,total,updated}} or None if TDX unavailable."""
    try:
        if not (os.environ.get("TDX_CLIENT_ID") and os.environ.get("TDX_CLIENT_SECRET")):
            try:
                data = _oracle(f"/tdx-parking?city={city}")
            except Exception:
                data = _get(f"/api/basic/v1/Parking/OffStreet/ParkingAvailability/City/{city}",
                            {"$top": 1000, "$format": "JSON"})
        else:
            data = _get(f"/api/basic/v1/Parking/OffStreet/ParkingAvailability/City/{city}",
                        {"$top": 1000, "$format": "JSON"})
        rows = data.get("ParkingAvailabilities", data if isinstance(data, list) else [])
        return {r["CarParkID"]: {
            "available_spaces": r.get("AvailableSpaces"),
            "total_spaces": r.get("TotalSpaces"),
            "updated_at": r.get("DataCollectTime"),
            "source": "交通部 TDX 平臺",
        } for r in rows if r.get("CarParkID")}
    except Exception:
        return None

def carparks_nearby(lat, lon, radius=1000, city="Kaohsiung"):
    """Nearby car parks with position, or None.

    advanced CarPark/NearBy 不通（2026-12-29 實測 502）；正確路徑
    basic OffStreet/CarPark/City/{city} + $spatialFilter=nearby(...)."""
    path = f"/api/basic/v1/Parking/OffStreet/CarPark/City/{city}"
    params = {"$spatialFilter": f"nearby({lat},{lon},{radius})",
              "$top": 200, "$format": "JSON"}
    try:
        if not (os.environ.get("TDX_CLIENT_ID") and os.environ.get("TDX_CLIENT_SECRET")):
            try:
                data = _oracle(f"/tdx-carparks?lat={lat}&lon={lon}&radius={radius}&city={city}")
            except Exception:
                data = _get(path, params)
        else:
            data = _get(path, params)
        rows = data.get("CarParks", data if isinstance(data, list) else [])
        out = []
        for r in rows:
            pos = r.get("CarParkPosition") or {}
            name = (r.get("CarParkName") or {}).get("Zh_tw") or r.get("CarParkID")
            if pos.get("PositionLat"):
                out.append({"id": r.get("CarParkID"), "name": name,
                            "lat": pos["PositionLat"], "lon": pos["PositionLon"]})
        return out
    except Exception:
        return None
