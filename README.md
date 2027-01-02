# Park & Pee 🚻🅿️

**Find a nearby toilet you can actually park at.**

Ask your AI one sentence — *"Where's a toilet near me with easy parking?"* — and get the nearest toilets ranked by **parkability first**, with distance, nearby parking lots, and a navigation link.

Taiwan first, now global. Free and open source.

**PitStop by AMRIE （停靠站）** is the parent brand — the stop-and-go life information station for drivers. Park & Pee is one of its tools, alongside urgent searches for EV charging, pharmacies and clinics.

**Taiwan:** https://park-pee-tdx-dm6lkz44oa-el.a.run.app/  
**Ask your AI:** https://park-pee-tdx-dm6lkz44oa-el.a.run.app/ai  
**Global (English by default):** https://global.amrie.tw/  
**Global （繁體中文）:** https://global.amrie.tw/zh

**PitStop Pro:** NT$60/month — toilet searches always unlimited; other searches 10 free/day, Pro unlimited + favourite sync + offline packs + family sharing (5 devices). One activation code for Taiwan + Global: https://global.amrie.tw/pro

## Global edition

The global web app (`global/app.py`, Python standard library only) covers cities where parking is famously hard and toilets are hard to find, with an English-first interface plus local languages:

- **Live parking vacancy:** Hong Kong (data.gov.hk), Macau (DSAT), Singapore (data.gov.sg HDB + LTA DataMall), Los Angeles (LADOT meter sensors — vacant meters in real time)
- **Location edition:** London, Seoul, Tokyo, Osaka, Bangkok (OpenStreetMap base; live sources added city by city where a free official API exists)
- **Southeast Asia (v0.12.0):** Jakarta (Bahasa Indonesia), Ho Chi Minh City + Hanoi (Tiếng Việt), Manila (Filipino) — each city defaults to its local language with English/繁體中文 switching, five searches + urgent row + accessible filter, OpenStreetMap base with no live vacancy claimed
- **US West Coast (v0.9.2):** six cities live — Los Angeles (live meter vacancy), Seattle, Portland, San Francisco, San Diego, Las Vegas. The latter five are location edition for now and say so honestly in the UI; no live vacancy is claimed where no free official API exists yet
- Five one-tap choices everywhere: toilets / toilet with parking / parking spaces / car parks / convenience stores, plus an urgent row — EV charging (brand/power/bays where mapped, no live status claimed), pharmacy and clinic (opening hours where mapped) — and district SEO pages (e.g. Hong Kong's 18 districts, Macau parishes)
- API keys are read from environment variables only (`DSAT_APPCODE`, `LTA_ACCOUNT_KEY`, `TFL_APP_KEY`) — never committed

## Why

Finding a toilet is only half the problem. If you can't park, you still can't go. Park & Pee combines toilets with parking lots within 300 m and ranks results:

- **好停車 (easy parking)** — a parking lot within 150 m of the toilet
- **可停車 (parkable)** — a parking lot within 300 m
- **附近無停車場資料 (no parking data nearby)**

## Quick start

No dependencies, no API key. Python 3 standard library only.

```bash
# Toilets with easy parking near a place (default mode)
python3 tw_nearby.py --place 高雄85大樓

# By coordinates
python3 tw_nearby.py --lat 22.6110 --lon 120.3005 --kind toilet_parking --limit 5

# Parking lots / convenience stores
python3 tw_nearby.py --lat 22.6110 --lon 120.3005 --kind parking
python3 tw_nearby.py --lat 22.6110 --lon 120.3005 --kind convenience
```

Output is JSON: name, distance (m), parkability label, nearest parking distance, and a Google Maps navigation link.

## Use it from your AI

Park & Pee ships as an **MCP server** (stdio) and an **AI skill**, so ChatGPT / Gemini / Muse style assistants can call it:

```bash
python3 tw_nearby.py --mcp   # MCP stdio server, tool: tw_nearby
```

Tool `tw_nearby` parameters: `lat`, `lon`, `place`, `kind` (`toilet` / `parking` / `convenience` / `toilet_parking`), `radius`, `limit`.

See [SKILL.md](SKILL.md) for the skill packaging and platform notes (MCP host / GPT Action / Gemini function calling — same schema).

## Data sources

- **Now:** [OpenStreetMap](https://www.openstreetmap.org/) via Overpass API — © OpenStreetMap contributors, [ODbL](https://opendatacommons.org/licenses/odbl/). Community-mapped locations, not live availability.
- **Taiwan official parking:** MOTC TDX Parking API — off-street lots with live remaining spaces, public/private type and fares; on-street spaces with space number, road/segment, timed vs flat fare, charge hours and segment availability. Refreshed every 1–5 minutes; always check on site.
- **Next:** Ministry of Environment public-toilet registry (FAC_P_07 / FAC_P_17) — names, ratings, diaper tables, accessibility.

The mobile web app offers five one-tap choices — toilet / toilet with easy parking / on-street space / parking lot / convenience store — in six languages, and explains what kind of toilet it is (convenience store, gas station, public toilet…) and how far the nearest parking is from it.

- **Hybrid freshness (optional):** when a Google Places API key is configured on the gateway, convenience-store results and venue names come from Google Places (fresher brand/branch data) within a hard monthly quota cap; past the cap — or with no key — everything falls back to OpenStreetMap automatically. Live parking always stays on TDX. Google data is never copied into OpenStreetMap.
- **Report wrong data:** every result card has a red 「回報錯誤」(report error) button. Reports go to a persistent queue: closed/private places get flagged, repeated reports auto-hide the listing, and verified fixes are applied as an overlay — and contributed back to OpenStreetMap from the on-site report.
- **Usage stats (aggregate only):** the web app counts queries in aggregate — by kind, queried country/city/district, source channel (`?src=`), language, device type, and success/empty. Unique users are counted with an anonymous first-party cookie (random UUID, HttpOnly; only a salted hash is stored, so the same browser counts once across days); requests without a cookie fall back to a salted daily-rotating IP hash, reported separately. IP country/coarse region come from the offline DB-IP City Lite database (CC BY 4.0, attribution in the footer; raw IPs never leave the server or get stored), and `?src=test` marks internal test traffic, excluded from public totals. Precise GPS, names, phone numbers, and accounts are never collected. The homepage carries a short privacy note, and a token-protected `/stats` page shows totals and breakdowns.
- **Share preview:** the homepage ships Open Graph / Twitter Card meta plus a 1200×630 `/og.png`, so links shared to Facebook, LINE, or X show a title, description, and image instead of a bare URL. Business inquiries go to the contact email in the page footer.

## Roadmap

- [x] Taiwan prototype: toilet + parking ranking, convenience stores, MCP server
- [x] TDX live parking: lots + on-street space numbers/fares
- [x] Mobile web page: one-tap geolocation, five choices, six languages (中文 / English / Bahasa Indonesia / Tiếng Việt / ไทย / Filipino)
- [x] AI entry page + public JSON API (`/api/nearby`, OpenAPI, llms.txt)
- [x] Report-error button on every card + correction overlay queue
- [x] Google Places hybrid freshness with hard monthly quota cap, OSM fallback
- [x] Global edition: Hong Kong / Macau / Singapore / Los Angeles live vacancy; London / Seoul / Tokyo / Osaka / Bangkok location edition; English-first UI
- [x] US West Coast expansion (v0.9.1: Los Angeles live vacancy; Seattle / Portland / San Francisco / San Diego / Las Vegas location edition, honestly labelled)
- [x] Southeast Asia expansion (v0.12.0: Jakarta / Ho Chi Minh City / Hanoi / Manila in local languages, honestly labelled, no live vacancy claimed)
- [ ] MOENV official toilet layer
- [ ] Geocoder (replace the small built-in place list)

## 繁體中文

**找得到廁所，也停得了車。**

一句話問 AI「附近哪裡有好停車的廁所」，回傳最近廁所、好不好停、距離與導航連結。台灣先行，之後全球。免費開源。

```bash
python3 tw_nearby.py --place 高雄85大樓            # 好停車的廁所（預設）
python3 tw_nearby.py --lat 22.6110 --lon 120.3005 --kind parking
python3 tw_nearby.py --mcp                          # MCP server，tool: tw_nearby
```

資料來源：OpenStreetMap（ODbL，須標示 © OpenStreetMap contributors）＋交通部 TDX 平臺即時停車（停車場剩餘車位、公有/私人、費率；路邊格位編號、計時/計次、收費時段）。即時資料延遲 1–5 分鐘，現場為準。手機版五選項：廁所／好停車的廁所／停車位／停車場／超商，六語介面。

## License

[MIT](LICENSE) © Ken Yang
