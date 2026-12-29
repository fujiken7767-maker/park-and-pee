# Park & Pee 🚻🅿️

**Find a nearby toilet you can actually park at.**

Ask your AI one sentence — *"Where's a toilet near me with easy parking?"* — and get the nearest toilets ranked by **parkability first**, with distance, nearby parking lots, and a navigation link.

Taiwan first, global next. Free and open source.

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
- **Next (Taiwan official layers):**
  - Ministry of Environment public-toilet registry (FAC_P_07 / FAC_P_17) — names, ratings, diaper tables, accessibility.
  - MOTC TDX Parking API — live remaining spaces, refreshed every 1–5 minutes.

> ⚠️ Parking results are lot locations, not live space counts, until the TDX layer lands. Always check on site.

## Roadmap

- [x] Taiwan prototype: toilet + parking ranking, convenience stores, MCP server
- [ ] Official Taiwan layers (MOENV toilets + TDX live parking)
- [ ] Geocoder (replace the small built-in place list)
- [ ] Mobile web page: one-tap geolocation, multilingual (中文 / English / Bahasa Indonesia / Tiếng Việt / ไทย / Filipino)
- [ ] Global mode: same ranking anywhere OpenStreetMap has data

## 繁體中文

**找得到廁所，也停得了車。**

一句話問 AI「附近哪裡有好停車的廁所」，回傳最近廁所、好不好停、距離與導航連結。台灣先行，之後全球。免費開源。

```bash
python3 tw_nearby.py --place 高雄85大樓            # 好停車的廁所（預設）
python3 tw_nearby.py --lat 22.6110 --lon 120.3005 --kind parking
python3 tw_nearby.py --mcp                          # MCP server，tool: tw_nearby
```

資料來源：OpenStreetMap（ODbL，須標示 © OpenStreetMap contributors）；下一步接環境部公廁建檔與交通部 TDX 即時停車空位。停車目前為停車場位置資料、非即時空位，現場為準。

## License

[MIT](LICENSE) © Ken Yang
