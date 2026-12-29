---
name: tw-nearby-toilet-parking
description: 台灣附近找廁所（好停車優先）、停車場、超商。使用者問「附近哪裡有廁所/好停車的廁所/最近停車位/超商」時使用。輸入經緯度或地名，輸出距離、停車結合、導航連結。
---

# 台灣附近廁所/車位/超商

核心差別：**好停車的廁所優先**。廁所結果結合 300m 內停車場，標「好停車/可停車/附近無停車場資料」，排序好停車優先、再比距離。

## 呼叫
```bash
python3 tw_nearby.py --place 高雄85大樓 --kind toilet_parking --limit 5
python3 tw_nearby.py --lat 22.6110 --lon 120.3005 --kind parking
python3 tw_nearby.py --lat 22.6110 --lon 120.3005 --kind convenience
python3 tw_nearby.py --mcp   # MCP stdio server，tool: tw_nearby
```

## 平台包裝
- **Muse / MCP host**：`--mcp` stdio，tool `tw_nearby`（lat/lon/place/kind/radius/limit）。
- **ChatGPT**：包成 GPT Action / MCP connector，OpenAPI 對應同一參數；定位由使用者授權或輸入地名。
- **Gemini**：包成 function calling / extension，同一 JSON schema。
- 回覆格式：名稱、距離、好停車標籤、最近停車場距離、導航連結；附來源與「非即時空位/開放狀態，現場為準」。

## 資料與授權（查證 2026-12-29）
- 原型即時層：OpenStreetMap Overpass，ODbL，須標示 © OpenStreetMap contributors。
- 官方廁所層（下一步接）：環境部全國公廁建檔 FAC_P_07／高雄 FAC_P_17，政府資料開放授權條款第1版（可商用、須顯名），月更新、建檔非即時；含評鑑等級、尿布台、無障礙類型。API 需資料集公布金鑰（data.gov.tw 資料集 30794 頁取得），金鑰只放後端。
- 官方停車即時層（下一步接）：交通部 TDX Parking API，OAuth Client Credentials，訪客每日20次、登入後點數制（每1500次/150MB 1點）；授權條款免授權金可再轉授權、須標來源「交通部 TDX 平臺」；即時剩餘車位每1-5分鐘。接上後 park_label 升級為即時空位+更新時間+可信度。
- 超商：OSM 原型；正式版可加各品牌公開門市資料，逐一查授權，不爬蟲硬抓。

## 限制
原型地名表僅內建少數地標，正式版接 geocoder；OSM 名稱常缺（顯示「廁所/停車場」），官方層補名稱地址評鑑。
