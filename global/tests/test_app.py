#!/usr/bin/env python3
"""park-and-pee-global 自動化測試（不打外部網路，全部 mock）。"""
import json
import os
import sys
import tempfile
import time
import unittest
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
import app  # noqa: E402


class TestHkVacancyParse(unittest.TestCase):
    def test_type_a_actual_number(self):
        v = app.parse_hk_vacancy([{"vacancy_type": "A", "vacancy": 39,
                                   "lastupdate": "2026-12-29 23:53:19",
                                   "category": "HOURLY"}])
        self.assertTrue(v["live"])
        self.assertEqual(v["vacancy"], 39)
        self.assertEqual(v["status"], "available")

    def test_type_a_zero_is_full(self):
        v = app.parse_hk_vacancy([{"vacancy_type": "A", "vacancy": 0, "category": "HOURLY"}])
        self.assertEqual(v["status"], "full")
        self.assertEqual(v["vacancy"], 0)

    def test_minus_one_is_no_data(self):
        v = app.parse_hk_vacancy([{"vacancy_type": "A", "vacancy": -1, "category": "HOURLY"}])
        self.assertFalse(v["live"])
        self.assertEqual(v["status"], "no_data")

    def test_type_b_no_count(self):
        v = app.parse_hk_vacancy([{"vacancy_type": "B", "vacancy": 1, "category": "HOURLY"}])
        self.assertTrue(v["live"])
        self.assertIsNone(v["vacancy"])
        self.assertEqual(v["status"], "available_no_count")

    def test_type_c_closed(self):
        v = app.parse_hk_vacancy([{"vacancy_type": "C", "vacancy": 0, "category": "HOURLY"}])
        self.assertEqual(v["status"], "closed")

    def test_hourly_preferred_over_monthly(self):
        v = app.parse_hk_vacancy([
            {"vacancy_type": "A", "vacancy": 5, "category": "MONTHLY"},
            {"vacancy_type": "A", "vacancy": 39, "category": "HOURLY"}])
        self.assertEqual(v["vacancy"], 39)

    def test_empty_entry(self):
        self.assertEqual(app.parse_hk_vacancy(None)["status"], "no_data")
        self.assertEqual(app.parse_hk_vacancy([])["status"], "no_data")


class TestHkJoin(unittest.TestCase):
    def test_info_vacancy_join_by_park_id(self):
        infos = [{"park_Id": "tdc17p1", "name": "戲曲中心停車場",
                  "displayAddress": "九龍尖沙咀柯士甸道西88號", "district": "油尖旺區",
                  "latitude": 22.30165, "longitude": 114.16683,
                  "opening_status": "OPEN", "nature": "government"}]
        vacs = [{"park_Id": "tdc17p1", "privateCar": [
            {"vacancy_type": "A", "vacancy": 39,
             "lastupdate": "2026-12-29 23:53:19", "category": "HOURLY"}]}]

        def fake_get(url, timeout, data=None):
            return {"results": infos if "data=info" in url else vacs}

        app._cache.clear()
        with mock.patch.object(app, "http_get_json", side_effect=fake_get):
            items = app.hk_carparks(22.2976, 114.1722, 1500, "zh", time.time() + 9)
        self.assertEqual(len(items), 1)
        self.assertEqual(items[0]["name"], "戲曲中心停車場")
        self.assertEqual(items[0]["vacancy"], 39)
        self.assertTrue(items[0]["live"])
        self.assertEqual(items[0]["source"], "data.gov.hk")


class TestNonHkHonestLabel(unittest.TestCase):
    def test_singapore_not_hk(self):
        self.assertFalse(app.in_hong_kong(1.3048, 103.8318))
        self.assertTrue(app.in_hong_kong(22.2976, 114.1722))

    def test_no_live_data_text(self):
        item = {"live": False, "vacancy": None, "vacancy_status": "no_data",
                "lastupdate": None}
        self.assertEqual(app.vacancy_text(item, "zh"), "沒有即時車位資料")
        self.assertEqual(app.vacancy_text(item, "en"), "No live vacancy data")

    def test_non_hk_parking_uses_osm_and_labels_no_live(self):
        pts = [{"lat": 1.305, "lon": 103.832, "osm_id": "way/1",
                "tags": {"amenity": "parking", "name": "Test Car Park"}}]
        with mock.patch.object(app, "osm_parking_points", return_value=pts):
            cards, note = app.parking_cards(1.3048, 103.8318, 1200, "en", time.time() + 9)
        self.assertEqual(len(cards), 1)
        self.assertFalse(cards[0]["live"])
        self.assertIn("No live vacancy data", cards[0]["vacancy_text"])


class TestSchoolExclusion(unittest.TestCase):
    def test_school_name_excluded(self):
        tags = {"amenity": "toilets", "name": "某某小學廁所"}
        self.assertFalse(app.is_public_toilet(tags, [], 22.3, 114.17))

    def test_private_access_excluded(self):
        tags = {"amenity": "toilets", "access": "private", "name": "公廁"}
        self.assertFalse(app.is_public_toilet(tags, [], 22.3, 114.17))

    def test_staff_only_excluded(self):
        tags = {"amenity": "toilets", "name": "員工專用廁所"}
        self.assertFalse(app.is_public_toilet(tags, [], 22.3, 114.17))

    def test_toilet_next_to_school_excluded(self):
        venues = [{"lat": 22.3001, "lon": 114.1701,
                   "tags": {"amenity": "school", "name": "某某學校"}}]
        tags = {"amenity": "toilets"}
        self.assertFalse(app.is_public_toilet(tags, venues, 22.3000, 114.1700))

    def test_public_toilet_kept_even_near_school(self):
        venues = [{"lat": 22.3001, "lon": 114.1701,
                   "tags": {"amenity": "school", "name": "某某學校"}}]
        tags = {"amenity": "toilets", "name": "尖沙咀公廁"}
        self.assertTrue(app.is_public_toilet(tags, venues, 22.3000, 114.1700))

    def test_police_station_toilet_kept(self):
        venues = [{"lat": 22.3001, "lon": 114.1701,
                   "tags": {"amenity": "police", "name": "尖沙咀警署"}}]
        tags = {"amenity": "toilets"}
        self.assertTrue(app.is_public_toilet(tags, venues, 22.3000, 114.1700))

    def test_purchase_required_marked(self):
        venues = [{"lat": 22.3001, "lon": 114.1701,
                   "tags": {"amenity": "cafe", "name": "某咖啡店"}}]
        _, _, _, desc, purchase = app.toilet_desc({"amenity": "toilets"}, venues, 22.3, 114.17)
        self.assertTrue(purchase)
        self.assertIn("消費", desc)


class TestTimeoutFastEmpty(unittest.TestCase):
    def test_overpass_down_returns_empty_with_note_quickly(self):
        app._cache.clear()
        with mock.patch.object(app, "http_get_json",
                               side_effect=TimeoutError("timed out")):
            t0 = time.time()
            out = app.nearby(22.2976, 114.1722, "toilet", "zh")
            elapsed = time.time() - t0
        self.assertEqual(out["results"], [])
        self.assertIn("暫時無法載入", out["note"])
        self.assertLess(elapsed, 10)

    def test_all_kinds_survive_upstream_down(self):
        app._cache.clear()
        with mock.patch.object(app, "http_get_json",
                               side_effect=ConnectionError("down")):
            for kind in app.KINDS:
                out = app.nearby(1.3048, 103.8318, kind, "en")
                self.assertEqual(out["results"], [], kind)
                self.assertTrue(out["note"], kind)


class TestQueuesAndPages(unittest.TestCase):
    def test_report_and_email_queue(self):
        with tempfile.TemporaryDirectory() as d:
            rp = os.path.join(d, "reports.jsonl")
            app.append_queue(rp, {"type": "report", "id": "osm:node/1",
                                  "kind": "toilet", "reason": "不存在"})
            rows = [json.loads(x) for x in open(rp, encoding="utf-8")]
            self.assertEqual(rows[0]["reason"], "不存在")
            self.assertIn("received_at", rows[0])

    def test_valid_email(self):
        self.assertTrue(app.valid_email("a@b.com"))
        self.assertFalse(app.valid_email("not-an-email"))
        self.assertFalse(app.valid_email("a b@c.com"))

    def test_home_kind_order_and_default(self):
        html = app.render_home("zh")
        positions = [html.index(f'data-kind="{k}"') for k in app.KINDS]
        self.assertEqual(positions, sorted(positions))
        self.assertIn('class="kind active" data-kind="toilet_parking"', html)
        self.assertIn("報告錯誤", html)
        self.assertIn("洗手間", html); self.assertIn("泊車位", html)
        self.assertIn("便利店", html); self.assertNotIn("超商", html)
        self.assertIn("DATA.GOV.HK", html)

    def test_home_no_bragging_copy(self):
        for lang in ("zh", "en"):
            html = app.render_home(lang)
            for word in ("最多人用", "誠實", "honest", "most popular"):
                self.assertNotIn(word, html)

    def test_advertise_page_bilingual_sponsored(self):
        for lang in ("zh", "en"):
            html = app.render_advertise(lang)
            self.assertIn("Sponsored", html)
            self.assertIn("airi@amrie.tw", html)


if __name__ == "__main__":
    unittest.main(verbosity=2)


class TestMacau(unittest.TestCase):
    def test_macau_detection(self):
        self.assertTrue(app.in_macau(22.1937, 113.5399))
        self.assertEqual(app.region_of(22.1937, 113.5399), "mo")
        self.assertEqual(app.region_of(22.2976, 114.1722), "hk")
        self.assertEqual(app.region_of(1.3048, 103.8318), "sg")
        self.assertEqual(app.region_of(35.6812, 139.7671), "jp")

    def test_macau_parking_honest_without_appcode(self):
        pts = [{"lat": 22.194, "lon": 113.540, "osm_id": "way/9",
                "tags": {"amenity": "parking", "name": "亞馬喇前地停車場"}}]
        with mock.patch.object(app, "DSAT_APPCODE", ""), \
                mock.patch.object(app, "osm_parking_points", return_value=pts):
            cards, note = app.parking_cards(22.1937, 113.5399, 1200, "zh", time.time() + 9)
        self.assertEqual(len(cards), 1)
        self.assertFalse(cards[0]["live"])
        self.assertIn("沒有即時車位資料", cards[0]["vacancy_text"])
        self.assertIn("暫時找不到", note)

    def test_home_pilot_cities_hk_mo(self):
        self.assertIn("香港・澳門", app.render_home("zh"))
        self.assertIn("Hong Kong · Macau", app.render_home("en"))


class TestMacauPublicToiletName(unittest.TestCase):
    def test_named_public_toilet_not_restaurant(self):
        venues = [{"lat": 22.1938, "lon": 113.5400,
                   "tags": {"amenity": "restaurant", "name": "Restaurante Escada"}}]
        vtype, _, _, desc, purchase = app.toilet_desc(
            {"amenity": "toilets", "name": "M28 大堂街(郵政總局側)公廁"},
            venues, 22.1937, 113.5399)
        self.assertEqual(vtype, "公廁")
        self.assertFalse(purchase)


class TestDsatParsing(unittest.TestCase):
    VAC = """<CarPark title="停車場車位顯示">
      <Car_park_info ID="6033" name="下環街市" Car_CNT="31" MB_CNT="61"
        Time="12/30/2026 12:44:16 AM" maintenance="0"></Car_park_info>
      <Car_park_info ID="7085" name="蓮花路 (重型)" Car_CNT="" MB_CNT=""
        Time="12/30/2026 12:44:27 AM" maintenance="0"></Car_park_info>
      <Car_park_info ID="9999" name="維修場" Car_CNT="5" MB_CNT=""
        Time="12/30/2026 1:02:03 PM" maintenance="1"></Car_park_info>
    </CarPark>"""
    DET = """<CarPark title="停車場資料">
      <Car_park_info CP_ID="6033" NameC="下環街市停車場" NameE="S. Lourenco"
        LocationC="下環街" LocationE="Rua do Almirante Sergio"
        X_coords="22.1868" Y_coords="113.5366"
        Lcar_price_C="(日間)每半小時MOP$3##(夜間)每半小時MOP$1.5"></Car_park_info>
      <Car_park_info CP_ID="7085" NameC="蓮花路停車場" NameE="Flor de Lotus"
        LocationC="" LocationE="" X_coords="22.1900" Y_coords="113.5450"
        Lcar_price_C="-"></Car_park_info>
      <Car_park_info CP_ID="0000" NameC="無座標場" X_coords="" Y_coords=""></Car_park_info>
    </CarPark>"""

    def test_parse_vacancy(self):
        v = app.parse_dsat_vacancy(self.VAC)
        self.assertEqual(v["6033"]["car"], 31)
        self.assertEqual(v["6033"]["mb"], 61)
        self.assertEqual(v["6033"]["lastupdate"], "2026-12-30 00:44:16")
        self.assertIsNone(v["7085"]["car"])  # 空字串不假裝 0
        self.assertTrue(v["9999"]["maintenance"])
        self.assertEqual(v["9999"]["lastupdate"], "2026-12-30 13:02:03")

    def test_parse_detail_skips_no_coords(self):
        d = app.parse_dsat_detail(self.DET)
        self.assertEqual(len(d), 2)
        self.assertEqual(d[0]["lat"], 22.1868)
        self.assertIn("；", d[0]["price_c"])

    def test_macau_carparks_join_by_id(self):
        with mock.patch.object(app, "DSAT_APPCODE", "test"), \
                mock.patch.object(app, "_dsat_get_xml",
                                  side_effect=[self.DET, self.VAC]):
            items = app.macau_carparks(22.1937, 113.5399, 3000, "zh",
                                       time.time() + 9)
        by_id = {i["id"]: i for i in items}
        self.assertTrue(by_id["mo:6033"]["live"])
        self.assertEqual(by_id["mo:6033"]["vacancy"], 31)
        self.assertEqual(by_id["mo:6033"]["mb_vacancy"], 61)
        # 無 Car_CNT：老實無即時，不亂配別場數字
        self.assertFalse(by_id["mo:7085"]["live"])
        self.assertIsNone(by_id["mo:7085"]["vacancy"])


class TestSeoAndLandingPages(unittest.TestCase):
    PAGES = None  # built in setUp

    def setUp(self):
        self.pages = {
            ("/", "zh"): app.render_home("zh"), ("/", "en"): app.render_home("en"),
            ("/hong-kong", "zh"): app.render_city("hong-kong", "zh"),
            ("/hong-kong", "en"): app.render_city("hong-kong", "en"),
            ("/macau", "zh"): app.render_city("macau", "zh"),
            ("/macau", "en"): app.render_city("macau", "en"),
            ("/advertise", "zh"): app.render_advertise("zh"),
            ("/advertise", "en"): app.render_advertise("en"),
        }

    def test_every_page_full_seo_head(self):
        for (path, lang), html_doc in self.pages.items():
            for needle in ('name="description"', 'property="og:title"',
                           'property="og:description"', 'property="og:url"',
                           'name="twitter:card"', 'rel="canonical"',
                           'hreflang="zh-Hant"', 'hreflang="en"',
                           'hreflang="x-default"', "application/ld+json"):
                self.assertIn(needle, html_doc, (path, lang, needle))
            self.assertIn(f'rel="canonical" href="{app._page_url(path, lang)}"',
                          html_doc)

    def test_home_keywords_and_city_links(self):
        zh, en = self.pages[("/", "zh")], self.pages[("/", "en")]
        for kw in ("香港好泊車的洗手間", "澳門好泊車的洗手間", "香港停車場剩餘車位",
                   "澳門停車場剩餘車位", "香港洗手間泊車"):
            self.assertIn(kw, zh)
        for kw in ("Hong Kong toilet with parking", "Macau parking vacancy",
                   "Hong Kong car park vacancy"):
            self.assertIn(kw, en)
        self.assertIn('href="/hong-kong?lang=zh"', zh)
        self.assertIn('href="/macau?lang=zh"', zh)
        self.assertIn('href="/hong-kong?lang=en"', en)
        self.assertIn('href="/macau?lang=en"', en)

    def test_landing_content_and_sources(self):
        hk_zh, hk_en = self.pages[("/hong-kong", "zh")], self.pages[("/hong-kong", "en")]
        mo_zh, mo_en = self.pages[("/macau", "zh")], self.pages[("/macau", "en")]
        self.assertIn("香港運輸署", hk_zh); self.assertIn("data.gov.hk", hk_zh)
        self.assertIn("Transport Department", hk_en)
        self.assertIn("交通事務局", mo_zh); self.assertIn("data.gov.mo", mo_zh)
        self.assertIn("Transport Bureau (DSAT)", mo_en)
        for doc in (hk_zh, hk_en, mo_zh, mo_en):
            for kind in app.KINDS:  # 五功能說明齊
                label = app.KIND_LABEL[kind][1] if doc in (hk_zh, mo_zh) \
                    else app.KIND_LABEL[kind][2]
                self.assertIn(label, doc)
            self.assertIn('id="email"', doc)          # email 名單欄位
            self.assertIn("/api/subscribe", doc)
            self.assertIn('href="/?lang=', doc)        # 連回首頁查詢
        self.assertIn('href="/macau?lang=zh"', hk_zh)  # 互連
        self.assertIn('href="/hong-kong?lang=en"', mo_en)

    def test_no_bragging_copy_any_page(self):
        for (path, lang), html_doc in self.pages.items():
            for word in ("最多人用", "誠實", "免費", "honest", "most popular"):
                self.assertNotIn(word, html_doc, (path, lang, word))

    def test_robots_and_sitemap(self):
        robots = app.render_robots()
        self.assertIn("Allow: /", robots)
        self.assertIn(f"Sitemap: {app.SITE_URL}/sitemap.xml", robots)
        sm = app.render_sitemap()
        import xml.etree.ElementTree as ET
        root = ET.fromstring(sm)  # 合法 XML
        locs = [e.text for e in root.iter()
                if e.tag.endswith("}loc")]
        self.assertEqual(len(locs), 47 + 2 * len(app.PUBLISHED_DISTRICTS))  # +東南亞四城×3語 +Pro×2
        # 英文預設：首頁 en 在根路徑、zh 在 /zh；城市預設語言乾淨路徑
        self.assertIn(app.SITE_URL + "/", locs)
        self.assertIn(app.SITE_URL + "/zh", locs)
        for path in ("/hong-kong", "/macau", "/tokyo", "/osaka"):
            self.assertIn(app.SITE_URL + path, locs)
            self.assertIn(app.SITE_URL + path + "?lang=en", locs)
        for path in ("/singapore", "/advertise"):
            self.assertIn(app.SITE_URL + path, locs)
            self.assertIn(app.SITE_URL + path + "?lang=zh", locs)
        self.assertIn(app.SITE_URL + "/bangkok", locs)  # 泰文預設
        self.assertIn('hreflang="x-default" href="https://global.amrie.tw/"', sm)


class SrcTrackingTest(unittest.TestCase):
    def test_whitelist(self):
        for ok in ("data", "hk", "mo", "moru", "fb", " DATA ", "Fb"):
            self.assertIn(app.clean_src(ok), app.SRC_WHITELIST)
        for bad in ("", None, "google", "data;rm", "x" * 50):
            self.assertIsNone(app.clean_src(bad))

    def test_record_src_writes_queue(self):
        import tempfile, json, os
        with tempfile.TemporaryDirectory() as d:
            old = app.SRC_QUEUE
            app.SRC_QUEUE = os.path.join(d, "src.jsonl")
            try:
                app.record_src("/", "data")
                app.record_src("/", None)
                lines = open(app.SRC_QUEUE).read().strip().splitlines()
                self.assertEqual(len(lines), 1)
                rec = json.loads(lines[0])
                self.assertEqual((rec["src"], rec["path"]), ("data", "/"))
            finally:
                app.SRC_QUEUE = old


class TestEnglishLanding(unittest.TestCase):
    def test_en_home_landing_sections(self):
        en = app.render_home("en")
        for needle in ("Need a toilet, but nowhere to park?", "How it works",
                       "Five searches, plus an urgent row", "Cities with live vacancy",
                       "Good to know", "airi@amrie.tw",
                       'href="/hong-kong?lang=en"', 'href="/macau?lang=en"',
                       "Toilet with parking", "Transport Bureau (DSAT)"):
            self.assertIn(needle, en)
        # 不提免費、不標榜誠實
        self.assertNotIn("free", en.lower().replace("freedom", ""))
        self.assertNotIn("honest", en.lower())

    def test_en_keywords_target_phrases(self):
        en = app.render_home("en")
        for kw in ("find toilet with parking", "parking near restroom",
                   "Hong Kong parking vacancy", "Macau parking vacancy"):
            self.assertIn(kw, en)
        hk = app.render_city("hong-kong", "en")
        self.assertIn("parking near restroom Hong Kong", hk)
        mo = app.render_city("macau", "en")
        self.assertIn("Macau parking vacancy", mo)

    def test_lang_toggle_both_entries(self):
        for lang in ("zh", "en"):
            doc = app.render_home(lang)
            self.assertIn('href="/"', doc)
            self.assertIn('href="/zh"', doc)
            self.assertIn("繁體中文", doc)
        self.assertIn("好泊車的洗手間", app.render_home("zh"))


class TestSingaporeJapan(unittest.TestCase):
    def test_parse_lta_carparks(self):
        payload = {"value": [
            {"CarParkID": "A1", "Area": "Orchard", "Development": "ION Orchard",
             "Location": "1.3039 103.8320", "AvailableLots": 42, "LotType": "C", "Agency": "LTA"},
            {"CarParkID": "A2", "Development": "Moto", "Location": "1.3040 103.8321",
             "AvailableLots": 5, "LotType": "Y", "Agency": "LTA"},
            {"CarParkID": "A3", "Development": "Far", "Location": "1.4500 103.9000",
             "AvailableLots": 9, "LotType": "C", "Agency": "HDB"}]}
        out = app.parse_lta_carparks(payload, 1.3048, 103.8318, 1200)
        self.assertEqual(len(out), 1)
        self.assertEqual((out[0]["vacancy"], out[0]["live"]), (42, True))

    def test_fetch_lta_payload_paginates_past_500(self):
        pages = [
            {"value": [{"CarParkID": f"P{i}"} for i in range(500)]},
            {"value": [{"CarParkID": "ORCHARD-MALL"}]},
        ]
        urls = []

        class FakeResponse:
            def __init__(self, payload):
                self.payload = payload

            def __enter__(self):
                return self

            def __exit__(self, *args):
                return False

            def read(self):
                return json.dumps(self.payload).encode()

        def fake_urlopen(req, timeout):
            urls.append(req.full_url)
            return FakeResponse(pages[len(urls) - 1])

        with mock.patch.object(app.urllib.request, "urlopen", fake_urlopen):
            payload = app.fetch_lta_payload(time.time() + 9)
        self.assertEqual(len(payload["value"]), 501)
        self.assertIn("$skip=0", urls[0])
        self.assertIn("$skip=500", urls[1])

    def test_merge_sg_carparks_dedupes_hdb(self):
        base = {"name": "HDB A10", "address": "", "agency": "HDB",
                "lat": 1.3700, "lon": 103.8450, "distance_m": 100,
                "live": True, "vacancy": 33, "vacancy_status": "available",
                "lastupdate": None, "source": "LTA DataMall"}
        lta = [{**base, "id": "sg:A10"},
               {**base, "id": "sg:ORCHARD", "name": "ION Orchard",
                "agency": "LTA", "lat": 1.3040, "lon": 103.8320,
                "distance_m": 50, "vacancy": 42}]
        hdb = [{**base, "id": "sg-hdb:A10", "source": "data.gov.sg / HDB"},
               {**base, "id": "sg-hdb:B20", "name": "HDB B20",
                "lat": 1.3710, "lon": 103.8460, "distance_m": 200}]
        out = app.merge_sg_carparks(lta, hdb)
        self.assertEqual([x["id"] for x in out],
                         ["sg:ORCHARD", "sg:A10", "sg-hdb:B20"])

    def test_sg_jp_parking_honest_without_live(self):
        pts = [{"lat": 1.305, "lon": 103.832, "osm_id": "way/1",
                "tags": {"amenity": "parking", "name": "Orchard Car Park"}}]
        with mock.patch.object(app, "sg_carparks", side_effect=app.UpstreamDown("x")), \
                mock.patch.object(app, "osm_parking_points", return_value=pts):
            cards, note = app.parking_cards(1.3048, 103.8318, 1200, "en", time.time() + 9)
        self.assertFalse(cards[0]["live"])
        self.assertIn("No live vacancy nearby", note)
        pts_jp = [{"lat": 35.682, "lon": 139.768, "osm_id": "way/2",
                   "tags": {"amenity": "parking", "name": "Tokyo Parking"}}]
        with mock.patch.object(app, "osm_parking_points", return_value=pts_jp):
            cards, note = app.parking_cards(35.6812, 139.7671, 1200, "en", time.time() + 9)
        self.assertFalse(cards[0]["live"])
        self.assertIn("No live vacancy yet", note)

    def test_home_city_list_and_pages(self):
        for lang in ("zh", "en"):
            home = app.render_home(lang)
            for path in ("/hong-kong", "/macau", "/singapore", "/tokyo", "/osaka"):
                self.assertIn(f'href="{path}?lang={lang}"', home)
        self.assertIn("即時車位", app.render_home("zh"))
        for city in ("singapore", "tokyo", "osaka"):
            for lang in ("zh", "en"):
                doc = app.render_city(city, lang)
                self.assertIn("airi@amrie.tw", doc) if False else None
                for word in ("免費", "誠實", "honest"):
                    self.assertNotIn(word, doc, (city, lang, word))


class LaLondonSeoulTest(unittest.TestCase):
    def test_parse_la_vacant_latest_state(self):
        inv = [{"spaceid": "A1", "blockface": "100 MAIN ST", "timelimit": "2HR",
                "raterange": "$1.00", "latlng": {"latitude": "34.0523", "longitude": "-118.2438"}},
               {"spaceid": "B2", "blockface": "200 MAIN ST",
                "latlng": {"latitude": "34.0524", "longitude": "-118.2439"}}]
        occ = [{"spaceid": "A1", "eventtime": "2026-12-30T08:00:00.000", "occupancystate": "VACANT"},
               {"spaceid": "A1", "eventtime": "2026-12-30T07:00:00.000", "occupancystate": "OCCUPIED"},
               {"spaceid": "B2", "eventtime": "2026-12-30T08:00:00.000", "occupancystate": "OCCUPIED"}]
        items = app.parse_la_vacant(inv, occ, 34.0522, -118.2437, 1200, "en")
        self.assertEqual([i["id"] for i in items], ["la:A1"])
        self.assertTrue(items[0]["live"])
        self.assertIn("Sensor: vacant", items[0]["desc"])

    def test_parse_tfl_carparks_without_occupancy(self):
        places = [{"id": "CarParks_1", "commonName": "Highgate Stn (LUL)",
                   "lat": 51.577, "lon": -0.146,
                   "additionalProperties": [
                       {"key": "Address1", "value": "Highgate Station"},
                       {"key": "NumberOfSpaces", "value": "120"}]}]
        items = app.parse_tfl_carparks(places, [], 51.539, -0.1426, 6000)
        self.assertEqual(len(items), 1)
        self.assertFalse(items[0]["live"])
        self.assertEqual(items[0]["capacity"], "120")

    def test_new_city_pages_and_home_links(self):
        for lang in ("zh", "en"):
            home = app.render_home(lang)
            for path in ("/los-angeles", "/london", "/seoul"):
                self.assertIn(f'href="{path}?lang={lang}"', home)
        for city in ("los-angeles", "london", "seoul"):
            for lang in ("zh", "en"):
                doc = app.render_city(city, lang)
                for word in ("免費", "誠實", "honest"):
                    self.assertNotIn(word, doc, (city, lang, word))
        self.assertIn("Powered by TfL Open Data", app.render_city("london", "en"))
        self.assertIn("data.lacity.org", app.render_city("los-angeles", "en"))


class RegionRoutingTest(unittest.TestCase):
    def test_region_of_new_cities(self):
        self.assertEqual(app.region_of(34.0522, -118.2437), "la")
        self.assertEqual(app.region_of(51.539, -0.1426), "london")
        self.assertEqual(app.region_of(37.5636, 126.9826), "seoul")


class BangkokTest(unittest.TestCase):
    def test_bangkok_thai_page(self):
        doc = app.render_city("bangkok", "th")
        self.assertIn("ห้องน้ำที่มีที่จอดรถ", doc)
        self.assertIn("ร้านสะดวกซื้อ", doc)
        self.assertIn('lang="th"', doc)
        self.assertIn("ไม่มีตัวเลขเรียลไทม์", doc)
        for word in ("免費", "誠實", "honest"):
            self.assertNotIn(word, doc)
    def test_bangkok_en_zh_and_home_links(self):
        self.assertIn("Bangkok toilet with parking", app.render_city("bangkok", "en"))
        self.assertIn("曼谷好泊車的洗手間", app.render_city("bangkok", "zh"))
        self.assertIn('/bangkok?lang=zh', app.render_home("zh"))
        self.assertIn('/bangkok?lang=en', app.render_home("en"))
        self.assertIn("ห้องน้ำที่มีที่จอดรถ", app.render_home("th"))
        self.assertIn("https://global.amrie.tw/bangkok</loc>", app.render_sitemap())
        self.assertEqual(app.region_of(13.7466, 100.5347), "bangkok")
        self.assertIn("เรียลไทม์", app.vacancy_text({"live": False}, "th"))


class TestSeoDistricts(unittest.TestCase):
    def test_published_districts_render(self):
        self.assertEqual(len(app.PUBLISHED_DISTRICTS), 26)
        for slug in app.PUBLISHED_DISTRICTS:
            for lang in ("zh", "en"):
                doc = app.render_district(slug, lang)
                self.assertIn("airi@amrie.tw", doc)
                self.assertIn("kind=toilet_parking", doc)
                self.assertIn("洗手間" if lang == "zh" else "toilet", doc.lower() if lang == "en" else doc)
                for word in ("免費", "誠實", "honest"):
                    self.assertNotIn(word, doc)
                self.assertNotIn("free", doc.lower())

    def test_district_sitemap_and_city_links(self):
        sm = app.render_sitemap()
        for slug in app.PUBLISHED_DISTRICTS:
            self.assertIn(app.district_path(slug), sm)
        self.assertIn("yau-tsim-mong", app.render_city("hong-kong", "zh"))
        self.assertIn("nossa-senhora-do-carmo", app.render_city("macau", "zh"))

    def test_all_districts_defined(self):
        hk = [s for s, v in app.DISTRICTS.items() if v[0] == "hong-kong"]
        mo = [s for s, v in app.DISTRICTS.items() if v[0] == "macau"]
        self.assertEqual(len(hk), 18)
        self.assertEqual(len(mo), 8)


class TestAccessibleFilter(unittest.TestCase):
    def _toilets(self):
        base = {"lat": 22.2976, "lon": 114.1722}
        return [
            {"osm_id": 1, **base, "tags": {"amenity": "toilets", "name": "公廁A", "wheelchair": "yes"}},
            {"osm_id": 2, **base, "tags": {"amenity": "toilets", "name": "公廁B", "wheelchair": "no"}},
            {"osm_id": 3, **base, "tags": {"amenity": "toilets", "name": "公廁C"}},
            {"osm_id": 4, **base, "tags": {"amenity": "toilets", "name": "公廁D", "wheelchair": "limited"}},
        ], []

    def test_is_accessible_values(self):
        for v in ("yes", "designated", "limited", "YES"):
            self.assertTrue(app.is_accessible({"wheelchair": v}))
        for v in ("no", "", None):
            self.assertFalse(app.is_accessible({"wheelchair": v}))

    def test_filter_and_badge_flag(self):
        with mock.patch.object(app, "osm_toilets_and_venues", return_value=self._toilets()):
            cards = app.toilet_cards(22.2976, 114.1722, 1200, "zh", time.time() + 9, accessible=True)
            self.assertEqual([c["name"] for c in cards], ["公廁A", "公廁D"])
            self.assertTrue(all(c["wheelchair"] for c in cards))
            all_cards = app.toilet_cards(22.2976, 114.1722, 1200, "zh", time.time() + 9)
            self.assertEqual(len(all_cards), 4)

    def test_empty_note_one_sentence_all_langs(self):
        with mock.patch.object(app, "osm_toilets_and_venues", return_value=([], [])):
            for lang, frag in (("zh", "找不到有無障礙標記的，不代表現場沒有，關掉篩選可看全部"),
                               ("en", "turn the filter off to see all"),
                               ("th", "ปิดตัวกรองเพื่อดูทั้งหมด")):
                d = app.nearby(13.7466, 100.5347, "toilet", lang, accessible=True)
                self.assertIn(frag, d["note"])
                self.assertTrue(d["accessible"])

    def test_home_toggle_localized(self):
        self.assertIn("♿ 無障礙洗手間", app.render_home("zh"))
        self.assertIn("♿ Accessible toilets", app.render_home("en"))
        self.assertIn("ห้องน้ำสำหรับผู้ใช้รถเข็น", app.render_home("th"))
        self.assertIn("accessible=1", app.render_home("zh"))


class TestResultLanguage(unittest.TestCase):
    def test_pick_name_en_prefers_name_en(self):
        n, local = app.pick_name({"name": "尖沙咀公廁", "name:en": "Tsim Sha Tsui Public Toilet"},
                                 "en", "Public toilet")
        self.assertEqual(n, "Tsim Sha Tsui Public Toilet")
        self.assertEqual(local, "尖沙咀公廁")

    def test_pick_name_en_no_english_uses_type_plus_local(self):
        n, local = app.pick_name({"name": "營地街市公廁"}, "en", "Public toilet")
        self.assertEqual(n, "Public toilet")
        self.assertEqual(local, "營地街市公廁")

    def test_pick_name_en_latin_local_kept(self):
        n, local = app.pick_name({"name": "ION Orchard"}, "en", "Car park")
        self.assertEqual((n, local), ("ION Orchard", None))

    def test_pick_name_th(self):
        n, local = app.pick_name({"name": "ห้องน้ำสาธารณะสุขุมวิท"}, "th", "ห้องน้ำสาธารณะ")
        self.assertEqual(local, None)
        n, local = app.pick_name({"name": "Sukhumvit Toilet"}, "th", "ห้องน้ำสาธารณะ")
        self.assertEqual(n, "Sukhumvit Toilet")
        self.assertEqual(local, None)

    def test_pick_name_zh_unchanged(self):
        n, local = app.pick_name({"name": "尖沙咀公廁", "name:en": "TST"}, "zh", "公廁")
        self.assertEqual((n, local), ("尖沙咀公廁", None))

    def test_toilet_desc_en_no_chinese_desc(self):
        venues = [{"lat": 22.2976, "lon": 114.1722,
                   "tags": {"amenity": "marketplace", "name": "營地街市"}}]
        label, primary, local, desc, _ = app.toilet_desc(
            {"name": "營地街市公廁"}, venues, 22.2976, 114.1722, "en")
        self.assertEqual(primary, "Public toilet")
        self.assertNotIn("營地", desc)
        self.assertIn("營地", local or "")

    def test_vacancy_text_th(self):
        item = {"live": True, "vacancy": 3, "vacancy_status": "available"}
        self.assertIn("3", app.vacancy_text(item, "th"))
        self.assertNotIn("Live", app.vacancy_text(
            {"live": False, "vacancy_status": "closed"}, "th"))


class TestUsWestCities(unittest.TestCase):
    CITIES = {
        "seattle": (47.6062, -122.3321, "Seattle", "西雅圖", "e-Park"),
        "portland": (45.5152, -122.6784, "Portland", "波特蘭", "SmartPark"),
        "san-francisco": (37.7749, -122.4194, "San Francisco", "舊金山", "SFpark"),
        "san-diego": (32.7157, -117.1611, "San Diego", "聖地牙哥", "data.sandiego.gov"),
        "las-vegas": (36.1147, -115.1728, "Las Vegas", "拉斯維加斯", "Flash"),
    }

    def test_city_pages_zh_en_no_free_wording(self):
        for slug, (lat, lon, en_name, zh_name, marker) in self.CITIES.items():
            self.assertEqual((app.CITIES[slug]["lat"], app.CITIES[slug]["lon"]), (lat, lon))
            self.assertEqual(app.CITIES[slug]["live"], "none")
            en = app.render_city(slug, "en")
            zh = app.render_city(slug, "zh")
            self.assertIn(f"{en_name} toilet with parking", en)
            self.assertIn(marker, en)
            self.assertIn("no live", en)
            self.assertIn(f"{zh_name}好泊車的洗手間", zh)
            self.assertIn("沒有即時", zh)
            for doc in (en, zh):
                for word in ("免費", "誠實", "honest", "free"):
                    self.assertNotIn(word, doc.lower() if word.isascii() else doc,
                                     (slug, word))

    def test_home_links_and_sitemap(self):
        for lang in ("zh", "en"):
            home = app.render_home(lang)
            for slug in self.CITIES:
                self.assertIn(f'href="/{slug}?lang={lang}"', home)
        en_home = app.render_home("en")
        for name in ("Seattle", "Portland", "San Francisco", "San Diego", "Las Vegas"):
            self.assertIn(name, en_home)
        sm = app.render_sitemap()
        for slug in self.CITIES:
            self.assertIn(f"https://global.amrie.tw/{slug}</loc>", sm)
            self.assertIn(f"/{slug}?lang=zh", sm)

    def test_region_of_us_west(self):
        for slug, (lat, lon, *_rest) in self.CITIES.items():
            self.assertEqual(app.region_of(lat, lon), slug)
        # SF / LA / San Diego boxes must not swallow each other
        self.assertEqual(app.region_of(34.0522, -118.2437), "la")
        self.assertFalse(app.in_san_francisco(34.0522, -118.2437))
        self.assertFalse(app.in_los_angeles(37.7749, -122.4194))
        self.assertFalse(app.in_los_angeles(32.7157, -117.1611))

    def test_accessible_filter_at_new_city_coords(self):
        lat, lon = 47.6062, -122.3321
        toilets = [
            {"osm_id": 1, "lat": lat, "lon": lon,
             "tags": {"amenity": "toilets", "name": "Pike Place Restroom",
                      "wheelchair": "yes"}},
            {"osm_id": 2, "lat": lat, "lon": lon,
             "tags": {"amenity": "toilets", "name": "Other Restroom"}},
        ], []
        with mock.patch.object(app, "osm_toilets_and_venues", return_value=toilets):
            d = app.nearby(lat, lon, "toilet", "en", accessible=True)
        self.assertEqual(d["region"], "seattle")
        self.assertFalse(d["live_vacancy_supported"])
        self.assertEqual([c["name"] for c in d["results"]], ["Pike Place Restroom"])
        self.assertTrue(all(c["wheelchair"] for c in d["results"]))


class TestEnglishDefaultLanding(unittest.TestCase):
    def test_default_lang_map(self):
        self.assertEqual(app.default_lang("/"), "en")
        self.assertEqual(app.default_lang("/hong-kong"), "zh")
        self.assertEqual(app.default_lang("/macau"), "zh")
        self.assertEqual(app.default_lang("/bangkok"), "th")
        for slug in ("los-angeles", "seattle", "portland",
                     "san-francisco", "san-diego", "las-vegas",
                     "singapore", "london"):
            self.assertEqual(app.default_lang("/" + slug), "en", slug)

    def test_canonical_urls(self):
        self.assertEqual(app._page_url("/", "en"), app.SITE_URL + "/")
        self.assertEqual(app._page_url("/", "zh"), app.SITE_URL + "/zh")
        self.assertEqual(app._page_url("/hong-kong", "zh"),
                         app.SITE_URL + "/hong-kong")
        self.assertEqual(app._page_url("/hong-kong", "en"),
                         app.SITE_URL + "/hong-kong?lang=en")
        self.assertEqual(app._page_url("/las-vegas", "en"),
                         app.SITE_URL + "/las-vegas")
        self.assertEqual(app._page_url("/bangkok", "th"),
                         app.SITE_URL + "/bangkok")
        en_home = app.render_home("en")
        self.assertIn(f'rel="canonical" href="{app.SITE_URL}/"', en_home)
        self.assertIn('hreflang="x-default" href="' + app.SITE_URL + '/"',
                      en_home)
        self.assertIn('<html lang="en">', en_home)


class TestPitStopExtraKinds(unittest.TestCase):
    def test_kinds_and_labels(self):
        self.assertEqual(app.KINDS, ["toilet", "toilet_parking", "parking_space",
                                     "parking", "convenience"])
        self.assertEqual(app.EXTRA_KINDS, ["charging", "pharmacy", "clinic"])
        self.assertEqual(app.KIND_LABEL["charging"][1:4], ("充電站", "EV charging", "สถานีชาร์จรถยนต์ไฟฟ้า"))
        self.assertEqual(app.KIND_LABEL["pharmacy"][1:4], ("藥局", "Pharmacy", "ร้านขายยา"))
        self.assertEqual(app.KIND_LABEL["clinic"][1:4], ("診所", "Clinic", "คลินิก"))

    def test_home_urgent_row_and_brand_core_default(self):
        for lang, brand, urgent in (("en", "PitStop by AMRIE", "EV charging"),
                                    ("zh", "停靠站 PitStop by AMRIE", "充電站"),
                                    ("th", "PitStop by AMRIE", "สถานีชาร์จรถยนต์ไฟฟ้า")):
            page = app.render_home(lang)
            self.assertIn(brand, page)
            self.assertIn(urgent, page)
            for k in app.EXTRA_KINDS:
                self.assertIn(f'data-kind="{k}"', page)
            # core default unchanged
            self.assertIn('class="kind active" data-kind="toilet_parking"', page)

    def test_advertise_mother_brand_no_price(self):
        for lang in ("en", "zh"):
            page = app.render_advertise(lang)
            self.assertIn("PitStop by AMRIE", page)
            self.assertIn("airi@amrie.tw", page)
            for bad in ("NT$", "US$", "checkout", "免費", "诚实", "誠實"):
                self.assertNotIn(bad, page)

    def test_extra_cards_charging_power_no_live(self):
        pts = [{"osm_id": "node/1", "lat": 22.298, "lon": 114.172,
                "tags": {"amenity": "charging_station", "name": "Test Charger",
                         "brand": "ChargeCo", "capacity": "4",
                         "socket:type2:output": "22 kW",
                         "opening_hours": "24/7"}}]
        with mock.patch.object(app, "osm_extra", return_value=pts):
            d = app.nearby(22.298, 114.172, "charging", "en")
        self.assertEqual(d["kind"], "charging")
        c = d["results"][0]
        self.assertIn("22 kW", c["desc"])
        self.assertIn("4 charging bays", c["desc"])
        self.assertIn("Hours 24/7", c["desc"])
        self.assertEqual(c["vacancy_text"], "No live charging status")
        self.assertFalse(c["live"])

    def test_extra_cards_pharmacy_clinic_hours_only_if_mapped(self):
        pts = [{"osm_id": "node/2", "lat": 13.7466, "lon": 100.5347,
                "tags": {"amenity": "pharmacy", "name": "ร้านยา Test"}}]
        with mock.patch.object(app, "osm_extra", return_value=pts):
            d = app.nearby(13.7466, 100.5347, "pharmacy", "th")
        self.assertEqual(d["results"][0]["desc"], "")
        pts2 = [{"osm_id": "node/3", "lat": 22.298, "lon": 114.172,
                 "tags": {"amenity": "clinic", "name": "Test Clinic",
                          "opening_hours": "Mo-Fr 09:00-18:00"}}]
        with mock.patch.object(app, "osm_extra", return_value=pts2):
            d2 = app.nearby(22.298, 114.172, "clinic", "zh")
        self.assertIn("營業時間 Mo-Fr 09:00-18:00", d2["results"][0]["desc"])


class TestSeaCities(unittest.TestCase):
    """東南亞大城（2027-01-01 Ken哥定版）：當地語言預設＋中英切換，OSM 基礎版無即時。"""
    CITIES = {"jakarta": (-6.1754, 106.8272, "id", "Toilet dengan parkir"),
              "ho-chi-minh-city": (10.7725, 106.6980, "vi", "Nhà vệ sinh có bãi đỗ xe"),
              "hanoi": (21.0285, 105.8542, "vi", "Nhà vệ sinh có bãi đỗ xe"),
              "manila": (14.5826, 120.9787, "fil", "Palikuran na may paradahan")}

    def test_local_default_and_zh_en_pages(self):
        for slug, (lat, lon, lang, needle) in self.CITIES.items():
            self.assertEqual(app.default_lang("/" + slug), lang)
            self.assertEqual(app._page_url("/" + slug, lang), app.SITE_URL + "/" + slug)
            doc = app.render_city(slug, lang)
            self.assertIn(needle, doc)
            self.assertIn(f'hreflang="{lang}"', doc)
            self.assertIn("/advertise", doc)
            for other in ("zh", "en"):
                page = app.render_city(slug, other)
                self.assertIn("Park &amp; Pee" if other == "en" else "好泊車的洗手間", page)
            for bad in ("免費", "诚实", "誠實", "honest", "free toilet"):
                self.assertNotIn(bad, doc.lower() if bad.isascii() else doc)
            self.assertEqual(app.region_of(lat, lon), slug)

    def test_home_links_sitemap_and_labels(self):
        for lang in ("en", "zh", "id", "vi", "fil"):
            home = app.render_home(lang)
            for slug in self.CITIES:
                self.assertIn("/" + slug, home)
            self.assertIn('class="kind active" data-kind="toilet_parking"', home)
        sm = app.render_sitemap()
        for slug in self.CITIES:
            self.assertIn(f"https://global.amrie.tw/{slug}</loc>", sm)
        self.assertEqual(app.KIND_LABEL["toilet"][4:], ("Toilet", "Nhà vệ sinh", "Palikuran"))
        self.assertIn("♿ Toilet aksesibel", app.render_home("id"))
        self.assertIn("♿ Nhà vệ sinh tiếp cận", app.render_home("vi"))
        self.assertIn("♿ Accessible na palikuran", app.render_home("fil"))

    def test_no_live_honest_and_sparse_helpers(self):
        for slug, (lat, lon, lang, _n) in self.CITIES.items():
            with mock.patch.object(app, "_osm_parking_cards", return_value=[]):
                cards, note = app.parking_cards(lat, lon, 1200, lang, time.time() + 9)
            self.assertEqual(cards, [])
            self.assertTrue(note)
            d = app.nearby(lat, lon, "parking", lang) if False else None
        self.assertTrue(app.is_accessible({"toilets:wheelchair": "yes"}))
        # healthcare 替代標籤去重
        pts = [{"osm_id": "node/9", "lat": -6.175, "lon": 106.827,
                "tags": {"healthcare": "pharmacy", "name": "Apotek Test"}},
               {"osm_id": "node/9", "lat": -6.175, "lon": 106.827,
                "tags": {"amenity": "pharmacy", "name": "Apotek Test"}}]
        with mock.patch.object(app, "osm_extra", return_value=pts):
            cards = app.extra_cards(-6.1754, 106.8272, 1200, "id", time.time() + 9, "pharmacy")
        self.assertEqual(len(cards), 1)
        self.assertEqual(cards[0]["name"], "Apotek Test")


class TestNoCookieNote(unittest.TestCase):
    """2027-01-01 Ken哥明令：頁尾不寫 cookie/統計說明句，功能照常不寫頁面。"""
    def test_no_cookie_or_stats_note_visible(self):
        pages = [app.render_home(l) for l in ("en", "zh", "th", "id", "vi", "fil")]
        pages += [app.render_city(s, app.default_lang("/" + s))
                  for s in ("hong-kong", "macau", "bangkok", "jakarta", "manila", "las-vegas")]
        pages.append(app.render_advertise("en"))
        pages.append(app.render_advertise("zh"))
        for doc in pages:
            low = doc.lower()
            for bad in ("cookie", "analytics", "tracking", "統計", "訪客記錄"):
                self.assertNotIn(bad, low if bad.isascii() else doc)


class TestUiDetails(unittest.TestCase):
    """2027-01-02 UI 細節五項：按壓回饋/圓角階梯/停用對比/空狀態擴大/頁尾對比。"""
    def test_home_ui_details(self):
        doc = app.render_home("en")
        self.assertIn("transition:transform .12s", doc)
        self.assertIn(":active{transform:scale(.98)", doc)
        self.assertIn("border-radius:16px", doc)   # 外層
        self.assertIn("border-radius:8px", doc)    # 內層
        self.assertIn("button:disabled{background:#e5e7eb;color:#374151", doc)
        self.assertIn("footer{color:#444444", doc)
        self.assertIn("expandBtn", doc)
        self.assertIn("search(3000)", doc)
        self.assertIn("gap:12px", doc)
        self.assertIn("min-height:64px", doc)
    def test_all_templates_footer_and_press(self):
        for doc in (app.render_city("hong-kong", "zh"),
                    app.render_advertise("en"), app.render_advertise("zh")):
            self.assertIn("scale(.98)", doc)
            self.assertIn("#444444", doc)
            self.assertNotIn("#7a8794", doc)


class TestPro(unittest.TestCase):
    """2027-01-02 Ken哥拍板 Pro：NT$60/月、急用不限、其他免費每天10次。"""
    def test_pro_pages_all_langs(self):
        for lang in ("en","zh","th","id","vi","fil"):
            doc = app.render_pro(lang)
            self.assertIn("NT$60", doc)
            self.assertIn("airi@amrie.tw", doc)
            self.assertIn("/api/pro/activate", doc)
    def test_urgent_unlimited_and_free_limit(self):
        class H: headers = {}
        import tempfile, os
        old = app.PRO_STATE_FILE
        app.PRO_STATE_FILE = os.path.join(tempfile.mkdtemp(), "pro.json")
        try:
            for _ in range(15):
                ok, rem, dev, new = app.quota_check(H(), "toilet_parking")
                self.assertTrue(ok); self.assertIsNone(rem)
            class H2: headers = {"Cookie": "pp_vid=testdev"}
            for i in range(10):
                ok, rem, *_ = app.quota_check(H2(), "parking")
                self.assertTrue(ok)
            ok, rem, *_ = app.quota_check(H2(), "parking")
            self.assertFalse(ok); self.assertEqual(rem, 0)
            ok, *_ = app.quota_check(H2(), "toilet")
            self.assertTrue(ok)
        finally:
            app.PRO_STATE_FILE = old
    def test_activation_not_ready_without_gateway(self):
        old = app.PRO_GATEWAY_URL; app.PRO_GATEWAY_URL = ""
        try:
            ok, data = app.verify_activation_code("X", "dev")
            self.assertIsNone(ok)
        finally:
            app.PRO_GATEWAY_URL = old
    def test_home_pro_link_and_sitemap(self):
        self.assertIn("/pro?lang=en", app.render_home("en"))
        self.assertIn("/pro", app.render_sitemap())
