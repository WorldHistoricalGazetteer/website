"""Defects found in review of the public Record and Locus pages (place#371).

    GDAL_LIBRARY_PATH=/usr/lib/x86_64-linux-gnu/libgdal.so.34 \\
        venv/bin/python manage.py test places.tests_public_review --settings=whg.settings_localtest

Every absence is paired, in the same test and from the same fixtures, with something the
public caller does get and with the beta tester getting the withheld thing. The gateway,
EDOPS and Wikidata are faked; nothing leaves the process.
"""
import json
from unittest.mock import patch

from django.contrib.auth import get_user_model
from django.contrib.gis.geos import Point
from django.core.cache import caches
from django.test import override_settings

from api.models import GazetteerRegistryEntry
from api.tests_edop_client import AREA, FakeTransport
from datasets.models import Dataset
from licensing.models import License
from places.models import Place, PlaceGeom, PlaceLink, PlaceName, PlaceRelated, PlaceType
from search.tests_atlas_public_pages import GATEWAY, HUGE, LOCMEM, RELATED, ROOMY, _Base

HIDDEN_XY = (7.1234, 45.4321)      # adopted from the embargoed source
OPEN_XY = (11.5678, 48.8765)       # adopted from GeoNames


def public_settings(on=True):
    return override_settings(CACHES=LOCMEM, EDOP_ENABLED=True, V4_LANDING_ENABLED=False, ATLAS_PUBLIC=on,
                             CRC_GATEWAY_URL=GATEWAY, CRC_GATEWAY_API_KEY="k" * 40, ATLAS_PUBLIC_RATES=ROOMY)


class _Adopted(_Base):
    """``Lent``: a public record whose only location was adopted from an embargoed source.
    ``Open``: the same, adopted from GeoNames."""

    def setUp(self):
        super().setUp()
        User = get_user_model()
        self.adopter = User.objects.create_user(username="rv_adopter", email="rv_adopter@example.org",
                                                password="pw", given_name="Ada", surname="Adopter")
        with patch("datasets.signals.doi"):
            self.ds = Dataset.objects.create(
                owner=self.adopter, label="rv_adopted", title="Adopted DS", description="D", creator="X",
                public=True, ds_status="indexed", uri_base="https://example.org/places/",
                license=License.objects.get(spdx_id="CC-BY-4.0"))
        self.Lent = self.adopted("Lent record", "L1", HIDDEN_XY, "emb", "Embargoed Source")
        self.Open = self.adopted("Open record", "O1", OPEN_XY, "gn", "GeoNames")

    def adopted(self, title, src_id, xy, source, label):
        p = Place.objects.create(title=title, src_id=src_id, dataset=self.ds, ccodes=["GB"], minmax=[1600, 1700])
        PlaceName.objects.create(place=p, toponym=title, jsonb={"toponym": title})
        PlaceGeom.objects.create(
            place=p, geom=Point(*xy, srid=4326), reviewer=self.adopter, task_id="gen:1",
            jsonb={"type": "Point", "coordinates": list(xy),
                   "provenance": {"kind": "adopted", "source": source, "source_label": label, "terms": "CC-BY-4.0"}})
        return p

    def gid(self, place):
        return f"whg:{place.dataset.pk}:{place.src_id}"


def sent(blob, xy):
    return any(str(c) in blob for c in xy)


@public_settings()
class HiddenLocationTests(_Adopted):
    def test_record_page_and_concordance(self):
        for user in self.public_users():
            caches["default"].clear()
            lent = self.get(self.record(self.Lent.pk, "concordance/"), user).json()
            open_ = self.get(self.record(self.Open.pk, "concordance/"), user).json()
            self.assertIsNone(lent["record"]["repr_point"])
            self.assertEqual(open_["record"]["repr_point"], list(OPEN_XY))
            page = self.get(self.record(self.Lent.pk), user)
            self.assertContains(page, "Lent record")
            self.assertNotContains(page, "Embargoed Source")
            self.assertContains(self.get(self.record(self.Open.pk), user), "Location from GeoNames")
        caches["default"].clear()
        beta = self.get(self.record(self.Lent.pk, "concordance/"), self.beta).json()
        self.assertEqual(beta["record"]["repr_point"], list(HIDDEN_XY))
        self.assertContains(self.get(self.record(self.Lent.pk), self.beta), "Location from Embargoed Source")

    def test_nothing_goes_to_edops_or_wikidata_whoever_asks(self):
        for user in (None, self.plain, self.beta):
            for place, expected in ((self.Open, True), (self.Lent, False)):
                caches["default"].clear()
                edops = FakeTransport(AREA)
                r = self.get(self.record(place.pk, "environment/"), user, transport=edops)
                self.assertEqual(r.status_code, 200, r.content)
                xy = OPEN_XY if expected else HIDDEN_XY
                self.assertEqual(sent(json.dumps(edops.calls), xy), expected, (user, place.title, edops.calls))
                self.assertEqual(bool(edops.calls), expected)
                self.assertEqual(r.json()["members"][0]["sent_to_edops"], expected)
                with patch("places.wikidata_related.fetch_related", return_value=dict(RELATED)) as asked:
                    self.get(self.record(place.pk, "wikidata/people/"), user)
                self.assertEqual(asked.call_args[0][1] is not None, expected, (user, place.title))

    def test_a_locus_page_posting_the_indexed_point_sends_nothing(self):
        for user in (None, self.plain, self.beta):
            for place, xy, expected in ((self.Open, OPEN_XY, True), (self.Lent, HIDDEN_XY, False)):
                caches["default"].clear()
                members = {"members": [{"place_id": self.gid(place), "namespace": "whg", "title": place.title,
                                        "repr_point": list(xy)}]}
                edops = FakeTransport(AREA)
                r = self.post("/atlas/locus/environment/", members, user, transport=edops)
                self.assertEqual(r.status_code, 200, r.content)
                self.assertEqual(sent(json.dumps(edops.calls), xy), expected, (user, place.title))
                with patch("places.wikidata_related.fetch_related", return_value=dict(RELATED)) as asked:
                    self.post("/atlas/locus/wikidata/people/", members, user)
                self.assertEqual(asked.call_args[0][1] is not None, expected, (user, place.title))

    def hit(self, place, xy):
        return {"place_id": self.gid(place), "namespace": "whg", "title": place.title, "repr_point": list(xy),
                "geometries": [{"repr_point": list(xy)}]}

    def test_search_hits_and_the_atlas_record(self):
        from django.contrib.auth.models import AnonymousUser
        from search.views import _restrict_public_hits, restrict_public_places
        for user in (AnonymousUser(), self.plain):
            data = {"hits": [self.hit(self.Lent, HIDDEN_XY), self.hit(self.Open, OPEN_XY)]}
            _restrict_public_hits(data, user, {})
            lent, open_ = data["hits"]
            self.assertEqual((lent["title"], "repr_point" in lent, "geometries" in lent),
                             ("Lent record", False, False))
            self.assertEqual(open_["repr_point"], list(OPEN_XY))
            records = [self.hit(self.Lent, HIDDEN_XY), self.hit(self.Open, OPEN_XY)]
            restrict_public_places(records, user)
            self.assertFalse(sent(json.dumps(records[0]), HIDDEN_XY))
            self.assertTrue(sent(json.dumps(records[1]), OPEN_XY))
        records = [self.hit(self.Lent, HIDDEN_XY)]
        restrict_public_places(records, self.beta)
        self.assertEqual(records[0]["repr_point"], list(HIDDEN_XY))

    def test_geometry_endpoint(self):
        def ask(place, user):
            self.as_(user)
            with patch("api.crc_client.crc_geometry", return_value={"type": "Point"}) as gateway:
                r = self.client.get("/atlas/geometry/", {"id": self.gid(place)})
            return r.status_code, gateway.call_count
        for user in self.public_users():
            self.assertEqual(ask(self.Lent, user), (404, 0))
            self.assertEqual(ask(self.Open, user), (200, 1))
        self.assertEqual(ask(self.Lent, self.beta), (200, 1))

    def popup(self, place, user=None):
        self.as_(user)
        r = self.client.get(f"/entity/place:{self.gid(place)}/api", {"variant": "popup"}, HTTP_X_CSRFTOKEN="test")
        self.assertEqual(r.status_code, 200, r.content)
        return r.json()

    def test_popup(self):
        for user in self.public_users():
            lent, open_ = self.popup(self.Lent, user), self.popup(self.Open, user)
            self.assertEqual((lent["title"], lent["geometries"]), ("Lent record", []))
            self.assertNotIn("location_provenance", lent)
            self.assertEqual(len(open_["geometries"]), 1)
            self.assertEqual(open_["location_provenance"][0]["source"], "gn")
        beta = self.popup(self.Lent, self.beta)
        self.assertEqual(beta["location_provenance"][0]["source"], "emb")


class AdopterNameTests(_Adopted):
    NAME = "Ada Adopter"

    def shown(self, user):
        caches["default"].clear()
        page = self.get(self.record(self.Open.pk), user).content.decode()
        self.as_(user)
        popup = self.client.get(f"/entity/place:{self.gid(self.Open)}/api", {"variant": "popup"},
                                HTTP_X_CSRFTOKEN="test").json()["location_provenance"][0]
        return page, popup

    def test_named_to_the_public_only_after_opting_in(self):
        with public_settings():
            for user in self.public_users():
                page, popup = self.shown(user)
                self.assertIn("by a WHG contributor", page)
                self.assertNotIn(self.NAME, page)
                self.assertEqual(popup["by"], "a WHG contributor")
                self.assertNotIn(self.NAME, popup["label"])
            page, popup = self.shown(self.beta)
            self.assertIn(f"by {self.NAME}", page)
            self.assertEqual(popup["by"], self.NAME)
            self.adopter.show_name_on_links = True
            self.adopter.save()
            for user in self.public_users():
                page, popup = self.shown(user)
                self.assertIn(f"by {self.NAME}", page)
                self.assertEqual(popup["by"], self.NAME)

    def test_the_popup_is_unchanged_with_the_switch_off(self):
        self.as_(None)
        with public_settings(False):
            popup = self.client.get(f"/entity/place:{self.gid(self.Open)}/api", {"variant": "popup"},
                                    HTTP_X_CSRFTOKEN="test").json()
        self.assertEqual(popup["location_provenance"][0]["by"], self.NAME)


@public_settings()
class WhgReferenceTests(_Base):
    def concordance(self, user):
        caches["default"].clear()
        r = self.get(self.record(self.A.pk, "concordance/"), user)
        self.assertEqual(r.status_code, 200, r.content)
        return r.json()

    @staticmethod
    def ids(conc, key):
        return [e["identifier"] for e in conc[key]]

    def test_two_part_ids_follow_that_record_and_lists_agree_with_the_aggregate(self):
        self.A.src_id = "4242"
        self.A.save()
        for ident in ("gn:4242", "emb:4242", f"whg:{self.B.pk}", f"whg:{self.Priv.pk}"):
            PlaceLink.objects.create(place=self.A, jsonb={"type": "closeMatch", "identifier": ident})
        with patch("datasets.signals.doi"):
            other = Dataset.objects.create(owner=self.beta, label="rv_cites", title="Cites", description="D",
                                           creator="X", public=True, ds_status="indexed")
        by_emb = Place.objects.create(title="Cites by the embargoed id", src_id="C1", dataset=other, ccodes=["GB"])
        PlaceLink.objects.create(place=by_emb, jsonb={"type": "closeMatch", "identifier": "emb:4242"})
        for user in self.public_users():
            conc = self.concordance(user)
            self.assertIn(f"whg:{self.B.pk}", self.ids(conc, "outbound"))        # was lost with whg:<pk>
            self.assertIn(f"whg:{self.A.pk}", self.ids(conc, "inbound"))         # B cites A
            self.assertNotIn(f"whg:{self.Priv.pk}", self.ids(conc, "outbound"))
            self.assertIn("gn:4242", conc["self_identifiers"])
            self.assertNotIn("emb:4242", conc["self_identifiers"])
            self.assertNotIn("emb:", json.dumps(conc["aggregate"]))
            agg = {m["place_id"] for m in conc["aggregate"]}
            self.assertIn(self.B.pk, agg)
            self.assertNotIn(by_emb.pk, agg)       # reached only through the withheld entry
            self.assertNotIn(self.Priv.pk, agg)
            gloss = self.get(self.record(self.A.pk, "gloss/"), user).json()
            keys = {m["key"] for m in gloss["members"]}
            self.assertIn(f"whg:{self.B.pk}", keys)
            self.assertNotIn(f"whg:{by_emb.pk}", keys)
        conc = self.concordance(self.beta)
        self.assertIn("emb:4242", conc["self_identifiers"])
        self.assertIn(by_emb.pk, {m["place_id"] for m in conc["aggregate"]})

    def test_links_and_relations_as_contributed(self):
        GazetteerRegistryEntry.objects.update_or_create(
            id="pl", defaults=dict(name="Pleiades", namespace="pl", entry_class="authority", status="embargoed"))
        hidden = [f"place:{self.Priv.pk}", f"https://whgazetteer.org/places/{self.Priv.pk}/",
                  f"https://whgazetteer.org/entity/place:{self.EmbRec.pk}/", f"/atlas/place/{self.Priv.pk}/",
                  f"http://dev.whgazetteer.org/places/{self.EmbRec.pk}", "pleiades:55501",
                  "https://pleiades.stoa.org/places/55502"]
        shown = [f"place:{self.B.pk}", f"https://whgazetteer.org/places/{self.B.pk}/",
                 f"https://whgazetteer.org/entity/place:{self.B.pk}/", "wikidata:Q55503"]
        for ident in hidden + shown:
            PlaceLink.objects.create(place=self.A, jsonb={"type": "seeAlso", "identifier": ident})
        PlaceRelated.objects.create(place=self.A, jsonb={"relationType": "partOf", "label": "Hidden parent",
                                                         "relationTo": f"whg:{self.Priv.pk}"})
        PlaceRelated.objects.create(place=self.A, jsonb={"relationType": "partOf", "label": "Open parent",
                                                         "relationTo": f"whg:{self.B.pk}"})

        def listed(user):
            page = self.get(self.record(self.A.pk), user)
            self.assertEqual(page.status_code, 200)
            return ({x["identifier"] for x in page.context["links"]},
                    {x["label"] for x in page.context["related"]})
        for user in self.public_users():
            links, related = listed(user)
            self.assertEqual(links & set(hidden), set())
            self.assertEqual(links & set(shown), set(shown))
            self.assertEqual(related, {"Open parent"})
        links, related = listed(self.beta)
        self.assertEqual(links & set(hidden), set(hidden))
        self.assertEqual(related, {"Open parent", "Hidden parent"})


@public_settings()
class MalformedContributedDataTests(_Base):
    def test_the_record_page_and_its_sections_answer(self):
        with patch("datasets.signals.doi"):
            ds = Dataset.objects.create(owner=self.beta, label="rv_bad", title="Bad DS", description="D",
                                        creator="X", public=True, ds_status="indexed", uri_base=None)
        p = Place.objects.create(title="Badly formed", src_id="Z1", dataset=ds, ccodes=["GB"],
                                 timespans=[[1], {"start": 2}, "x", [1611, 1622]])
        for j in ({"toponym": "Strings", "when": {"timespans": [{"start": "1050", "end": {"in": "late"}}]}},
                  {"toponym": "Odd", "when": {"timespans": 5}}, {"toponym": "Odder", "when": "then"},
                  {"toponym": "Bare", "when": {}}):
            PlaceName.objects.create(place=p, toponym=j["toponym"], jsonb=j)
        PlaceType.objects.create(place=p, jsonb={"sourceLabel": "town", "when": {"timespans": [{"start": "x"}]}})
        for j in ({"type": "closeMatch"}, {"type": "closeMatch", "identifier": 12345}, {"identifier": None},
                  {"type": 7, "identifier": "gn:100"}):
            PlaceLink.objects.create(place=p, jsonb=j)
        PlaceRelated.objects.create(place=p, jsonb={"relationType": "partOf", "label": "P",
                                                    "when": {"timespans": 5}})
        for user in (None, self.plain, self.beta):
            caches["default"].clear()
            page = self.get(self.record(p.pk), user)
            self.assertContains(page, "Badly formed")
            self.assertContains(page, "1611 to 1622")
            self.assertContains(page, "Strings")
            self.assertContains(page, "gn:100")
            for suffix in ("concordance/", "gloss/", "environment/", "wikidata/people/"):
                with patch("places.wikidata_related.fetch_related", return_value=dict(RELATED)):
                    r = self.get(self.record(p.pk, suffix), user)
                self.assertEqual(r.status_code, 200, (suffix, r.content[:300]))
        for timespans in (5, {"a": 1}, "1600"):
            Place.objects.filter(pk=p.pk).update(timespans=timespans)
            caches["default"].clear()
            self.assertContains(self.get(self.record(p.pk)), "Badly formed")
            self.assertEqual(self.get(self.record(p.pk, "gloss/")).status_code, 200)

    def test_malformed_posted_members(self):
        good = {"place_id": "gn:100", "namespace": "gn", "title": "Gateway Town", "repr_point": [0.2, 51.4],
                "timespans": [{"start": 1600, "end": 1700}]}
        fields = ['"ccodes": 5', '"names": 5', '"types": 5', '"timespans": 5', '"links": 5',
                  '"temporal_range": 5', '"repr_point": 5', '"timespans": [{"start": 1e999}]',
                  '"temporal_range": [%s]' % ("9" * 4000), '"timespans": [{"start": {"in": 1e999}}]']
        for field in fields:
            bad = '{"place_id": "wd:Q64", "namespace": "wd", "title": "Bad", %s}' % field
            body = '{"members": [%s, %s]}' % (json.dumps(good), bad)
            for path in ("gloss/", "environment/", "wikidata/people/"):
                caches["default"].clear()
                self.as_(None)
                with patch("api.edop_client._requests_transport", side_effect=FakeTransport(AREA)), \
                        patch("places.wikidata_related.fetch_related", return_value=dict(RELATED)):
                    r = self.client.post(f"/atlas/locus/{path}", body, content_type="application/json")
                self.assertEqual(r.status_code, 200, (field, path, r.content[:300]))
                if path == "gloss/":
                    self.assertIn("Gateway Town", r.content.decode(), field)
