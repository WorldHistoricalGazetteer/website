"""Attribution, licence and citation on the public Atlas surfaces (licensing.credit).

    export GDAL_LIBRARY_PATH=; venv/bin/python manage.py test licensing.tests_credit \\
        --settings=whg.settings_localtest --noinput

Local only. The gateway, EDOPS and Wikidata are faked; nothing leaves the process.
Every absence (a private or embargoed dataset, an embargoed source) is paired, from the
same fixtures and in the same test, with something that IS shown, and with a viewer
entitled to the withheld thing getting it, so a page that showed nothing would fail.
"""
import datetime
import json
from unittest.mock import patch

from django.contrib.auth.models import AnonymousUser
from django.contrib.contenttypes.models import ContentType
from django.db import connection
from django.test import SimpleTestCase, TestCase, override_settings
from django.test.utils import CaptureQueriesContext

from licensing import credit as C
from places.link_addresses import addressed_links
from search.tests_atlas_public_pages import GATEWAY, LOCMEM, ROOMY, _Base

PUBLIC = dict(CACHES=LOCMEM, EDOP_ENABLED=True, V4_LANDING_ENABLED=False, ATLAS_PUBLIC=True,
              CRC_GATEWAY_URL=GATEWAY, ATLAS_PUBLIC_RATES=ROOMY)
NO_LICENCE = "No licence is recorded in WHG for this dataset"
HIDDEN_DATASETS = ("Dataset emb", "Dataset priv", "pe325_emb", "pe325_priv")


class FormattingTests(SimpleTestCase):
    def test_dataset_citation_from_csl(self):
        csl = {"title": "Stone Quarries", "author": [{"family": "Russell", "given": "Ben James"},
                                                      {"literal": "Oxford Roman Economy Project"}],
               "issued": {"date-parts": [[2013, 7, 1]]}, "URL": "https://whg.example/datasets/1/places"}
        self.assertEqual(C.format_citation(csl),
                         "Russell, B. J., & Oxford Roman Economy Project (2013). Stone Quarries [Data set]. "
                         "World Historical Gazetteer. https://whg.example/datasets/1/places")
        csl["DOI"] = "10.83427/whg-dataset-1"
        self.assertTrue(C.format_citation(csl).endswith("https://doi.org/10.83427/whg-dataset-1"))
        # no author: the title leads; no date: n.d.
        self.assertEqual(C.format_citation({"title": "T", "URL": "u"}),
                         "T (n.d.) [Data set]. World Historical Gazetteer. u")

    def test_record_and_locus_citations_carry_the_access_date(self):
        day = datetime.date(2026, 12, 10)
        self.assertEqual(C.record_citation("Xiaoguai", "place:6", "Ciolek, T. M. (2020). Old World Trade.",
                                           "https://whg.example/atlas/place/6/", today=day),
                         "“Xiaoguai” (record place:6). In Ciolek, T. M. (2020). Old World Trade. "
                         "https://whg.example/atlas/place/6/. Accessed 10 December 2026.")
        self.assertEqual(C.locus_citation("ABCD-EFGH-JKMN", datetime.datetime(2026, 11, 2), "https://w/l",
                                          today=day),
                         "Locus ABCD-EFGH-JKMN (2026). World Historical Gazetteer. https://w/l. "
                         "Accessed 10 December 2026.")

    def test_software_citation_is_read_from_citation_cff(self):
        import yaml
        from django.conf import settings
        from pathlib import Path
        cff = yaml.safe_load((Path(settings.BASE_DIR) / "CITATION.cff").read_text())
        got = C.whg_software_citation()
        self.assertTrue(got.startswith(f"{cff['authors'][0]['family-names']}, "), got)
        self.assertIn(cff["title"], got)
        self.assertIn(f"(Version {cff['version']})", got)
        self.assertIn(cff["repository-code"], got)


class _CreditFixture(_Base):
    """The place#371 public fixture (datasets a public, emb embargoed, priv private, all
    owned by ``beta``; registry gn published, emb embargoed) plus: a licence on a,
    CRediT contributions on a, and a public dataset with NO licence."""

    def setUp(self):
        super().setUp()
        from datasets.models import Dataset
        from licensing.models import License
        from persons.models import Contribution, Person
        from places.models import Place
        self.ds_a = self.A.dataset
        self.ds_priv = self.Priv.dataset
        self.ds_emb = self.EmbRec.dataset
        lic = License.objects.get(spdx_id="CC-BY-4.0")
        Dataset.objects.filter(pk=self.ds_a.pk).update(license=lic, citation="")
        ct = ContentType.objects.get_for_model(Dataset)
        self.russell = Person.objects.create(family="Russell", given="Ben", orcid="0000-0002-1825-0097")
        Contribution.objects.create(person=self.russell, role="data-curation", order=0,
                                    content_type=ct, object_id=str(self.ds_a.pk))
        Contribution.objects.create(person=self.russell, role="software", order=1,
                                    content_type=ct, object_id=str(self.ds_a.pk))
        with patch("datasets.signals.doi"):
            self.ds_nolic = Dataset.objects.create(
                owner=self.beta, label="pe325_nolic", title="Dataset nolic", description="D",
                creator="Ada Lovelace (0000-0001-2345-6789); [Analytical Society]", public=True,
                ds_status="indexed", citation="Lovelace, A. (1843). Notes. Taylor's Scientific Memoirs.")
        self.NoLic = Place.objects.create(title="Unlicensed Record", src_id="N1", dataset=self.ds_nolic,
                                          ccodes=["GB"], minmax=[1600, 1700])
        self.ds_a.refresh_from_db()


@override_settings(**PUBLIC)
class CreditBuilderTests(_CreditFixture):
    def test_licence_recorded_and_honestly_not(self):
        got = C.dataset_credits([self.ds_a, self.ds_nolic], AnonymousUser())
        a, n = got[self.ds_a.pk], got[self.ds_nolic.pk]
        self.assertEqual((a["licence"]["spdx_id"], a["licence_recorded"], a["licence_note"]),
                         ("CC-BY-4.0", True, ""))
        self.assertIsNone(n["licence"])
        self.assertFalse(n["licence_recorded"])
        self.assertEqual(n["licence_note"], C.NO_LICENCE_TEXT)
        # The overlay travels alongside; it is never put in the source's place.
        self.assertEqual(n["overlay"]["spdx_id"], "CC-BY-4.0")
        self.assertNotIn("CC-BY", json.dumps({k: v for k, v in n.items() if k != "overlay" and k != "csl"
                                              and k != "csl_json"}))

    def test_credit_prefers_contributions_then_free_text_and_never_calls_it_a_rights_holder(self):
        got = C.dataset_credits([self.ds_a, self.ds_nolic], AnonymousUser())
        a, n = got[self.ds_a.pk], got[self.ds_nolic.pk]
        self.assertEqual(a["creators_source"], "credit")
        self.assertEqual(a["creators"], [{"name": "Ben Russell", "orcid": "https://orcid.org/0000-0002-1825-0097",
                                          "roles": ["Data curation", "Software"]}])
        self.assertNotIn("X", [p["name"] for p in a["creators"]])       # the free text loses to CRediT
        self.assertEqual(a["citation_source"], "generated")
        self.assertTrue(a["citation"].startswith(f"Russell, B. ({self.ds_a.create_date.year}). Dataset a [Data set]."),
                        a["citation"])
        self.assertIn(f"/datasets/{self.ds_a.pk}/places", a["citation"])
        self.assertEqual(n["creators_source"], "free_text")
        self.assertEqual([p["name"] for p in n["creators"]], ["Ada Lovelace", "Analytical Society"])
        self.assertEqual(n["citation_source"], "contributor")              # the contributor's own, verbatim
        self.assertEqual(n["citation"], "Lovelace, A. (1843). Notes. Taylor's Scientific Memoirs.")
        self.assertNotIn("rights_holder", a)

    def test_hidden_datasets_are_absent_whoever_asks(self):
        every = [self.ds_a, self.ds_priv, self.ds_emb, self.ds_nolic]
        for user in (AnonymousUser(), self.plain):
            self.assertEqual(set(C.dataset_credits(every, user)), {self.ds_a.pk, self.ds_nolic.pk})
            self.assertIsNone(C.dataset_credit(self.ds_priv, user))
        self.assertEqual(set(C.dataset_credits(every, self.beta)), {d.pk for d in every})   # their owner

    def test_a_fixed_number_of_queries_however_many_datasets(self):
        from datasets.models import Dataset
        with patch("datasets.signals.doi"):
            more = [Dataset.objects.create(owner=self.beta, label=f"pe325_more{i}", title=f"More {i}",
                                           description="D", creator="Y", public=True) for i in range(5)]

        def count(datasets):
            with CaptureQueriesContext(connection) as q:
                C.dataset_credits(datasets, AnonymousUser())
            return len(q.captured_queries)

        one, six = count([self.ds_a]), count([self.ds_a, *more])
        self.assertEqual(one, six)
        self.assertLessEqual(six, 6)

    def test_source_terms_withhold_embargoed_sources_and_hidden_datasets(self):
        pks = {self.ds_a.pk, self.ds_priv.pk, self.ds_emb.pk}
        for user in (AnonymousUser(), self.plain):
            got = C.source_terms({"gn", "emb", "whg"}, pks, user)
            names = [s["name"] for s in got["sources"]]
            self.assertEqual(names, ["Dataset a", "GeoNames"])
            blob = json.dumps(got)
            for secret in ("Embargoed Source", *HIDDEN_DATASETS):
                self.assertNotIn(secret, blob)
        beta = [s["name"] for s in C.source_terms({"gn", "emb"}, pks, self.beta)["sources"]]
        self.assertEqual(sorted(beta), ["Dataset a", "Dataset emb", "Dataset priv", "Embargoed Source", "GeoNames"])

    def test_ids_in_collects_namespaces_and_datasets(self):
        ns, ds = set(), set()
        C.ids_in({"a": [{"place_id": "gn:1"}, {"place_id": 5, "dataset_id": 12},
                        {"x": {"place_id": "whg:44:abc"}}, {"place_id": "whg:9"}]}, ns, ds)
        self.assertEqual((ns, ds), ({"gn"}, {12, 44}))


@override_settings(**PUBLIC)
class RecordPageCreditTests(_CreditFixture):
    def test_record_page_states_source_licence_creators_and_citation(self):
        for user in self.public_users():
            page = self.get(self.record(self.A.pk), user)
            self.assertContains(page, 'id="record_cite"')
            self.assertContains(page, f'href="/datasets/{self.ds_a.pk}/places"')
            self.assertContains(page, "(CC-BY-4.0)")
            self.assertContains(page, "Ben Russell")
            self.assertContains(page, "Data curation, Software")
            self.assertContains(page, f"(record place:{self.A.pk})")
            self.assertContains(page, "Accessed ")
            self.assertNotContains(page, NO_LICENCE)
            other = self.get(self.record(self.NoLic.pk), user)
            self.assertContains(other, NO_LICENCE)
            self.assertNotContains(other, "(CC-BY-4.0)</dd>")
            self.assertContains(other, "Ada Lovelace")
            self.assertContains(other, "In Lovelace, A. (1843). Notes. Taylor&#x27;s Scientific Memoirs. http")

    def test_concordance_names_its_sources_and_licences_but_nothing_hidden(self):
        from django.core.cache import caches
        for user in self.public_users():
            caches["default"].clear()
            r = self.get(self.record(self.A.pk, "concordance/"), user)
            self.assertEqual(r.status_code, 200, r.content)
            att = r.json()["attribution"]
            self.assertEqual([s["name"] for s in att["sources"]], ["Dataset a", "GeoNames"])
            self.assertEqual(att["sources"][1]["licence"]["spdx_id"], "CC-BY-4.0")
            self.assertEqual(att["whg"]["spdx_id"], "CC-BY-4.0")
            blob = json.dumps(att)
            for secret in (*self.SECRET, *HIDDEN_DATASETS):
                self.assertNotIn(secret, blob)
        caches["default"].clear()
        beta = self.get(self.record(self.A.pk, "concordance/"), self.beta).json()["attribution"]
        self.assertIn("Embargoed Source", [s["name"] for s in beta["sources"]])


@override_settings(**PUBLIC)
class DetailsPanelCreditTests(_CreditFixture):
    def place_json(self, pid, user=None):
        self.as_(user)
        fake = {"places": [{"place_id": pid, "title": "T", "namespace": "whg"}]}
        with patch("api.crc_client.crc_places", return_value=fake):
            return self.client.get("/atlas/place/", {"id": pid})

    def test_contributed_record_carries_the_dataset_credit(self):
        for user in self.public_users():
            r = self.place_json(f"whg:{self.ds_a.pk}:A1", user)
            self.assertEqual(r.status_code, 200, r.content)
            cr = r.json()["credit"]
            self.assertEqual(cr["licence"]["spdx_id"], "CC-BY-4.0")
            self.assertEqual([p["name"] for p in cr["creators"]], ["Ben Russell"])
            self.assertIn("[Data set]", cr["citation"])
            r = self.place_json(f"whg:{self.ds_nolic.pk}:N1", user)
            self.assertEqual(r.json()["credit"]["licence_note"], C.NO_LICENCE_TEXT)
            for hidden in (self.ds_priv, self.ds_emb):
                r = self.place_json(f"whg:{hidden.pk}:P1", user)
                self.assertEqual(r.status_code, 404)
                for secret in HIDDEN_DATASETS:
                    self.assertNotIn(secret, r.content.decode())
        r = self.place_json(f"whg:{self.ds_priv.pk}:P1", self.beta)
        self.assertEqual(r.json()["credit"]["title"], "Dataset priv")


@override_settings(**PUBLIC)
class GazetteersPanelCreditTests(_CreditFixture):
    def setUp(self):
        super().setUp()
        from api.models import GazetteerRegistryEntry
        for d in (self.ds_a, self.ds_nolic, self.ds_priv):
            GazetteerRegistryEntry.objects.create(id=f"whg:{d.pk}", name=d.title, namespace="whg",
                                                  entry_class="dataset", status="published")

    def entry(self, html, pk):
        start = html.index(f'value="whg:{pk}"')
        return html[start:html.index('class="authority-item gaz-entry"', start) if
                    'class="authority-item gaz-entry"' in html[start:] else len(html)]

    def test_contributed_rows_show_their_datasets_licence_creators_and_citation(self):
        for user in self.public_users():
            self.as_(user)
            html = self.client.get("/atlas/").content.decode()
            a = self.entry(html, self.ds_a.pk)
            self.assertIn('whg-licence-code">CC-BY-4.0<', a)
            self.assertIn("Ben Russell", a)
            self.assertIn(f'href="/datasets/{self.ds_a.pk}/places"', a)
            self.assertIn("Russell", a[a.index("data-gaz-csl"):])            # CSL author for the widget
            n = self.entry(html, self.ds_nolic.pk)
            self.assertIn('whg-licence-code">©?<', n)
            self.assertIn(NO_LICENCE, n)
            self.assertIn('data-gaz-citation="Lovelace, A. (1843)', n)
            self.assertNotIn(f'value="whg:{self.ds_priv.pk}"', html)
            for secret in ("Dataset priv",):
                self.assertNotIn(secret, html)
        self.as_(self.beta)
        self.assertIn(f'value="whg:{self.ds_priv.pk}"', self.client.get("/atlas/").content.decode())

    def test_more_contributed_rows_cost_no_more_queries(self):
        from api.models import GazetteerRegistryEntry
        from datasets.models import Dataset

        def count():
            self.as_(None)
            with CaptureQueriesContext(connection) as q:
                self.assertEqual(self.client.get("/atlas/").status_code, 200)
            return len(q.captured_queries)

        count()                     # warm the process-level caches (ContentType, settings reads)
        before = count()
        with patch("datasets.signals.doi"):
            for i in range(4):
                d = Dataset.objects.create(owner=self.beta, label=f"pe325_x{i}", title=f"X {i}", description="D",
                                           creator="Z", public=True)
                GazetteerRegistryEntry.objects.create(id=f"whg:{d.pk}", name=d.title, namespace="whg",
                                                      entry_class="dataset", status="published")
        self.assertEqual(count(), before)


@override_settings(**PUBLIC)
class DatasetPageAndLicencePageTests(_CreditFixture):
    def test_public_dataset_page_lists_credit_contributors_else_the_free_text(self):
        self.as_(None)
        page = self.client.get(f"/datasets/{self.ds_a.pk}/places")
        self.assertContains(page, 'id="ds_credit_contributors"')
        self.assertContains(page, "Ben Russell")
        self.assertContains(page, "(Data curation, Software)")
        other = self.client.get(f"/datasets/{self.ds_nolic.pk}/places")
        self.assertNotContains(other, 'id="ds_credit_contributors"')
        self.assertContains(other, "Ada Lovelace (0000-0001-2345-6789); [Analytical Society]")
        self.assertEqual(self.client.get(f"/datasets/{self.ds_priv.pk}/places").status_code, 404)

    def test_licence_page_says_how_to_cite_whg(self):
        page = self.client.get("/license/")
        self.assertContains(page, 'id="how-to-cite-whg"')
        self.assertContains(page, "World Historical Gazetteer. Pittsburgh: University of Pittsburgh. "
                                  "https://whgazetteer.org. Accessed ")
        self.assertContains(page, "[Computer software]")


@override_settings(**PUBLIC)
class LocusCreditTests(_CreditFixture):
    def test_resolver_names_the_sources_of_its_hits(self):
        from search.tests_locus import POST, SIMPLE, FakeGateway, token
        for user in self.public_users():
            with patch(POST, side_effect=FakeGateway()):
                r = self.post("/atlas/locus/resolve/", {"r": token(dict(SIMPLE, namespaces=["gn"]))}, user)
            self.assertEqual(r.status_code, 200, r.content)
            att = r.json()["attribution"]
            keys = [s["key"] for s in att["sources"]]
            self.assertIn("gn", keys)                                        # hits gn:1, wd:Q64, gn:2
            self.assertLessEqual(set(keys), {"gn", "wd"})
            self.assertNotIn("Embargoed Source", json.dumps(att))


@override_settings(V4_LANDING_ENABLED=True)
class MintedLocusCitationTests(_CreditFixture):
    def test_minted_locus_page_gives_a_full_citation(self):
        from places import locus_registry as registry
        from search.tests_locus import POST, SIMPLE, FakeGateway, recipe
        e, _ = registry.mint_recipe(recipe(SIMPLE), self.beta)
        self.as_(self.beta)
        with patch(POST, side_effect=FakeGateway()):
            page = self.client.get(f"/entity/locus:{e.pid}/", HTTP_ACCEPT="text/html")
        self.assertEqual(page.status_code, 200)
        self.assertContains(page, 'id="locus_citation"')
        self.assertContains(page, f"Locus {e.pid} ({e.minted_at.year}). World Historical Gazetteer. http")
        self.assertContains(page, "Accessed ")
        with patch(POST, side_effect=FakeGateway()):
            unminted = self.client.get("/atlas/locus/", {"r": __import__("search.tests_locus", fromlist=["token"]).token()})
        self.assertNotContains(unminted, 'id="locus_citation"')


class LinkAddressTests(SimpleTestCase):
    """The details panel's links go somewhere (place#371 walkthrough)."""

    def test_identifiers_become_addresses_and_empty_ones_are_dropped(self):
        got = addressed_links([{"type": "closeMatch", "identifier": i} for i in (
            "wd:Q5684", "gn:98228", "tgn:7002626", "pl:893951", "gnd:4004101-3",
            "loc:sh86001922", "viaf:146198874", "https://example.org/x",
            "wd:None", "", "abc:1", "javascript:alert(1)", "wd:Q1/../x")])
        self.assertEqual([x["href"] for x in got], [
            "https://www.wikidata.org/wiki/Q5684", "https://www.geonames.org/98228",
            "https://www.getty.edu/research/vocabularies/tgn/7002626", "https://pleiades.stoa.org/places/893951",
            "https://d-nb.info/gnd/4004101-3", "https://id.loc.gov/authorities/subjects/sh86001922",
            "https://viaf.org/viaf/146198874", "https://example.org/x", "", "", ""])


class LicensePageTests(TestCase):
    def test_a_visit_gets_a_page_and_the_dialog_gets_a_fragment(self):
        page = self.client.get("/license/", HTTP_SEC_FETCH_DEST="document").content.decode()
        self.assertIn("<title>WHG :: Licensing</title>", page)
        self.assertIn("How to cite WHG", page)
        fragment = self.client.get("/license/", HTTP_SEC_FETCH_DEST="empty").content.decode()
        self.assertNotIn("<html", fragment)
        self.assertIn("How to cite WHG", fragment)
