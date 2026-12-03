"""The Atlas opened to the public, ``ATLAS_PUBLIC`` (place#371; search/atlas_access.py).

Run locally (never in the prod container — see reference_never_run_suite_on_prod):

    GDAL_LIBRARY_PATH=/usr/lib/x86_64-linux-gnu/libgdal.so.34 \\
        venv/bin/python manage.py test search.tests_atlas_public --settings=whg.settings_localtest

Every "not for the public" assertion is paired, in the same test and from the same
fixtures, with something the public does get and with the beta tester getting the
withheld thing, so an empty or broken answer cannot pass. The gateway is faked at the one
HTTP seam, so the real client, including its anonymous gate, runs.
"""
import json
import uuid
from datetime import timedelta
from unittest.mock import patch

from django.contrib.auth import get_user_model
from django.test import Client, TestCase, override_settings
from django.utils import timezone

from api.models import GazetteerRegistryEntry
from search.tests_atlas import GATEWAY, _Resp

POST = "api.crc_client.requests.post"
GET = "api.crc_client.requests.get"
SQUARE = {"type": "Polygon", "coordinates": [[[0, 0], [1, 0], [1, 1], [0, 1], [0, 0]]]}

# open = published and redistributable; emb = embargoed; closed = not redistributable
OPEN, EMB, CLOSED = "tpopen", "tpemb", "tpclosed"


def _hit(ns, n=1):
    return {"place_id": f"{ns}:{n}", "title": f"{ns} place", "namespace": ns,
            "repr_point": [0.5, 0.5], "geometries": [SQUARE]}


class Gateway:
    """Answers like the real one: knows nothing of embargoes, filters by ``namespaces``
    only when asked to. Records every search body."""

    def __init__(self):
        self.bodies = []
        self.calls = 0

    def post(self, url, json=None, **kwargs):
        self.calls += 1
        if url.endswith("/api/search"):
            self.bodies.append(json)
            wanted = json.get("namespaces")
            hits = [_hit(ns) for ns in (OPEN, EMB, CLOSED) if not wanted or ns in wanted]
            ids = [h["place_id"] for h in hits]
            return _Resp(200, {"hits": hits, "total": len(hits), "facets": {"aat_types": []},
                               "edges": [{"a": ids[0], "b": i} for i in ids[1:]]})
        if url.endswith("/api/places"):
            return _Resp(200, {"places": [_hit(i.split(":")[0]) for i in json["ids"]]})
        return _Resp(404, {})

    def get(self, url, **kwargs):
        self.calls += 1
        if "/api/geometry/" in url:
            pid = url.rsplit("/", 1)[-1]
            return _Resp(200, {"place_id": pid, "geometry": SQUARE, "namespace": pid.split(":")[0]})
        return _Resp(200, {})


@override_settings(CRC_GATEWAY_URL=GATEWAY, CRC_GATEWAY_TIMEOUT=1)
class PublicBase(TestCase):
    @classmethod
    def setUpTestData(cls):
        User = get_user_model()
        cls.normal = User.objects.create_user(
            username="pub_normal", email="pn@example.org", password="pw",
            given_name="Norma", surname="User", role="normal")
        cls.beta = User.objects.create_user(
            username="pub_beta", email="pb@example.org", password="pw",
            given_name="Bea", surname="Tester", role="beta_tester")
        for ns, status, redistributable in ((OPEN, "published", True), (EMB, "embargoed", True),
                                            (CLOSED, "published", False)):
            GazetteerRegistryEntry.objects.create(
                id=ns, name=ns, namespace=ns, entry_class="authority", status=status,
                redistributable=redistributable,
                embargo_release_at=timezone.now() + timedelta(days=30) if status == "embargoed" else None)

    def setUp(self):
        self.assertTrue(self.beta.can_access_beta)
        self.assertFalse(self.normal.can_access_beta)
        self.assertIn(EMB, GazetteerRegistryEntry.objects.hidden_namespaces_for(None))
        self.gateway = Gateway()
        for target, fake in ((POST, self.gateway.post), (GET, self.gateway.get)):
            patcher = patch(target, side_effect=fake)
            patcher.start()
            self.addCleanup(patcher.stop)
        # The throttle counts in a real cache shared between tests and runs: give each
        # test its own address.
        self.address = f"test-{uuid.uuid4().hex}"
        self.client.defaults["HTTP_X_REAL_IP"] = self.address

    def search(self, **options):
        options.setdefault("qstr", "x")
        return self.client.post("/atlas/search/", data=json.dumps(options),
                                content_type="application/json")

    def place(self, ns):
        return self.client.get("/atlas/place/", {"id": f"{ns}:1"})

    def geometry(self, ns):
        return self.client.get("/atlas/geometry/", {"id": f"{ns}:1"})

    @staticmethod
    def namespaces(response):
        return sorted({h["namespace"] for h in response.json()["hits"]})


@override_settings(ATLAS_PUBLIC=False)
class SwitchOffTests(PublicBase):
    def test_non_beta_callers_are_refused_and_the_gateway_is_not_asked(self):
        for user in (None, self.normal):
            if user:
                self.client.force_login(user)
            for response in (self.search(), self.place(OPEN), self.geometry(OPEN),
                             self.client.get("/atlas/boundaries/", {"q": "x"})):
                self.assertEqual(response.status_code, 403, response.content)
        self.assertEqual(self.gateway.calls, 0)
        self.client.force_login(self.beta)
        self.assertEqual(self.search().status_code, 200)
        self.assertGreater(self.gateway.calls, 0)

    def test_page_says_no_access_to_anonymous_and_access_to_beta(self):
        self.assertContains(self.client.get("/atlas/"), '<meta name="atlas-access" content="0">')
        self.client.force_login(self.beta)
        self.assertContains(self.client.get("/atlas/"), '<meta name="atlas-access" content="1">')


@override_settings(ATLAS_PUBLIC=True)
class PublicSearchTests(PublicBase):
    def test_public_results_leave_out_embargoed_sources_beta_results_do_not(self):
        for user in (None, self.normal):
            if user:
                self.client.force_login(user)
            response = self.search()
            self.assertEqual(response.status_code, 200, response.content)
            self.assertEqual(self.namespaces(response), [CLOSED, OPEN])
            data = response.json()
            self.assertEqual(data["total"], 2)
            self.assertNotIn(f"{EMB}:1", json.dumps(data["edges"]))
            self.assertTrue(data["edges"], "the edge between the two visible hits stays")
            # the gateway was told which sources to search, so its totals agree
            self.assertIn(OPEN, self.gateway.bodies[-1]["namespaces"])
            self.assertNotIn(EMB, self.gateway.bodies[-1]["namespaces"])
        self.client.force_login(self.beta)
        response = self.search()
        self.assertEqual(self.namespaces(response), [CLOSED, EMB, OPEN])
        self.assertEqual(response.json()["total"], 3)
        self.assertNotIn("namespaces", self.gateway.bodies[-1])

    def test_a_hit_the_gateway_returns_anyway_is_still_removed(self):
        def ignores_the_filter(url, json=None, **kwargs):
            return _Resp(200, {"hits": [_hit(OPEN), _hit(EMB)], "total": 2,
                               "edges": [{"a": f"{OPEN}:1", "b": f"{EMB}:1"}],
                               "facets": {"aat_types": [{"aat_id": 1, "count": 2}]}})
        with patch(POST, side_effect=ignores_the_filter):
            data = self.search().json()
        self.assertEqual([h["namespace"] for h in data["hits"]], [OPEN])
        self.assertEqual(data["total"], 1)
        self.assertEqual(data["edges"], [])
        self.assertEqual(data["facets"], {})

    def test_scope_naming_only_an_embargoed_source_is_empty_not_unscoped(self):
        response = self.search(namespaces=[EMB])
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json()["hits"], [])
        self.assertEqual(self.gateway.calls, 0)
        response = self.search(namespaces=[EMB, OPEN])
        self.assertEqual(self.namespaces(response), [OPEN])
        self.assertEqual(self.gateway.bodies[-1]["namespaces"], [OPEN])

    def test_outlines_of_non_redistributable_sources_are_not_in_public_results(self):
        by_ns = {h["namespace"]: h for h in self.search().json()["hits"]}
        self.assertIn("geometries", by_ns[OPEN])
        self.assertNotIn("geometries", by_ns[CLOSED])
        self.assertIn("repr_point", by_ns[CLOSED])
        self.client.force_login(self.beta)
        by_ns = {h["namespace"]: h for h in self.search().json()["hits"]}
        self.assertIn("geometries", by_ns[CLOSED])

    def test_public_paging_is_bounded(self):
        self.search(size=100000, offset=10**9, browse=True)
        self.assertEqual(self.gateway.bodies[-1]["size"], 500)
        self.assertEqual(self.gateway.bodies[-1]["offset"], 10000)

    def test_post_with_csrf_token_works_signed_out(self):
        client = Client(enforce_csrf_checks=True, HTTP_X_REAL_IP=self.address)
        body = json.dumps({"qstr": "x"})
        page = client.get("/atlas/")
        token = client.cookies["csrftoken"].value
        self.assertContains(page, 'name="csrf-token"')
        self.assertEqual(client.post("/atlas/search/", data=body,
                                     content_type="application/json").status_code, 403)
        response = client.post("/atlas/search/", data=body, content_type="application/json",
                               HTTP_X_CSRFTOKEN=token)
        self.assertEqual(response.status_code, 200, response.content)
        self.assertTrue(response.json()["hits"])


@override_settings(ATLAS_PUBLIC=True)
class PublicPlaceAndGeometryTests(PublicBase):
    def test_place(self):
        self.assertEqual(self.place(OPEN).status_code, 200)
        self.assertEqual(self.place(CLOSED).status_code, 451)
        before = self.gateway.calls
        self.assertEqual(self.place(EMB).status_code, 404)
        self.assertEqual(self.gateway.calls, before, "an embargoed id is not asked about")
        self.client.force_login(self.beta)
        self.assertEqual(self.place(EMB).status_code, 200)

    def test_geometry(self):
        self.assertEqual(self.geometry(OPEN).status_code, 200)
        self.assertEqual(self.geometry(CLOSED).status_code, 451)
        before = self.gateway.calls
        self.assertEqual(self.geometry(EMB).status_code, 404)
        self.assertEqual(self.gateway.calls, before)
        self.client.force_login(self.beta)
        self.assertEqual(self.geometry(EMB).status_code, 200)

    def test_contributed_places_follow_the_dataset(self):
        from datasets.models import Dataset
        with patch("datasets.signals.doi"):
            made = {label: Dataset.objects.create(
                owner=self.beta, label=label, title=label, description="D", creator="C",
                webpage="https://example.org/d", public=public, ds_status="indexed")
                for label, public in (("tp_public", True), ("tp_private", False))}
        answers = {label: self.client.get("/atlas/place/", {"id": f"whg:{ds.pk}:1"})
                   for label, ds in made.items()}
        self.assertEqual(answers["tp_public"].status_code, 200, answers["tp_public"].content)
        self.assertEqual(answers["tp_private"].status_code, 404)
        self.assertNotIn("record_url", answers["tp_public"].json())


@override_settings(ATLAS_PUBLIC=True)
class PublicContributedTests(PublicBase):
    """Contributed data in public search results and geometry: public datasets only."""

    def test_private_and_embargoed_datasets_are_withheld(self):
        from datasets.models import Dataset
        with patch("datasets.signals.doi"):
            made = {label: Dataset.objects.create(
                owner=self.beta, label=label, title=label, description="D", creator="C",
                webpage="https://example.org/d", public=label != "tp_private", ds_status="indexed")
                for label in ("tp_public", "tp_private", "tp_embargoed")}
        GazetteerRegistryEntry.objects.create(
            id=f"whg:{made['tp_embargoed'].pk}", name="E", namespace="whg",
            entry_class="dataset", status="embargoed")
        ids = {label: f"whg:{ds.pk}:1" for label, ds in made.items()}

        def gateway(url, json=None, **kwargs):
            return _Resp(200, {"hits": [{"place_id": i, "namespace": "whg", "title": "x"}
                                        for i in ids.values()],
                               "total": 3, "edges": [], "facets": {}})
        with patch(POST, side_effect=gateway):
            data = self.search().json()
        self.assertEqual([h["place_id"] for h in data["hits"]], [ids["tp_public"]])
        self.assertNotIn("record_url", data["hits"][0])
        for label in ("tp_private", "tp_embargoed"):
            before = self.gateway.calls
            self.assertEqual(self.client.get("/atlas/geometry/", {"id": ids[label]}).status_code, 404)
            self.assertEqual(self.client.get("/atlas/place/", {"id": ids[label]}).status_code, 404)
            self.assertEqual(self.gateway.calls, before)
        self.assertEqual(self.client.get("/atlas/place/", {"id": ids["tp_public"]}).status_code, 200)


@override_settings(ATLAS_PUBLIC=True)
class PublicReferenceTests(PublicBase):
    """What a VISIBLE record carries about hidden ones: links, relations, hard-link edges,
    lent geometry, facets, and ids a caller names. Hidden = the embargoed source and a private
    and an embargoed dataset (all owned by the beta user, who is the presence in each test)."""

    EMB_URL = "https://emb.example.org/place/7"
    OPEN_URL = "https://open.example.org/place/7"

    def setUp(self):
        super().setUp()
        from datasets.models import Dataset
        GazetteerRegistryEntry.objects.filter(id=EMB).update(
            web_item="https://emb.example.org/place/<id>")
        with patch("datasets.signals.doi"):
            made = {label: Dataset.objects.create(
                owner=self.beta, label=label, title=label, description="D", creator="C",
                webpage="https://example.org/d", public=label != "tp_private", ds_status="indexed")
                for label in ("tp_public", "tp_private", "tp_embargoed")}
        GazetteerRegistryEntry.objects.create(
            id=f"whg:{made['tp_embargoed'].pk}", name="E", namespace="whg",
            entry_class="dataset", status="embargoed")
        # the umbrella row, so the embargoed dataset row does not hide all of `whg`
        GazetteerRegistryEntry.objects.update_or_create(
            id="whg", defaults={"name": "WHG", "namespace": "whg",
                                "entry_class": "authority", "status": "published"})
        self.ids = {label: f"whg:{ds.pk}:1" for label, ds in made.items()}
        self.shown = [f"{OPEN}:2", self.ids["tp_public"], self.OPEN_URL]
        self.secret = [f"{EMB}:2", f"place:{EMB}:3", self.EMB_URL, self.ids["tp_private"],
                       self.ids["tp_embargoed"],
                       f"https://whgazetteer.org/entity/place:{self.ids['tp_private']}/"]

    def links(self):
        return [{"type": "closeMatch", "identifier": i} for i in self.shown + self.secret]

    def answer(self, url, json=None, **kwargs):
        self.posted.append(json)
        if url.endswith("/api/places"):
            place = dict(
                _hit(OPEN), place_id=json["ids"][0], links=self.links(), repr_point=[9, 9],
                relations=[{"relation_type": "within", "related_place_id": i, "label": "n"}
                           for i in self.shown + self.secret],
                geometries=[{"repr_point": [9, 9], "source": EMB, "geom": SQUARE},
                            {"repr_point": [2, 2], "source": CLOSED, "geom": SQUARE},
                            {"repr_point": [3, 3], "source": OPEN, "geom": SQUARE}])
            return _Resp(200, {"places": [place]})
        here = f"{OPEN}:1"
        edges = [{"a": here, "b": i, "source": "contributor:1"} for i in self.shown + self.secret]
        edges.append({"a": here, "b": f"{OPEN}:3", "source": EMB})
        return _Resp(200, {
            "hits": [dict(_hit(OPEN), links=self.links(), links_total=len(self.links()))],
            "total": 1, "edges": edges,
            "facets": {"custom_types": [{"identifier": "s", "label": "s", "count": 1}]}})

    def ask(self, call):
        self.posted = []
        with patch(POST, side_effect=self.answer):
            return call()

    def everyone_public(self):
        for user in (None, self.normal):
            if user:
                self.client.force_login(user)
            yield user

    def test_search_hit_links_and_edges(self):
        everything = sorted(self.shown + self.secret)
        for _ in self.everyone_public():
            data = self.ask(lambda: self.search(include_links=True)).json()
            hit = data["hits"][0]
            self.assertEqual(sorted(x["identifier"] for x in hit["links"]), sorted(self.shown))
            self.assertEqual(hit["links_total"], len(self.shown))
            self.assertEqual(sorted(e["b"] for e in data["edges"]), sorted(self.shown))
        self.client.force_login(self.beta)
        data = self.ask(lambda: self.search(include_links=True)).json()
        self.assertEqual(sorted(x["identifier"] for x in data["hits"][0]["links"]), everything)
        self.assertEqual(sorted(e["b"] for e in data["edges"]),
                         sorted(everything + [f"{OPEN}:3"]))

    def test_facets_survive_because_hidden_datasets_are_left_out_of_the_search(self):
        for scope in ({}, {"namespaces": [OPEN, "whg"]}):
            self.assertTrue(self.ask(lambda: self.search(**scope)).json()["facets"], scope)
        # a scope that cannot reach contributed data keeps its facets
        self.assertTrue(self.ask(lambda: self.search(namespaces=[OPEN])).json()["facets"])
        self.client.force_login(self.beta)
        self.assertTrue(self.ask(lambda: self.search()).json()["facets"])

    def test_place_links_relations_and_lent_geometry(self):
        for _ in self.everyone_public():
            data = self.ask(lambda: self.place(OPEN)).json()
            self.assertEqual(sorted(x["identifier"] for x in data["links"]), sorted(self.shown))
            self.assertEqual(sorted(x["related_place_id"] for x in data["relations"]),
                             sorted(self.shown))
            self.assertEqual([g["source"] for g in data["geometries"]], [CLOSED, OPEN])
            self.assertNotIn("geom", data["geometries"][0])
            self.assertIn("geom", data["geometries"][1])
            self.assertEqual(data["repr_point"], [2, 2])
        self.client.force_login(self.beta)
        data = self.ask(lambda: self.place(OPEN)).json()
        self.assertEqual(len(data["links"]), len(self.shown + self.secret))
        self.assertEqual(len(data["relations"]), len(self.shown + self.secret))
        self.assertEqual(len(data["geometries"]), 3)
        self.assertIn("geom", data["geometries"][0])

    def test_place_entity_form_is_checked_like_the_plain_id(self):
        def get(pid):
            return self.ask(lambda: self.client.get("/atlas/place/", {"id": f"place:{pid}"}))
        hidden = [f"{EMB}:1", self.ids["tp_private"], self.ids["tp_embargoed"]]
        for _ in self.everyone_public():
            for pid in hidden:
                self.assertEqual(get(pid).status_code, 404, pid)
                self.assertEqual(self.posted, [], pid)
            self.assertEqual(get(self.ids["tp_public"]).status_code, 200)
            self.assertEqual(self.posted[-1]["ids"], [self.ids["tp_public"]])
        self.client.force_login(self.beta)
        for pid in hidden:
            self.assertEqual(get(pid).status_code, 200, pid)

    def test_hidden_search_containers_are_not_sent_to_the_gateway(self):
        hidden = [f"{EMB}:1", f"place:{self.ids['tp_private']}", self.ids["tp_embargoed"]]
        for _ in self.everyone_public():
            response = self.ask(lambda: self.search(contained_in=hidden))
            self.assertEqual(response.json()["hits"], [])
            self.assertEqual(self.posted, [], "never widened to an unscoped search")
            self.ask(lambda: self.search(contained_in=hidden + [f"{OPEN}:1"]))
            self.assertEqual(self.posted[-1]["contained_in"], [f"{OPEN}:1"])
        self.client.force_login(self.beta)
        self.ask(lambda: self.search(contained_in=hidden))
        self.assertEqual(len(self.posted[-1]["contained_in"]), 3)


@override_settings(ATLAS_PUBLIC=True)
class InFlightCapTests(PublicBase):
    """Only so many public requests may wait on the gateway at once; beta users are exempt."""

    def test_full_slots_refuse_public_callers_only_and_are_released(self):
        from search.atlas_access import PUBLIC_MAX_IN_FLIGHT, public_slot
        held = [public_slot() for _ in range(PUBLIC_MAX_IN_FLIGHT)]
        self.assertEqual([slot.__enter__() for slot in held], [None] * PUBLIC_MAX_IN_FLIGHT)
        try:
            refused = self.search()
            self.assertEqual(refused.status_code, 429)
            self.assertIn("Retry-After", refused)
            period = self.client.get("/reconcile/periods/suggest", {"q": "ming"})
            self.assertEqual(period.status_code, 429)
            self.assertEqual(self.gateway.calls, 0)
            self.client.force_login(self.beta)
            self.assertEqual(self.search().status_code, 200)
            self.client.logout()
        finally:
            for slot in held:
                slot.__exit__(None, None, None)
        # released, including after a view that raises
        for _ in range(PUBLIC_MAX_IN_FLIGHT + 1):
            self.assertEqual(self.search().status_code, 200)
        with patch("search.views._withhold_hidden_dataset_scope", side_effect=RuntimeError("x")):
            for _ in range(PUBLIC_MAX_IN_FLIGHT + 1):
                with self.assertRaises(RuntimeError):
                    self.search()
        self.assertEqual(self.search().status_code, 200)

    def test_gb_is_not_named_when_embargo_forces_a_scope(self):
        GazetteerRegistryEntry.objects.update_or_create(
            id="gb", defaults={"name": "gb", "namespace": "gb", "entry_class": "authority",
                               "status": "published"})
        self.search()
        self.assertIn(OPEN, self.gateway.bodies[-1]["namespaces"])
        self.assertNotIn("gb", self.gateway.bodies[-1]["namespaces"])


@override_settings(ATLAS_PUBLIC=True)
class PublicDatasetScopeTests(PublicBase):
    """A listed dataset the caller may not see is left out of the search itself, so facets
    (which cannot be corrected afterwards) survive."""

    def make(self, label, public):
        from datasets.models import Dataset
        with patch("datasets.signals.doi"):
            ds = Dataset.objects.create(
                owner=self.beta, label=label, title=label, description="D", creator="C",
                webpage="https://example.org/d", public=public, ds_status="indexed")
        GazetteerRegistryEntry.objects.update_or_create(
            id=f"whg:{ds.pk}", defaults={"name": label, "namespace": "whg",
                                         "entry_class": "dataset", "status": "published"})
        return f"whg:{ds.pk}"

    def test_whg_becomes_the_visible_datasets_and_facets_stay(self):
        shown, secret = self.make("sc_public", True), self.make("sc_private", False)
        facets = {"aat_types": [{"aat_id": 1, "count": 4}]}
        bodies = []

        def gateway(url, json=None, **kwargs):
            bodies.append(json)
            return _Resp(200, {"hits": [_hit(OPEN)], "total": 1, "edges": [], "facets": facets})
        with patch(POST, side_effect=gateway):
            for options in ({}, {"namespaces": ["whg"]}, {"namespaces": [OPEN, "whg"]}):
                data = self.search(**options).json()
                self.assertEqual(data["facets"], facets, options)
                sent = bodies[-1]["namespaces"]
                self.assertIn(shown, sent)
                self.assertNotIn(secret, sent)
                self.assertNotIn("whg", sent)
            self.assertNotIn(EMB, bodies[-2]["namespaces"])
            self.client.force_login(self.beta)
            self.search(namespaces=["whg"])
            self.assertEqual(bodies[-1]["namespaces"], ["whg"])

    def test_whg_is_left_alone_when_every_listed_dataset_is_visible(self):
        self.make("sc_all", True)
        self.search(namespaces=["whg"])
        self.assertEqual(self.gateway.bodies[-1]["namespaces"], ["whg"])


@override_settings(ATLAS_PUBLIC=True)
class ThrottleTests(PublicBase):
    def rates(self, caller, total):
        return {k: (caller, total) for k in ("search", "place", "boundaries", "geometry", "periods")}

    def test_per_address_limit_does_not_touch_beta_users_or_other_addresses(self):
        with override_settings(ATLAS_PUBLIC_RATES=self.rates(2, 10**9)):
            self.assertEqual([self.search().status_code for _ in range(3)], [200, 200, 429])
            refused = self.search()
            self.assertGreaterEqual(int(refused["Retry-After"]), 1)
            self.assertIn("message", refused.json())
            other = self.client.post("/atlas/search/", data=json.dumps({"qstr": "x"}),
                                     content_type="application/json",
                                     HTTP_X_REAL_IP=f"other-{uuid.uuid4().hex}")
            self.assertEqual(other.status_code, 200)
            self.client.force_login(self.beta)
            self.assertEqual([self.search().status_code for _ in range(4)], [200] * 4)

    def test_total_limit_covers_all_public_callers(self):
        charged = {}

        def budget(identity, rate, n=1):
            charged[identity] = charged.get(identity, 0) + 1
            return (charged[identity] <= rate), (0 if charged[identity] <= rate else 30)

        with patch("search.atlas_access.consume_budget", side_effect=budget), \
                override_settings(ATLAS_PUBLIC_RATES=self.rates(10, 2)):
            codes = []
            for n in range(3):
                self.client.defaults["HTTP_X_REAL_IP"] = f"{self.address}-{n}"
                codes.append(self.search().status_code)
        self.assertEqual(codes, [200, 200, 429])
        self.assertEqual(charged["atlas:search:all"], 3)


@override_settings(ATLAS_PUBLIC=True)
class PublicBoundaryAndPeriodTests(PublicBase):
    def test_boundaries_and_status_answer_signed_out(self):
        response = self.client.get("/atlas/boundaries/", {"q": "London"})
        self.assertEqual(response.status_code, 200, response.content)
        self.assertGreater(self.gateway.calls, 0)
        self.assertTrue(self.client.get("/atlas/status/").json()["gateway"])

    def test_period_picker_asks_the_gateway_signed_out_only_when_public(self):
        params = {"q": "ming"}
        with override_settings(ATLAS_PUBLIC=False):
            self.assertEqual(self.client.get("/reconcile/periods/suggest", params).status_code, 200)
            self.assertEqual(self.gateway.calls, 0)
        self.assertEqual(self.client.get("/reconcile/periods/suggest", params).status_code, 200)
        self.assertGreater(self.gateway.calls, 0)
