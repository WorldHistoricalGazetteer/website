"""place#328: placeholder link identifiers in uploads are reported and never stored."""
from django.test import SimpleTestCase

from validation.placeholders import is_placeholder_link, placeholder_link_reports


class PlaceholderLinkRuleTests(SimpleTestCase):
    def test_placeholders_after_the_prefix_any_namespace_any_case(self):
        for s in ["wd:None", "WD:none", "gn:null", "tgn:NaN", "pl:undefined", "wd:", "wd: ",
                  "None", "nan", "", "  ", None, "wd:None/",
                  "https://www.wikidata.org/wiki/None"]:  # stored as wd:None by aliasIt
            self.assertTrue(is_placeholder_link(s), repr(s))

    def test_real_identifiers_are_not_placeholders(self):
        for s in ["wd:Q90", "gn:2988507", "tgn:7008038", "https://www.wikidata.org/wiki/Q90",
                  "wd:Nonesuch", "https://example.org/None", "viaf:123"]:
            self.assertFalse(is_placeholder_link(s), repr(s))

    def test_reports_one_per_placeholder_with_path_and_escaped_value(self):
        feat = {"@id": "p1", "links": [
            {"type": "closeMatch", "identifier": "wd:Q90"},
            {"type": "closeMatch", "identifier": "wd:None"},
            {"type": "closeMatch", "identifier": " gn: NULL "},
            {"type": "closeMatch", "identifier": "gn:2988507"},
        ]}
        reps = placeholder_link_reports(feat)
        # presence AND absence in the same call: real ids are not reported
        self.assertEqual([r["path"] for r in reps],
                         ["features.0.links.1.identifier", "features.0.links.2.identifier"])
        self.assertTrue(all(r["report_only"] and r["feature_id"] == "p1" for r in reps))
        self.assertIn("'wd:None' is a placeholder", reps[0]["description"])
        self.assertIn("' gn: NULL ' is a placeholder", reps[1]["description"])

    def test_no_links_no_reports(self):
        self.assertEqual(placeholder_link_reports({"@id": "p"}), [])
        self.assertEqual(placeholder_link_reports({"@id": "p", "links": None}), [])
        self.assertEqual(placeholder_link_reports({"@id": "p", "links": [{"identifier": "wd:Q1"}]}), [])


class InsertDropsPlaceholderLinksTests(SimpleTestCase):
    """The insert mapping must drop what validation reported, and keep the rest."""

    def test_ds_insert_mapping_filters_placeholders(self):
        import inspect
        from validation import create_dataset
        src = inspect.getsource(create_dataset.ds_insert)
        self.assertIn("if not is_placeholder_link(l.get('identifier'))", src)

    def test_report_only_fixes_are_not_applied(self):
        """sort_fixes must not queue a report_only entry as a rewrite of the feature."""
        import json
        from unittest.mock import patch
        from validation import create_dataset

        class FakeRedis:
            def __init__(self):
                self.lists = {"T_fixes": [json.dumps({"feature_id": "p1", "path": "features.0.links.1.identifier",
                                                       "report_only": True, "description": "x"}),
                                           json.dumps({"feature_id": "p1", "path": "features.0.geometry",
                                                       "fix": {"type": "Point"}, "description": "g"})]}

            def lpop(self, k):
                lst = self.lists.get(k) or []
                return lst.pop(0) if lst else None

            def rpush(self, k, v):
                self.lists.setdefault(k, []).append(v)

        fake = FakeRedis()
        with patch.object(create_dataset, "get_redis_client", return_value=fake):
            create_dataset.sort_fixes("T")
        queued = [json.loads(v) for v in fake.lists.get("T_fixes_p1", [])]
        self.assertEqual([q["path"] for q in queued], ["features.0.geometry"])


class OtherWritersSkipPlaceholdersTests(SimpleTestCase):
    def test_delimited_process_links_skips_placeholders(self):
        from datasets.insert import process_links
        from places.models import Place  # unsaved: PlaceLink() is only constructed
        pl = Place(src_id="s1")
        links = process_links({"matches": "wd:Q90;wd:None;;nan;gn:123"}, pl)
        self.assertEqual([l.jsonb["identifier"] for l in links], ["wd:Q90", "gn:123"])
