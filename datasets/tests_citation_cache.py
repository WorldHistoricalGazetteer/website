"""The cached citation follows the dataset and its collections (place#399).

An upload computes ``citation_csl`` while creator and title are still empty;
before the fix that answer was cached for ever, so DOI creation found no
creators and citations kept the upload-time title.
"""
import json
from unittest.mock import patch

from django.contrib.auth import get_user_model
from django.test import TestCase

from collection.models import CollDataset, Collection
from datasets.models import Dataset
from utils.csl_citation_formatter import parse_names
from utils.doi import get_creators

User = get_user_model()


class CitationCacheTests(TestCase):
    def setUp(self):
        self.owner = User.objects.create_user(
            username="cite_owner", email="cite@example.org", password="pw",
            given_name="Cee", surname="Owner", role="normal")
        self.ds = Dataset.objects.create(
            owner=self.owner, label="cite399", title="placeholder", description="D", creator="")

    def _authors(self, obj):
        fresh = type(obj).objects.get(pk=obj.pk)
        return [a["family"] for a in json.loads(fresh.citation_csl)["author"]]

    def test_saved_creator_and_title_reach_the_citation(self):
        self.assertEqual(self._authors(self.ds), [])
        self.ds.creator, self.ds.title = "Lovelace, Ada", "Real title"
        self.ds.save()
        self.assertEqual(self._authors(self.ds), ["Lovelace"])
        self.assertEqual(json.loads(self.ds.citation_csl)["title"], "Real title")

    def test_doi_call_made_during_the_save_sees_the_creator(self):
        self.assertEqual(self._authors(self.ds), [])
        seen = []
        with patch("datasets.signals.doi",
                   side_effect=lambda *a: seen.append(get_creators(Dataset.objects.get(pk=self.ds.pk)))):
            self.ds.creator = "Lovelace, Ada"
            self.ds.save()
        self.assertEqual([c["familyName"] for c in seen[0]], ["Lovelace"])

    def test_dataset_collection_follows_membership_and_its_datasets(self):
        coll = Collection.objects.create(
            owner=self.owner, title="C", description="D", collection_class="dataset")
        self.assertEqual(self._authors(coll), [])
        self.ds.creator = "Lovelace, Ada"
        self.ds.save()
        coll.datasets.add(self.ds)
        self.assertEqual(self._authors(coll), ["Lovelace"])
        self.ds.creator = "Hopper, Grace"
        self.ds.save()
        self.assertEqual(self._authors(coll), ["Hopper"])
        coll.datasets.remove(self.ds)
        self.assertEqual(self._authors(coll), [])
        row = CollDataset.objects.create(collection=coll, dataset=self.ds)
        self.assertEqual(self._authors(coll), ["Hopper"])
        row.delete()
        self.assertEqual(self._authors(coll), [])

    def test_orcid_ending_in_x(self):
        (author,) = parse_names("Lovelace, Ada (ORCID 0000-0002-1694-233X)")
        self.assertEqual(author["ORCID"], "https://orcid.org/0000-0002-1694-233X")
        self.assertEqual((author["family"], author["given"]), ("Lovelace", "Ada"))
