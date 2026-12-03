"""The indexing side reads /reconcile/authority-datasets to decide what to ingest (place#334).

A v3-era dataset (lifecycle_state NULL) is ``published`` when public and not ``core``;
``authority`` plays no part. A v4 dataset is ``published`` only in that lifecycle state.
"""
from api.models import GazetteerRegistryEntry
from datasets.models import Dataset
from datasets.tests_lifecycle import LifecycleBase


class AuthorityDatasetsLifecycleTests(LifecycleBase):
    def listing(self, **params):
        self.client.force_login(self.editor)
        r = self.client.get("/reconcile/authority-datasets", params)
        self.assertEqual(r.status_code, 200, r.content[:200])
        return {d["id"]: d for d in r.json()["result"]}

    def test_published_v4_dataset_is_listed_and_published_without_authority(self):
        self.set_state("published", public=True)
        self.assertFalse(Dataset.objects.get(pk=self.ds.pk).authority)
        entry = self.listing()[self.ds.pk]
        self.assertEqual((entry["dataset_status"], entry["lifecycle_state"]), ("published", "published"))

    def test_other_v4_states_are_never_published(self):
        for state in ("submitted", "accepted", "withdrawn"):
            self.set_state(state, public=(state == "accepted"))
            self.assertNotIn(self.ds.pk, self.listing(), state)
            entry = self.listing(include_pending=True).get(self.ds.pk)
            self.assertEqual(entry["dataset_status"], "pending", state)

    def legacy(self, **fields):
        Dataset.objects.filter(pk=self.ds.pk).update(
            **{"lifecycle_state": None, "public": True, "core": False, "authority": False,
               "ds_status": "wd-complete", **fields})

    def test_public_contributed_dataset_is_published_without_authority(self):
        self.legacy()
        entry = self.listing()[self.ds.pk]
        self.assertEqual((entry["dataset_status"], entry["lifecycle_state"], entry["core"],
                          entry["authority"]), ("published", None, False, False))

    def test_private_and_core_are_not_published_even_with_authority_ticked(self):
        for fields in ({"public": False}, {"core": True}):
            self.legacy(authority=True, ds_status="indexed", **fields)
            self.assertNotIn(self.ds.pk, self.listing(), fields)
            entry = self.listing(include_pending=True)[self.ds.pk]
            self.assertEqual(entry["dataset_status"], "pending", fields)

    def test_embargoed_is_not_published(self):
        self.legacy()
        GazetteerRegistryEntry.objects.create(id=f"whg:{self.ds.pk}", name="x", namespace="whg",
                                              entry_class="dataset", status="embargoed")
        self.assertEqual(self.listing()[self.ds.pk]["dataset_status"], "pending")
