"""``/datasets/create_empty/`` takes ownership and publication from nobody's POST."""
from django.contrib.auth import get_user_model
from django.test import TestCase
from django.urls import reverse

from datasets.models import Dataset


class CreateEmptyDatasetTests(TestCase):

    def test_a_forged_post_cannot_choose_the_owner_or_publish_or_feature(self):
        User = get_user_model()
        sender, victim = (
            User.objects.create_user(username=n, email=f"{n}@example.org", password="x",
                                     given_name=n.title(), surname="Test")
            for n in ("sender", "victim"))
        self.client.force_login(sender)
        self.client.post(reverse("datasets:dataset-create-empty"), {
            "title": "Forged", "label": "forged_one", "datatype": "place", "description": "d",
            "owner": victim.pk, "public": "on", "featured": "1",
        })
        ds = Dataset.objects.get(label="forged_one")  # presence: the post did create it
        self.assertEqual(ds.owner_id, sender.pk)
        self.assertFalse(ds.public)
        self.assertIsNone(ds.featured)
