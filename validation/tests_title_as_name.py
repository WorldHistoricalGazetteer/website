"""place#387: an uploaded feature with a title and no names still gets a name row."""
import itertools
import json
import tempfile
from unittest.mock import MagicMock, patch

from django.contrib.auth import get_user_model
from django.test import TestCase

from datasets.models import Dataset
from places.models import PlaceName
from validation import create_dataset


class TitleAsNameTests(TestCase):
    def test_names_where_given_else_the_title(self):
        user = get_user_model().objects.create_user(
            username="t387", email="t387@example.org", password="pw", given_name="T", surname="N")
        with patch("datasets.signals.doi"):
            ds = Dataset.objects.create(owner=user, label="t387", title="t", description="d", numrows=2)
        collection = {"type": "FeatureCollection", "features": [
            {"type": "Feature", "@id": "a", "properties": {"title": "Mombasa"}},
            {"type": "Feature", "@id": "b", "properties": {"title": "Title B"},
             "names": [{"toponym": "Name B"}]},
        ]}
        with tempfile.NamedTemporaryFile("w", suffix=".jsonld") as f:
            json.dump(collection, f)
            f.flush()
            redis = MagicMock()
            redis.exists.return_value = False
            redis.lpop.return_value = None
            redis.get.return_value = None
            redis.incr.side_effect = lambda key, ids=itertools.count(1000): next(ids)
            with patch.object(create_dataset, "get_redis_client", return_value=redis):
                create_dataset.ds_insert(f.name, ds, "task387")
        got = {n.src_id: n.toponym for n in PlaceName.objects.filter(place__dataset=ds)}
        self.assertEqual(got, {"a": "Mombasa", "b": "Name B"})
