"""The suite-wide DataCite guard (``whg/no_datacite_runner.py``).

HTTP calls here use hosts under the reserved ``.invalid`` domain, so that a
broken guard makes these tests fail without anything reaching DataCite.
"""
import socket
import urllib.request
from unittest.mock import MagicMock, patch

import requests
from django.conf import settings
from django.contrib.auth import get_user_model
from django.test import SimpleTestCase, TestCase, override_settings

import collection.signals
import datasets.signals
import resources.signals
import utils.doi
from datasets.models import Dataset
from whg import no_datacite_runner as guard

URL = "https://guard-selftest.datacite.invalid/dois"


class GuardTests(SimpleTestCase):
    def test_doi_settings_are_neutralised(self):
        self.assertEqual(settings.DOI_API_URL, guard.BLOCKED_API_URL)
        self.assertEqual(settings.DOI_ENCODED_CREDENTIALS, "")
        self.assertEqual(settings.DOI_PASSWORD, "")

    def test_patch_stopall_does_not_remove_the_stubs(self):
        patch.stopall()
        for module in (collection.signals, datasets.signals, resources.signals):
            self.assertIs(module.doi, guard._no_doi, module.__name__)

    def test_which_hosts_are_blocked(self):
        for host in ("api.datacite.org", "api.test.datacite.org", "API.DataCite.org.",
                     b"api.test.datacite.org", "api.datacite.invalid"):
            self.assertTrue(guard.is_datacite_host(host), host)
        for host in ("localhost", "doi.org", "notdatacite.org", "datacite.org.example", None):
            self.assertFalse(guard.is_datacite_host(host), host)

    def test_every_client_fails_loudly(self):
        calls = {
            "requests.get": lambda: requests.get(URL, timeout=1),
            "requests.post": lambda: requests.post(URL, json={}, timeout=1),
            "requests.put": lambda: requests.put(URL, json={}, timeout=1),
            "urllib": lambda: urllib.request.urlopen(URL, timeout=1),
            "socket": lambda: socket.create_connection(("guard-selftest.datacite.invalid", 443), 1),
        }
        for name, call in calls.items():
            with self.subTest(name), guard.expected_attempts() as seen:
                with self.assertRaises(guard.DataCiteAccessError):
                    call()
                self.assertEqual(len(seen), 1)

    def test_the_real_hosts_are_refused_at_name_lookup(self):
        for host in ("api.datacite.org", "api.test.datacite.org"):
            with guard.expected_attempts(), self.assertRaises(guard.DataCiteAccessError):
                socket.getaddrinfo(host, 443)


# Overridden here too, so that these calls stay unsendable under any runner.
@override_settings(DOI_API_URL=URL, DOI_ENCODED_CREDENTIALS="")
class GuardWithDoiCodeTests(TestCase):
    @classmethod
    def setUpTestData(cls):
        owner = get_user_model().objects.create_user(
            username="guard_owner", email="guard@example.org", password="pw",
            given_name="Gee", surname="Owner", role="normal")
        cls.ds = Dataset.objects.create(
            owner=owner, label="guard_ds", title="Guard", description="D", public=True)

    def setUp(self):
        # With a creator, so that doi() gets as far as sending.
        creators = patch("utils.doi.get_creators", return_value=[{"name": "A Creator"}])
        creators.start()
        self.addCleanup(creators.stop)

    def test_unmocked_doi_call_fails_loudly(self):
        with guard.expected_attempts() as seen, self.assertRaises(guard.DataCiteAccessError):
            utils.doi.doi("dataset", self.ds.pk)
        self.assertTrue(seen[0].startswith(f"POST {URL}"), seen)

    def test_unmocked_state_lookup_fails_loudly(self):
        with guard.expected_attempts(), self.assertRaises(guard.DataCiteAccessError):
            utils.doi.get_doi_state("dataset", self.ds.pk)

    def test_saving_and_deleting_reach_nothing(self):
        ds = Dataset.objects.get(pk=self.ds.pk)
        with guard.expected_attempts() as seen:
            ds.save()
            ds.delete()
        self.assertEqual(seen, [])

    def test_a_signal_can_be_tested_against_a_mock(self):
        # A first send: doi() POSTs, records doi=True, and that save PUTs.
        response = MagicMock(status_code=201)
        with patch("datasets.signals.doi", utils.doi.doi), \
                patch("utils.doi.requests") as mocked:
            mocked.post.return_value = mocked.put.return_value = response
            Dataset.objects.get(pk=self.ds.pk).save()
        mocked.post.assert_called_once()
        mocked.put.assert_called_once()
        self.assertTrue(mocked.post.call_args.args[0].startswith(URL))
