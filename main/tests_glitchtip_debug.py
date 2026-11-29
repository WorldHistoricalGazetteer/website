"""/glitchtip-debug/ raises a test error for GlitchTip/Zulip, so it must not be open to anyone.

    GDAL_LIBRARY_PATH=/usr/lib/x86_64-linux-gnu/libgdal.so.34 \\
        venv312/bin/python manage.py test main.tests_glitchtip_debug --settings=whg.settings_localtest
"""
from unittest.mock import patch

from django.contrib.auth import get_user_model
from django.test import TestCase


class GlitchtipDebugRouteTests(TestCase):
    URL = "/glitchtip-debug/"

    @classmethod
    def setUpTestData(cls):
        U = get_user_model()
        cls.plain = U.objects.create_user(username="gd_plain", email="gd_plain@example.org", password="pw",
                                          given_name="P", surname="L")
        cls.staff = U.objects.create_user(username="gd_staff", email="gd_staff@example.org", password="pw",
                                          given_name="S", surname="T", is_staff=True)

    def test_anonymous_gets_404_and_no_error_event(self):
        with patch("sentry_sdk.capture_exception") as cap:
            r = self.client.get(self.URL)
        self.assertEqual(r.status_code, 404)
        cap.assert_not_called()

    def test_non_staff_gets_404(self):
        self.client.force_login(self.plain)
        self.assertEqual(self.client.get(self.URL).status_code, 404)

    def test_staff_still_gets_the_test_error(self):
        self.client.force_login(self.staff)
        with self.assertRaisesMessage(ValueError, "Test error for Zulip alerts"):
            self.client.get(self.URL)

    def test_dsn_is_never_printed(self):
        self.client.force_login(self.staff)
        with patch("builtins.print") as pr:
            with self.assertRaises(ValueError):
                self.client.get(self.URL)
        printed = " ".join(str(a) for c in pr.call_args_list for a in c.args)
        self.assertNotIn("DSN", printed)
        self.assertNotIn("errors.whgazetteer.org", printed)
