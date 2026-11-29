"""Swagger "Try it out" on POST /reconcile (place#89).

Three faults, each pinned here:

(a) a signed-in browser that had not pressed Authorize got "403 CSRF Failed": the session cookie
    reached SessionAuthentication, which enforces CSRF, and the Swagger page sent no CSRF header.
    Fixed in the PAGE (api/templates/swagger_ui.html sends X-CSRFToken on same-origin writes), not by
    exempting the view, so CSRF is still enforced: a session POST without the header is still 403.
(b) the schema had no securitySchemes (AUTHENTICATION_WHITELIST was []), so no Authorize button.
(c) the token extension returned two schemes in one dict, which drf-spectacular does not accept.

Every refusal below sits beside a success through the same client, so a suite in which everything
failed (or the view never loaded) could not pass.
"""
import json
from unittest.mock import patch

from django.contrib.auth import get_user_model
from django.test import Client, TestCase

from api.models import APIToken

User = get_user_model()

PAYLOAD = json.dumps({"queries": {"q0": {"query": "Lisbon", "mode": "fuzzy"}}})


def _fake_process(qs, batch_size=50, user=None):
    return {k: {"result": []} for k in qs}


class ReconcileSchemaSecurityTests(TestCase):

    @classmethod
    def setUpTestData(cls):
        from drf_spectacular.generators import SchemaGenerator
        cls.schema = SchemaGenerator().get_schema(request=None, public=True)

    def test_schema_is_valid_openapi(self):
        from drf_spectacular.validation import validate_schema
        validate_schema(self.schema)  # raises on an invalid document

    def test_both_token_schemes_are_declared(self):
        schemes = self.schema["components"]["securitySchemes"]
        self.assertEqual(schemes["BearerAuth"]["type"], "http")
        self.assertEqual(schemes["BearerAuth"]["scheme"], "bearer")
        self.assertEqual(schemes["ApiKeyAuth"],
                         {**schemes["ApiKeyAuth"], "type": "apiKey", "in": "query", "name": "token"})
        # The old one-dict-two-names definition registered under the extension's own name.
        self.assertNotIn("TokenQueryOrBearerAuth", schemes)

    def test_reconcile_post_accepts_either_scheme(self):
        security = self.schema["paths"]["/reconcile"]["post"]["security"]
        # Two separate requirement objects = either one (OR); {a: [], b: []} would mean both.
        self.assertIn({"BearerAuth": []}, security)
        self.assertIn({"ApiKeyAuth": []}, security)
        self.assertNotIn({"BearerAuth": [], "ApiKeyAuth": []}, security)


class ReconcilePostAuthTests(TestCase):

    @classmethod
    def setUpTestData(cls):
        cls.user = User.objects.create_user(
            username="swagger-89", password="pw", email="swagger-89@example.org",
            given_name="Swagger", surname="Probe")
        APIToken.objects.create(user=cls.user, key="k-swagger-89")

    def setUp(self):
        # enforce_csrf_checks: the test client otherwise switches CSRF off, and (a) is a CSRF bug.
        self.client = Client(enforce_csrf_checks=True)
        patcher = patch("api.reconcile.process_queries", side_effect=_fake_process)
        self.spy = patcher.start()
        self.addCleanup(patcher.stop)

    def _post(self, url="/reconcile", **extra):
        return self.client.post(url, data=PAYLOAD, content_type="application/json", **extra)

    def _sign_in_and_get_csrf(self):
        self.client.force_login(self.user)
        page = self.client.get("/api/schema/swagger-ui/")
        self.assertEqual(page.status_code, 200)
        return self.client.cookies["csrftoken"].value

    def test_bearer_token_succeeds(self):
        r = self._post(HTTP_AUTHORIZATION="Bearer k-swagger-89")
        self.assertEqual(r.status_code, 200, r.content)
        self.assertIn("q0", r.json())

    def test_query_token_succeeds(self):
        r = self._post("/reconcile?token=k-swagger-89")
        self.assertEqual(r.status_code, 200, r.content)

    def test_no_credentials_is_still_refused(self):
        self.assertEqual(self._post(HTTP_AUTHORIZATION="Bearer k-swagger-89").status_code, 200)
        anon = Client(enforce_csrf_checks=True)
        r = anon.post("/reconcile", data=PAYLOAD, content_type="application/json")
        self.assertEqual(r.status_code, 401)

    def test_bad_token_is_still_401(self):
        self.assertEqual(self._post(HTTP_AUTHORIZATION="Bearer k-swagger-89").status_code, 200)
        self.assertEqual(self._post(HTTP_AUTHORIZATION="Bearer nope").status_code, 401)

    def test_session_post_without_csrf_header_is_still_403(self):
        """CSRF was NOT weakened: the session path refuses a write without the header..."""
        csrf = self._sign_in_and_get_csrf()
        r = self._post()
        self.assertEqual(r.status_code, 403)
        self.assertIn("CSRF", r.json().get("detail", ""))
        # ...and the same session, same client, succeeds once the header Swagger now sends is there.
        self.assertEqual(self._post(HTTP_X_CSRFTOKEN=csrf).status_code, 200)

    def test_session_post_with_wrong_csrf_header_is_refused(self):
        # 401, not 403: TokenQueryOrBearerAuthentication checks the header and raises
        # AuthenticationFailed("CSRF Failed: ..."), which DRF answers with 401 (pre-existing).
        csrf = self._sign_in_and_get_csrf()
        self.assertEqual(self._post(HTTP_X_CSRFTOKEN=csrf).status_code, 200)
        r = self._post(HTTP_X_CSRFTOKEN="x" * 32)
        self.assertEqual(r.status_code, 401)
        self.assertIn("CSRF Failed", r.json().get("detail", ""))
        self.spy.assert_called_once()  # only the good request reached the matcher

    def test_token_wins_over_session(self):
        """A signed-in visitor who pressed Authorize is the token user, CSRF header or not."""
        self._sign_in_and_get_csrf()
        r = self._post(HTTP_AUTHORIZATION="Bearer k-swagger-89")
        self.assertEqual(r.status_code, 200, r.content)
        self.assertEqual(self.spy.call_args.kwargs["user"], self.user)


class SwaggerPageCsrfHeaderTests(TestCase):

    @classmethod
    def setUpTestData(cls):
        cls.user = User.objects.create_user(
            username="swagger-89-page", password="pw", email="swagger-89-page@example.org",
            given_name="Swagger", surname="Page")

    def test_signed_in_page_carries_the_csrf_token_to_its_interceptor(self):
        c = Client(enforce_csrf_checks=True)
        c.force_login(self.user)
        html = c.get("/api/schema/swagger-ui/").content.decode()
        self.assertIn("requestInterceptor: whgSwaggerRequestInterceptor", html)
        self.assertIn("request.headers['X-CSRFToken'] = whgCsrfToken", html)
        self.assertNotIn("const whgCsrfToken = null;", html)
        self.assertRegex(html, r'const whgCsrfToken = "[A-Za-z0-9]{32,}";')

    def test_anonymous_page_sends_no_csrf_header(self):
        html = Client().get("/api/schema/swagger-ui/").content.decode()
        self.assertIn("requestInterceptor: whgSwaggerRequestInterceptor", html)  # same page loaded
        self.assertIn("const whgCsrfToken = null;", html)
