"""Test runner that keeps the test suite away from DataCite.

Saving or deleting a Dataset, Collection or Resource calls ``utils.doi.doi`` from
a signal, which sends a real POST/PUT with whatever credentials the checkout's
.env holds. Under ``manage.py test`` (``TEST_RUNNER`` in settings) that is
prevented for the whole run, so no test has to remember to:

1. the DOI call in each signal module is replaced with a no-op;
2. the DOI settings point at a host that cannot resolve, with no credentials;
3. any attempt to reach a DataCite host by any other route raises
   ``DataCiteAccessError`` and is recorded, and a run with a recorded attempt
   fails even if the code under test swallowed the exception.

This module is only imported by the test runner; nothing here affects a running
site. (Its name must not match ``test*.py``, or discovery would load it as tests.)

To test the DOI code itself, mock the transport (``utils.doi.requests``). To test
it through a signal, also restore the real function for that test:
``patch("datasets.signals.doi", utils.doi.doi)``.
"""
import os
import socket
import tempfile
import threading
import traceback
from contextlib import contextmanager
from importlib import import_module
from urllib.parse import urlsplit

from django.test.runner import DiscoverRunner, ParallelTestSuite
from django.test.utils import override_settings
from requests.adapters import HTTPAdapter

# Every module that does ``from utils.doi import doi`` in order to send it from a
# signal. One that is missing here is not silent: its first save hits the guard.
SIGNAL_DOI_CALLS = (
    "collection.signals.doi",
    "datasets.signals.doi",
    "resources.signals.doi",
)

BLOCKED_API_URL = "https://api.datacite.invalid/dois"
_BLOCKED_DOMAINS = ("datacite.org", "datacite.com", "datacite.invalid")

# Attempts are appended to a file so that those made in --parallel workers reach
# the parent process; its path travels in the environment for the same reason.
_LOG_ENV = "WHG_DATACITE_ATTEMPTS_LOG"
_expected = threading.local()
_installed = False


class DataCiteAccessError(Exception):
    """A test tried to reach DataCite without mocking the call.

    Deliberately not a RuntimeError, OSError or RequestException: the DOI code
    catches those.
    """


def is_datacite_host(host):
    if isinstance(host, bytes):
        host = host.decode("ascii", "replace")
    host = (host or "").rstrip(".").lower()
    return any(host == d or host.endswith("." + d) for d in _BLOCKED_DOMAINS)


def _refuse(what):
    message = (f"Unmocked DataCite access during tests: {what}. Mock utils.doi.requests "
               f"(see whg/no_datacite_runner.py).")
    seen = getattr(_expected, "seen", None)
    if seen is not None:
        seen.append(what)
    elif os.environ.get(_LOG_ENV):
        caller = "".join(traceback.format_stack(limit=12)[:-2])
        with open(os.environ[_LOG_ENV], "a", encoding="utf-8") as log:
            log.write(f"{what}\n{caller}\n\x00")
    raise DataCiteAccessError(message)


@contextmanager
def expected_attempts():
    """For testing the guard itself: attempts still raise, but are collected in
    the yielded list instead of failing the run. Current thread only."""
    _expected.seen = []
    try:
        yield _expected.seen
    finally:
        _expected.seen = None


def install_guard():
    """Block DataCite for the rest of this process. Not undone: it is a test process."""
    global _installed
    if _installed:
        return
    _installed = True

    real_getaddrinfo = socket.getaddrinfo
    real_send = HTTPAdapter.send

    # Name resolution covers requests, urllib and any other Python client.
    def getaddrinfo(host, *args, **kwargs):
        if is_datacite_host(host):
            _refuse(f"name lookup of {host}")
        return real_getaddrinfo(host, *args, **kwargs)

    # requests again, because behind an HTTP proxy only the proxy is looked up.
    def send(adapter, request, *args, **kwargs):
        if is_datacite_host(urlsplit(request.url).hostname):
            _refuse(f"{request.method} {request.url}")
        return real_send(adapter, request, *args, **kwargs)

    socket.getaddrinfo = getaddrinfo
    HTTPAdapter.send = send


def _no_doi(type, id, event="publish"):
    return None


class NoDataCiteParallelTestSuite(ParallelTestSuite):
    # Called in each worker only under the "spawn" start method; forked workers
    # inherit the parent's patches. Django passes ``process_setup.__func__`` to
    # the worker and calls it with no arguments, hence the signature.
    def process_setup(*args):
        install_guard()


class NoDataCiteTestRunner(DiscoverRunner):
    parallel_test_suite = NoDataCiteParallelTestSuite

    def setup_test_environment(self, **kwargs):
        super().setup_test_environment(**kwargs)
        install_guard()
        self._doi_settings = override_settings(
            DOI_API_URL=BLOCKED_API_URL,
            DOI_USER_ID="",
            DOI_PASSWORD="",
            DOI_ENCODED_CREDENTIALS="",
        )
        self._doi_settings.enable()
        # Plain assignment, not mock.patch(...).start(): a test that calls
        # patch.stopall() would undo that for every test after it.
        self._real_calls = []
        for target in SIGNAL_DOI_CALLS:
            module_name, name = target.rsplit(".", 1)
            module = import_module(module_name)
            self._real_calls.append((module, name, getattr(module, name)))
            setattr(module, name, _no_doi)

    def teardown_test_environment(self, **kwargs):
        for module, name, real in self._real_calls:
            setattr(module, name, real)
        self._doi_settings.disable()
        super().teardown_test_environment(**kwargs)

    def run_tests(self, *args, **kwargs):
        handle, path = tempfile.mkstemp(prefix="whg-datacite-attempts-")
        os.close(handle)
        previous = os.environ.get(_LOG_ENV)
        os.environ[_LOG_ENV] = path
        try:
            failures = super().run_tests(*args, **kwargs)
            with open(path, encoding="utf-8") as log:
                attempts = [entry for entry in log.read().split("\x00") if entry]
        finally:
            if previous is None:
                del os.environ[_LOG_ENV]
            else:
                os.environ[_LOG_ENV] = previous
            os.unlink(path)
        if attempts:
            self.log(f"\nFAILED: {len(attempts)} unmocked DataCite access(es) were blocked "
                     f"during this run. The first:\n{attempts[0]}")
        return failures + len(attempts)
