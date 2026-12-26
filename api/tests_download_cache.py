"""A throttled cache rebuild must not leave the out-of-date file being served (place#372)."""
import os
import tempfile
from unittest.mock import patch

from django.test import SimpleTestCase, override_settings

from api import download_file
from api.download_file import FileCache, invalidate_and_rebuild_cache


class ThrottledRebuildTests(SimpleTestCase):

    def _run(self, throttled):
        with tempfile.TemporaryDirectory() as root:
            path = os.path.join(root, 'old.lpf.gz')
            with open(path, 'wb') as fh:
                fh.write(b'old')
            with patch.object(FileCache, 'get_cache_path', return_value=path), \
                    patch.object(FileCache, 'should_throttle_rebuild', return_value=throttled), \
                    patch.object(FileCache, 'cancel_current_build', return_value=True) as cancel, \
                    patch.object(download_file, 'redis_client') as redis, \
                    patch.object(download_file.deferred_rebuild, 'apply_async') as later, \
                    patch.object(download_file.build_cache, 'delay'):
                redis.get.return_value = b'0'
                result = invalidate_and_rebuild_cache('dataset', 1)
            return result, os.path.exists(path), cancel.called, later.called

    def test_throttled_the_old_file_goes_and_the_rebuild_waits(self):
        result, exists, cancelled, deferred = self._run(throttled=True)
        self.assertEqual((exists, cancelled, deferred, result['throttled']), (False, True, True, True))

    def test_unthrottled_is_unchanged(self):
        result, exists, _, deferred = self._run(throttled=False)
        self.assertEqual((exists, deferred, result['throttled']), (False, False, False))
