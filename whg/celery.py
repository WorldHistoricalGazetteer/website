# whg/celery.py

from __future__ import absolute_import, unicode_literals
import os
import logging
from celery import Celery
from celery.schedules import crontab

# set the default Django settings module for the 'celery' program.
os.environ.setdefault("DJANGO_SETTINGS_MODULE", "whg.settings")

app = Celery('whg')

# Load configuration from Django settings with the CELERY_ namespace
app.config_from_object('django.conf:settings', namespace='CELERY')

# Configure broker URL explicitly if needed; otherwise, use CELERY_BROKER_URL from settings
#app.conf.broker_url = 'redis://localhost:6379'

# override Beat default daily cleanup task
app.conf.result_expires = None

app.conf.beat_schedule = {
    'clean-tmp-files-every-hour': {
        'task': 'validation.tasks.clean_tmp_files',
        'schedule': crontab(minute=0, hour='*'),  # Runs every hour
    },
    # place#162: converge embargo auto-release (embargo_release_at past due)
    # even though visible_to() already applies it lazily on read.
    'release-embargoes-every-hour': {
        'task': 'api.tasks.release_embargoes',
        'schedule': crontab(minute=15, hour='*'),  # Runs every hour
    },
    # place#334 phase 4: re-check datasets still waiting to be added to the search index.
    'sweep-index-pending-every-15-minutes': {
        'task': 'datasets.tasks.sweep_index_pending',
        'schedule': crontab(minute='*/15'),
    },
    # Automatic per-dataset ingestion: a no-op unless DATASET_AUTO_INGEST is set.
    'sweep-dataset-ingestions-every-15-minutes': {
        'task': 'datasets.sweep_dataset_ingestions',
        'schedule': crontab(minute='*/15'),
    },
    # place#338: prepare suggestions again for lifecycle datasets whose candidate pool is stale
    # (capped per sweep and per day: datasets/tasks_candidates.refresh_stale_suggestions).
    'refresh-stale-suggestions-daily': {
        'task': 'datasets.refresh_stale_suggestions',
        'schedule': crontab(minute=40, hour=4),
    },
}

# Load task modules from all registered Django app configs.
app.autodiscover_tasks()

# Configure logging after Django settings are loaded
def setup_logging():
    from django.conf import settings
    from logging.config import dictConfig
    dictConfig(settings.LOGGING)

# Only setup logging when running as a Celery worker (not during Django setup)
import sys
if 'celery' in sys.argv[0] or 'worker' in sys.argv:
    setup_logging()

@app.task(bind=True)
def debug_task(self):
    logger = logging.getLogger(__name__)
    logger.info('Request: {0!r}'.format(self.request))