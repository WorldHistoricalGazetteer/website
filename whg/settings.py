# whg/settings.py

import base64
import os
import sys

import sentry_sdk
from django.contrib.messages import constants as messages
from django.urls import path
from sentry_sdk.integrations.django import DjangoIntegration

try:
    from .local_settings_autocontext import *
except ImportError:
    print('Error importing from .local_settings_autocontext')
    pass

try:
    from .local_settings import *
except ImportError:
    print('Error importing from .local_settings')
    pass

ENV_CONTEXT = os.environ.get('ENV_CONTEXT', 'dev-whgazetteer-org')  # Default if ENV_CONTEXT is not set

# EDOPS v1 alpha (place#376): the dev and production SERVERS (ruling SG 2026-12-05). Who can
# see it is left to each server's own gating. The variable must be set, not defaulted, so
# local runs and tests keep the live service.
if os.environ.get('ENV_CONTEXT') in ('dev-whgazetteer-org', 'whgazetteer-org'):
    EDOP_BASE_URL = globals().get('EDOP_BASE_URL', 'https://edopsv1a.computingplace.org')
    EDOP_PROFILE = globals().get('EDOP_PROFILE', True)

# ── Elasticsearch read-only guard ────────────────────────────────────────────
# dev/local have no ES index of their own and are pointed at the PRODUCTION
# indexes (whg/pub). Wrap ES_CONN so publishing / re-indexing / any write path
# on a non-prod context cannot mutate the live production index. Reads pass
# through unchanged, so search still works against production data.
ES_READ_ONLY = ENV_CONTEXT != 'whgazetteer-org' and globals().get('ES_WHG') in ('whg', 'pub')
if ES_READ_ONLY and 'ES_CONN' in globals():
    try:
        from .es_readonly import make_read_only
        ES_CONN = make_read_only(ES_CONN)
        print(f"ES_CONN is READ-ONLY (context '{ENV_CONTEXT}' points at production index '{globals().get('ES_WHG')}')")
    except Exception as _es_ro_err:  # never let the guard break startup
        print(f'WARNING: ES read-only guard not applied: {_es_ro_err}')

# The DSN comes from the server's env_template.py (GLITCHTIP_DSN) when it sets one, so a rebuilt GlitchTip
# (which issues a new project key) needs no code change; otherwise it is the production DSN as before.
# Note the fallback means ANY checkout that boots reports to production GlitchTip unless it sets its own.
sentry_sdk.init(
    dsn=globals().get('GLITCHTIP_DSN') or os.environ.get('GLITCHTIP_DSN')
        or "https://3e76c8ff5cb9409181fc2ac916b6e0af@errors.whgazetteer.org/1",
    integrations=[DjangoIntegration()],
    auto_session_tracking=False,
    traces_sample_rate=0
    # traces_sample_rate=0.01,
    # release="1.0.0",
    # environment=ENV_CONTEXT,
    # debug=True,
)

VERSION_FILE = os.path.join(BASE_DIR, "VERSION")
try:
    with open(VERSION_FILE) as f:
        APP_VERSION = f.read().strip()
except FileNotFoundError:
    APP_VERSION = "dev"
# place#325 Stage 4: the v4 landing switch (portal -> permanent redirects, public Record page,
# anonymous /entity/place:<pid>/ for public records). OFF until the v4 release; read only via
# places.v4_landing.v4_landing_enabled(). Set V4_LANDING_ENABLED=1 in env or local_settings.
V4_LANDING_ENABLED = os.environ.get('V4_LANDING_ENABLED', '') == '1' or bool(globals().get('V4_LANDING_ENABLED', False))

# place#371: open the Atlas and Gazetteers pages to everyone (search/atlas_access.py). Default off.
ATLAS_PUBLIC = os.environ.get('ATLAS_PUBLIC', '') == '1' or bool(globals().get('ATLAS_PUBLIC', False))

# The /principles/ page (DRAFT text from WHG_V4_Principles.docx, awaiting review). OFF: the page 404s for
# everyone but staff (who see it with a DRAFT banner, noindex), and it is absent from the About menu and the
# sitemap. Set PRINCIPLES_PAGE_ENABLED=1 in env or local_settings once the text has been signed off.
PRINCIPLES_PAGE_ENABLED = (os.environ.get('PRINCIPLES_PAGE_ENABLED', '') == '1'
                           or bool(globals().get('PRINCIPLES_PAGE_ENABLED', False)))

# Legacy v3 JSON endpoints (/api/spatial/, /api/db/, /api/index/, /api/place/..., /api/geojson/) at the
# v4 cutover: 'deprecated' (default: legacy views + deprecation notice, unchanged), 'compat' (old URLs
# translated to /reconcile and the Entity API; token required) or 'gone' (HTTP 410). Read per request
# by api.legacy_compat, which documents the other LEGACY_API_* settings. Set in env or local_settings.
LEGACY_API_MODE = os.environ.get('LEGACY_API_MODE') or globals().get('LEGACY_API_MODE', 'deprecated')
# While True, WHG's own pages keep the legacy views in 'compat'/'gone' (they still call three of these).
LEGACY_API_INAPP_PASSTHROUGH = (os.environ.get('LEGACY_API_INAPP_PASSTHROUGH', '') != '0'
                                and bool(globals().get('LEGACY_API_INAPP_PASSTHROUGH', True)))

# CRC Gateway (Pitt CRC Elasticsearch + FastAPI gateway)
# Set CRC_GATEWAY_URL in env vars or local_settings to enable.
# Leave unset on production until ready to go live.
CRC_GATEWAY_URL = os.environ.get('CRC_GATEWAY_URL') or globals().get('CRC_GATEWAY_URL', '')
CRC_GATEWAY_API_KEY = os.environ.get('CRC_GATEWAY_API_KEY') or globals().get('CRC_GATEWAY_API_KEY', '')
CRC_GATEWAY_TIMEOUT = int(os.environ.get('CRC_GATEWAY_TIMEOUT') or globals().get('CRC_GATEWAY_TIMEOUT', 10))
# Per-dataset indexing trigger (place#334 phase 4). Empty = never call the gateway; datasets are
# then indexed to 'pub' only. The bearer token comes from the REINGEST_DATASET_TOKEN env var.
CRC_REINGEST_URL = os.environ.get('CRC_REINGEST_URL') or globals().get('CRC_REINGEST_URL', '')
# Automatic ingestion into the v4 gazetteer list when a dataset starts to qualify, and
# retraction when it is made private or deleted (datasets/ingest.py). Off unless set.
DATASET_AUTO_INGEST = str(os.environ.get('DATASET_AUTO_INGEST')
                          or globals().get('DATASET_AUTO_INGEST', '')).strip().lower() in ('1', 'true', 'yes')

# Shared secret used to sign short-lived collab tokens for the Hocuspocus real-time service
# (Workbench Phase 2, place#112). Same value is passed to the hocuspocus container via .env so it
# can verify the JWTs. Empty in local dev where the realtime service isn't running.
HOCUSPOCUS_SECRET = os.environ.get('HOCUSPOCUS_SECRET') or globals().get('HOCUSPOCUS_SECRET', '')

# Beta snag form → GitHub issue filing (Beta Testing Plan). A fine-grained/classic PAT with issue-write
# on the planning repo. If unset, snags still persist to the BetaSnag table (nothing lost) but aren't
# auto-filed to GitHub. Set GITHUB_SNAG_TOKEN in env/local_settings to enable.
GITHUB_SNAG_TOKEN = os.environ.get('GITHUB_SNAG_TOKEN') or globals().get('GITHUB_SNAG_TOKEN', '')
GITHUB_SNAG_REPO = os.environ.get('GITHUB_SNAG_REPO') or globals().get('GITHUB_SNAG_REPO',
                                                                       'WorldHistoricalGazetteer/place')

# Place-name extraction (Map-your-Data — place#211). Django calls the on-host Ollama container over
# the shared `whg-llm` compose network; there is one instance per host, in the production stack, and
# the dev stack reaches the same one. Empty OLLAMA_URL simply disables extraction: the endpoint
# returns a friendly 503 and the UI degrades gracefully, which is the local-dev default.
OLLAMA_URL = os.environ.get('OLLAMA_URL') or globals().get('OLLAMA_URL', '')
OLLAMA_MODEL = os.environ.get('OLLAMA_MODEL') or globals().get('OLLAMA_MODEL', 'qwen3:0.6b')
OLLAMA_TIMEOUT = float(os.environ.get('OLLAMA_TIMEOUT') or globals().get('OLLAMA_TIMEOUT', 120))
OLLAMA_NUM_THREAD = int(os.environ.get('OLLAMA_NUM_THREAD') or globals().get('OLLAMA_NUM_THREAD', 4))
# Only for a model whose chain-of-thought you actually want; qwen3 otherwise spends its whole token
# budget deliberating over a list of place names.
OLLAMA_THINK = str(os.environ.get('OLLAMA_THINK') or globals().get('OLLAMA_THINK', '')).lower() == 'true'

# Grapheme→IPA rule review (place#252). The rule sets under review are NOT held here: they live in
# the `indexing` repo and are changed there, including by agents processing what reviewers record.
# Django mirrors them on a schedule (`manage.py sync_epitran_rules`, or the `phonetics.sync_rulesets`
# Celery task) and never writes back. Fetching per page load was rejected deliberately — a review
# has to name the exact value it was made against, and a file re-read on every request can change
# under a reviewer between the page rendering and their verdict posting.
PHONETICS_SOURCES = globals().get('PHONETICS_SOURCES', [
    # The 115 shipped rule sets: live in production, presumed adequate until someone says otherwise.
    {'repo': 'WorldHistoricalGazetteer/indexing', 'ref': 'main',
     'path': 'zenodo/epitran_extensions', 'posture': 'shipped'},
    # WHG's drafts: not installed, awaiting judgement. A missing directory is not an error — this
    # one is not pushed yet — so the sync logs it and carries on.
    {'repo': 'WorldHistoricalGazetteer/indexing', 'ref': 'main',
     'path': 'developer/epitran-drafts', 'posture': 'proposed'},
])
# Optional; falls back to GITHUB_SNAG_TOKEN. Only needed to lift the anonymous API rate limit —
# file bodies come from raw.githubusercontent.com, so a sync is two API calls plus changed files.
PHONETICS_GITHUB_TOKEN = os.environ.get('PHONETICS_GITHUB_TOKEN') or globals().get('PHONETICS_GITHUB_TOKEN', '')
# While False, only staff/beta users can reach the review UI at all; everyone else gets a 404.
# Flipping it to True is NOT sufficient on its own: going public also requires contribution terms
# marked signed_off, checked in phonetics.views._gate. Non-negotiable 6 of place#252 says the
# licensing has to be settled before launch, so it is enforced rather than remembered.
PHONETICS_PUBLIC = str(os.environ.get('PHONETICS_PUBLIC') or globals().get('PHONETICS_PUBLIC', '')).lower() == 'true'

DATABASES['default']['CONN_MAX_AGE'] = 600  # 10 minutes

if 'test' in sys.argv:
    CELERY_ALWAYS_EAGER = True
else:
    CELERY_ALWAYS_EAGER = False

# Used by `manage.py test` only: stops any test reaching DataCite (DOI registration).
TEST_RUNNER = 'whg.no_datacite_runner.NoDataCiteTestRunner'

SITE_ID = 1
DEFAULT_AUTO_FIELD = 'django.db.models.BigAutoField'

INSTALLED_APPS = [
    'django.contrib.admin',
    'django.contrib.auth',
    'django.contrib.contenttypes',
    'django.contrib.gis',
    'django.contrib.humanize',
    'django.contrib.messages',
    'django.contrib.sessions',
    'django.contrib.sites',
    'django.contrib.sitemaps',
    'django.contrib.staticfiles',

    # 3rd party
    'bootstrap_modal_forms',
    'celery_progress',
    # uncomment for debug toolbar
    # 'debug_toolbar',
    'django_celery_beat',
    'django_celery_results',
    'django_extensions',
    'django_filters',
    'django_resized',
    'django_tables2',
    'django_user_agents',
    'djgeojson',
    'encrypted_model_fields',
    'guardian',
    'leaflet',
    'mathfilters',
    "mozilla_django_oidc",
    'multiselectfield',
    'rest_framework',
    'rest_framework.authtoken',
    'rest_framework_datatables',
    'rest_framework_gis',
    'drf_spectacular',
    'tinymce',

    # apps
    'accounts.apps.AccountsConfig',
    'api.apps.ApiConfig',
    'areas.apps.AreasConfig',
    'collection.apps.CollectionConfig',  # "collections" (plural) is reserved in python
    'datasets.apps.DatasetsConfig',
    'elastic.apps.ElasticConfig',
    'grace.apps.GraceConfig',  # editorial tracker: gazetteers, people, sources, outreach
    'ingestion.apps.IngestionConfig',
    'licensing.apps.LicensingConfig',
    'main.apps.MainConfig',
    'periods.apps.PeriodsConfig',
    'persons.apps.PersonsConfig',
    'phonetics.apps.PhoneticsConfig',  # grapheme→IPA rule review (place#252)
    'placetypes.apps.TypesConfig',
    'places.apps.PlacesConfig',
    'regions.apps.RegionsConfig',
    'resources.apps.ResourcesConfig',  # for teaching
    'search.apps.SearchConfig',
    'sitemap.apps.SitemapConfig',
    'traces.apps.TracesConfig',
    'users.apps.UsersConfig',
    'workbench.apps.WorkbenchConfig',  # collaborative "Map your Data" projects (place#112)
]

AUTH_USER_MODEL = 'users.User'

BLOCKED_USER_AGENT_SUBSTRINGS = [
    # Messaging / social preview bots
    "Slackbot-LinkExpanding",       # Slack link unfurling
    "meta-externalagent",           # Facebook crawler
    "Twitterbot",                   # Twitter card preview
    "Discordbot",                   # Discord link preview
    "WhatsApp",                     # WhatsApp preview
    "TelegramBot",                  # Telegram preview
    "SkypeUriPreview",              # Skype link preview

    # AI / LLM crawlers
    "GPTBot",                       # OpenAI web crawler
    "ChatGPT",                      # General ChatGPT user-agents
    "ClaudeBot",                    # Anthropic's Claude
    "Bard",                         # Google Bard
    "CCBot",                        # Common Crawl
    "Amazonbot",                    # Amazon AI crawler
    "ai-crawler",                   # General AI crawlers

    # SEO and scraping bots
    "AhrefsBot",                    # SEO crawler
    "SemrushBot",                   # SEO tool
    "MJ12bot",                      # Majestic-12 crawler
    "DotBot",                       # Dotbot (SEO)
    "BLEXBot",                      # SEO / performance bot
    "Bytespider",                   # TikTok/ByteDance crawler
    "ElevenlabsCrawler",            # ElevenLabs AI crawler (added 2026-11-14; ~17k requests/day)
    "YandexBot",                    # Russian search engine
    "Baidu",                        # Chinese search engine
    "PetalBot",                     # Huawei crawler
    "DuckDuckBot",                  # DuckDuckGo

    # Misc / suspicious
    "python-requests",             # Basic scraping lib
    "curl",                        # Command-line HTTP tool
    "Go-http-client",              # GoLang scrapers
    "libwww-perl",                 # Old Perl web tools
    "Wget",                        # Another CLI downloader
    "Scrapy",                      # Python scraping framework
    "node-fetch",                  # JS server-side fetch
]

MIDDLEWARE = [
    'django.middleware.gzip.GZipMiddleware',
    # uncomment for debug toolbar
    # 'debug_toolbar.middleware.DebugToolbarMiddleware',
    'django.contrib.sessions.middleware.SessionMiddleware',
    'django.contrib.auth.middleware.AuthenticationMiddleware',
    # Tag the Sentry/GlitchTip scope with beta-tester context for diagnostics (needs request.user).
    'whg.middleware.SentryBetaContextMiddleware',
    'django.contrib.messages.middleware.MessageMiddleware',
    'django.middleware.clickjacking.XFrameOptionsMiddleware',
    'api.middleware.PlausibleAPIMiddleware',
    'django.middleware.common.CommonMiddleware',
    'django.middleware.csrf.CsrfViewMiddleware',
    'django.middleware.locale.LocaleMiddleware',
    'django.middleware.security.SecurityMiddleware',
    'django_user_agents.middleware.UserAgentMiddleware',
    'main.block_user_agents.BlockUserAgentsMiddleware',
]

ROOT_URLCONF = 'whg.urls'

PUBLIC_GROUP_ID = 'review'

TIME_ZONE = 'America/New_York'

MESSAGE_TAGS = {
    messages.DEBUG: 'alert-secondary',
    messages.INFO: 'alert-info',
    messages.SUCCESS: 'alert-success',
    messages.WARNING: 'alert-warning',
    messages.ERROR: 'alert-danger',
}

CELERY_RESULT_BACKEND = 'django-db'
CELERY_ACCEPT_CONTENT = ['application/json']
CELERY_TASK_SERIALIZER = 'json'
CELERY_RESULT_SERIALIZER = 'json'
CELERY_TIMEZONE = TIME_ZONE
# trying to throw error if no worker available
CELERY_TASK_EAGER_PROPAGATES = True
# required per https://github.com/celery/django-celery-results/issues/334
CELERY_RESULT_EXTENDED = True
CELERY_RESULT_EXPIRES = None
CELERY_BEAT_SCHEDULER = 'django_celery_beat.schedulers:DatabaseScheduler'
# place#338: candidate generation runs on its own queue so a long run never holds up the default
# one; the worker listens to both (entrypoints/entrypoint-celery.sh, CELERY_QUEUES).
CELERY_TASK_ROUTES = {'datasets.generate_candidates': {'queue': 'recon'},
                      'datasets.auto_generate_candidates': {'queue': 'recon'}}
# Gateway calls per second for background candidate generation (one request in flight).
RECON_BG_QPS = float(os.environ.get('RECON_BG_QPS', '3'))
# Outside production a run needs an explicit cap of at most 100 records: dev shares production's
# gateway and indexes (datasets/candidates.py run_limit). Unset = refused.
RECON_DEV_RECORD_LIMIT = int(os.environ['RECON_DEV_RECORD_LIMIT']) if os.environ.get('RECON_DEV_RECORD_LIMIT') else None
RECON_MAX_RECORDS = int(os.environ.get('RECON_MAX_RECORDS', '250000'))
# Daily refresh of stale suggestions (datasets.refresh_stale_suggestions): datasets per sweep, and
# refresh runs in any 24 hours.
RECON_REFRESH_PER_RUN = int(os.environ.get('RECON_REFRESH_PER_RUN', '2'))
RECON_REFRESH_PER_DAY = int(os.environ.get('RECON_REFRESH_PER_DAY', '5'))

DJANGORESIZED_DEFAULT_SIZE = [1000, 800]
DJANGORESIZED_DEFAULT_QUALITY = 75
DJANGORESIZED_DEFAULT_KEEP_META = True
DJANGORESIZED_DEFAULT_FORCE_FORMAT = 'JPEG'
DJANGORESIZED_DEFAULT_FORMAT_EXTENSIONS = {'JPEG': ".jpg"}
DJANGORESIZED_DEFAULT_NORMALIZE_ROTATION = True

# replacement section from drf-datatables
# https://django-rest-framework-datatables.readthedocs.io/en/latest/
REST_FRAMEWORK = {
    'DEFAULT_RENDERER_CLASSES': (
        'rest_framework.renderers.JSONRenderer',
        # Any additional renderers will appear as unwanted options in the Swagger UI
        # 'rest_framework_datatables.renderers.DatatablesRenderer',
    ),
    'DEFAULT_FILTER_BACKENDS': (
        'rest_framework_datatables.filters.DatatablesFilterBackend',
        # 'django_filters.rest_framework.DjangoFilterBackend'
    ),
    'DEFAULT_PAGINATION_CLASS': 'rest_framework_datatables.pagination.DatatablesPageNumberPagination',
    'PAGE_SIZE': 15000,
    'PAGE_SIZE': 20,
    'DEFAULT_SCHEMA_CLASS': 'drf_spectacular.openapi.AutoSchema',
    # Returns a clear 503 JSON when the Elasticsearch indexing server is down.
    'EXCEPTION_HANDLER': 'api.exception_handlers.api_exception_handler',
}

TEMPLATES = [
    {
        'BACKEND': 'django.template.backends.django.DjangoTemplates',
        'DIRS': [
            os.path.join(BASE_DIR, 'main/templates'),
            os.path.join(BASE_DIR, 'whgmail/templates'),
            os.path.join(BASE_DIR, 'templates'),
        ],
        'APP_DIRS': True,
        'OPTIONS': {
            'debug': True,
            'context_processors': [
                'django.contrib.auth.context_processors.auth',
                'django.contrib.messages.context_processors.messages',
                'django.template.context_processors.debug',
                'django.template.context_processors.media',
                'django.template.context_processors.request',
                'whg.context_processors.environment',
                'whg.context_processors.app_version',
                'whg.context_processors.asset_version',
                'whg.context_processors.registry_version',
                'whg.context_processors.overlay_license',
                'whg.context_processors.phonetics_visible',
                'whg.context_processors.principles_page',
                'whg.context_processors.atlas_menu',
            ],
            'builtins': [
                'whg.builtins',
            ]
        },
    },
]

WSGI_APPLICATION = 'whg.wsgi.application'

LOGGING_LEVELS = {
    'dev-whgazetteer-org': 'DEBUG',
    'whgazetteer-org': 'DEBUG',
}
# The file handlers below open their files at import, so a checkout with no whg/logs (it is gitignored;
# the servers bind-mount a host directory over it) crash-looped on first start.
os.makedirs(os.path.join(BASE_DIR, 'whg/logs'), exist_ok=True)
LOGGING = {
    'version': 1,
    'disable_existing_loggers': False,
    'formatters': {
        'verbose': {
            'format': '{levelname} {asctime} {module} {message}',
            'style': '{',
        },
        'simple': {
            'format': '{levelname} {message}',
            'style': '{',
        },
    },
    'handlers': {
        'django_file': {
            'level': LOGGING_LEVELS.get(ENV_CONTEXT, 'DEBUG'),
            'class': 'logging.handlers.RotatingFileHandler',
            'filename': os.path.join(BASE_DIR, 'whg/logs/django.log'),
            'maxBytes': 10485760,  # 10 MB
            'backupCount': 5,  # Number of backup files to keep
            'formatter': 'verbose',
        },
        'celery_file': {
            'level': LOGGING_LEVELS.get(ENV_CONTEXT, 'DEBUG'),
            'class': 'logging.handlers.RotatingFileHandler',
            'filename': os.path.join(BASE_DIR, 'whg/logs/celery.log'),
            'maxBytes': 10485760,  # 10 MB
            'backupCount': 5,  # Number of backup files to keep
            'formatter': 'verbose',
        },
        'root_file': {
            'level': LOGGING_LEVELS.get(ENV_CONTEXT, 'DEBUG'),
            'class': 'logging.handlers.RotatingFileHandler',
            'filename': os.path.join(BASE_DIR, 'whg/logs/root.log'),
            'maxBytes': 10485760,  # 10 MB
            'backupCount': 5,  # Number of backup files to keep
            'formatter': 'verbose',
        },
        'messaging_file': {
            'level': LOGGING_LEVELS.get(ENV_CONTEXT, 'DEBUG'),
            'class': 'logging.handlers.RotatingFileHandler',
            'filename': os.path.join(BASE_DIR, 'whg/logs/messaging.log'),
            'maxBytes': 10485760,  # 10 MB
            'backupCount': 5,  # Number of backup files to keep
            'formatter': 'verbose',
        },
        'authentication_file': {
            'level': LOGGING_LEVELS.get(ENV_CONTEXT, 'DEBUG'),
            'class': 'logging.handlers.RotatingFileHandler',
            'filename': os.path.join(BASE_DIR, 'whg/logs/authentication.log'),
            'maxBytes': 10485760,  # 10 MB
            'backupCount': 5,  # Number of backup files to keep
            'formatter': 'verbose',
        },
        'mapdata_file': {
            'level': LOGGING_LEVELS.get(ENV_CONTEXT, 'DEBUG'),
            'class': 'logging.handlers.RotatingFileHandler',
            'filename': os.path.join(BASE_DIR, 'whg/logs/mapdata.log'),
            'maxBytes': 10485760,
            'backupCount': 5,
            'formatter': 'verbose',
        },
        'validation_file': {
            'level': LOGGING_LEVELS.get(ENV_CONTEXT, 'DEBUG'),
            'class': 'logging.handlers.RotatingFileHandler',
            'filename': os.path.join(BASE_DIR, 'whg/logs/validation.log'),
            'maxBytes': 10485760,
            'backupCount': 5,
            'formatter': 'verbose',
        },
        'reconciliation_file': {
            'level': LOGGING_LEVELS.get(ENV_CONTEXT, 'DEBUG'),
            'class': 'logging.handlers.RotatingFileHandler',
            'filename': os.path.join(BASE_DIR, 'whg/logs/reconciliation.log'),
            'maxBytes': 10485760,
            'backupCount': 5,
            'formatter': 'verbose',
        },
        'accession_file': {
            'level': LOGGING_LEVELS.get(ENV_CONTEXT, 'DEBUG'),
            'class': 'logging.handlers.RotatingFileHandler',
            'filename': os.path.join(BASE_DIR, 'whg/logs/accession.log'),
            'maxBytes': 10485760,
            'backupCount': 5,
            'formatter': 'verbose',
        },
        "email_access_file": {
            "level": "INFO",
            "class": "logging.handlers.RotatingFileHandler",
            "filename": os.path.join(BASE_DIR, 'whg/logs/email_access.log'),
            "maxBytes": 10485760,
            "backupCount": 5,
            "formatter": "verbose",
        },
        'console': {
            'level': LOGGING_LEVELS.get(ENV_CONTEXT, 'DEBUG'),
            'class': 'logging.StreamHandler',
            'formatter': 'simple',
        },
    },
    'loggers': {
        'django': {
            'handlers': ['django_file', 'console'],
            'level': LOGGING_LEVELS.get(ENV_CONTEXT, 'DEBUG'),
            'propagate': False,  # Ensure logs do not propagate to root logger
        },
        # place#263 — keep the template-variable debug path out of the log files.
        #
        # `django.template.base._resolve_lookup` raises and logs `VariableDoesNotExist`
        # at DEBUG whenever a template resolves a key that is absent — `request.META.HTTP_REFERER`
        # is the common one. The log record interpolates the WHOLE dictionary being searched,
        # which for `request.META` is the entire WSGI environ, headers included. Any header
        # carrying a credential is then written verbatim into the application log and retained
        # through rotation.
        #
        # `django` above runs at DEBUG on dev, so these records were reaching the file handlers.
        # They are diagnostics about missing template variables and have no operational value,
        # so the logger is pinned at INFO in every environment: this removes the exposure at
        # source rather than relying on each template to defend itself.
        #
        # Severity is log hygiene, not credential exposure — the records are DEBUG, so the
        # Sentry/GlitchTip LoggingIntegration captures them at neither breadcrumb (INFO) nor
        # event (ERROR) level, `send_default_pii` is unset, and `/whg/logs` is gitignored.
        # Nothing carried this off the host. Fixing it at the logger is still the cheap half.
        'django.template': {
            'handlers': ['django_file', 'console'],
            'level': 'INFO',
            'propagate': False,
        },
        'celery': {
            'handlers': ['celery_file', 'console'],
            'level': 'INFO',
            'propagate': False,
        },
        'celery.task': {
            'handlers': ['celery_file', 'console'],
            'level': 'INFO',
            'propagate': False,
        },
        'celery.app.trace': {
            'handlers': ['celery_file', 'console'],
            'level': 'WARNING',
            'propagate': False,
        },
        'tasks': {
            'handlers': ['celery_file', 'console'],
            'level': LOGGING_LEVELS.get(ENV_CONTEXT, 'DEBUG'),
            'propagate': False,  # Ensure logs do not propagate to root logger
        },
        'messaging': {
            'handlers': ['messaging_file', 'console'],
            'level': LOGGING_LEVELS.get(ENV_CONTEXT, 'DEBUG'),
            'propagate': False,  # Ensure logs do not propagate to root logger
        },
        'authentication': {
            'handlers': ['authentication_file', 'console'],
            'level': LOGGING_LEVELS.get(ENV_CONTEXT, 'DEBUG'),
            'propagate': False,  # Ensure logs do not propagate to root logger
        },
        'mapdata': {
            'handlers': ['mapdata_file', 'console'],
            'level': LOGGING_LEVELS.get(ENV_CONTEXT, 'DEBUG'),
            'propagate': False,
        },
        'validation': {
            'handlers': ['validation_file', 'console'],
            'level': LOGGING_LEVELS.get(ENV_CONTEXT, 'DEBUG'),
            'propagate': False,
        },
        'reconciliation': {
            'handlers': ['reconciliation_file', 'console'],
            'level': LOGGING_LEVELS.get(ENV_CONTEXT, 'DEBUG'),
            'propagate': False,
        },
        'accession': {
            'handlers': ['accession_file', 'console'],
            'level': LOGGING_LEVELS.get(ENV_CONTEXT, 'DEBUG'),
            'propagate': False,
        },
        "email_access": {
            "handlers": ["email_access_file"],
            "level": "INFO",
            "propagate": False,
        },
        '': {  # Root logger
            'handlers': ['root_file', 'console'],
            'level': LOGGING_LEVELS.get(ENV_CONTEXT, 'DEBUG'),
            'propagate': True,
        },
    },
}

SESSION_COOKIE_AGE = 1209600  # Two weeks, in seconds
SESSION_EXPIRE_AT_BROWSER_CLOSE = False


SECURE_PROXY_SSL_HEADER = ('HTTP_X_FORWARDED_PROTO', 'https')  # Needs to be set for proper request.build_absolute_uri handling

AUTHENTICATION_BACKENDS = (
    'django.contrib.auth.backends.ModelBackend',  # TODO: Remove this after ORCiD migration
    'guardian.backends.ObjectPermissionBackend',
    'accounts.orcid.OIDCBackend',
)

# Enforce ORCiD-only sign-in (no public password login) — PRODUCTION ONLY. Legacy accounts are
# linked *after* an ORCiD sign-in via the claim flow (accounts/views.py::orcid_claim). Non-prod
# environments keep a password bypass because the ORCiD (sandbox) redirect is unreliable off
# production. Tied to ENV_CONTEXT so it cannot be flipped without changing the whole environment
# identity — there is no runtime switch that could quietly re-open the unverified password path and
# undermine data-provenance guarantees. Staff retain the is_staff-gated /admin/login/ regardless.
ORCID_ENFORCED = (ENV_CONTEXT == 'whgazetteer-org')

# Elasticsearch settings: fields used for Search and Accession on the `pub` and `whg` indexes
STANDARD_FIELDS = [
    "names.toponym.text^3",  # Primary, flexible matching
    "names.toponym^1.5",  # Exact keyword match, slightly boosted for precision
    "names.toponym.edge_ngram",  # Substring/suggestion matching (default boost 1.0)
]

OIDC_RP_SCOPES = "openid"  # ORCiD base url and credentials must be set in `env_template.py`
ORCID_BASE_URL = os.environ.get("ORCID_BASE")
OIDC_RP_CLIENT_ID = os.environ.get("ORCID_CLIENT_ID")
OIDC_RP_CLIENT_SECRET = os.environ.get("ORCID_CLIENT_SECRET")
OIDC_OP_DISCOVERY_ENDPOINT = f"{ORCID_BASE_URL}/.well-known/openid-configuration"
OIDC_OP_AUTHORIZATION_ENDPOINT = f"{ORCID_BASE_URL}/oauth/authorize"
OIDC_OP_TOKEN_ENDPOINT = f"{ORCID_BASE_URL}/oauth/token"
OIDC_OP_USER_ENDPOINT = f"{ORCID_BASE_URL}/oauth/userinfo"

LOGIN_URL = '/accounts/login/'
LOGIN_REDIRECT_URL = '/'
LOGOUT_REDIRECT_URL = '/'

# Password validation
AUTH_PASSWORD_VALIDATORS = [
    {'NAME': 'django.contrib.auth.password_validation.UserAttributeSimilarityValidator', },
    {'NAME': 'django.contrib.auth.password_validation.MinimumLengthValidator', },
    {'NAME': 'django.contrib.auth.password_validation.CommonPasswordValidator', },
    {'NAME': 'django.contrib.auth.password_validation.NumericPasswordValidator', },
]

# Internationalization
# https://docs.djangoproject.com/en/2.0/topics/i18n/

LANGUAGE_CODE = 'en-us'

TIME_ZONE = 'UTC'

USE_I18N = True
# Pinned explicitly: Django 5.0 changed the default from False to True, which turns timezone.now()
# into an aware datetime and breaks code that compares it with naive ones (validation/tasks.py).
# Keeping the pre-5.0 behaviour; moving to aware datetimes is a separate change.
USE_TZ = False
# USE_THOUSAND_SEPARATOR = True
USE_THOUSAND_SEPARATOR = False

MEDIA_ROOT = os.path.join(BASE_DIR, 'media/')
MEDIA_URL = '/media/'

# Static files (CSS, JavaScript, Images)
# https://docs.djangoproject.com/en/4.2/howto/static-files/deployment/
STATIC_URL = '/static/'
STATIC_ROOT = os.path.join(BASE_DIR, 'static')
STATICFILES_DIRS = [
    os.path.join(BASE_DIR, 'datasets', 'static'),
    os.path.join(BASE_DIR, 'main', 'static'),
    os.path.join(BASE_DIR, 'validation', 'static'),
    os.path.join(BASE_DIR, 'whg', 'static'),
    # webpack.config now writes directly to static root /webpack
]

CACHES = {
    'default': {
        'BACKEND': 'utils.mapdata.MapdataFileBasedCache',
        'LOCATION': os.path.join(BASE_DIR, 'cache'),
        'TIMEOUT': None,  # Cache data indefinitely until manually updated
        "OPTIONS": {"MAX_ENTRIES": 10000},  # Increase from default of 300
    },
    'sitemap_cache': {
        'BACKEND': 'django.core.cache.backends.filebased.FileBasedCache',
        'LOCATION': os.path.join(BASE_DIR, 'sitemap_cache'),
        'TIMEOUT': 3600,  # Cache sitemap for 1 hour (3600 seconds)
        'OPTIONS': {
            'MAX_ENTRIES': 5000  # Configure based on expected sitemap entries
        },
    },
    'remote_datasets': {
        'BACKEND': 'django.core.cache.backends.filebased.FileBasedCache',
        'LOCATION': os.path.join(BASE_DIR, 'remote_datasets_cache'),
        'TIMEOUT': 2678400,  # Cache for 31 days
        'OPTIONS': {
            'MAX_ENTRIES': 1000,
        },
    },
    'property_cache': {
        'BACKEND': 'django_redis.cache.RedisCache',
        'LOCATION': 'redis://redis:6379/1',  # 0 is used by Celery
        'TIMEOUT': 604800,  # Default cache timeout (1 week)
        'OPTIONS': {
            'CLIENT_CLASS': 'django_redis.client.DefaultClient',
        },
    },
    # Query-rate counters for the reconciliation limiter (place#268). MUST be
    # Redis: `default` is file-based and has no atomic increment, so under
    # concurrent workers two threads read the same value and one write is lost —
    # a limiter that silently undercounts, which is worse than none because it
    # reports itself as working. db 2 (0 = Celery, 1 = property_cache).
    'throttle': {
        'BACKEND': 'django_redis.cache.RedisCache',
        'LOCATION': 'redis://redis:6379/2',
        'TIMEOUT': 120,
        'OPTIONS': {
            'CLIENT_CLASS': 'django_redis.client.DefaultClient',
            # Never let a Redis outage raise into a request: api.throttling
            # fails OPEN by design, and this makes the client cooperate.
            'IGNORE_EXCEPTIONS': True,
        },
    },
}

# Queries per minute per API identity (place#268). Counts QUERIES, not requests:
# a request-rate limiter would throttle the batching our own client guidance asks
# for (2 req/min x 50 = 100 queries/min) while ignoring the wasteful shape
# (20 req/min x 1 = 20). Falsy means unlimited, matching UserAPIProfile.daily_limit.
RECON_QUERY_RATE = int(os.environ.get('RECON_QUERY_RATE') or 600)

# Workbench project API from another origin (place#314): the exact origins allowed CORS on the
# token path (comma-separated), token requests per minute per user, and the POST/PUT body cap in
# bytes. Falsy rate = unlimited. See workbench/access.py.
WORKBENCH_CORS_ORIGINS = [o.strip() for o in os.environ.get('WORKBENCH_CORS_ORIGINS', 'https://pelagios.org,https://plato.pelagios.org').split(',') if o.strip()]
WORKBENCH_TOKEN_RATE = int(os.environ.get('WORKBENCH_TOKEN_RATE') or 120)
WORKBENCH_BODY_MAX_BYTES = int(os.environ.get('WORKBENCH_BODY_MAX_BYTES') or 2 * 1024 * 1024)

SITEMAP_CACHE = 'sitemap_cache'

# Allow inventory pushes from Pitt VM with large h3 cell lists.
DATA_UPLOAD_MAX_MEMORY_SIZE = 50 * 1024 * 1024   # 50 MB

## GIS Libraries
# The GDAL path moves with the base image (bullseye: /usr/lib/libgdal.so.28;
# bookworm: /usr/lib/x86_64-linux-gnu/libgdal.so.32 — the directory changes,
# not just the soname) and again on a developer's own machine, so both paths
# are overridable: environment first, then local_settings.py, then the path in
# the current image. Set either to an empty string to let Django find the
# library itself. Defined ONCE, deliberately: this used to be assigned twice
# in this file, and only the second assignment took effect.
GDAL_LIBRARY_PATH = os.environ.get(
    'GDAL_LIBRARY_PATH',
    globals().get('GDAL_LIBRARY_PATH', '/usr/lib/x86_64-linux-gnu/libgdal.so.32'))
GEOS_LIBRARY_PATH = os.environ.get(
    'GEOS_LIBRARY_PATH',
    globals().get('GEOS_LIBRARY_PATH', '/usr/lib/x86_64-linux-gnu/libgeos_c.so.1'))

SPECTACULAR_SETTINGS = {
    'TITLE': 'WHG API',
    'DESCRIPTION': (
        "The World Historical Gazetteer (WHG) API provides programmatic access to place data, "
        "supporting discovery, reconciliation, and integration of historical geographic information. "
        "It implements both general REST endpoints for querying WHG resources and a full "
        "[Reconciliation Service API v0.2](https://www.w3.org/community/reports/reconciliation/CG-FINAL-specs-0.2-20230410/) "
        "for linking external datasets against WHG identifiers.\n\n"
        "Main features include:\n"
        "- **Place & Period Search & Retrieval**: access detailed information about places or periods, their names, "
        "types, geometries, temporal coverage, and datasets of origin.\n"
        "- **Reconciliation API**: resolve place and period names to WHG or [PeriodO](https://perio.do/) identifiers, with canonical labels and metadata.\n"
        "- **Extension Service**: enrich external records with WHG or PeriodO properties (e.g. country codes, "
        "feature classes, geometries, and temporal ranges).\n\n"
        "Most endpoints require a valid API token for authentication, which can be submitted either "
        "as a URL query parameter or in an Authorization header. "
        "See the [documentation](https://docs.whgazetteer.org/content/technical/apis.html#api-tokens) for details."
    ),
    'TAGS': [
        {"name": "Schema", "description": "API schema and documentation"},
        {"name": "Entity API", "description": "Query (_in some cases modify_) **Places**, **Periods**, **Datasets**, **Collections**, or **Areas**"},
        {"name": "Reconciliation API", "description": "for **Places** and **Periods** ([Reconciliation Service API v0.2](https://www.w3.org/community/reports/reconciliation/CG-FINAL-specs-0.2-20230410/))"},
    ],
    'VERSION': '1.0.0',
    'SWAGGER_UI_SETTINGS': {
        'deepLinking': True,
        'persistAuthorization': True,
    },
    "SWAGGER_UI_FAVICON_HREF": "/static/images/favicon.ico",
    'SORT_OPERATION_PARAMETERS': False,
    'PREPROCESSING_HOOKS': [
        'drf_spectacular.hooks.preprocess_exclude_path_format',
    ],
    # Only the API-token scheme is documented (api/schema_extensions.py); it gives Swagger UI its
    # Authorize button. An empty list here hid every scheme (place#89). SessionAuthentication is
    # left out on purpose: the browser sends the session cookie by itself, and the Swagger page
    # supplies the CSRF header for it (api/templates/swagger_ui.html).
    'AUTHENTICATION_WHITELIST': ['api.authentication.TokenQueryOrBearerAuthentication'],
}

PLAUSIBLE_BASE_URL="https://analytics.whgazetteer.org"  # TODO: Change this to network IP once co-located within K8s
PLAUSIBLE_SITE="whgazetteer.org"
# PLAUSIBLE_API_KEY is in local_settings

# Settings for DataCite API (DOI registration)
DOI_USER_ID = os.environ.get("DOI_USER_ID")
DOI_PASSWORD = os.environ.get("DOI_PASSWORD")
DOI_PREFIX = os.environ.get("DOI_PREFIX")
DOI_API_URL = f"https://api{'' if os.environ.get('ENV_CONTEXT') == 'whgazetteer-org' else '.test'}.datacite.org/dois"
DOI_ENCODED_CREDENTIALS = base64.b64encode(f"{DOI_USER_ID}:{DOI_PASSWORD}".encode('utf-8')).decode('utf-8')

# WHG's own curation/aggregation licence. Asserted ALONGSIDE each source's
# rights (never instead of them) — source licences live on the licensing.License
# model. Defined here so the overlay is a single source of truth.
# CC BY 4.0 since 2026-09-30 (SG), previously CC BY-NC 4.0: WHG has nothing it could
# realistically commercialise, and an NC layer over contributions granted under
# CC BY 4.0 conflicted with that licence's §2(a)(5)(B).
WHG_OVERLAY_LICENSE = {
    "spdx_id": "CC-BY-4.0",
    "label": "Creative Commons Attribution 4.0 International",
    "url": "https://creativecommons.org/licenses/by/4.0/",
}

# Page-specific settings
DATASETS_PLACES_LIMIT = 100000

# Remote Dataset Configurations
REMOTE_DATASET_CONFIGS = [
    {  # 2024: 37k+ places
        'dataset_name': 'Pleiades',
        'namespace': 'pleiades',
        'api_item': 'https://pleiades.stoa.org/places/<id>/json',
        'citation': 'Pleiades: A community-built gazetteer and graph of ancient places. Copyright © Institute for the Study of the Ancient World. Sharing and remixing permitted under terms of the Creative Commons Attribution 3.0 License (cc-by). https://pleiades.stoa.org/',
        'files': [
            {
                'url': 'https://atlantides.org/downloads/pleiades/json/pleiades-places-latest.json.gz',
                'file_type': 'json',
                'item_path': '@graph.item',
            }
        ],
    },
    {  # 2024: 12m+ places
        'dataset_name': 'GeoNames',
        'namespace': 'gn',
        'api_item': 'http://api.geonames.org/getJSON?formatted=true&geonameId=<id>&username=<username>&style=full',
        'citation': 'GeoNames geographical database. https://www.geonames.org/',
        'files': [
            {
                'url': 'https://download.geonames.org/export/dump/allCountries.zip',
                'fieldnames': [
                    'geonameid', 'name', 'asciiname', 'alternatenames', 'latitude', 'longitude', 'feature_class',
                    'feature_code', 'country_code', 'cc2', 'admin1_code', 'admin2_code', 'admin3_code', 'admin4_code',
                    'population', 'elevation', 'dem', 'timezone', 'modification_date',
                ],
                'file_name': 'allCountries.txt',
                'file_type': 'csv',
                'delimiter': '\t',
            },
            {
                'url': 'https://download.geonames.org/export/dump/alternateNamesV2.zip',
                'fieldnames': [
                    'alternateNameId', 'geonameid', 'isolanguage', 'alternate_name', 'isPreferredName',
                    'isShortName', 'isColloquial', 'isHistoric', 'from', 'to',
                ],
                'file_name': 'alternateNamesV2.txt',  # Zip file also includes iso-languagecodes.txt
                'file_type': 'csv',
                'delimiter': '\t',
            },
        ],
    },
    {  # 2024: 3m+ places
        'dataset_name': 'TGN',
        'namespace': 'tgn',
        'api_item': 'https://vocab.getty.edu/tgn/<id>.jsonld',
        'citation': 'Contains information from the Getty Thesaurus of Geographic Names® (TGN), J. Paul Getty Trust, which is made available under CC0. https://www.getty.edu/research/vocabularies/tgn',
        'files': [
            {
                # RETIRED by Getty in December 2026 (place#398): this address now returns 404.
                'url': 'http://tgndownloads.getty.edu/VocabData/full.zip',
                'file_name': 'TGNOut_Full.nt',
                'file_type': 'nt',
                'filter': [  # Filter to only include records with these predicates (examples of each given below)
                    '<http://vocab.getty.edu/ontology#parentString>',
                    # <http://vocab.getty.edu/tgn/7011179> <http://vocab.getty.edu/ontology#parentString> "Siena, Tuscany, Italy, Europe, World"
                    '<http://vocab.getty.edu/ontology#prefLabelGVP>',
                    # '<http://vocab.getty.edu/tgn/7011179> <http://vocab.getty.edu/ontology#prefLabelGVP> <http://vocab.getty.edu/tgn/term/47413-en>
                    '<http://www.w3.org/2008/05/skos-xl#prefLabel>',
                    # <http://vocab.getty.edu/tgn/7011179> <http://www.w3.org/2008/05/skos-xl#prefLabel> <http://vocab.getty.edu/tgn/term/47413-en>
                    '<http://www.w3.org/2008/05/skos-xl#altLabel>',
                    # <http://vocab.getty.edu/tgn/7011179> <http://www.w3.org/2008/05/skos-xl#altLabel> <http://vocab.getty.edu/tgn/term/140808-en>
                    '<http://vocab.getty.edu/ontology#term>',
                    # <http://vocab.getty.edu/tgn/term/47413-en> <http://vocab.getty.edu/ontology#term> "Siena"@en
                    '<http://vocab.getty.edu/ontology#estStart>',
                    # <http://vocab.getty.edu/tgn/term/47413-en> <http://vocab.getty.edu/ontology#estStart> "1200"^^<http://www.w3.org/2001/XMLSchema#gYear>
                    '<http://schema.org/longitude>',
                    # <http://vocab.getty.edu/tgn/7011179-geometry> <http://schema.org/longitude> "11.33"^^<http://www.w3.org/2001/XMLSchema#decimal>
                    '<http://schema.org/latitude>',
                    # <http://vocab.getty.edu/tgn/7011179-geometry> <http://schema.org/latitude> "43.318"^^<http://www.w3.org/2001/XMLSchema#decimal>
                    '<http://vocab.getty.edu/ontology#placeType>',
                    # <http://vocab.getty.edu/tgn/7011179> <http://vocab.getty.edu/ontology#placeType> <http://vocab.getty.edu/aat/300387236>
                ],
            },
        ],
    },
    {  # 2024: 8m+ items classified as places
        'dataset_name': 'Wikidata',
        'namespace': 'wd',
        'api_item': 'https://www.wikidata.org/wiki/Special:EntityData/<id>.json',
        'citation': 'Wikidata is a free and open knowledge base that can be read and edited by both humans and machines. https://www.wikidata.org/',
        'files': [
            {
                'url': 'https://dumps.wikimedia.org/wikidatawiki/entities/latest-all.json.gz',
                'file_type': 'json',
                'item_path': 'entities',
            },
        ],
    },
    {  # 2024: 6m+ nodes tagged as places
        'dataset_name': 'OSM',
        'namespace': 'osm',
        'api_item': 'https://nominatim.openstreetmap.org/details.php?osmtype=R&osmid=<id>&format=json',
        'citation': 'OpenStreetMap is open data, licensed under the Open Data Commons Open Database License (ODbL). https://www.openstreetmap.org/',
        'files': [
            {
                'url': 'https://planet.openstreetmap.org/planet/planet-latest.osm.bz2',
                'file_type': 'xml',
            }
        ],
    },
    {
        'dataset_name': 'LOC',
        'namespace': 'loc',
        'api_item': 'https://www.loc.gov/item/<id>/',
        'citation': 'Library of Congress. https://www.loc.gov/',
        'files': [
            {
                'url': 'http://id.loc.gov/download/authorities/names.madsrdf.jsonld.gz',
                'file_type': 'json',
            }
        ],
    },
    {
        'dataset_name': 'GB1900',
        'namespace': 'GB1900',
        'api_item': '',
        'citation': 'GB1900 Gazetteer: British place names, 1888-1914. https://www.pastplace.org/data/#tabgb1900',
        'files': [
            {
                'url': 'https://www.pastplace.org/downloads/GB1900_gazetteer_abridged_july_2018.zip',
                'file_type': 'csv',
                'delimiter': ',',
            }
        ],
    },
    {  # 24,000 place names
        'dataset_name': 'IndexVillaris',
        'namespace': 'IV1680',
        'api_item': '',
        'citation': 'Index Villaris, 1680',
        'files': [
            {
                'url': 'https://github.com/docuracy/IndexVillaris1680/raw/refs/heads/main/docs/data/IV-GB1900-OSM-WD.lp.json',
                'file_type': 'json',
            }
        ],
    },
]

# Dataset Validation
LPF_SCHEMA_PATH = os.path.join(BASE_DIR, 'validation/static/lpf_v2.0.jsonld')
LPF_CONTEXT_PATH = os.path.join(BASE_DIR, 'validation/static/lpo_v2.0.jsonld')
VALIDATION_ALLOWED_EXTENSIONS = ['.csv', '.tsv', '.xlsx', '.ods', '.jsonld', '.geojson', '.json', '.zip']
VALIDATION_ALLOWED_ENCODINGS = ['ascii', 'us-ascii', 'utf-8']
VALIDATION_SUPPORTED_TYPES = [
    'application/json',
    'application/zip',
    'text/plain',
    'text/csv',
    'text/tab-separated-values',
    'application/vnd.ms-excel',
    'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet',
    'application/vnd.oasis.opendocument.spreadsheet'
]
VALIDATION_CHUNK_ROWS = 500
VALIDATION_BATCH_MEMORY_LIMIT = 1 * 1024 * 1024  # 1 MB
VALIDATION_MAXFIXATTEMPTS = 50  # Maximum number of errors to try to fix on each feature
VALIDATION_MAX_ERRORS = 100  # Stop validation of dataset if this number of unfixed errors is reached (checked only on completion of each batch, so may exceed this number)
VALIDATION_TIMEOUT = 3600  # seconds, after which tasks are revoked and records are removed from redis
VALIDATION_TEST_DELAY = 0  # seconds to pause after each JSON schema validation attempt
VALIDATION_INTEGRITY_RETRIES = 7
