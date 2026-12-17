import os
from pathlib import Path

from django.conf import settings
from django.conf.urls.static import static
from django.contrib import admin

from grace.admin_site import grace_admin_site
from django.contrib.sitemaps import views as sitemapviews
from django.core.cache import caches
from django.http import HttpResponseForbidden
from django.urls import path, re_path, include
from django.views.decorators.cache import cache_page
from django.views.generic.base import TemplateView, RedirectView
# For CDNfallbacks
from django.views.static import serve

import resources.views

from accounts import orcid
from accounts.views import profile_edit
from datasets.protected_media import protected_media
from datasets.views import PublicListsView  # , DataListsView
from licensing import views as licensing_views
from main import views
from validation import views as validation_views
from resources.views import TeachingPortalView
from sitemap.views import StaticViewSitemap, ToponymSitemap
from utils import mapdata
from utils.tasks import downloader

sitemap_cache = caches['sitemap_cache']
sitemaps = {
    'static': StaticViewSitemap,
    'toponyms': ToponymSitemap,
}

handler404 = 'main.views.custom_404'
handler500 = 'main.views.server_error_view'


def serve_cdnfallbacks(request, path):
    host = request.headers.get('Host', '')
    print(host)
    referer = request.META.get('HTTP_REFERER')
    if 'whgazetteer.org' in host or 'localhost' in host:
        return serve(request, path, document_root=Path(settings.BASE_DIR) / 'CDNfallbacks')
    else:
        return HttpResponseForbidden(f"Access forbidden: {referer}")


def trigger_error(request):
    """Raise a test error so the GlitchTip/Zulip alert path can be exercised.

    Staff only, and a plain 404 for everyone else: this route used to be open to any
    visitor, who could fire alerts at will, and it printed the DSN to the container log.
    The DSN is no longer logged.
    """
    from django.http import Http404
    user = getattr(request, "user", None)
    if not (user is not None and user.is_authenticated and user.is_staff):
        raise Http404()
    import sentry_sdk
    print(f"Sentry client active: {sentry_sdk.get_client().is_active()}")
    raise ValueError("Test error for Zulip alerts")


urlpatterns = [
                  path('glitchtip-debug/', trigger_error),

                  # place#120: documentation lives at docs.whgazetteer.org/content/...
                  # Requests that drop the `docs.` subdomain (e.g. whgazetteer.org/content/
                  # v4/architecture/database.html) 404'd; redirect them to the docs site.
                  path('content/<path:subpath>',
                       RedirectView.as_view(url='https://docs.whgazetteer.org/content/%(subpath)s',
                                            permanent=False, query_string=True)),

                  # home page
                  path('', views.Home30a.as_view(), name="home"),

                  # public "suggest a source" door -> grace:suggest (kept as a
                  # stable alias; the nav and older links still use this name)
                  path('contribute/', views.submit_dataset, name="submit-dataset"),

                  # apps
                  path('areas/', include('areas.urls')),
                  path('collections/', include('collection.urls')),
                  path('datasets/', include('datasets.urls')),
                  path('elastic/', include('elastic.urls')),
                  # GRACE's own admin, showing only its models with its own
                  # landing page. The stock /admin/ still has them too.
                  path('grace/admin/', grace_admin_site.urls),
                  path('grace/', include('grace.urls')),
                  path('main/', include('main.urls')),  # utility urls/views
                  path('phonetics/', include('phonetics.urls')),
                  path('places/', include('places.urls')),
                  path('resources/', include('resources.urls')),
                  path('search/', include('search.urls')),
                  path('atlas/', include('search.urls_atlas')),
                  path('types/', include('placetypes.urls')),
                  path(
                      "sitemap.xml",
                      cache_page(3600, cache='sitemap_cache')(sitemapviews.index),
                      {"sitemaps": sitemaps},
                      name="django.contrib.sitemaps.views.index",
                  ),
                  path(
                      "sitemap-<section>.xml",
                      cache_page(3600, cache='sitemap_cache')(sitemapviews.sitemap),
                      {"sitemaps": sitemaps},
                      name="django.contrib.sitemaps.views.sitemap",
                  ),
                  path('whgmail/', include('whgmail.urls')),

                  path('teaching/', TeachingPortalView.as_view(), name="teaching"),
                  path("api/teaching/", resources.views.teaching_json, name="teaching_json"),

                  path('public_data/', PublicListsView.as_view(), name='public-lists'),

                  # orcid authentication, profile and settings
                  path('orcid-callback/', orcid.orcid_callback, name='orcid-callback'),
                  path('profile/', profile_edit, name="profile-edit"),

                  path('dashboard/', views.dashboard_redirect, name="dashboard"),  # redirect to user or admin
                  path('dashboard_user/', views.dashboard_user_view, name="dashboard-user"),
                  path('dashboard_admin/', views.dashboard_admin_view, name="dashboard-admin"),
                  path('dashboard_admin/analytics/', views.plausible_analyser_view, name="plausible-analyser"),

                  # static content
                  path('about/', TemplateView.as_view(template_name="main/about.html"), name="about"),
                  path('logos/', TemplateView.as_view(template_name="main/logos.html"), name="logos"),
                  path('principles/', views.principles_view, name="principles"),
                  # Retired v1/v2 "About" siblings: permanent redirects to what replaced them.
                  path('licensing/', RedirectView.as_view(pattern_name='licenses', permanent=True)),
                  path('licences/', RedirectView.as_view(pattern_name='licenses', permanent=True)),
                  path('credits/', RedirectView.as_view(pattern_name='credits', permanent=True)),
                  path('system/', RedirectView.as_view(pattern_name='about', permanent=True)),

                  # Unlisted working draft of the declared-use questionnaire (place#158 C7).
                  # Deliberately not linked from anywhere and marked noindex: it is a
                  # prototype of a form WHG does not operate, shared by URL for comment.
                  path('prototypes/use-declaration/',
                       TemplateView.as_view(template_name="main/use_declaration_prototype.html"),
                       name="use-declaration-prototype"),
                  path('development/', views.beta_status_view, name="beta_status"),
                  # path('contributing/', TemplateView.as_view(template_name="main/../_local/_older/contributing.html"), name="contributing"),

                  path('people_overview/', TemplateView.as_view(template_name="main/people_overview.html"),
                       name="credits"),
                  # path('system/', TemplateView.as_view(template_name="main/../_local/_older/system.html"), name="system"),

                  path('publications/', TemplateView.as_view(template_name="main/publications.html"),
                       name="publications"),

                  path('downloads/', TemplateView.as_view(template_name="main/downloads.html"), name="downloads"),

                  # more static content - 2024-01
                  path('workbench/', TemplateView.as_view(template_name="main/workbench_3col.html"), name="workbench"),

                  # Collaborative Workbench — unified "New…" doc-type picker (BETA-gated; place#111/#112).
                  # Separate from the public legacy /workbench/ page above (rewriting that is the P4 step).
                  path('workbench/new/', views.workbench_home, name="workbench-new"),
                  path('workbench/published/', views.workbench_published, name="workbench-published"),
                  path('workbench/place-collection/', views.wb_place_collection_view, name="wb-place-collection"),
                  path('workbench/itinerary/', views.wb_itinerary_view, name="wb-itinerary"),
                  path('workbench/gazetteer-group/', views.wb_gazetteer_group_view, name="wb-gazetteer-group"),
                  path('workbench/record/', views.wb_place_record_view, name="wb-place-record"),
                  path('workbench/dataset/', views.wb_dataset_view, name="wb-dataset"),
                  path('workbench/suggestions/', views.suggestions_review, name="suggestions-review"),
                  path('beta/snag/', views.beta_snag, name="beta-snag"),
                  path('beta/snag/image/<int:pk>/', views.beta_snag_image, name="beta-snag-image"),
                  path('beta/suggestion/', views.beta_suggestion, name="beta-suggestion"),

                  # Gazetteer Workbench — Reconciliation UI (STAFF-ONLY, unpublished preview; see place#111/#112)
                  path('reconciliation/', views.reconciliation_view, name="reconciliation"),
                  # Collaborative Workbench API (place#112): projects/teams/share, co-located under the tool's path
                  path('reconciliation/', include('workbench.urls')),

                  # yet more static content - 2024-02
                  path('main_regions/', TemplateView.as_view(template_name="main/regions.html"), name="main-regions"),
                  path('journeys_routes/', TemplateView.as_view(template_name="main/journeys_routes.html"),
                       name="journeys-routes"),

                  # path('modal_home/', views.home_modal, name="modal-home"),

                  path('announcement/create/', views.AnnouncementCreateView.as_view(), name='announcement-create'),
                  path('announcement_delete/<int:pk>/', views.AnnouncementDeleteView.as_view(),
                       name='announcement-delete'),
                  path('announcement/update/<int:pk>/', views.AnnouncementUpdateView.as_view(),
                       name='announcement-update'),
                  path('announcements/', views.AnnouncementListView.as_view(), name='announcements-list'),

                  path('mapdata/<str:category>/<int:id>/', mapdata.mapdata, name="mapdata"),
                  path('mapdata/<str:category>/<int:id>/carousel/', mapdata.mapdata, {'carousel': True},
                       name="mapdata_carousel"),

                  path('comment/', views.handle_comment, name='comment-handle'),
                  # path('contact/', views.contact_view, name='contact'),
                  path('contact_modal/', views.contact_modal_view, name='contact-modal'),
                  path('license/', views.license_view, name='license'),
                  path('licenses/', licensing_views.licenses_view, name='licenses'),
                  path('licenses/data.json', licensing_views.licenses_json, name='licenses-json'),
                  path('licenses/software/', licensing_views.software_licenses_view, name='software-licenses'),
                  path('licenses/software/data.json', licensing_views.software_licenses_json, name='software-licenses-json'),
                  path('terms_of_use/', views.terms_of_use_view, name='terms_of_use'),
                  path('privacy_policy/', views.privacy_policy_view, name='privacy_policy'),
                  # Email invitations (place#155) — share a page / invite someone to register.
                  path('invite/', views.invite_modal_view, name='invite-modal'),
                  path('invite/unsubscribe/<str:token>/', views.invite_unsubscribe_view,
                       name='invite-unsubscribe'),
                  path('success/', views.contactSuccessView, name='success'),
                  path('status/', views.statusView, name='status'),
                  path('create_link/', views.create_link, name="create-link"),

                  # backend stuff
                  path("", include("api.urls_root")),  # reconcile/suggest API
                  path('api/', include('api.urls')),
                  path('accounts/', include('accounts.urls')),
                  path('admin/', admin.site.urls),
                  path('health', views.health_check, name='health_check'),
                  # for celery tasks
                  # initiate downloads of augmented datasets via celery task (called from ajax)
                  path('dlcelery/', downloader, name='dl_celery'),
                  path('task_progress/<str:taskid>/', views.get_task_progress, name='task-progress'),

                  # path('trigger500/', views.trigger_500_error, name='trigger-500-error'),

                  # Dataset Validation
                  path('validation/', include('validation.urls')),

                  # Validation schemas at the `$id` they declare (place#226). Both schemas name
                  # themselves under /schema/ and lpf_v2.0 $refs csl-citation.json by that URL, so the
                  # prefix has to resolve in production and not only under DEBUG — otherwise a third
                  # party validating a WHG-exported LPF gets an unresolvable ref rather than an answer.
                  path('schema/<str:name>', validation_views.schema_document, name="schema-document"),

                  # place#310: uploaded dataset files and exports, served only to those allowed to see
                  # them (nginx sends these two prefixes here; the rest of /media/ stays public).
                  re_path(r'^media/(?P<path>(?:user_[^/]+|downloads)/.+)$', protected_media,
                          name="protected-media"),

                  # Serve the CDNfallbacks folder with host check
                  re_path(r'^CDNfallbacks/(?P<path>.*)$', serve_cdnfallbacks),

              ] + static(settings.MEDIA_URL, document_root=settings.MEDIA_ROOT)

# if settings.DEBUG:
#     import debug_toolbar
#     urlpatterns += [
#         path('__debug__/', include(debug_toolbar.urls)),
#     ]
#     urlpatterns += static(settings.MEDIA_URL, document_root=settings.MEDIA_ROOT)


if settings.DEBUG:
    urlpatterns += static(settings.STATIC_URL, document_root=settings.STATIC_ROOT)
    urlpatterns += static(settings.MEDIA_URL, document_root=settings.MEDIA_ROOT)
