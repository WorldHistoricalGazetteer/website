"""Removing a collection GROUP's essay file from its edit form (place#84, issue 3 follow-up).

The group form had the same gap the collection builders had (collection/tests_clear_files.py):
"(change)" only, so an uploaded file could be replaced but never removed. The group form now uses
RemovableFileInput and collection_group_create.html renders a ``file-clear`` checkbox next to the
current file. Only the database reference is cleared; the stored file stays on disk (deliberate).
"""
import os
import shutil
import tempfile

from django.contrib.auth import get_user_model
from django.core.files.base import ContentFile
from django.test import TestCase, override_settings
from django.urls import reverse

from collection.forms import CollectionGroupModelForm, RemovableFileInput

User = get_user_model()
_MEDIA = tempfile.mkdtemp(prefix='whg_group_clear_')


@override_settings(MEDIA_ROOT=_MEDIA)
class CollectionGroupClearFileTests(TestCase):
    @classmethod
    def tearDownClass(cls):
        super().tearDownClass()
        shutil.rmtree(_MEDIA, ignore_errors=True)

    def setUp(self):
        from collection.models import CollectionGroup
        self.user = User.objects.create_user(
            username='grpclr', email='grpclr@example.org', password='pw',
            given_name='Grp', surname='Clear')
        self.group = CollectionGroup.objects.create(
            owner=self.user, title='Has essay', description='D', keywords=['a', 'b'],
            type='class')
        self.group.file.save('essay.pdf', ContentFile(b'%PDF-1.4 x'), save=True)
        self.stored_path = self.group.file.path
        self.assertTrue(os.path.exists(self.stored_path))

    def data(self, **extra):
        d = {'title': 'Has essay', 'owner': self.user.id, 'description': 'D',
             'keywords': 'a,b', 'type': 'class',
             'start_date_year': '2026', 'start_date_month': '1', 'start_date_day': '1',
             'due_date_year': '2026', 'due_date_month': '12', 'due_date_day': '31'}
        d.update(extra)
        return d

    def save_form(self, **extra):
        form = CollectionGroupModelForm(self.data(**extra), instance=self.group)
        self.assertTrue(form.is_valid(), form.errors.as_data())
        form.save()
        self.group.refresh_from_db()

    def test_widget_is_the_removable_one(self):
        self.assertIsInstance(CollectionGroupModelForm().fields['file'].widget, RemovableFileInput)

    def test_no_clear_checkbox_keeps_the_file(self):
        self.save_form()
        self.assertTrue(self.group.file)

    def test_clear_checkbox_removes_the_reference_but_not_the_stored_file(self):
        self.save_form()                      # positive control: same form, file kept
        self.assertTrue(self.group.file)
        self.save_form(**{'file-clear': 'on'})
        self.assertFalse(self.group.file)
        self.assertTrue(os.path.exists(self.stored_path), 'file on disk must not be deleted')

    def test_update_page_offers_remove_and_the_view_honours_it(self):
        self.client.force_login(self.user)
        url = reverse('collection:collection-group-update', kwargs={'id': self.group.id})
        html = self.client.get(url).content.decode()
        self.assertIn('essay', html)          # the current-file branch rendered...
        self.assertIn('name="file-clear"', html)  # ...with its remove control

        r = self.client.post(url, self.data())
        self.assertEqual(r.status_code, 302)
        self.group.refresh_from_db()
        self.assertTrue(self.group.file)      # a plain save keeps it

        r = self.client.post(url, self.data(**{'file-clear': 'on'}))
        self.assertEqual(r.status_code, 302)
        self.group.refresh_from_db()
        self.assertFalse(self.group.file)
        self.assertTrue(os.path.exists(self.stored_path))

        # With no file there is nothing to remove, so no checkbox (the same page, still loads).
        html = self.client.get(url).content.decode()
        self.assertIn('id="file_chooser_update"', html)
        self.assertNotIn('name="file-clear"', html)
