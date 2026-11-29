"""Removing a collection's image or essay file from the edit form (place#84, issue 3).

The builder showed "(change)" only, so a user could replace but never remove the files.
The form now accepts a ``<field>-clear`` checkbox (RemovableFileInput) and the builder
templates render it next to the current file.
"""
import shutil
import tempfile

from django.contrib.auth import get_user_model
from django.core.files.base import ContentFile
from django.test import TestCase, override_settings
from django.urls import reverse

from collection.forms import CollectionModelForm

User = get_user_model()
_MEDIA = tempfile.mkdtemp(prefix='whg_coll_clear_')


@override_settings(MEDIA_ROOT=_MEDIA)
class CollectionClearFilesTests(TestCase):
    @classmethod
    def tearDownClass(cls):
        super().tearDownClass()
        shutil.rmtree(_MEDIA, ignore_errors=True)

    def setUp(self):
        from collection.models import Collection
        self.user = User.objects.create_user(
            username='clr', email='clr@example.org', password='pw',
            given_name='Clr', surname='Test')
        self.coll = Collection.objects.create(
            owner=self.user, title='Has files', collection_class='place', description='D')
        self.coll.file.save('essay.pdf', ContentFile(b'%PDF-1.4 x'), save=False)
        self.coll.image_file.name = 'collections/img.png'  # no pixel work needed
        self.coll.save()

    def post(self, extra):
        data = {'title': 'Has files', 'description': 'D', 'owner': self.user.id,
                'collection_class': 'place', 'keywords': 'a,b'}
        data.update(extra)
        form = CollectionModelForm(data, instance=self.coll, user=self.user, viewer=self.user)
        self.assertTrue(form.is_valid(), form.errors.as_data())
        form.save()
        self.coll.refresh_from_db()

    def test_no_clear_checkbox_keeps_files(self):
        self.post({})
        self.assertTrue(self.coll.file)
        self.assertTrue(self.coll.image_file)

    def test_clear_checkbox_removes_each_file_independently(self):
        self.post({'file-clear': 'on'})
        self.assertFalse(self.coll.file)
        self.assertTrue(self.coll.image_file, 'image must survive clearing only the essay')
        self.post({'image_file-clear': 'on'})
        self.assertFalse(self.coll.image_file)

    def test_widget_renders_bare_input(self):
        html = str(CollectionModelForm(instance=self.coll, user=self.user)['file'])
        self.assertIn('type="file"', html)
        self.assertNotIn('file-clear', html)  # the template owns the checkbox

    def test_builder_pages_offer_the_remove_control(self):
        self.client.force_login(self.user)
        for name in ('collection:place-collection-update',):
            html = self.client.get(reverse(name, args=[self.coll.id])).content.decode()
            self.assertIn('name="file-clear"', html)
            self.assertIn('name="image_file-clear"', html)
