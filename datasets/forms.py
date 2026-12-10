# datasets.forms

from django import forms
from django.conf import settings
from django.core.validators import RegexValidator

# from django.core.exceptions import ValidationError
from datasets.models import Dataset, Hit, DatasetFile
# from datasets.utils import insert_delim, insert_lpf, validator_delim, validate_lpf, sniff_file_type
from main.choices import FORMATS, STATUS_FILE, FEATURE_CLASSES

import codecs, os, tempfile, logging, json
from chardet import detect
from datasets.static.hashes import mimetypes_plus as mthash_plus

logger = logging.getLogger(__name__)

MATCHTYPES = [
    ('closeMatch', 'closeMatch'),
    ('none', 'no match'),
]


class DatasetUploadForm(forms.ModelForm):
    title = forms.CharField(label='Title', required=False, widget=forms.TextInput(attrs={
        'placeholder': '5-100 characters (optional)',
        'size': 45,
        'minlength': 5,
        'maxlength': 100,
        'class': 'form-control',
    }))

    label = forms.CharField(label='Label', required=False, widget=forms.TextInput(attrs={
        'placeholder': '3-20 characters, no spaces (optional)',
        'size': 45,
        'minlength': 3,
        'maxlength': 20,
        'class': 'form-control',
    }))

    description = forms.CharField(label='Description', required=False, widget=forms.Textarea(attrs={
        'rows': 2,
        'cols': 45,
        'minlength': 10,
        'class': 'form-control',
        'placeholder': 'At least 10 characters (optional)',
    }))

    creator = forms.CharField(label='Creator(s)', required=False, widget=forms.TextInput(attrs={
        'placeholder': 'Name(s) of dataset creator(s)',
        'size': 45,
        'class': 'form-control',
    }))

    source = forms.CharField(label='Source(s)', required=False, widget=forms.TextInput(attrs={
        'placeholder': 'Name(s) of sources used',
        'size': 45,
        'class': 'form-control',
    }))

    contributors = forms.CharField(label='Contributors', required=False, widget=forms.TextInput(attrs={
        'placeholder': 'Name(s) of any contributor(s)',
        'size': 45,
        'class': 'form-control',
    }))

    NAMESPACE_REGEX = r'^\w+:$'
    URL_REGEX = r'^(https?:\/\/)(www\.)?[a-zA-Z0-9\-\.]{2,256}\.[a-z]{2,63}(\:[0-9]{1,5})?(\/.*)?$'
    uri_base = forms.CharField(
        label='URI base',
        required=False,
        widget=forms.TextInput(attrs={
            'placeholder': 'Enter a URI base or namespace',
            'size': 45,
            'class': 'form-control',
            'data-bs-title': 'Enter a URI base if applicable, either as a URL or a namespace, e.g., <span class="text-danger">https://example.com/resource/</span> or <span class="text-danger">example:</span>',
            'data-bs-toggle': 'tooltip',
        }),
        validators=[
            RegexValidator(
                regex=f'({URL_REGEX})|({NAMESPACE_REGEX})',
                message='Enter a valid URL or namespace term (e.g., https://example.com/resource/ or example:).',
                code='invalid_url_or_namespace'
            )
        ]
    )

    webpage = forms.URLField(label='Web page', required=False, widget=forms.URLInput(attrs={
        'size': 45,
        'placeholder': 'Project home page',
        'class': 'form-control',
    }))

    pdf = forms.FileField(label='Essay file', required=False, widget=forms.FileInput(attrs={
        'class': 'form-control',
        'accept': '.pdf',
    }))

    file = forms.FileField(label='Data file', widget=forms.FileInput(attrs={
        'class': 'form-control',
        'required': 'required',
        'accept': ','.join(settings.VALIDATION_ALLOWED_EXTENSIONS),
    }))

    # Legacy upload pages post this marker so the licence choice can be REQUIRED
    # there — it replaces the blanket "Accept CC BY 4.0" checkbox, which was itself
    # required, so dropping the gate entirely would weaken the flow. Map your Data
    # contributes without the marker: refusing a whole contribution over a missing
    # licence would be worse than recording none.
    license_required = forms.CharField(required=False, widget=forms.HiddenInput())

    # The contributor's chosen licence, as an SPDX id from the controlled
    # vocabulary (place#158). Carried as a plain string because the whole
    # metadata dict is round-tripped through Redis before the Dataset row
    # exists; resolved to the ``License`` FK in ``validation.create_dataset``.
    # Optional so neither upload route breaks if the picker is unreachable —
    # an unrecorded licence is recoverable, a failed contribution is not.
    license = forms.CharField(required=False, widget=forms.HiddenInput())

    def clean_license(self):
        """Accept only ids that exist in the vocabulary AND are offered to
        contributors. Shared with the collection builder — see
        ``licensing.forms.clean_contributor_license`` for why an unusable id is
        dropped rather than raised."""
        from licensing.forms import clean_contributor_license
        return clean_contributor_license(
            self.cleaned_data.get('license'), context="Dataset upload")

    def clean(self):
        cleaned = super().clean()
        # ``clean_license`` has already blanked anything unusable, so this catches
        # both "nothing chosen" and "chose something we had to reject".
        if cleaned.get('license_required') and not cleaned.get('license'):
            self.add_error('license', 'Please choose a licence for your data.')
        return cleaned

    class Meta:
        model = Dataset
        fields = (
        'title', 'label', 'description', 'creator', 'source', 'contributors', 'uri_base', 'webpage', 'pdf', 'file')


class HitModelForm(forms.ModelForm):
    match = forms.CharField(
        initial='none',
        widget=forms.RadioSelect(choices=MATCHTYPES)
    )

    class Meta:
        model = Hit
        fields = ['id', 'authority', 'authrecord_id',
                  'query_pass', 'score', 'json']
        hidden_fields = ['id', 'authority',
                         'authrecord_id', 'query_pass', 'score', 'json']
        widgets = {
            'id': forms.HiddenInput(),
            'authority': forms.HiddenInput(),
            'authrecord_id': forms.HiddenInput(),
            'json': forms.HiddenInput()
        }

    def __init__(self, *args, **kwargs):
        super(HitModelForm, self).__init__(*args, **kwargs)

        for key in self.fields:
            self.fields[key].required = False


class DatasetFileModelForm(forms.ModelForm):
    class Meta:
        model = DatasetFile
        fields = ('dataset_id', 'file', 'rev', 'format', 'delimiter',
                  'df_status', 'datatype', 'header', 'numrows')

    def __init__(self, *args, **kwargs):
        super(DatasetFileModelForm, self).__init__(*args, **kwargs)
        for field in self.fields.values():
            field.error_messages = {'required': 'The field {fieldname} is required'.format(
                fieldname=field.label)}


ACCESSIONED_PRIVATE_MESSAGE = (
    'This dataset has places accessioned to the WHG index, so it cannot be made private. '
    'Contact the WHG editorial team to have it de-accessioned first.')


def refuse_private_if_accessioned(instance, public):
    """place#322: an accessioned dataset may not go public -> private. Its places live in the
    shared ``whg`` index and their names are merged into other datasets' parent records,
    which a visibility flag cannot withdraw; de-accessioning is a deliberate editorial step."""
    if instance.pk and instance.public and not public and instance.has_accessioned_places:
        raise forms.ValidationError(ACCESSIONED_PRIVATE_MESSAGE)
    return public


class DatasetAdminForm(forms.ModelForm):
    class Meta:
        model = Dataset
        fields = '__all__'

    def clean_public(self):
        return refuse_private_if_accessioned(self.instance, self.cleaned_data.get('public'))


class DatasetDetailModelForm(forms.ModelForm):
    class Meta:
        model = Dataset
        # file fields = ('file','rev','uri_base','format','dataset_id','delimiter',
        #   'status','accepted_date','header','numrows')
        fields = ('owner', 'creator', 'contributors', 'source', 'id', 'label', 'title', 'uri_base', 'description',
                  'citation', 'datatype', 'numlinked', 'webpage', 'web_item', 'featured', 'image_file', 'public', 'pdf')
        widgets = {
            'description': forms.Textarea(attrs={
                'rows': 2, 'cols': 55, 'class': 'textarea', 'placeholder': 'Brief description'}),
            'citation': forms.Textarea(attrs={
                'rows': 2, 'cols': 55, 'class': 'textarea'}),
            'creator': forms.TextInput(attrs={'size': 50}),
            'source': forms.TextInput(attrs={'size': 50}),
            'contributors': forms.TextInput(attrs={'size': 50}),
            'webpage': forms.TextInput(attrs={'size': 20}),
            'web_item': forms.TextInput(attrs={
                'size': 50,
                'placeholder': 'https://example.org/place/<id>'}),
            'uri_base': forms.TextInput(attrs={'size': 50}),
            'featured': forms.TextInput(attrs={'size': 4}),
            'pdf': forms.FileInput(attrs={'class': 'fileinput'}),
        }

    def clean_label(self):
        label = self.cleaned_data['label']
        if ' ' in label:
            raise forms.ValidationError('label cannot contain any space')
        return label

    def clean_public(self):
        public = refuse_private_if_accessioned(self.instance, self.cleaned_data.get('public'))
        # place#334 / #344: a dataset in the v4 lifecycle goes public only through lifecycle.publish
        # (after the mandatory review); this form is the v3 route and must not bypass it.
        state = getattr(self.instance, 'lifecycle_state', None)
        if self.instance.pk and public and not self.instance.public and state not in (None, '', 'published'):
            raise forms.ValidationError(
                'This dataset is in the review process. It is published from its status page once '
                'a reviewer has accepted it.')
        return public

    file = forms.FileField(required=False)

    # uri_base = forms.URLField(
    #     widget=forms.URLInput(
    #         attrs={'placeholder': 'Leave blank unless changed', 'size': 40}
    #     ),
    #     required=False
    # )

    NAMESPACE_REGEX = r'^\w+:$'
    URL_REGEX = r'^(https?:\/\/)(www\.)?[a-zA-Z0-9\-\.]{2,256}\.[a-z]{2,63}(\:[0-9]{1,5})?(\/.*)?$'
    uri_base = forms.CharField(
        label='URI base',
        required=False,
        widget=forms.TextInput(attrs={
            'placeholder': 'Enter a URI base or namespace',
            'size': 45,
            'class': 'form-control',
            'data-bs-title': 'Enter a URI base if applicable, either as a URL or a namespace, e.g., <span class="text-danger">https://example.com/resource/</span> or <span class="text-danger">example:</span>',
            'data-bs-toggle': 'tooltip',
        }),
        validators=[
            RegexValidator(
                regex=f'({URL_REGEX})|({NAMESPACE_REGEX})',
                message='Enter a valid URL or namespace term (e.g., https://example.com/resource/ or example:).',
                code='invalid_url_or_namespace'
            )
        ]
    )

    format = forms.ChoiceField(choices=FORMATS, initial="delimited")

    def __init__(self, *args, **kwargs):
        # ``user``: who is submitting. place#344: ``public`` is an editorial decision (the page only
        # offers the control to editors) and ``owner`` / ``featured`` are staff-only, but the form used
        # to accept all three from any editor of the dataset. Disabled fields ignore posted values.
        # No user given = locked (the safe default).
        user = kwargs.pop('user', None)
        from datasets.lifecycle import is_editor as lifecycle_is_editor
        super(DatasetDetailModelForm, self).__init__(*args, **kwargs)
        if not (user is not None and lifecycle_is_editor(user)):
            self.fields['public'].disabled = True
        if not (user is not None and (user.is_staff or user.is_superuser)):
            for name in ('owner', 'featured'):
                self.fields[name].disabled = True
        for field in self.fields.values():
            field.error_messages = {'required': 'The field {fieldname} is required'.format(
                fieldname=field.label)}


class DatasetCreateEmptyModelForm(forms.ModelForm):
    class Meta:
        model = Dataset
        # Not 'owner', 'public' or 'featured': anyone signed in can post this
        # form, so they are never read from it.
        fields = ('id', 'title', 'label', 'datatype', 'description', 'uri_base',
                  'creator', 'contributors', 'source', 'webpage', 'image_file', 'ds_status')

        widgets = {
            'description': forms.Textarea(attrs={
                'rows': 2, 'cols': 45, 'class': 'textarea', 'placeholder': 'Brief description'}),
            'uri_base': forms.TextInput(attrs={
                'placeholder': 'Leave blank unless record IDs are URIs', 'size': 45}),
            'title': forms.TextInput(attrs={'size': 45}),
            'label': forms.TextInput(attrs={'placeholder': '20 char max; no spaces', 'size': 22}),
            'creator': forms.TextInput(attrs={'size': 45}),
            'source': forms.TextInput(attrs={'size': 45}),
            'webpage': forms.URLInput(attrs={'size': 45, 'placeholder': 'Project home page, if any'})
        }

    def clean_label(self):
        label = self.cleaned_data['label']
        if ' ' in label:
            raise forms.ValidationError('Label cannot contain any spaces; replace with underscores (_)')
        return label

    def __init__(self, *args, **kwargs):
        super(DatasetCreateEmptyModelForm, self).__init__(*args, **kwargs)
        for field in self.fields.values():
            field.error_messages = {'required': 'The field {fieldname} is required'.format(
                fieldname=field.label)}


class SensitivityDeclarationForm(forms.ModelForm):
    """The two sensitivity questions of place#334 §4e, answered by the owner before review.
    Both must be answered; a "yes" needs a word on what is sensitive, because that is what
    the editor reads when deciding on an embargo."""

    class Meta:
        model = Dataset
        fields = ('sensitivity_indigenous', 'sensitivity_restricted', 'sensitivity_note')
        widgets = {
            'sensitivity_indigenous': forms.RadioSelect,
            'sensitivity_restricted': forms.RadioSelect,
            'sensitivity_note': forms.Textarea(attrs={'rows': 2, 'cols': 55}),
        }

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        for name in ('sensitivity_indigenous', 'sensitivity_restricted'):
            self.fields[name].required = True
            self.fields[name].choices = [c for c in self.fields[name].choices if c[0]]

    def clean(self):
        data = super().clean()
        said_yes = 'yes' in (data.get('sensitivity_indigenous'), data.get('sensitivity_restricted'))
        if said_yes and not (data.get('sensitivity_note') or '').strip():
            self.add_error('sensitivity_note', 'Say briefly what is sensitive, so the editor '
                                               'can decide whether to hold it back.')
        return data
