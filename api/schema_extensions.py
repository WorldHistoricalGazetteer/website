# api/schema_extensions.py

from drf_spectacular.extensions import OpenApiAuthenticationExtension

from api.authentication import TokenQueryOrBearerAuthentication


class TokenQueryOrBearerAuthenticationScheme(OpenApiAuthenticationExtension):
    """One authentication class, two OpenAPI security schemes (place#89).

    ``TokenQueryOrBearerAuthentication`` accepts the same API token either as an
    ``Authorization: Bearer`` header or as a ``?token=`` query parameter. drf-spectacular's
    contract for that (drf_spectacular/extensions.py, 0.28): ``name`` is a LIST of scheme names
    and ``get_security_definition`` returns a LIST of scheme objects in the same order. It used to
    return one dict keyed by two names, which drf-spectacular registered as a single malformed
    scheme under ``name``.

    The default ``get_security_requirement`` for a list of names is ``{a: [], b: []}``, which in
    OpenAPI means BOTH are required (AND). Either one is enough here, so the requirement is a list
    of single-scheme dicts (OR).

    The scheme only reaches the schema because ``SPECTACULAR_SETTINGS['AUTHENTICATION_WHITELIST']``
    names this authentication class (an empty whitelist hid every scheme).
    """
    target_class = f'{TokenQueryOrBearerAuthentication.__module__}.TokenQueryOrBearerAuthentication'
    name = ['BearerAuth', 'ApiKeyAuth']

    def get_security_requirement(self, auto_schema):
        return [{scheme: []} for scheme in self.name]

    def get_security_definition(self, auto_schema):
        return [
            {
                'type': 'http',
                'scheme': 'bearer',
                'bearerFormat': 'Token',
                'description': 'Your WHG API token, sent as the header `Authorization: Bearer <token>`.',
            },
            {
                'type': 'apiKey',
                'in': 'query',
                'name': 'token',
                'description': 'Your WHG API token, sent as the `?token=` query parameter.',
            },
        ]
