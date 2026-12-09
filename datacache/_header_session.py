"""HTTP redirect policy for transfers with caller-supplied headers."""

from urllib.parse import urlsplit

from requests import Session

from .common import USER_AGENT


def _origin(url):
    parts = urlsplit(url)
    port = parts.port
    if port is None:
        port = 443 if parts.scheme == "https" else 80
    return parts.scheme, parts.hostname, port


class HeaderSession(Session):
    """Limit caller-supplied headers to redirects within the same origin."""

    def __init__(self, header_names):
        super().__init__()
        self._caller_headers = tuple(header_names)

    def rebuild_auth(self, prepared_request, response):
        if _origin(prepared_request.url) != _origin(response.request.url):
            for name in self._caller_headers:
                prepared_request.headers.pop(name, None)
            prepared_request.headers.setdefault("User-Agent", USER_AGENT)
        super().rebuild_auth(prepared_request, response)
