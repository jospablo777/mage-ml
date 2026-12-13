import json
from json.decoder import JSONDecodeError

from tornado.web import RequestHandler

from mage_ai.api.errors import ApiError
from mage_ai.api.utils import authenticate_client_and_token, parse_cookie_header
from mage_ai.authentication.oauth2 import decode_token
from mage_ai.orchestration.db.models.oauth import Oauth2Application
from mage_ai.server.api.constants import (
    COOKIE_OAUTH_TOKEN,
    HEADER_API_KEY,
    HEADER_OAUTH_TOKEN,
    URL_PARAMETER_API_KEY,
)
from mage_ai.server.origin import SAFE_METHODS, origin_allowed, refusal_message
from mage_ai.settings import OAUTH2_APPLICATION_CLIENT_ID, REQUIRE_USER_AUTHENTICATION
from mage_ai.shared.requests import get_bearer_auth_token_from_headers


def user_from_cookie(cookie_header: str):
    """
    The signed-in user of a request's oauth_token cookie, which the frontend sets on
    sign-in and the browser sends with every request, WebSocket handshakes included; None
    without a valid one.
    """
    cookies = parse_cookie_header(cookie_header or '')
    if COOKIE_OAUTH_TOKEN not in cookies:
        return None
    try:
        token = decode_token(cookies[COOKIE_OAUTH_TOKEN]).get('token')
    except Exception:
        return None
    oauth_client = Oauth2Application.query_client(OAUTH2_APPLICATION_CLIENT_ID)
    if not token or not oauth_client:
        return None
    oauth_token, valid = authenticate_client_and_token(oauth_client.id, token)
    return oauth_token.user if oauth_token and valid else None


class OAuthMiddleware(RequestHandler):
    def initialize(self, **kwargs) -> None:
        self.bypass_oauth_check = kwargs.get('bypass_oauth_check', False)

    def __cross_origin_write(self) -> bool:
        # The cookie goes with requests from every page of the same site, other ports and
        # subdomains included; a write it signs must come from this server's pages.
        return self.request.method not in SAFE_METHODS and not origin_allowed(
            self.request.headers.get('Origin'), self.request.host,
        )

    def prepare(self):
        self.request.__setattr__('current_user', None)
        self.request.__setattr__('error', None)
        self.request.__setattr__('oauth_client', None)
        self.request.__setattr__('oauth_token', None)

        if not REQUIRE_USER_AUTHENTICATION:
            return

        if self.bypass_oauth_check:
            # Open to all (the status, also a health check), but a signed-in caller is still
            # known: the status tells a caller who has not signed in less.
            self.request.__setattr__(
                'current_user', user_from_cookie(self.request.headers.get('Cookie', '')),
            )
            return

        api_key = self.request.headers.get(HEADER_API_KEY, None)
        if not api_key:
            if self.request.method == 'POST':
                try:
                    body = json.loads(self.request.body)
                    # A list, a string or a number has no key in it.
                    api_key = (
                        body.get(URL_PARAMETER_API_KEY) if isinstance(body, dict) else None
                    )
                except (JSONDecodeError, UnicodeDecodeError):
                    # UnicodeDecodeError happens when there is invalid characters in the
                    # file upload when creating a new feature set
                    api_key = self.request.query_arguments.get(
                        URL_PARAMETER_API_KEY)
            else:
                api_key = self.request.query_arguments.get(
                    URL_PARAMETER_API_KEY)

        if api_key:
            if isinstance(api_key, list):
                api_key = api_key[0]
            if not isinstance(api_key, str):
                api_key = api_key.decode()

        token_from_header = self.request.headers.get(HEADER_OAUTH_TOKEN, None)
        if not token_from_header:
            token_from_header = self.request.headers.get('Authorization')
            if token_from_header:
                token_from_header = get_bearer_auth_token_from_headers(self.request.headers)
            else:
                token_from_header = self.request.query_arguments.get('HTTP_AUTHORIZATION', None)

        cookies = parse_cookie_header(self.request.headers.get('Cookie', ''))

        if api_key:
            oauth_client = Oauth2Application.query_client(api_key)

            self.request.__setattr__('oauth_client', oauth_client)
            if not oauth_client:
                self.request.__setattr__('error', dict(ApiError.INVALID_API_KEY))
                self.set_status(ApiError.INVALID_API_KEY['code'])
            elif oauth_client.client_id != OAUTH2_APPLICATION_CLIENT_ID:
                self.request.__setattr__('error', dict(ApiError.INVALID_API_KEY))
                self.set_status(ApiError.INVALID_API_KEY['code'])
            else:
                should_check = False
                oauth_token = None
                if token_from_header:
                    oauth_token, valid = authenticate_client_and_token(
                        oauth_client.id,
                        token_from_header,
                    )
                    should_check = True
                elif COOKIE_OAUTH_TOKEN in cookies and self.__cross_origin_write():
                    origin = self.request.headers.get('Origin')
                    error = dict(ApiError.UNAUTHORIZED_ACCESS)
                    error.update(message=refusal_message(origin), type='cross_origin')
                    self.request.__setattr__('error', error)
                    self.set_status(error['code'])
                elif COOKIE_OAUTH_TOKEN in cookies:
                    # A cookie that does not decode (another JWT_SECRET, a cut value) is an
                    # invalid token, which signs the user in again; it answered 500.
                    try:
                        token_data = decode_token(cookies[COOKIE_OAUTH_TOKEN])
                    except Exception:
                        token_data = {}
                    if 'token' in token_data:
                        oauth_token, valid = authenticate_client_and_token(
                            oauth_client.id,
                            token_data['token'],
                        )
                    should_check = True

                # Signing in with a token another server made (the same address, its
                # database reset) or an expired one: the sign-in is for that, so it is not
                # refused; every other request still is.
                signing_in = (self.request.method == 'POST'
                              and self.request.path.rstrip('/').endswith('/api/sessions'))
                if should_check and signing_in and not (oauth_token and valid):
                    should_check = False
                if should_check:
                    if oauth_token:
                        if valid:
                            self.request.__setattr__('oauth_token', oauth_token)
                            self.request.__setattr__(
                                'current_user', oauth_token.user)
                        else:
                            self.request.__setattr__(
                                'error', dict(ApiError.EXPIRED_OAUTH_TOKEN))
                            self.set_status(ApiError.EXPIRED_OAUTH_TOKEN['code'])
                    else:
                        self.request.__setattr__(
                            'error', dict(ApiError.INVALID_OAUTH_TOKEN))
                        self.set_status(ApiError.INVALID_OAUTH_TOKEN['code'])
        else:
            self.request.__setattr__('error', dict(ApiError.INVALID_API_KEY))
            self.set_status(ApiError.INVALID_API_KEY['code'])
