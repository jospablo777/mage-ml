from mage_ai.api.errors import ApiError


class UnauthenticatedRequestException(ApiError):
    """
    A request without the credentials it needs, such as an API trigger called with a wrong
    token: a 401 with its message. As a plain exception it answered 500 with the traceback,
    and a caller could not tell a bad token from a server failure (Linux campaign).
    """

    def __init__(self, message: str):
        super().__init__(dict(code=401, message=message, type='unauthenticated'))
