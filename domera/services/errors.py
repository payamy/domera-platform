class ServiceError(Exception):
    """An error that can be presented to the caller."""


class InvalidRequest(ServiceError):
    pass


class NotFound(ServiceError):
    pass


class Conflict(ServiceError):
    pass


class Unavailable(ServiceError):
    pass
