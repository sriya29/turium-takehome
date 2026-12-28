"""Domain errors raised by services. The API layer maps each one to an HTTP
status in a single exception handler, so services never deal with HTTP."""


class PulsePayError(Exception):
    status_code = 400

    def __init__(self, message: str) -> None:
        super().__init__(message)
        self.message = message


class BadRequest(PulsePayError):
    status_code = 400


class NotFound(PulsePayError):
    status_code = 404


class Conflict(PulsePayError):
    status_code = 409
