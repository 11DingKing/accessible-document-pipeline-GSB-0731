class DomainError(Exception):
    pass


class JobNotFoundError(DomainError):
    pass


class JobAlreadyFinishedError(DomainError):
    pass


class OcrTimeoutError(DomainError):
    pass


class OcrFailedError(DomainError):
    pass


class LeaseLostError(DomainError):
    pass


class AttemptSupersededError(DomainError):
    pass


class StaleInputError(DomainError):
    pass


class ManifestAlreadyPublishedError(DomainError):
    pass


class JobCancelledError(DomainError):
    pass
