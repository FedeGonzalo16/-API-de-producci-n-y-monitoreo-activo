class JobNotFound(Exception):
    pass

class JobConflict(Exception):
    pass

class QueueFull(Exception):
    pass

class LeaseLost(JobConflict):
    pass

class StoredDataError(Exception):
    pass

class AttemptsExhausted(JobConflict):
    pass
