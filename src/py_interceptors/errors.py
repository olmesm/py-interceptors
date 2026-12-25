class ValidationError(Exception):
    """The workflow doesn't fit together. Raised before anything runs."""

    pass


class ExecutionError(Exception):
    """The workflow is valid, but it can't run the way you asked."""

    pass


class DependencyError(ValidationError):
    """A dependency can't be resolved. Catch this one to catch all four of them."""

    pass


class UnknownDependencyError(DependencyError):
    """``.use(Cls, name=...)`` was given a name that ``Cls`` doesn't declare."""

    pass


class MissingDependencyError(DependencyError):
    """Nobody provides a dependency, and it has no default."""

    pass


class AmbiguousDependencyError(DependencyError):
    """A chain provides several values of the right type, and none by name."""

    pass


class DependencyTypeError(DependencyError):
    """A dependency was given a value of the wrong type."""

    pass


class PlacementWarning(UserWarning):
    """
    A step will run, but probably not the way you want.

    Its policy gives every async stage an event loop of its own, so the stages can't
    share a client, a lock or a connection. If yours don't, you can silence this.
    """

    pass
