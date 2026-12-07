"""A module that stays in the lab; it never binds sys.modules[__name__]."""


def helper() -> str:
    return "here"
