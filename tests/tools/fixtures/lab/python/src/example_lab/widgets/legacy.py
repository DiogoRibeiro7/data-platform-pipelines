"""Still uses modules that stay in the lab."""

from importlib import import_module, resources

from example_lab.stays.here import helper
from example_lab.widgets.helpers import render

import example_lab.widgets.helpers


def run() -> object:
    data = resources.files("example_lab.stays").joinpath("data.txt")
    return render(import_module("example_lab.stays.here"), helper, data, example_lab)
