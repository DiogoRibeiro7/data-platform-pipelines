"""The report command."""

from example_lab.arguments import SafeParser
from example_lab.widgets.report import build


def main(argv: list[str] | None = None) -> None:
    SafeParser(prog="example-lab report").parse_args(argv)
    print(build)
