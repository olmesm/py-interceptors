"""
Runs the documentation.

The Python blocks of a page run in order, as one module. ``# => ...`` comments are
what a block prints. A ``text`` block that starts with ``SomeError: message`` right
after a Python block is how that block ends. Mark a fragment ``python no-run``.
"""

import re
import sys
from collections.abc import Iterator
from pathlib import Path
from types import ModuleType
from typing import NamedTuple

import pytest

ROOT = Path(__file__).parent.parent
PAGES = [ROOT / "README.md", *sorted((ROOT / "docs").rglob("*.md"))]

FENCE = re.compile(r"^```(\w*)([^\n]*)\n(.*?)^```$", re.MULTILINE | re.DOTALL)
ENDS_WITH = re.compile(r"([A-Z]\w+): (.*)")


class Block(NamedTuple):
    line: int
    code: str
    ends_with: tuple[str, str] | None


def _blocks(text: str) -> Iterator[Block]:
    fences = list(FENCE.finditer(text))
    for fence, after in zip(fences, [*fences[1:], None], strict=False):
        if fence[1] != "python" or "no-run" in fence[2]:
            continue
        ending = ENDS_WITH.match(after[3]) if after and after[1] == "text" else None
        yield Block(
            text[: fence.start(3)].count("\n"),
            fence[3],
            (ending[1], ending[2]) if ending else None,
        )


def _anchors(page: Path) -> set[str]:
    prose = FENCE.sub("", page.read_text())
    titles = re.findall(r"^#+ (.*)$", prose, re.MULTILINE)
    return {
        re.sub(r"[^\w\- ]", "", t).strip().lower().replace(" ", "-") for t in titles
    }


def _name(page: Path) -> str:
    return str(page.relative_to(ROOT))


@pytest.mark.parametrize("page", PAGES, ids=_name)
@pytest.mark.filterwarnings("error::py_interceptors.PlacementWarning")
def test_code_on_the_page_runs(
    page: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    module = ModuleType("docs_page")
    monkeypatch.setitem(sys.modules, module.__name__, module)

    for block in _blocks(page.read_text()):
        # The newlines make a traceback point at the line in the page.
        code = compile("\n" * block.line + block.code, str(page), "exec")
        if block.ends_with is None:
            exec(code, module.__dict__)
        else:
            with pytest.raises((Exception, Warning)) as caught:
                exec(code, module.__dict__)
            assert (caught.type.__name__, str(caught.value)) == block.ends_with
        promised = re.findall(r"^\s*# => (.*)$", block.code, re.MULTILINE)
        assert capsys.readouterr().out.splitlines() == promised


@pytest.mark.parametrize("page", PAGES, ids=_name)
def test_links_on_the_page_resolve(page: Path) -> None:
    prose = FENCE.sub("", page.read_text())
    for link in re.findall(r"\]\((?!https?:)([^)]+)\)", prose):
        path, _, anchor = link.partition("#")
        target = (page.parent / path).resolve() if path else page
        assert target.exists(), link
        if anchor:
            assert anchor in _anchors(target), link


def test_every_page_is_listed_in_the_readme() -> None:
    readme = (ROOT / "README.md").read_text()
    assert [_name(page) for page in PAGES[1:] if _name(page) not in readme] == []


def test_every_export_is_in_the_api_reference() -> None:
    import py_interceptors

    reference = (ROOT / "docs/reference/api.md").read_text()
    listed = set(re.findall(r"^\| `(\w+)", reference, re.MULTILINE))
    assert set(py_interceptors.__all__) - listed == set()
