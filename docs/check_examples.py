import os
import re
from pathlib import Path

import pytest

DOCS_ROOT = Path(__file__).parent
README_PATH = DOCS_ROOT.parent / "README.md"
PYTHON_BLOCK = re.compile(r"^```python\n(.*?)^```$", re.MULTILINE | re.DOTALL)
EXAMPLE_GROUP = re.compile(r"<!-- docs-example-group: ([a-z0-9-]+) -->")


def python_example_files():
    active_group = os.environ.get("DOCS_EXAMPLE_GROUP")
    paths = []

    for path in sorted(DOCS_ROOT.rglob("*.md")):
        content = path.read_text()
        if not PYTHON_BLOCK.search(content):
            continue

        marker = EXAMPLE_GROUP.search(content)
        if (marker.group(1) if marker else None) == active_group:
            paths.append(path)

    return paths


@pytest.mark.parametrize(
    "path",
    python_example_files(),
    ids=lambda path: str(path.relative_to(DOCS_ROOT)),
)
def test_python_examples(path, tmp_path, monkeypatch):
    """Run a page's examples in order, sharing the page's Python namespace."""
    monkeypatch.chdir(tmp_path)
    namespace = {"__name__": "__docs_example__"}

    for index, match in enumerate(PYTHON_BLOCK.finditer(path.read_text()), start=1):
        code = compile(match.group(1), f"{path} example {index}", "exec")
        exec(code, namespace)  # noqa: S102 - executing documentation is the test


@pytest.mark.skipif(
    os.environ.get("DOCS_EXAMPLE_GROUP") is not None,
    reason="README examples belong to the default docs-examples suite",
)
def test_readme_examples(tmp_path, monkeypatch):
    """Run each README example in isolation so every snippet is self-contained."""
    monkeypatch.chdir(tmp_path)

    for index, match in enumerate(
        PYTHON_BLOCK.finditer(README_PATH.read_text()), start=1
    ):
        code = compile(match.group(1), f"{README_PATH} example {index}", "exec")
        exec(code, {"__name__": "__readme_example__"})  # noqa: S102 - executing documentation is the test
