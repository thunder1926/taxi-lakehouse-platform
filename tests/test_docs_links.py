from __future__ import annotations

import re
from pathlib import Path
from urllib.parse import unquote, urlsplit

ROOT = Path(__file__).resolve().parents[1]
MARKDOWN = [ROOT / "README.md", *sorted((ROOT / "docs").glob("*.md"))]


def _anchors(path: Path) -> set[str]:
    text = path.read_text(encoding="utf-8")
    anchors: set[str] = set()
    for heading in re.findall(r"^#{1,6}\s+(.+?)\s*#*\s*$", text, re.M):
        slug = re.sub(r"[^\w -]", "", heading.lower()).strip()
        slug = re.sub(r"[\s-]+", "-", slug)
        anchors.add(slug)
    anchors.update(re.findall(r"<a\s+(?:[^>]*\s)?id=[\"']([^\"']+)", text, re.I))
    return anchors


def _case_sensitive_exists(path: Path) -> bool:
    current = Path(path.anchor)
    for part in path.parts[1:]:
        try:
            matches = {entry.name for entry in current.iterdir()}
        except OSError:
            return False
        if part not in matches:
            return False
        current = current / part
    return current.exists()


def test_relative_markdown_links_resolve():
    broken: list[str] = []
    for source in MARKDOWN:
        text = re.sub(r"<!--.*?-->", "", source.read_text(encoding="utf-8"), flags=re.S)
        for target in re.findall(r"!?\[[^\]]*\]\((?:<([^>]+)>|([^\s)]+)(?:\s+[^)]*)?)\)", text):
            raw = next(part for part in target if part)
            parsed = urlsplit(raw)
            if parsed.scheme or parsed.netloc or raw.startswith("#"):
                if raw.startswith("#") and unquote(parsed.fragment) not in _anchors(source):
                    broken.append(f"{source.relative_to(ROOT)}#{parsed.fragment}")
                continue
            dest = (source.parent / unquote(parsed.path)).resolve()
            if not _case_sensitive_exists(dest):
                broken.append(f"{source.relative_to(ROOT)} -> {raw}")
            elif parsed.fragment and dest.suffix.lower() == ".md" and unquote(parsed.fragment) not in _anchors(dest):
                broken.append(f"{source.relative_to(ROOT)} -> {raw} (missing anchor #{parsed.fragment})")
    assert not broken, "Broken Markdown links:\n" + "\n".join(broken)
