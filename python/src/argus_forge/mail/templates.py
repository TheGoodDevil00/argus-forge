# Jinja2 email template renderer enforcing HTML escaping and plain-text fallback parity.
from __future__ import annotations

import re
from collections.abc import Mapping
from dataclasses import dataclass
from html import unescape
from pathlib import Path
from typing import Any

from jinja2 import (
    BaseLoader,
    DictLoader,
    Environment,
    FileSystemLoader,
    StrictUndefined,
    TemplateNotFound,
)

from argus_forge.core.errors import ConfigurationError

_TAG_RE = re.compile(r"<[^>]+>")
_SPACE_RE = re.compile(r"[ \t]+\n|\n{3,}")


def _should_autoescape(template_name: str | None) -> bool:
    return bool(template_name and template_name.endswith((".html", ".html.j2", ".xml", ".xml.j2")))


@dataclass(frozen=True, slots=True)
class RenderedEmail:
    subject: str
    text_body: str
    html_body: str | None = None


def html_to_plain_text(html: str) -> str:
    # Produces a readable fallback text part when only an HTML template exists (improves spam scores).
    with_breaks = re.sub(r"(?i)<(br|p|div|li|tr)[^>]*>", "\n", html)
    stripped = _TAG_RE.sub("", with_breaks)
    cleaned = unescape(stripped)
    cleaned = _SPACE_RE.sub("\n\n", cleaned)
    return cleaned.strip()


class TemplateRenderer:
    def __init__(
        self,
        *,
        template_dir: str | Path | None = None,
        templates: Mapping[str, str] | None = None,
    ) -> None:
        loader: BaseLoader
        if template_dir is not None:
            loader = FileSystemLoader(str(template_dir))
        elif templates is not None:
            loader = DictLoader(dict(templates))
        else:
            raise ConfigurationError("Provide either template_dir or templates mapping")

        # autoescape protects HTML templates (.html / .html.j2) from XSS when interpolating user input;
        # StrictUndefined fails fast on missing variables instead of rendering blank strings.
        self._env = Environment(
            loader=loader,
            autoescape=_should_autoescape,
            undefined=StrictUndefined,
        )

    def _has_template(self, name: str) -> bool:
        try:
            self._env.get_template(name)
            return True
        except TemplateNotFound:
            # Never swallow TemplateSyntaxError; broken template syntax must fail loudly.
            return False

    def render(self, template_name: str, context: Mapping[str, Any] | None = None) -> RenderedEmail:
        ctx = dict(context) if context else {}
        subject_tpl = f"{template_name}.subject.j2"
        html_tpl = f"{template_name}.html.j2"
        txt_tpl = f"{template_name}.txt.j2"

        if not self._has_template(subject_tpl):
            raise ConfigurationError(f"Missing subject template {subject_tpl!r}")
        subject = self._env.get_template(subject_tpl).render(**ctx).strip()

        has_html = self._has_template(html_tpl)
        has_txt = self._has_template(txt_tpl)
        if not has_html and not has_txt:
            raise ConfigurationError(f"Missing both {html_tpl!r} and {txt_tpl!r}")

        html_body = self._env.get_template(html_tpl).render(**ctx) if has_html else None
        if has_txt:
            text_body = self._env.get_template(txt_tpl).render(**ctx)
        else:
            assert html_body is not None
            text_body = html_to_plain_text(html_body)

        return RenderedEmail(subject=subject, text_body=text_body, html_body=html_body)


__all__ = [
    "RenderedEmail",
    "TemplateRenderer",
    "html_to_plain_text",
]
