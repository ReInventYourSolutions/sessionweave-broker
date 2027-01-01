from __future__ import annotations

import pytest

from sessionweave.skill_serve import (
    absolute_links,
    load_canonical_skill,
    load_skill_reference,
    render_mcp_snippet,
    render_skill,
    skill_reference_names,
)

# A miniature stand-in for the canonical skill carrying every scheme family
# that appears in the real SKILL.md, plus a bare-host prose mention.
SAMPLE = (
    "Default relay: https://broker.sessionweave.com\n"
    "WS: wss://broker.sessionweave.com/v1/sessions/x/events\n"
    "Compact: swvs://broker.sessionweave.com/sid\n"
    "Allowed hosts include broker.sessionweave.com in prose.\n"
)


def test_https_with_port_rewrites_all_families() -> None:
    out = render_skill(SAMPLE, "https://broker.internal:9000")
    assert "https://broker.internal:9000" in out
    assert "wss://broker.internal:9000" in out
    assert "swvs://broker.internal:9000" in out
    assert "broker.sessionweave.com" not in out


def test_http_non_tls_downgrades_scheme_families() -> None:
    out = render_skill(SAMPLE, "http://127.0.0.1:8080")
    assert "http://127.0.0.1:8080" in out
    assert "ws://127.0.0.1:8080" in out
    assert "swv://127.0.0.1:8080" in out
    # the TLS-flavoured schemes must NOT survive against a plain-HTTP broker
    assert "wss://127.0.0.1:8080" not in out
    assert "swvs://127.0.0.1:8080" not in out
    assert "broker.sessionweave.com" not in out


def test_public_base_is_a_noop() -> None:
    # When the broker IS the public relay, the served skill equals canonical.
    out = render_skill(SAMPLE, "https://broker.sessionweave.com")
    assert out == SAMPLE


def test_bare_host_prose_is_rewritten() -> None:
    out = render_skill(SAMPLE, "https://broker.internal:9000")
    assert "relay include broker.internal:9000" not in out  # sanity: no mangling
    assert "broker.internal:9000 in prose" in out


def test_render_mcp_snippet_points_at_broker_mcp() -> None:
    snip = render_mcp_snippet("https://broker.internal:9000")
    assert snip["mcpServers"]["sessionweave"]["url"] == (
        "https://broker.internal:9000/mcp"
    )
    assert snip["mcpServers"]["sessionweave"]["type"] == "http"


def test_render_mcp_snippet_strips_trailing_slash() -> None:
    snip = render_mcp_snippet("https://broker.internal:9000/")
    assert snip["mcpServers"]["sessionweave"]["url"] == (
        "https://broker.internal:9000/mcp"
    )


def test_load_canonical_skill_returns_the_bundled_skill() -> None:
    md = load_canonical_skill()
    assert "sessionweave-participant" in md
    assert "Default relay" in md


def test_render_mcp_snippet_account_mode_adds_header_placeholder() -> None:
    entry = render_mcp_snippet("https://b.example", account_mode=True)["mcpServers"][
        "sessionweave"
    ]
    assert entry["headers"] == {"Authorization": "Bearer ${SW_ACCOUNT_TOKEN}"}


def test_render_mcp_snippet_open_mode_has_no_headers() -> None:
    entry = render_mcp_snippet("https://b.example")["mcpServers"]["sessionweave"]
    assert "headers" not in entry


def test_render_skill_rewrites_legacy_host() -> None:
    out = render_skill(
        "see https://relay.sessionweave.com/mcp and "
        "swvs://relay.sessionweave.com/x relay.sessionweave.com",
        "http://10.0.0.5:9000",
    )
    assert "relay.sessionweave.com" not in out
    assert "http://10.0.0.5:9000/mcp" in out and "swv://10.0.0.5:9000/x" in out


def test_bundled_references_are_listed_and_loadable() -> None:
    names = skill_reference_names()
    assert "remote-control.md" in names
    assert names == sorted(names)
    assert load_skill_reference("remote-control.md").startswith("### 4.11 ")


def test_start_page_links_become_absolute() -> None:
    assert absolute_links(
        "[a](references/remote-control.md#x)", "https://b.example", reference=False
    ) == ("[a](https://b.example/skill/references/remote-control.md#x)")


def test_reference_links_become_absolute() -> None:
    md = "[a](remote-control.md) [b](../SKILL.md#start-here) [c](https://x.example/remote-control.md)"
    assert absolute_links(md, "https://b.example", reference=True) == (
        "[a](https://b.example/skill/references/remote-control.md) "
        "[b](https://b.example/skill.md#start-here) [c](https://x.example/remote-control.md)"
    )


def test_links_to_unknown_references_are_left_alone() -> None:
    md = "[a](references/nope.md) [b](references/remote-control.mdx)"
    assert absolute_links(md, "https://b.example", reference=False) == md


@pytest.mark.parametrize(
    "name", ["../skill.md", "nope.md", "", "remote-control.md/..", "%2e%2e/skill.md"]
)
def test_unknown_reference_is_refused(name: str) -> None:
    with pytest.raises(FileNotFoundError):
        load_skill_reference(name)
