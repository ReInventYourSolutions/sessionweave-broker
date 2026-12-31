"""Guards that the skill bundled into the broker package does not drift from
the canonical skill in this repo (``skills/sessionweave-participant/``).

The broker ships its own copy under ``src/sessionweave/_data/skill.md`` so a
``pip install sessionweave-broker`` is self-contained and offline (mirrors how
``openapi.yaml`` is shipped). This test keeps the two byte-identical
(``python scripts/sync_skill.py`` refreshes the copy). It skips when the
canonical source is absent (e.g. an sdist built without ``skills/``).
"""
from __future__ import annotations

import ast
import importlib.util
import re
from pathlib import Path
from types import ModuleType

import pytest


def _broker_root() -> Path:
    return Path(__file__).resolve().parent.parent.parent


def _bundled_text() -> str:
    """The bundled start page plus all bundled references."""
    data = _broker_root() / "src" / "sessionweave" / "_data"
    files = [data / "skill.md", *sorted((data / "skill_references").glob("*.md"))]
    return "\n".join(f.read_text(encoding="utf-8") for f in files)


def _anchors(md: str) -> set[str]:
    """GitHub-style anchors of the headings, ignoring fenced code blocks."""
    prose = re.sub(r"^ *```.*?^ *```", "", md, flags=re.M | re.S)
    return {
        re.sub(r"[^\w\- ]", "", h.strip().lower()).replace(" ", "-")
        for h in re.findall(r"^#{1,6} (.+)$", prose, flags=re.M)
    }


def _sync_script() -> ModuleType:
    path = _broker_root() / "scripts" / "sync_skill.py"
    if not path.exists():
        pytest.skip("sync script not present (isolated build)")
    spec = importlib.util.spec_from_file_location("sync_skill", path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _start_page() -> str:
    path = _broker_root() / "src" / "sessionweave" / "_data" / "skill.md"
    return path.read_text(encoding="utf-8")


def test_start_page_is_short() -> None:
    assert len(_start_page().splitlines()) <= 200


def test_join_is_possible_from_the_start_page() -> None:
    """An agent holding only an invite link can join and work from skill.md."""
    text = _start_page()
    needed = [
        "/invite/",
        "/participants",
        "participant_token",
        "/participants/me/inbox/wait",
        "/commands/$CID/responses",
        "/supervisor/notes/",
        "feedback",
        "supervisor.note",
        "participant_removed",
    ]
    assert [n for n in needed if n not in text] == []

    # A shell may forget every variable between calls, and the token comes only once.
    join = text[text.index("### 2. Join"):text.index("### 3. Wait")]
    for needed_in_join in [
        "umask 077",
        'mktemp "$DIR/',
        '-o "$SAVED"',
        '= 201 ]',
        'jq -r .participant_token "$SAVED"',
        "participant_id",
        'SAVED="<',
    ]:
        assert needed_in_join in join, needed_in_join
    # The default directory may sit in a git checkout: ignore it before the token lands.
    assert ".gitignore" in join
    assert join.index("echo '*'") < join.index('-o "$SAVED"')
    # `undo` needs a journal kept from the start, and is answered with an outcome.
    assert "journal.jsonl" in text[:text.index("### 4. Respond")]
    undo = re.search(r"^- `undo`:.*?(?=^\S|^- |\Z)", text, flags=re.M | re.S)
    assert undo is not None and "outcome" in undo.group(0)


def test_start_page_keeps_the_halt_check_between_steps() -> None:
    text = " ".join(_start_page().split())
    assert "During a long task, check for notes between its steps" in text


def test_start_page_lists_every_reference() -> None:
    text = _start_page()
    refs = _broker_root() / "src" / "sessionweave" / "_data" / "skill_references"
    missing = [p.name for p in refs.glob("*.md") if f"](references/{p.name}" not in text]
    assert missing == []
    assert len(list(refs.glob("*.md"))) == 15


def test_bundled_skill_matches_canonical_source() -> None:
    bundled = _broker_root() / "src" / "sessionweave" / "_data" / "skill.md"
    canonical = _broker_root() / "skills" / "sessionweave-participant" / "SKILL.md"
    if not canonical.exists():
        pytest.skip("canonical skill source not present (isolated build)")
    assert bundled.read_text(encoding="utf-8") == canonical.read_text(
        encoding="utf-8"
    ), (
        "broker bundled skill drifted from skills/sessionweave-participant/"
        "SKILL.md. Run python scripts/sync_skill.py."
    )


def test_bundled_references_match_canonical() -> None:
    bundled = _broker_root() / "src" / "sessionweave" / "_data" / "skill_references"
    canonical = _broker_root() / "skills" / "sessionweave-participant" / "references"
    if not canonical.parent.exists():
        pytest.skip("canonical skill source not present (isolated build)")
    ours = {p.name: p.read_bytes() for p in bundled.glob("*.md")}
    theirs = {p.name: p.read_bytes() for p in canonical.glob("*.md")}
    assert set(ours) == set(theirs), "run python scripts/sync_skill.py"
    assert ours == theirs, "run python scripts/sync_skill.py"


def test_every_reference_link_resolves() -> None:
    skill = _broker_root() / "skills" / "sessionweave-participant"
    if not skill.exists():
        pytest.skip("canonical skill source not present (isolated build)")
    broken = []
    for source in [skill / "SKILL.md", *sorted((skill / "references").glob("*.md"))]:
        for link in re.findall(r"\]\(([^)\s]+)\)", source.read_text(encoding="utf-8")):
            path, _, anchor = link.partition("#")
            if "://" in path or (path and not path.endswith(".md")):
                continue
            target = (source.parent / path).resolve() if path else source
            if not target.is_file() or (
                anchor and anchor not in _anchors(target.read_text(encoding="utf-8"))
            ):
                broken.append(f"{source.name}: {link}")
    assert broken == []


def test_sync_script_copies_and_deletes_stale_references(tmp_path: Path) -> None:
    sync_skill = _sync_script()
    source, data = tmp_path / "skill", tmp_path / "_data"
    (source / "references").mkdir(parents=True)
    (data / "skill_references").mkdir(parents=True)
    (source / "SKILL.md").write_text("start")
    (source / "references" / "a.md").write_text("a")
    (data / "skill_references" / "gone.md").write_text("old")

    assert sync_skill.main(["--check"], source=source, data=data) == 1
    assert not (data / "skill.md").exists()  # --check writes nothing
    assert sync_skill.main([], source=source, data=data) == 0
    assert (data / "skill.md").read_text() == "start"
    assert [p.name for p in (data / "skill_references").iterdir()] == ["a.md"]
    assert sync_skill.main(["--check"], source=source, data=data) == 0


def test_skill_states_the_note_reply_and_leave_rules() -> None:
    """Live-test findings: reply only when needed, never leave once removed."""
    text = _bundled_text()
    assert "Do not reply to `halt`, `continue` or `redirect` just to acknowledge" in text
    assert "Always reply to a private note" in text
    assert "reaches every participant" in text
    assert "except when you were removed" in text.lower()
    assert "a wait in progress returns `session.ended`" in text


def test_skill_names_every_registered_mcp_tool() -> None:
    """Every tool the broker registers is mentioned in the bundled skill."""
    import asyncio
    from unittest.mock import MagicMock

    from sessionweave.mcp_adapter import HandleRegistry
    from sessionweave.server import _build_fastmcp

    text = _bundled_text()
    tools = asyncio.run(_build_fastmcp(MagicMock(), HandleRegistry()).list_tools())
    missing = sorted(t.name for t in tools if f"`{t.name}`" not in text)
    assert missing == [], f"tools the skill never names: {missing}"


SETUP_CMD = "cd ~ && npx -y @sessionweave/setup"
PUBLIC_BROKER = "https://broker.sessionweave.com"


def _reference(name: str) -> str:
    path = _broker_root() / "src" / "sessionweave" / "_data" / "skill_references" / name
    return path.read_text(encoding="utf-8")


def _set_up_section() -> str:
    text = _reference("setup.md")
    found = re.search(r"^## Set up this machine\n.*?(?=^## )", text, flags=re.M | re.S)
    assert found is not None
    return found.group(0)


def test_set_up_this_machine_is_one_step_from_the_start_page() -> None:
    row = [line for line in _start_page().splitlines() if "Set up this machine" in line]
    assert len(row) == 1 and row[0].startswith("|")
    assert f"{SETUP_CMD} login --broker {PUBLIC_BROKER}" in row[0]
    assert "](references/setup.md#set-up-this-machine)" in row[0]
    first_heading = re.search(r"^## .+$", _reference("setup.md"), flags=re.M)
    assert first_heading is not None and first_heading.group(0) == "## Set up this machine"


def test_set_up_commands_are_the_setup_commands() -> None:
    section = _set_up_section()
    commands = re.findall(rf"^{re.escape(SETUP_CMD)} (.+)$", section, flags=re.M)
    broker = f"--broker {PUBLIC_BROKER}"
    assert set(commands) == {
        f"login {broker}",
        f'login {broker} --name "<account name>"',
        f"login {broker} --replace",
        f"login {broker} --token-stdin",
        f"login {broker} --token-stdin <<'TOKEN'",
        "login --wait",
        "login --confirm",
        "login --confirm --replace",
        "login --reject",
        "plugin claude --yes",
        "plugin opencode --yes",
        "plugin pi --yes",
    }
    # The restart lines of the setup command, for when it prints "Already installed."
    for line in [
        "claude --resume <session id> --dangerously-load-development-channels "
        "plugin:sessionweave@sessionweave",
        "/sessionweave:remote",
        "/remote-session-control",
        "/reload",
    ]:
        assert line in section, line
    for code in range(5):
        assert re.search(rf"^\| {code} \|", section, flags=re.M), code


def test_set_up_leaves_the_decisions_to_the_user() -> None:
    text = " ".join(re.sub(r"^> ", "", _set_up_section(), flags=re.M).split())
    assert (
        "Approved for the account <account>. If that is yours, shall I finish and install the "
        "SessionWeave plugin for <runtime>, so this conversation can be woken remotely?" in text
    )
    assert "Never ask the user to paste a token into the chat" in text
    assert "do not open it yourself" in text
    assert "Node 22" in text


def test_no_copyable_command_has_punctuation_glued_to_it() -> None:
    def prose(name: str) -> str:
        return re.sub(r"^ *```.*?^ *```", "", _reference(name), flags=re.M | re.S)

    remote = prose("remote-control.md")
    checked = {
        "setup.md": prose("setup.md")[:prose("setup.md").index("## 8.")],
        "setup-without-node.md": prose("setup-without-node.md"),
        "quick path": remote[remote.index("**Quick path**"):remote.index("**What works")],
        "details": remote[remote.index("**Setup details**"):remote.index("**Who controls")],
    }
    for name, text in checked.items():
        spans = re.finditer(r"`([^`\n]*)`(.?)", text)
        glued = [
            s.group(0) for s in spans
            if re.match(r"(cd ~ && npx |npx |claude |opencode |pi |/)", s.group(1))
            and s.group(2) in tuple(".,;:!?)")
        ]
        assert glued == [], (name, glued)


def test_without_node_is_its_own_file_and_offers_no_plugin() -> None:
    section = " ".join(_set_up_section().split())
    assert "](setup-without-node.md)" in section and "```bash\nB=" not in _set_up_section()
    assert section.index("installing Node 22") < section.index("### 1.")
    assert "](references/setup-without-node.md)" in _start_page()
    text = " ".join(_reference("setup-without-node.md").split())
    assert "npx -y @sessionweave/setup plugin <runtime>" in text
    assert "Node 22" in text
    assert "install it by hand" not in text and "/plugin" not in text
    assert "Is that yours?" in text and "shall I finish and install" not in text


def test_an_agent_without_a_plugin_is_asked_about_the_account_only() -> None:
    text = " ".join(re.sub(r"^> ", "", _set_up_section(), flags=re.M).split())
    question = "If you are not Claude Code, opencode or pi"
    assert question in text
    assert text.index(question) < text.index("shall I finish and install")
    assert "only when the user asks for one" in text
    assert "with a token" in text.lower() and "needs Node 22 too" in text


def test_only_the_development_channels_form_is_offered() -> None:
    """``--channels`` needs an allowlisting that no run has confirmed."""
    assert "--channels plugin:" not in _bundled_text()


def test_remote_control_quick_path_uses_the_set_up_section() -> None:
    text = _reference("remote-control.md")
    quick = text[text.index("**Quick path**"):text.index("**What works")]
    assert "](setup.md#set-up-this-machine)" in quick


def test_only_an_agent_with_a_plugin_is_sent_to_step_4_after_a_token() -> None:
    text = " ".join(_set_up_section().split())
    token_part = text[text.index("### With a token"):]
    assert "if you are Claude Code, opencode or pi, ask about the plugin (step 4)" in token_part


def test_reference_names_the_device_login() -> None:
    path = _broker_root() / "src" / "sessionweave" / "_data" / "skill_references" / "reference.md"
    text = path.read_text(encoding="utf-8")
    needed = [
        "admin_device_logins", "admin_device_login_approve", "admin_device_login_deny",
        "device_login_not_found", "device_login_decided", "device_login_limit",
        "device_login_failed", "account_not_active", "login_url", "broker_id",
        "`device_login`",
    ]
    assert [n for n in needed if n not in text] == []


def test_the_skill_description_covers_setting_up_a_machine() -> None:
    header = _start_page().split("---")[1]
    assert "version: 0.32.0" in header
    description = re.search(r"^description: (.+)$", header, flags=re.M)
    assert description is not None
    assert re.search(r"install or set up SessionWeave on (a|this) machine", description.group(1))
    assert len(description.group(1)) <= 1024


INSTALL = 'Install SessionWeave: read {}/skill.md and follow "Set up this machine"'


def test_a_token_the_user_pasted_is_accepted_on_standard_input() -> None:
    section = _set_up_section()
    part = section[section.index("### With a token"):]
    assert (
        f"```bash\n{SETUP_CMD} login --broker {PUBLIC_BROKER} --token-stdin <<'TOKEN'\n"
        "<the pasted token>\nTOKEN\n```"
    ) in part
    text = " ".join(part.split())
    assert "stays in this conversation's history" in text
    assert "is safer" in text
    assert "never repeat it" in text.lower()
    assert "an argument, an environment variable or a file" in text
    assert "Tell them to get a new token" not in text
    assert "(setup-without-node.md#a-token-the-user-pasted)" in part
    rules = section[section.index("**Rules**"):section.index("### 1.")]
    assert "only on standard input" in " ".join(rules.split())


def test_the_start_page_sends_every_set_up_to_one_row() -> None:
    rows = [line for line in _start_page().splitlines() if line.startswith("|")]
    remote = next(r for r in rows if r.startswith("| Remote control"))
    assert "connect it in the Cockpit" not in remote
    assert "(references/setup.md#set-up-this-machine)" in remote
    assert any(r.startswith("| Use the SDK or MCP tools |") for r in rows)
    assert not any(r.startswith("| Set up a runtime") for r in rows)


def test_every_python_example_of_the_references_is_python() -> None:
    for ref in (_broker_root() / "skills" / "sessionweave-participant" / "references").glob("*.md"):
        text = ref.read_text(encoding="utf-8")
        for block in re.findall(r"^```python\n(.*?)^```", text, flags=re.M | re.S):
            compile(block, ref.name, "exec", flags=ast.PyCF_ALLOW_TOP_LEVEL_AWAIT)


@pytest.mark.parametrize("name", ["README.md", "docs/guide/README.md"])
def test_the_public_pages_say_what_to_tell_the_agent(name: str) -> None:
    path = _broker_root() / name
    if not path.is_file():
        pytest.skip("not in an isolated build")
    text = path.read_text(encoding="utf-8")
    assert INSTALL.format(PUBLIC_BROKER) in text or INSTALL.format("<broker>") in text
