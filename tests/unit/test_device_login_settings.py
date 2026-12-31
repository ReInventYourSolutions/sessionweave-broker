"""Settings of the browser login and of the automatic activation; the broker id."""
from __future__ import annotations

import logging
import re
from ipaddress import ip_network
from pathlib import Path

import pytest
from starlette.testclient import TestClient

from sessionweave.config import DeviceLoginSettings, device_login_settings
from sessionweave.errors import ErrorCode, ToolError
from sessionweave.server import build_app

DB = {"SW_PERSISTENCE_DB_PATH": "some.db"}
NETS = "SW_AUTO_ACTIVATE_NETWORKS"
NAMES = "SW_AUTO_ACTIVATE_NAMES"
URL = "SW_LOGIN_URL"


def test_defaults() -> None:
    assert device_login_settings({}) == DeviceLoginSettings(None, (), "new-names")
    empty = {URL: "", NETS: "", NAMES: ""}
    assert device_login_settings(empty) == DeviceLoginSettings(None, (), "new-names")


def test_values() -> None:
    got = device_login_settings({
        **DB,
        URL: "https://cockpit.example.com/connect",
        NETS: "10.0.0.0/8, 192.168.1.5,fc00::/7,",
        NAMES: "any-name",
    })
    assert got.login_url == "https://cockpit.example.com/connect"
    assert got.auto_networks == (
        ip_network("10.0.0.0/8"), ip_network("192.168.1.5/32"), ip_network("fc00::/7"))
    assert got.auto_names == "any-name"


@pytest.mark.parametrize(
    "url",
    [
        "cockpit.example.com/connect", "ftp://cockpit.example.com", "https:///connect",
        "https://user:pw@cockpit.example.com", "https://@cockpit.example.com",
        "https://cockpit.example.com/c?a=1", "https://cockpit.example.com/c?",
        "https://cockpit.example.com/c#x", "https://cockpit.example.com/c#",
        "https://cockpit.example.com:99999", "https://cockpit.example.com:x",
        "https://cock pit.example.com", "https://cockpit.example.com/a\nb",
        "https://[::1",
    ],
)
def test_refused_login_url(url: str) -> None:
    with pytest.raises(ToolError) as e:
        device_login_settings({URL: url})
    assert e.value.code == ErrorCode.INVALID_CONFIG
    assert "pw" not in str(e.value)


# What the setup command accepts in a login link: the same list is in the tests of
# @sessionweave/setup (hostile.test.ts). A broker must not start with an address every
# machine would then refuse.
ACCEPTED_BY_SETUP = [
    "https://cockpit.example.com/connect", "http://cockpit:8080/connect", "http://127.0.0.1:9",
    "https://c.example.com:8443/a/b-c_d.e~f", "https://c.example.com/a%20b/+,=@x",
    "https://c.example.com/" + "a" * 935,
]
REFUSED_BY_SETUP = [
    "http://[::1]:8080", "https://[2001:db8::1]/connect", "https://c.example.com/a&b",
    "https://c.example.com/a;b", "https://c.example.com/a(b)", "https://c.example.com/$x",
    "https://c.example.com/a'b", "https://c.example.com/a*b", "https://c.example.com/a!b",
    "https://b\u00fccher.example/connect", "https://c.example.com/\u00e9",
    "HTTPS://c.example.com/connect", "https://c.example.com!/connect",
    "https://c.example.com/" + "a" * 936,
]


@pytest.mark.parametrize("url", ACCEPTED_BY_SETUP)
def test_a_login_url_that_setup_accepts(url: str) -> None:
    assert device_login_settings({URL: url}).login_url == url


@pytest.mark.parametrize("url", REFUSED_BY_SETUP)
def test_a_login_url_that_setup_refuses_stops_the_start_with_the_reason(url: str) -> None:
    with pytest.raises(ToolError, match=r"SW_LOGIN_URL.*IPv6.*957") as e:
        device_login_settings({URL: url})
    assert e.value.code == ErrorCode.INVALID_CONFIG


@pytest.mark.parametrize(
    "value",
    [
        "*", "10.0.0.0/8,*", "0.0.0.0/0", "10.0.0.0/7", "::/0", "fc00::/6",
        "nope", "10.0.0.0/8,nope", "10.0.0.0/33", "10.1.2.3/8",
    ],
)
def test_refused_networks(value: str) -> None:
    with pytest.raises(ToolError) as e:
        device_login_settings({**DB, NETS: value})
    assert e.value.code == ErrorCode.INVALID_CONFIG


@pytest.mark.parametrize("value", ["::ffff:10.0.0.0/104", "::ffff:192.168.1.5"])
def test_mapped_network_is_refused(value: str) -> None:
    with pytest.raises(ToolError, match="write it as IPv4") as e:
        device_login_settings({**DB, NETS: value})
    assert e.value.code == ErrorCode.INVALID_CONFIG


ALLOW = "SW_FORWARDED_ALLOW_IPS"
TRUST_ALL = ["*", "127.0.0.1, *", "0.0.0.0/0", "127.0.0.1,::/0"]


@pytest.mark.parametrize("value", TRUST_ALL)
def test_trusting_everyone_is_refused_with_automatic_activation(value: str) -> None:
    with pytest.raises(ToolError, match=ALLOW) as e:
        device_login_settings({**DB, NETS: "10.0.0.0/8", ALLOW: value})
    assert e.value.code == ErrorCode.INVALID_CONFIG
    assert device_login_settings({**DB, ALLOW: value}).auto_networks == ()


@pytest.mark.parametrize(
    "value",
    [
        "0.0.0.0/1", "0.0.0.0/1,128.0.0.0/1", "10.0.0.0/7", "172.0.0.0/8",
        "8.8.8.0/23", "127.0.0.1,8.0.0.0/8", "100.64.0.0/10",
        "::/1", "fc00::/6", "2600::/47", "2000::/7",
        "10.0.0.1/1",  # host bits set
    ],
)
def test_wide_proxy_entries_are_refused_with_automatic_activation(value: str) -> None:
    with pytest.raises(ToolError, match=f"{ALLOW}.*too wide") as e:
        device_login_settings({**DB, NETS: "10.0.0.0/8", ALLOW: value})
    assert e.value.code == ErrorCode.INVALID_CONFIG
    assert device_login_settings({**DB, ALLOW: value}).auto_networks == ()


@pytest.mark.parametrize(
    "value,message",
    [
        ("::ffff:10.0.0.1", "write it as IPv4"),
        ("127.0.0.1,::ffff:10.0.0.0/104", "write it as IPv4"),
        ("::/48", "write it as IPv4"),
        ("127.0.0.1,::/64", "write it as IPv4"),
        ("::/80", "write it as IPv4"),
        ("fe80::1%eth0", "zone"),
        ("fe80::%eth0/64", "zone"),
    ],
)
def test_unmatchable_proxy_entries_are_refused_with_automatic_activation(
    value: str, message: str
) -> None:
    with pytest.raises(ToolError, match=f"{ALLOW}.*{message}") as e:
        device_login_settings({**DB, NETS: "10.0.0.0/8", ALLOW: value})
    assert e.value.code == ErrorCode.INVALID_CONFIG
    assert device_login_settings({**DB, ALLOW: value}).auto_networks == ()


def test_narrow_proxy_entries_are_accepted() -> None:
    value = (
        "127.0.0.1, ::1, 127.0.0.0/8, 10.0.0.0/8, 172.16.0.0/12, 192.168.0.0/16, fc00::/7,"
        "fd00::/8, fe80::/10, 100.64.0.0/24, 8.8.8.0/24, 8.8.8.8, 2600::/48, 2600::1,"
        "my-proxy,"
    )
    got = device_login_settings({**DB, NETS: "10.0.0.0/8", ALLOW: value})
    assert got.auto_networks == (ip_network("10.0.0.0/8"),)


def test_networks_need_a_database() -> None:
    with pytest.raises(ToolError) as e:
        device_login_settings({NETS: "10.0.0.0/8"})
    assert e.value.code == ErrorCode.INVALID_CONFIG


@pytest.mark.parametrize("value", ["all", "New-Names", "any"])
def test_refused_names(value: str) -> None:
    with pytest.raises(ToolError) as e:
        device_login_settings({NAMES: value})
    assert e.value.code == ErrorCode.INVALID_CONFIG


@pytest.fixture
def clean_env(monkeypatch: pytest.MonkeyPatch) -> pytest.MonkeyPatch:
    for name in (URL, NETS, NAMES, "SW_PERSISTENCE_DB_PATH", "SW_ADMIN_TOKEN",
                 "SW_FORWARDED_ALLOW_IPS", "SW_SESSION_CREATION"):
        monkeypatch.delenv(name, raising=False)
    return monkeypatch


def test_networks_without_a_database_fail_startup(clean_env: pytest.MonkeyPatch) -> None:
    clean_env.setenv(NETS, "10.0.0.0/8")
    with pytest.raises(ToolError) as e:
        build_app()
    assert e.value.code == ErrorCode.INVALID_CONFIG


def _info(client: TestClient) -> tuple[bool, str | None, str | None]:
    body = client.get("/v1/info").json()
    return body["capabilities"]["device_login"], body["login_url"], body["broker_id"]


def test_info_without_a_database(clean_env: pytest.MonkeyPatch) -> None:
    clean_env.setenv("SW_ADMIN_TOKEN", "adm")
    clean_env.setenv(URL, "https://cockpit.example.com/connect")
    with TestClient(build_app()) as c:
        assert _info(c) == (False, None, None)


def test_info_with_database_and_admin(
    clean_env: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    clean_env.setenv("SW_PERSISTENCE_DB_PATH", str(tmp_path / "b.db"))
    clean_env.setenv("SW_ADMIN_TOKEN", "adm")
    clean_env.setenv(URL, "https://cockpit.example.com/connect")
    with TestClient(build_app()) as c:
        enabled, url, broker_id = _info(c)
    assert enabled is True and url == "https://cockpit.example.com/connect"
    assert broker_id is not None and re.fullmatch(r"brk_[0-9a-f]{16}", broker_id)
    with TestClient(build_app()) as c:  # a restart on the same database
        assert _info(c)[2] == broker_id


def test_info_with_database_alone_and_with_automatic_activation(
    clean_env: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    clean_env.setenv("SW_PERSISTENCE_DB_PATH", str(tmp_path / "b.db"))
    clean_env.setenv(URL, "https://cockpit.example.com/connect")
    with TestClient(build_app()) as c:  # nobody could approve
        enabled, url, broker_id = _info(c)
    assert enabled is False and url is None and broker_id is not None
    clean_env.setenv(NETS, "10.0.0.0/8")
    with TestClient(build_app()) as c:
        assert _info(c) == (True, "https://cockpit.example.com/connect", broker_id)


NEW_NAMES = (
    "automatic activation is ON (new-names) for 10.0.0.0/8, fd00::/8: anyone on these "
    "networks gets an active account by choosing a new name, without an administrator"
)
ANY_NAME = (
    "automatic activation is ON (any-name) for 10.0.0.0/8, fd00::/8: the account name "
    "works as the only credential. Anyone on these networks who knows or guesses a name "
    "gets an ordinary token of that account"
)
WITH_URL = (
    "automatic activation is ON for 10.0.0.0/8, fd00::/8: accounts requested by a Cockpit "
    "at these addresses are active at once; names are not used because SW_LOGIN_URL is set"
)
ADVICE = (
    "automatic activation believes the client address. Never list a network that contains "
    "a proxy, a Docker bridge or gateway, a load balancer or a tunnel endpoint; never list "
    "loopback if anything on this host forwards to the broker; list every proxy in "
    "SW_FORWARDED_ALLOW_IPS by its exact address, and each must overwrite X-Forwarded-For or "
    "append to it, never pass the client's through. Before relying on it, test it from outside "
    "as the broker guide says (docs/guide/README.md, section 21.3)"
)


def _warnings(caplog: pytest.LogCaptureFixture) -> list[str]:
    return [
        r.getMessage() for r in caplog.records
        if r.levelno == logging.WARNING and "automatic activation" in r.getMessage()
    ]


@pytest.mark.parametrize(
    "env,expected",
    [
        ({}, [NEW_NAMES, ADVICE]),
        ({NAMES: "any-name"}, [ANY_NAME, ADVICE]),
        ({NAMES: "any-name", URL: "https://c.example.com"}, [WITH_URL, ADVICE]),
        ({NETS: "", "SW_FORWARDED_ALLOW_IPS": "*"}, []),
    ],
)
def test_startup_warnings(
    clean_env: pytest.MonkeyPatch, tmp_path: Path, caplog: pytest.LogCaptureFixture,
    env: dict[str, str], expected: list[str],
) -> None:
    base = {"SW_PERSISTENCE_DB_PATH": str(tmp_path / "b.db"), NETS: "10.0.0.0/8,fd00::/8"}
    for name, value in {**base, **env}.items():
        clean_env.setenv(name, value)
    with caplog.at_level(logging.WARNING):
        build_app()
    assert _warnings(caplog) == expected


def test_the_example_env_gives_the_same_advice() -> None:
    text = (Path(__file__).parents[2] / ".env.example").read_text()
    comments = " ".join(line.lstrip("# ") for line in text.splitlines() if line.startswith("#"))
    comments = " ".join(comments.split())
    for part in (
        "overwrite X-Forwarded-For or append to it, never pass the client's through",
        "test it from outside as the broker guide says (docs/guide/README.md, section 21.3)",
        "Never a Docker network or bridge",
    ):
        assert part in comments, part
