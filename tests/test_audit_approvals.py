"""ratiaudit lead approval relay: parsing, cards, decisions, privacy. No network."""

import json
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

from chatbot.config import AppConfig
from chatbot.integrations.audit_approvals import AuditApprovalRelay, LeadError, build_relay, format_card, parse_lead
from chatbot.integrations.audit_approvals.platforms import DiscordCards, MatrixCards
from chatbot.integrations.audit_approvals.store import CardStore

ADDRESS = "0x" + "ab" * 20
LEAD = {
    "version": 1, "id": f"1:{ADDRESS}", "chain_id": 1, "chain": "Ethereum", "address": ADDRESS,
    "explorer_url": f"https://etherscan.io/address/{ADDRESS}", "contract_name": "Vault",
    "severity": "High", "title": "Anyone can drain the fee balance",
    "summary": "The withdrawFees function has no owner check.", "balance_eth": 12.5,
    "contact": "security@example.com", "mode": "offer",
    "test_reason": "RATIAUDIT: fees must not leave to a non-owner", "created_at": "2026-12-13T12:00:00Z",
}


def body(data=None, info="json ratiaudit-lead"):
    text = data if isinstance(data, str) else json.dumps(data or LEAD)
    return f"Lead found.\n\n```{info}\n{text}\n```\n\nThanks."


def issue(number=7, labels=("ratiaudit-lead", "lead:pending"), state="open", data=None):
    return {"number": number, "state": state, "body": body(data),
            "html_url": f"https://github.com/cenetex/ratiaudit/issues/{number}",
            "labels": [{"name": name} for name in labels]}


# ---- parsing ---------------------------------------------------------------

def test_parse_valid_lead_ignores_extra_fields():
    lead = parse_lead(body({**LEAD, "future_field": [1, 2]}))
    assert lead.address == ADDRESS and lead.mode == "offer" and lead.balance_eth == 12.5
    assert lead.contract_name == "Vault"


def test_parse_accepts_null_balance_and_contact():
    lead = parse_lead(body({**LEAD, "balance_eth": None, "contact": None}))
    assert lead.balance_eth is None and lead.contact is None


@pytest.mark.parametrize("text", [
    None, "no block here", body(info="json"), body("{not json"), body("[1]"),
    body() + "\n" + body(),
    body({**LEAD, "version": 2}), body({**LEAD, "address": "0x1234"}),
    body({**LEAD, "mode": "sell"}), body({**LEAD, "explorer_url": "http://etherscan.io"}),
    body({**LEAD, "explorer_url": "https://x.io/a b"}), body({**LEAD, "chain_id": "1"}),
    body({**LEAD, "chain_id": True}), body({**LEAD, "balance_eth": "lots"}),
    body({**LEAD, "balance_eth": -1}), body({**LEAD, "title": ""}),
    body({k: v for k, v in LEAD.items() if k != "summary"}),
])
def test_parse_rejects_missing_or_invalid_block(text):
    with pytest.raises(LeadError):
        parse_lead(text)


# ---- cards -----------------------------------------------------------------

URL = "https://github.com/cenetex/ratiaudit/issues/7"


def test_card_has_every_field():
    card = format_card(parse_lead(body()), URL)
    for part in ("High", "Anyone can drain the fee balance", "Vault", "Ethereum", ADDRESS,
                 "<https://etherscan.io/address/", "12.5 ETH", "security@example.com",
                 "offer", "no owner check", "fees must not leave", f"<{URL}>", "✅", "❌"):
        assert part in card
    assert "FUNDS AT RISK" not in card


def test_disclosure_mode_is_loud():
    card = format_card(parse_lead(body({**LEAD, "mode": "disclosure"})), URL)
    assert "FUNDS AT RISK — private disclosure, no price" in card
    assert card.index("FUNDS AT RISK") < card.index("Summary:")


def test_card_fits_discord_limit_and_keeps_the_issue_link():
    long = {**LEAD, "summary": "x" * 5000, "test_reason": "y" * 3000, "title": "t" * 500}
    for header in (None, "✅ APPROVED by someone"):
        card = format_card(parse_lead(body(long)), URL, header=header)
        assert len(card) <= 2000
        assert URL in card


def test_card_escapes_untrusted_markdown():
    lead = parse_lead(body({**LEAD, "contract_name": "[click](https://evil.example) **x**"}))
    card = format_card(lead, URL)
    assert "[click](https" not in card
    assert "\\[click\\]" in card
    plain = format_card(lead, URL, markdown=False)
    assert "[click](https://evil.example)" in plain and "**[" not in plain


# ---- relay decisions -------------------------------------------------------

class FakePlatform:
    def __init__(self, name, channel_id, bot_id="bot"):
        self.name, self.label = name, name.capitalize()
        self.channel_id, self.bot_user_id, self.markdown = channel_id, bot_id, name == "discord"
        self.private_reason = None
        self.posts, self.edits, self.choices = [], [], []

    async def ready(self, timeout=0):
        return True

    async def check_private(self):
        return self.private_reason

    async def post(self, text):
        self.posts.append(text)
        return f"{self.name}-msg-{len(self.posts)}"

    async def add_choices(self, message_id):
        self.choices.append(message_id)

    async def edit(self, message_id, text):
        self.edits.append((message_id, text))


class FakeGitHub:
    def __init__(self, issues):
        self.issues = {item["number"]: item for item in issues}
        self.calls = []
        self.close = AsyncMock()

    def issue_url(self, item):
        return item["html_url"]

    async def list_pending(self):
        return [item for item in self.issues.values()
                if item["state"] == "open" and {"lead:pending"} <= {label["name"] for label in item["labels"]}]

    async def get_issue(self, number):
        return json.loads(json.dumps(self.issues[number]))

    async def remove_label(self, number, label):
        self.calls.append(("remove", number, label))
        self.issues[number]["labels"] = [item for item in self.issues[number]["labels"] if item["name"] != label]

    async def add_labels(self, number, labels):
        self.calls.append(("add", number, tuple(labels)))
        self.issues[number]["labels"] += [{"name": name} for name in labels]

    async def comment(self, number, text):
        self.calls.append(("comment", number, text))

    async def close_issue(self, number):
        self.calls.append(("close", number))
        self.issues[number]["state"] = "closed"


@pytest.fixture
def setup():
    github = FakeGitHub([issue(7), issue(8, data={**LEAD, "mode": "disclosure"})])
    discord, matrix = FakePlatform("discord", "500"), FakePlatform("matrix", "!room:x")
    relay = AuditApprovalRelay(github, CardStore(":memory:"), {"discord": discord, "matrix": matrix},
                               {"discord": {"42"}, "matrix": {"@owner:x"}}, clock=lambda: "2026-12-13 12:00:00 UTC")
    return relay, github, discord, matrix


async def activate(relay):
    assert await relay.activate(ready_timeout=0)
    return await relay.poll_once()


@pytest.mark.asyncio
async def test_poll_posts_each_lead_once_and_survives_restart(setup):
    relay, github, discord, matrix = setup
    assert await activate(relay) == 4
    assert await relay.poll_once() == 0
    assert len(discord.posts) == 2 and len(matrix.posts) == 2
    assert discord.choices == ["discord-msg-1", "discord-msg-2"]
    restarted = AuditApprovalRelay(github, relay.store, relay.platforms, relay.approvers)
    assert await restarted.activate(0) and await restarted.poll_once() == 0


@pytest.mark.asyncio
async def test_invalid_issue_is_skipped(setup):
    relay, github, discord, _ = setup
    github.issues[9] = issue(9, data="{broken")
    assert await activate(relay) == 4
    assert not relay.store.by_issue("discord", 9)


@pytest.mark.asyncio
async def test_approve_changes_labels_comments_and_updates_cards(setup):
    relay, github, discord, matrix = setup
    await activate(relay)
    result = await relay.handle_reaction("discord", "500", "discord-msg-1", 42, "✅", "Jon")
    assert result == "approved"
    assert github.calls == [
        ("remove", 7, "lead:pending"), ("add", 7, ("lead:approved",)),
        ("comment", 7, "Approved by Jon (42) via Discord at 2026-12-13 12:00:00 UTC"),
    ]
    assert github.issues[7]["state"] == "open"
    assert "APPROVED by Jon" in discord.edits[-1][1] and discord.edits[-1][0] == "discord-msg-1"
    assert "APPROVED by Jon" in matrix.edits[-1][1] and matrix.edits[-1][0] == "matrix-msg-1"
    assert relay.store.by_issue("matrix", 7)["state"] == "approved"


@pytest.mark.asyncio
async def test_skip_labels_comments_and_closes(setup):
    relay, github, _, matrix = setup
    await activate(relay)
    result = await relay.handle_reaction("matrix", "!room:x", "matrix-msg-2", "@owner:x", "❌️", "Owner")
    assert result == "skipped"
    assert github.calls == [
        ("remove", 8, "lead:pending"), ("add", 8, ("lead:skipped",)),
        ("comment", 8, "Skipped by Owner (@owner:x) via Matrix at 2026-12-13 12:00:00 UTC"), ("close", 8),
    ]
    assert "SKIPPED" in matrix.edits[-1][1]


@pytest.mark.asyncio
@pytest.mark.parametrize("platform, channel, message, user, emoji", [
    ("discord", "500", "discord-msg-1", "99", "✅"),        # not an approver
    ("discord", "500", "discord-msg-1", "bot", "✅"),       # the bot itself
    ("discord", "500", "discord-msg-1", "42", "\U0001f44d"),    # other emoji
    ("discord", "500", "unknown-msg", "42", "✅"),          # not a card
    ("discord", "999", "discord-msg-1", "42", "✅"),        # other channel
    ("matrix", "!room:x", "matrix-msg-1", "42", "✅"),      # Discord ID on Matrix
    ("telegram", "500", "discord-msg-1", "42", "✅"),       # unknown platform
])
async def test_only_allowlisted_reactions_on_cards_count(setup, platform, channel, message, user, emoji):
    relay, github, discord, _ = setup
    await activate(relay)
    assert await relay.handle_reaction(platform, channel, message, user, emoji, "x") == "ignored"
    assert github.calls == [] and discord.edits == []


@pytest.mark.asyncio
async def test_bot_is_ignored_even_if_allowlisted(setup):
    relay, github, discord, _ = setup
    relay.approvers["discord"].add("bot")
    await activate(relay)
    assert await relay.handle_reaction("discord", "500", "discord-msg-1", "bot", "✅", "bot") == "ignored"
    assert github.calls == []


@pytest.mark.asyncio
async def test_first_decision_wins(setup):
    relay, github, discord, matrix = setup
    await activate(relay)
    assert await relay.handle_reaction("discord", "500", "discord-msg-1", "42", "✅", "Jon") == "approved"
    calls = list(github.calls)
    assert await relay.handle_reaction("matrix", "!room:x", "matrix-msg-1", "@owner:x", "❌", "Owner") == "unchanged"
    assert github.calls == calls
    assert "Already approved" in matrix.edits[-1][1]


@pytest.mark.asyncio
async def test_decision_made_on_github_is_respected(setup):
    relay, github, discord, _ = setup
    await activate(relay)
    github.issues[7]["labels"] = [{"name": "ratiaudit-lead"}, {"name": "lead:skipped"}]
    assert await relay.handle_reaction("discord", "500", "discord-msg-1", "42", "✅", "Jon") == "unchanged"
    assert github.calls == []
    assert "Already skipped" in discord.edits[-1][1]


@pytest.mark.asyncio
async def test_failed_label_write_does_not_approve(setup):
    relay, github, discord, _ = setup
    await activate(relay)
    github.add_labels = AsyncMock(side_effect=RuntimeError("boom"))
    assert await relay.handle_reaction("discord", "500", "discord-msg-1", "42", "✅", "Jon") == "failed"
    names = {label["name"] for label in github.issues[7]["labels"]}
    assert "lead:approved" not in names
    assert "Could not record" in discord.edits[-1][1]


# ---- privacy guard ---------------------------------------------------------

@pytest.mark.asyncio
async def test_relay_refuses_public_platforms(setup):
    relay, github, discord, matrix = setup
    discord.private_reason = "@everyone can view this channel"
    assert await relay.activate(0)
    assert set(relay.active) == {"matrix"}
    await relay.poll_once()
    assert discord.posts == []
    assert await relay.handle_reaction("discord", "500", "discord-msg-1", "42", "✅", "Jon") == "ignored"
    matrix.private_reason = "join rule is 'public'"
    assert not await relay.activate(0)


@pytest.mark.asyncio
async def test_relay_stops_posting_if_channel_turns_public(setup):
    relay, github, discord, matrix = setup
    await relay.activate(0)
    discord.private_reason = "@everyone can view this channel"
    await relay.poll_once()
    assert discord.posts == [] and len(matrix.posts) == 2


def discord_cards(view_channel):
    default_role = object()
    channel = SimpleNamespace(guild=SimpleNamespace(default_role=default_role),
                              permissions_for=Mock(return_value=SimpleNamespace(view_channel=view_channel)))
    client = SimpleNamespace(get_channel=Mock(return_value=channel))
    return DiscordCards(SimpleNamespace(client=client), "500"), channel, default_role


@pytest.mark.asyncio
async def test_discord_privacy_check_uses_default_role():
    cards, channel, role = discord_cards(view_channel=True)
    assert "@everyone" in await cards.check_private()
    channel.permissions_for.assert_called_once_with(role)
    cards, _, _ = discord_cards(view_channel=False)
    assert await cards.check_private() is None


@pytest.mark.asyncio
@pytest.mark.parametrize("content, private", [
    ({"join_rule": "invite"}, True), ({"join_rule": "public"}, False),
    ({"join_rule": "knock"}, False), (None, False),
])
async def test_matrix_privacy_check_requires_invite(content, private):
    client = SimpleNamespace(room_get_state_event=AsyncMock(return_value=SimpleNamespace(content=content)))
    reason = await MatrixCards(SimpleNamespace(client=client), "!room:x").check_private()
    assert (reason is None) == private
    client.room_get_state_event.assert_awaited_once_with("!room:x", "m.room.join_rules")


@pytest.mark.asyncio
async def test_discord_adapter_posts_without_mentions():
    message = SimpleNamespace(id=77)
    partial = SimpleNamespace(add_reaction=AsyncMock(), edit=AsyncMock())
    channel = SimpleNamespace(send=AsyncMock(return_value=message), get_partial_message=Mock(return_value=partial))
    cards = DiscordCards(SimpleNamespace(client=SimpleNamespace(get_channel=Mock(return_value=channel))), "500")
    assert await cards.post("card") == "77"
    assert channel.send.await_args.kwargs["allowed_mentions"].to_dict() == {"parse": []}
    await cards.add_choices("77")
    assert [c.args[0] for c in partial.add_reaction.await_args_list] == ["✅", "❌"]


# ---- configuration ---------------------------------------------------------

def config(**values):
    base = dict(_env_file=None, RATIAUDIT_GITHUB_TOKEN="test-token", RATIAUDIT_DISCORD_CHANNEL_ID="500",
                RATIAUDIT_APPROVER_DISCORD_IDS="42, 43", DISCORD_ALLOWED_CHANNEL_IDS="20")
    base.update(values)
    return AppConfig(**base)


def test_build_relay_needs_token_channel_and_approvers():
    observer = SimpleNamespace(client=None)
    relay = build_relay(config(), ":memory:", discord_observer=observer)
    assert relay and set(relay.platforms) == {"discord"} and relay.approvers["discord"] == {"42", "43"}
    assert relay.github.repo == "cenetex/ratiaudit" and relay.poll_seconds == 300
    assert build_relay(config(RATIAUDIT_GITHUB_TOKEN=None), ":memory:", discord_observer=observer) is None
    assert build_relay(config(RATIAUDIT_APPROVER_DISCORD_IDS=""), ":memory:", discord_observer=observer) is None
    assert build_relay(config(), ":memory:", discord_observer=None) is None
    assert build_relay(config(RATIAUDIT_DISCORD_CHANNEL_ID=""), ":memory:", discord_observer=observer) is None


def test_card_channel_must_not_be_observed_by_the_ai():
    observer = SimpleNamespace(client=None)
    assert build_relay(config(DISCORD_ALLOWED_CHANNEL_IDS="20,500"), ":memory:", discord_observer=observer) is None
    matrix = config(RATIAUDIT_DISCORD_CHANNEL_ID="", RATIAUDIT_MATRIX_ROOM_ID="!lab:x",
                    RATIAUDIT_APPROVER_MATRIX_IDS="@owner:x", MATRIX_ROOM_ID="!lab:x")
    assert build_relay(matrix, ":memory:", matrix_observer=observer) is None


def test_discord_observer_never_ingests_the_card_channel():
    from chatbot.core.world_state.manager import WorldStateManager
    from chatbot.integrations.discord import DiscordObserver

    observer = DiscordObserver(WorldStateManager(), AppConfig(
        _env_file=None, DISCORD_BOT_TOKEN="t", DISCORD_ALLOWED_GUILD_IDS="10",
        DISCORD_ALLOWED_CHANNEL_IDS="20,500", RATIAUDIT_DISCORD_CHANNEL_ID="500"))
    assert observer._configured_source("10", "20")
    assert not observer._configured_source("10", "500")


def test_relay_is_not_exposed_to_the_ai_tools():
    import chatbot.integrations.audit_approvals as package
    from pathlib import Path
    for path in Path(package.__file__).parent.glob("*.py"):
        source = path.read_text()
        for word in ("ai_engine", "tool_registry", "ToolRegistry", "action_context", "chatbot.tools"):
            assert word not in source, f"{path.name} mentions {word}"


# ---- GitHub client and observer hooks --------------------------------------

@pytest.mark.asyncio
async def test_github_client_paths_and_pending_filter():
    import httpx
    from chatbot.integrations.audit_approvals.github import LeadIssues

    seen = []

    def handler(request):
        seen.append((request.method, request.url.raw_path.decode(), request.headers.get("authorization")))
        if request.method == "GET" and request.url.path.endswith("/issues"):
            assert request.url.params["labels"] == "ratiaudit-lead,lead:pending"
            return httpx.Response(200, json=[issue(7), {**issue(9), "pull_request": {}}])
        if request.method == "DELETE":
            return httpx.Response(404, json={})
        return httpx.Response(200, json={})

    client = httpx.AsyncClient(base_url="https://api.github.test", transport=httpx.MockTransport(handler),
                               headers={"Authorization": "Bearer t"})
    github = LeadIssues("cenetex/ratiaudit", "t", client=client)
    assert [item["number"] for item in await github.list_pending()] == [7]
    await github.remove_label(7, "lead:pending")
    await github.close_issue(7)
    await github.close()
    assert ("DELETE", "/repos/cenetex/ratiaudit/issues/7/labels/lead%3Apending", "Bearer t") in seen
    assert seen[-1][0] == "PATCH"
    assert github.issue_url({"number": 3, "html_url": "https://evil.example/x"}) == \
        "https://github.com/cenetex/ratiaudit/issues/3"


@pytest.mark.asyncio
async def test_matrix_observer_sends_only_card_room_reactions_to_relay(monkeypatch):
    from chatbot.integrations.matrix import observer as matrix_module

    monkeypatch.setattr(matrix_module.settings, "RATIAUDIT_MATRIX_ROOM_ID", "!cards:x")
    observer = matrix_module.MatrixObserver.__new__(matrix_module.MatrixObserver)
    observer.reaction_handler = AsyncMock()
    event = SimpleNamespace(sender="@owner:x", reacts_to="$card", key="✅")
    await observer._on_reaction(SimpleNamespace(room_id="!other:x"), event)
    observer.reaction_handler.assert_not_awaited()
    await observer._on_reaction(SimpleNamespace(room_id="!cards:x"), event)
    observer.reaction_handler.assert_awaited_once()
    assert matrix_module.MatrixObserver._is_private_room("!cards:x")
    assert not matrix_module.MatrixObserver._is_private_room("!other:x")
