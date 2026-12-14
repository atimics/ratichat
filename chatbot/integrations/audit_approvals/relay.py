"""Audit lead approval relay.

Posts each pending ratiaudit lead as a card in a private Discord channel
and/or Matrix room. An allowlisted human reacts to approve or skip, and the
relay writes the decision back to the GitHub issue as labels.

Rule: the AI is not in this path. This is plain code. Cards and reactions
never go through the AI engine or the tool registry.
"""

import asyncio
import logging
from datetime import datetime, timezone

from .github import LeadIssues, label_names
from .lead import (APPROVE_EMOJI, APPROVED, DECISION_LABELS, PENDING, SKIP_EMOJI, SKIPPED,
                   LeadError, format_card, parse_lead)
from .platforms import DiscordCards, MatrixCards
from .store import CardStore

logger = logging.getLogger(__name__)

CHOICES = {APPROVE_EMOJI: APPROVED, SKIP_EMOJI: SKIPPED}


def parse_ids(value):
    return {item.strip() for item in str(value or "").split(",") if item.strip()}


def _utc_now():
    return datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")


class AuditApprovalRelay:
    def __init__(self, github, store, platforms, approvers, *, poll_seconds=300, clock=_utc_now):
        self.github = github
        self.store = store
        self.platforms = dict(platforms)
        self.approvers = {name: set(ids) for name, ids in approvers.items()}
        self.poll_seconds = max(30, int(poll_seconds))
        self.clock = clock
        self.active = {}
        self._task = None
        self._lock = asyncio.Lock()

    # ---- lifecycle -------------------------------------------------------

    def start(self, ready_timeout=120):
        """Run the privacy checks and the poll loop in the background."""
        if not self._task:
            self._task = asyncio.create_task(self._run(ready_timeout))

    async def activate(self, ready_timeout=120):
        """Keep only connected, private platforms. Returns False when none are left."""
        self.active = {}
        for name, adapter in self.platforms.items():
            if not await adapter.ready(ready_timeout):
                logger.error("Audit approval relay: %s is not connected; skipping it", adapter.label)
                continue
            if await self._privacy_problem(adapter):
                continue
            self.active[name] = adapter
        if not self.active:
            logger.error("Audit approval relay is disabled: no private channel is ready")
            return False
        logger.info("Audit approval relay is on for %s", ", ".join(a.label for a in self.active.values()))
        return True

    async def stop(self):
        if self._task:
            self._task.cancel()
            await asyncio.gather(self._task, return_exceptions=True)
            self._task = None
        close = getattr(self.github, "close", None)
        if close:
            await close()

    async def _privacy_problem(self, adapter):
        try:
            reason = await adapter.check_private()
        except Exception:
            reason = "the privacy check failed"
        if reason:
            logger.error(
                "Audit approval relay refuses %s %s: %s. Cards describe unpatched bugs in live "
                "contracts, so they only go to a private channel.", adapter.label, adapter.channel_id, reason)
        return reason

    async def _run(self, ready_timeout):
        if not await self.activate(ready_timeout):
            return
        while True:
            try:
                await self.poll_once()
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("Audit approval relay poll needs another attempt")
            await asyncio.sleep(self.poll_seconds)

    # ---- posting cards ---------------------------------------------------

    async def poll_once(self):
        """Post a card for each pending lead that has no card yet. Returns cards posted."""
        for name, adapter in list(self.active.items()):
            if await self._privacy_problem(adapter):
                self.active.pop(name, None)
        if not self.active:
            return 0
        posted = 0
        for issue in await self.github.list_pending():
            number = issue.get("number")
            if not isinstance(number, int):
                continue
            missing = [a for n, a in self.active.items() if not self.store.by_issue(n, number)]
            if not missing:
                continue
            try:
                lead = parse_lead(issue.get("body"))
            except LeadError as error:
                logger.warning("Audit approval relay skips issue #%s: %s", number, error)
                continue
            url = self.github.issue_url(issue)
            for adapter in missing:
                try:
                    message_id = await adapter.post(format_card(lead, url, markdown=adapter.markdown))
                except Exception:
                    logger.exception("Audit approval relay could not post issue #%s to %s", number, adapter.label)
                    continue
                self.store.save(adapter.name, number, adapter.channel_id, message_id)
                posted += 1
                try:
                    await adapter.add_choices(message_id)
                except Exception:
                    logger.warning("Audit approval relay could not add reactions to the card for #%s", number)
        return posted

    # ---- reactions -------------------------------------------------------

    async def on_discord_reaction(self, payload):
        member = getattr(payload, "member", None)
        name = getattr(member, "display_name", None) or str(payload.user_id)
        await self.handle_reaction("discord", payload.channel_id, payload.message_id,
                                   payload.user_id, str(payload.emoji), name)

    async def on_matrix_reaction(self, room, event):
        name = None
        try:
            name = room.user_name(event.sender)
        except Exception:
            pass
        await self.handle_reaction("matrix", room.room_id, event.reacts_to, event.sender,
                                   event.key, name or event.sender)

    async def handle_reaction(self, platform, channel_id, message_id, user_id, emoji, display_name):
        """Apply one reaction. Returns what happened, for logs and tests."""
        adapter = self.active.get(platform)
        if adapter is None or str(channel_id) != adapter.channel_id:
            return "ignored"
        user_id = str(user_id)
        if not user_id or user_id == adapter.bot_user_id:
            return "ignored"
        if user_id not in self.approvers.get(platform, set()):
            return "ignored"
        target = CHOICES.get(str(emoji).replace("️", ""))
        if target is None:
            return "ignored"
        card = self.store.by_message(platform, channel_id, message_id)
        if card is None:
            return "ignored"
        async with self._lock:
            return await self._decide(card["issue_number"], target, adapter, f"{display_name} ({user_id})")

    async def _decide(self, number, target, adapter, who):
        try:
            issue = await self.github.get_issue(number)
        except Exception:
            logger.exception("Audit approval relay could not read issue #%s", number)
            await self._edit_cards(number, None, f"⚠️ Could not read issue #{number}. React again later.")
            return "failed"
        labels = label_names(issue)
        if PENDING not in labels or issue.get("state") != "open":
            existing = next((DECISION_LABELS[label] for label in (APPROVED, SKIPPED) if label in labels),
                            "closed" if issue.get("state") != "open" else "not pending")
            self.store.set_state(number, existing)
            await self._edit_cards(number, issue, f"ℹ️ Already {existing} on GitHub. No change made.")
            return "unchanged"
        verb = "Approved" if target == APPROVED else "Skipped"
        when = self.clock()
        try:
            # Remove pending first: if a later step fails, the lead is not approved.
            await self.github.remove_label(number, PENDING)
            await self.github.add_labels(number, [target])
            await self.github.comment(number, f"{verb} by {who} via {adapter.label} at {when}")
            if target == SKIPPED:
                await self.github.close_issue(number)
        except Exception:
            logger.exception("Audit approval relay could not record the decision on issue #%s", number)
            await self._edit_cards(number, issue, f"⚠️ Could not record the decision on issue #{number}. Check it on GitHub.")
            return "failed"
        self.store.set_state(number, DECISION_LABELS[target])
        icon = APPROVE_EMOJI if target == APPROVED else SKIP_EMOJI
        await self._edit_cards(number, issue, f"{icon} {verb.upper()} by {who} via {adapter.label} at {when}")
        logger.info("Audit lead #%s %s by %s via %s", number, verb.lower(), who, adapter.label)
        return DECISION_LABELS[target]

    async def _edit_cards(self, number, issue, header):
        lead = None
        if issue:
            try:
                lead = parse_lead(issue.get("body"))
            except LeadError:
                lead = None
        for name, adapter in self.active.items():
            card = self.store.by_issue(name, number)
            if not card:
                continue
            if lead:
                text = format_card(lead, self.github.issue_url(issue), markdown=adapter.markdown, header=header)
            else:
                text = header
            try:
                await adapter.edit(card["message_id"], text)
            except Exception:
                logger.warning("Audit approval relay could not update the %s card for #%s", adapter.label, number)


def build_relay(config, db_path, discord_observer=None, matrix_observer=None):
    """Build the relay from settings, or return None when it is not configured."""
    repo = (getattr(config, "RATIAUDIT_REPO", "") or "").strip()
    token = getattr(config, "RATIAUDIT_GITHUB_TOKEN", None)
    discord_channel = str(getattr(config, "RATIAUDIT_DISCORD_CHANNEL_ID", "") or "").strip()
    matrix_room = str(getattr(config, "RATIAUDIT_MATRIX_ROOM_ID", "") or "").strip()
    approvers = {
        "discord": parse_ids(getattr(config, "RATIAUDIT_APPROVER_DISCORD_IDS", "")),
        "matrix": parse_ids(getattr(config, "RATIAUDIT_APPROVER_MATRIX_IDS", "")),
    }
    if not token or not (discord_channel or matrix_room):
        return None
    if not repo:
        logger.error("Audit approval relay is disabled: set RATIAUDIT_REPO")
        return None
    platforms = {}
    if discord_channel:
        observed = parse_ids(getattr(config, "DISCORD_ALLOWED_CHANNEL_IDS", ""))
        if discord_observer is None:
            logger.error("Audit approval relay: Discord is not connected, so the Discord card channel is off")
        elif not approvers["discord"]:
            logger.error("Audit approval relay: set RATIAUDIT_APPROVER_DISCORD_IDS to use Discord")
        elif discord_channel in observed:
            logger.error("Audit approval relay: the card channel must not be in DISCORD_ALLOWED_CHANNEL_IDS "
                         "(the AI must not read the cards)")
        else:
            platforms["discord"] = DiscordCards(discord_observer, discord_channel)
    if matrix_room:
        observed = parse_ids(getattr(config, "PUBLIC_MATRIX_ROOM_IDS", "")) | parse_ids(getattr(config, "MATRIX_ROOM_ID", ""))
        if matrix_observer is None:
            logger.error("Audit approval relay: Matrix is not connected, so the Matrix card room is off")
        elif not approvers["matrix"]:
            logger.error("Audit approval relay: set RATIAUDIT_APPROVER_MATRIX_IDS to use Matrix")
        elif matrix_room in observed:
            logger.error("Audit approval relay: the card room must not be MATRIX_ROOM_ID or a public room "
                         "(the AI must not read the cards)")
        else:
            platforms["matrix"] = MatrixCards(matrix_observer, matrix_room)
    if not platforms:
        logger.error("Audit approval relay is disabled: no usable card channel")
        return None
    return AuditApprovalRelay(
        LeadIssues(repo, token), CardStore(db_path), platforms, approvers,
        poll_seconds=getattr(config, "RATIAUDIT_POLL_SECONDS", 300),
    )
