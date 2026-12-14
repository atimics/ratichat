"""Parse ratiaudit lead issues and format approval cards.

This is plain code. Nothing here calls the AI engine.
"""

import re
from dataclasses import dataclass
from typing import Optional

PENDING = "lead:pending"
APPROVED = "lead:approved"
SKIPPED = "lead:skipped"
LEAD_LABEL = "ratiaudit-lead"
DECISION_LABELS = {APPROVED: "approved", SKIPPED: "skipped"}

APPROVE_EMOJI = "✅"  # ✅
SKIP_EMOJI = "❌"  # ❌

DISCORD_LIMIT = 2000

_BLOCK = re.compile(
    r"^[ \t]*(`{3,}|~{3,})[ \t]*json[ \t]+ratiaudit-lead[ \t]*\r?\n(.*?)\r?\n[ \t]*\1[ \t]*$",
    re.MULTILINE | re.DOTALL,
)
_ADDRESS = re.compile(r"^0x[0-9a-fA-F]{40}$")
_CONTROL = re.compile(r"[\x00-\x08\x0b-\x1f\x7f​-‏‪-‮⁦-⁩]")
_MARKDOWN = re.compile(r"([\\*_~`|>#\[\]()<])")


class LeadError(ValueError):
    """The issue does not hold one valid ratiaudit lead block."""


@dataclass(frozen=True)
class Lead:
    id: str
    chain_id: int
    chain: str
    address: str
    explorer_url: str
    contract_name: str
    severity: str
    title: str
    summary: str
    balance_eth: Optional[float]
    contact: Optional[str]
    mode: str
    test_reason: str
    created_at: Optional[str] = None


def _text(data, key, *, required=True, max_len=500, one_line=True):
    value = data.get(key)
    if value is None and not required:
        return None
    if not isinstance(value, str):
        raise LeadError(f"{key} must be text")
    value = _CONTROL.sub(" ", value)
    if one_line:
        value = " ".join(value.split())
    value = value.strip()
    if required and not value:
        raise LeadError(f"{key} must not be empty")
    return value[:max_len]


def _url(value, name):
    if not isinstance(value, str) or not value.startswith("https://") or len(value) > 500:
        raise LeadError(f"{name} must be an https link")
    if any(ch.isspace() or ch in "<>\"'`" for ch in value) or _CONTROL.search(value):
        raise LeadError(f"{name} has characters that are not allowed")
    return value


def parse_lead(body) -> Lead:
    """Return the lead in an issue body, or raise LeadError."""
    import json

    if not isinstance(body, str):
        raise LeadError("issue has no body")
    blocks = _BLOCK.findall(body)
    if len(blocks) != 1:
        raise LeadError(f"expected one ratiaudit-lead block, found {len(blocks)}")
    try:
        data = json.loads(blocks[0][1])
    except ValueError as error:
        raise LeadError(f"lead block is not valid JSON: {error}") from None
    if not isinstance(data, dict):
        raise LeadError("lead block must be a JSON object")
    if data.get("version") != 1 or isinstance(data.get("version"), bool):
        raise LeadError("unsupported lead version")
    chain_id = data.get("chain_id")
    if type(chain_id) is not int or chain_id <= 0:
        raise LeadError("chain_id must be a positive whole number")
    address = data.get("address")
    if not isinstance(address, str) or not _ADDRESS.match(address):
        raise LeadError("address must be a 0x address")
    mode = data.get("mode")
    if mode not in ("offer", "disclosure"):
        raise LeadError("mode must be offer or disclosure")
    balance = data.get("balance_eth")
    if balance is not None and (isinstance(balance, bool) or not isinstance(balance, (int, float))
                                or balance != balance or balance < 0):
        raise LeadError("balance_eth must be a number or null")
    return Lead(
        id=_text(data, "id", max_len=200),
        chain_id=chain_id,
        chain=_text(data, "chain", max_len=60),
        address=address,
        explorer_url=_url(data.get("explorer_url"), "explorer_url"),
        contract_name=_text(data, "contract_name", required=False, max_len=120) or "(unnamed)",
        severity=_text(data, "severity", max_len=30),
        title=_text(data, "title", max_len=200),
        summary=_text(data, "summary", max_len=1500, one_line=False),
        balance_eth=float(balance) if balance is not None else None,
        contact=_text(data, "contact", required=False, max_len=200) or None,
        mode=mode,
        test_reason=_text(data, "test_reason", required=False, max_len=500) or "",
        created_at=_text(data, "created_at", required=False, max_len=40),
    )


def _clip(text, size):
    if size <= 0:
        return ""
    return text if len(text) <= size else text[: max(size - 1, 0)] + "…"


def format_card(lead: Lead, issue_url: str, *, markdown=True, limit=DISCORD_LIMIT, header=None) -> str:
    """Build the card text. Untrusted fields are escaped when markdown is on."""

    def esc(value):
        return _MARKDOWN.sub(r"\\\1", value) if markdown else value

    def bold(value):
        return f"**{value}**" if markdown else value

    def link(url):
        return f"<{url}>" if markdown else url

    balance = "unknown" if lead.balance_eth is None else f"{lead.balance_eth:,.4f}".rstrip("0").rstrip(".") + " ETH"
    if lead.mode == "disclosure":
        mode_line = "\U0001f6a8 " + bold("FUNDS AT RISK — private disclosure, no price") + " \U0001f6a8"
    else:
        mode_line = "Mode: offer (free finding + paid audit offer)"
    top = []
    if header:
        top.append(header)
    top += [
        bold(f"[{esc(lead.severity)}] {esc(lead.title)}"),
        mode_line,
        f"Contract: {esc(lead.contract_name)} on {esc(lead.chain)} (chain {lead.chain_id})",
        f"Address: {lead.address} — {link(lead.explorer_url)}",
        f"Balance: {balance}",
        f"Contact: {esc(lead.contact) if lead.contact else 'none found'}",
    ]
    bottom = [
        f"Issue: {link(issue_url)}",
        f"React {APPROVE_EMOJI} to approve or {SKIP_EMOJI} to skip." if not header else "",
    ]
    summary = esc(lead.summary)
    reason = esc(lead.test_reason)

    def build(s, r):
        lines = top + ["", "Summary: " + s]
        if r:
            lines.append("Test: " + r)
        lines += [""] + [line for line in bottom if line]
        return "\n".join(lines)

    text = build(summary, reason)
    if len(text) > limit:
        reason = _clip(reason, max(limit - len(build(summary, "")) - 1, 120))
        text = build(summary, reason)
    if len(text) > limit:
        summary = _clip(summary, max(len(summary) - (len(text) - limit), 0))
        text = build(summary, reason)
    return _clip(text, limit)
