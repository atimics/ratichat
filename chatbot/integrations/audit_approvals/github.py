"""Small GitHub REST client for ratiaudit lead issues."""

import logging
from urllib.parse import quote

import httpx

from .lead import LEAD_LABEL, PENDING

logger = logging.getLogger(__name__)


class GitHubError(RuntimeError):
    pass


class LeadIssues:
    """Read and label lead issues in one repo. Needs Issues read/write."""

    def __init__(self, repo, token, *, base_url="https://api.github.com", client=None):
        if not repo or repo.count("/") != 1:
            raise ValueError("RATIAUDIT_REPO must look like owner/name")
        self.repo = repo
        self._client = client or httpx.AsyncClient(
            base_url=base_url, timeout=20,
            headers={
                "Authorization": f"Bearer {token}",
                "Accept": "application/vnd.github+json",
                "X-GitHub-Api-Version": "2022-11-28",
                "User-Agent": "ratichat-audit-relay",
            },
        )

    async def close(self):
        await self._client.aclose()

    async def _request(self, method, path, *, ok_missing=False, **kwargs):
        response = await self._client.request(method, f"/repos/{self.repo}{path}", **kwargs)
        if ok_missing and response.status_code == 404:
            return None
        if response.status_code >= 300:
            raise GitHubError(f"GitHub {method} {path} returned {response.status_code}")
        return response.json() if response.content else None

    def issue_url(self, issue):
        url = issue.get("html_url")
        expected = f"https://github.com/{self.repo}/issues/"
        if isinstance(url, str) and url.startswith(expected):
            return url
        return f"{expected}{int(issue['number'])}"

    async def list_pending(self, max_pages=10):
        issues = []
        for page in range(1, max_pages + 1):
            batch = await self._request("GET", "/issues", params={
                "state": "open", "labels": f"{LEAD_LABEL},{PENDING}",
                "per_page": 100, "page": page, "sort": "created", "direction": "asc",
            }) or []
            issues += [item for item in batch if "pull_request" not in item]
            if len(batch) < 100:
                break
        return issues

    async def get_issue(self, number):
        return await self._request("GET", f"/issues/{int(number)}")

    async def remove_label(self, number, label):
        await self._request("DELETE", f"/issues/{int(number)}/labels/{quote(label, safe='')}", ok_missing=True)

    async def add_labels(self, number, labels):
        await self._request("POST", f"/issues/{int(number)}/labels", json={"labels": list(labels)})

    async def comment(self, number, body):
        await self._request("POST", f"/issues/{int(number)}/comments", json={"body": body})

    async def close_issue(self, number):
        await self._request("PATCH", f"/issues/{int(number)}", json={"state": "closed", "state_reason": "not_planned"})


def label_names(issue):
    return {label.get("name") if isinstance(label, dict) else str(label) for label in issue.get("labels", [])}
