"""
The read-only guarantee, enforced in the HTTP layer.

Three independent controls have to fail before this agent can modify code:

  1. IAM      - the service principal holds Reader on the Synapse workspace and
                a read-scoped Azure DevOps token.
  2. Toolbelt - no node in the agent graph is given a write function.
  3. This module - every outbound request passes a per-host method allowlist.

Control 3 exists because 1 and 2 are configuration, and configuration drifts.
A prompt instruction is not on this list; it is not a control.
"""

from __future__ import annotations

import logging
from urllib.parse import urlparse

import httpx

log = logging.getLogger(__name__)

READ_METHODS = frozenset({"GET", "HEAD", "OPTIONS"})


class WriteAttemptBlocked(RuntimeError):
    """Raised when a session attempts a method it is not permitted to use."""


class GuardedClient:
    """An httpx client restricted to a host suffix and a set of HTTP methods.

    POST is deliberately allowed for the Synapse session: the Synapse run-history
    API models queries as POST (``queryPipelineRuns``), so method alone cannot
    distinguish read from write there. The path allowlist does that instead.
    """

    def __init__(
        self,
        name: str,
        host_suffix: str,
        allowed_methods: frozenset[str],
        allowed_paths: tuple[str, ...] | None = None,
        timeout: float = 60.0,
    ) -> None:
        self.name = name
        self.host_suffix = host_suffix
        self.allowed_methods = allowed_methods
        self.allowed_paths = allowed_paths
        self._client = httpx.Client(timeout=timeout)

    def request(self, method: str, url: str, **kwargs) -> httpx.Response:
        method = method.upper()
        parsed = urlparse(url)

        if not parsed.hostname or not parsed.hostname.endswith(self.host_suffix):
            raise WriteAttemptBlocked(
                f"[{self.name}] host {parsed.hostname!r} is outside {self.host_suffix!r}"
            )

        if method not in self.allowed_methods:
            raise WriteAttemptBlocked(
                f"[{self.name}] method {method} is not permitted on this session"
            )

        if self.allowed_paths is not None:
            path = parsed.path.lower()
            if not any(fragment in path for fragment in self.allowed_paths):
                raise WriteAttemptBlocked(
                    f"[{self.name}] path {parsed.path!r} is not on the read allowlist"
                )

        log.debug("[%s] %s %s", self.name, method, parsed.path)
        return self._client.request(method, url, **kwargs)

    def get(self, url: str, **kwargs) -> httpx.Response:
        return self.request("GET", url, **kwargs)

    def post(self, url: str, **kwargs) -> httpx.Response:
        return self.request("POST", url, **kwargs)

    def close(self) -> None:
        self._client.close()


def synapse_session(workspace_host: str) -> GuardedClient:
    """Reads run history and artifacts. Cannot publish, trigger, cancel or delete."""
    return GuardedClient(
        name="synapse-read",
        host_suffix=workspace_host,
        allowed_methods=frozenset({"GET", "POST"}),
        allowed_paths=(
            "querypipelineruns",
            "queryactivityruns",
            "pipelineruns",
            "/pipelines/",
            "/notebooks/",
            "/sqlscripts/",
            "/datasets/",
            "/linkedservices/",
            "/sparkconfigurations/",
            "/monitoring/",
        ),
    )


def repo_session() -> GuardedClient:
    """Reads artifact JSON from Azure DevOps Repos. GET only, no push path."""
    return GuardedClient(
        name="ado-repo-read",
        host_suffix="dev.azure.com",
        allowed_methods=READ_METHODS,
        allowed_paths=("/_apis/git/",),
    )


def boards_session() -> GuardedClient:
    """The single outbound write in the system, scoped to work item tracking.

    Separate credential, separate allowlist. It can file a bug; it cannot reach
    the Git API even though both live on dev.azure.com.
    """
    return GuardedClient(
        name="ado-boards-write",
        host_suffix="dev.azure.com",
        allowed_methods=frozenset({"GET", "POST", "PATCH"}),
        allowed_paths=("/_apis/wit/",),
    )
