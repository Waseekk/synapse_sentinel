"""Configuration. Everything comes from the environment; nothing is hard-coded."""

from __future__ import annotations

from functools import lru_cache

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    # --- Azure identity (one service principal, Reader only) ---
    azure_tenant_id: str
    azure_client_id: str
    azure_client_secret: str

    # --- Synapse ---
    synapse_workspace: str                      # e.g. "metlife-analytics-ws"
    synapse_api_version: str = "2020-12-01"
    poll_interval_seconds: int = 180
    poll_overlap_seconds: int = 120             # re-scan window; dedup by runId

    # --- Azure DevOps ---
    ado_org: str
    ado_project: str
    ado_repo_id: str
    ado_branch: str = "main"
    ado_read_pat: str                           # Code: Read
    ado_boards_pat: str                         # Work Items: Read & Write
    ado_area_path: str | None = None

    # --- Azure OpenAI (in-tenant; no public endpoint) ---
    aoai_endpoint: str
    aoai_api_key: str
    aoai_deployment: str = "gpt-4o"
    aoai_api_version: str = "2024-10-21"

    # --- Stores ---
    postgres_dsn: str = "postgresql://sentinel:sentinel@localhost:5432/sentinel"
    qdrant_url: str = "http://localhost:6333"
    qdrant_collection: str = "synapse_artifacts"
    embedding_model: str = "BAAI/bge-m3"

    # --- MDFE (config-driven retrieval) ---
    # Read-only login into the SQL pool holding mdfe.MDFECONFIGS and the target
    # Delta schemas. Unset on a fully code-driven workspace: retrieve() falls
    # back to the Git-only path.
    mdfe_dsn: str | None = None

    # --- Email notification (optional; unset disables it) ---
    smtp_user: str | None = None
    smtp_app_password: str | None = None
    email_to: str | None = None

    # --- Demo poller fallback (used only when Sentinel() can't reach a real
    # Azure tenant — see src/ingest/demo_poller.py) ---
    openai_api_key: str | None = None

    # --- Critic (optional independent model for the verification step; unset
    # falls back to one model end to end, per src/agent/graph.py) ---
    critic_aoai_deployment: str | None = None   # distinct Azure deployment for the real poller
    critic_model: str = "gpt-4o-mini"           # distinct public-OpenAI model for the demo poller

    # --- Behaviour ---
    max_critic_retries: int = 2
    escalate_after_occurrences: int = 5
    disable_scheduler: bool = False  # dashboard-only: no automatic poll cycle

    @property
    def synapse_host(self) -> str:
        return f"{self.synapse_workspace}.dev.azuresynapse.net"

    @property
    def synapse_base(self) -> str:
        return f"https://{self.synapse_host}"

    @property
    def ado_base(self) -> str:
        return f"https://dev.azure.com/{self.ado_org}/{self.ado_project}"


@lru_cache
def get_settings() -> Settings:
    return Settings()
