import os
from dataclasses import dataclass

REDIRECT_URI = "https://login.microsoftonline.com/common/oauth2/nativeclient"
TENANT = "common"
SCOPES = [
    "openid",
    "profile",
    "offline_access",
    "https://graph.microsoft.com/Mail.Read",
    "https://graph.microsoft.com/Files.Read",
    "User.Read",
]
ROUTE_PATTERN = "**/*.{png,jpg,jpeg,webp,gif,svg,mp4,webm,woff,woff2}"


@dataclass(frozen=True)
class OutputPaths:
    error_file: str
    not_exist: str
    wrong_pass: str
    too_many_requests: str
    help_us: str
    not_access_token: str
    data_rac: str
    account_locked: str
    ok_file: str
    stop_file: str
    tokens_file: str


@dataclass(frozen=True)
class RuntimeConfig:
    accounts_file: str
    proxy_file: str
    output_dir: str
    output: OutputPaths
    client_id: str
    use_proxy: bool
    headless: bool
    worker_rest_seconds: int
    timeout_seconds: int

    @property
    def action_timeout_ms(self) -> int:
        return max(5000, self.timeout_seconds * 1000)

    @property
    def short_timeout_ms(self) -> int:
        return max(3000, self.action_timeout_ms // 2)

    @property
    def navigation_timeout_ms(self) -> int:
        return max(15000, self.timeout_seconds * 1000)

    @property
    def auth_code_timeout_seconds(self) -> int:
        return max(10, self.timeout_seconds)



def _safe_int(value, default_value: int) -> int:
    try:
        return int(str(value).strip())
    except Exception:
        return default_value



def _read_non_empty_lines(path: str) -> list[str]:
    if not os.path.exists(path):
        return []
    with open(path, "r", encoding="utf-8") as f:
        return [line.strip() for line in f if line.strip()]


def _resolve_client_id(settings: dict) -> str:
    _ = settings
    try:
        from ..client_store import ClientStore

        return ClientStore().choose_random_client_id()
    except Exception as exc:
        raise ValueError(f"Missing valid client_id source (client.tfh/client_id.txt): {exc}") from exc


def _build_output_paths(output_dir: str) -> OutputPaths:
    return OutputPaths(
        error_file=os.path.join(output_dir, "error.txt"),
        not_exist=os.path.join(output_dir, "not_exist.txt"),
        wrong_pass=os.path.join(output_dir, "wrong_pass.txt"),
        too_many_requests=os.path.join(output_dir, "too_many_requests.txt"),
        help_us=os.path.join(output_dir, "help_us.txt"),
        not_access_token=os.path.join(output_dir, "not_access_token.txt"),
        data_rac=os.path.join(output_dir, "data_rac.txt"),
        account_locked=os.path.join(output_dir, "account_locked.txt"),
        ok_file=os.path.join(output_dir, "ok.txt"),
        stop_file=os.path.join(output_dir, "stop.txt"),
        tokens_file=os.path.join(output_dir, "tokens.jsonl"),
    )



def build_runtime_config(base_dir: str, settings: dict):
    base_dir = os.path.abspath(base_dir)
    data_dir = os.path.join(base_dir, "data")
    output_dir = os.path.join(base_dir, "output")

    source_accounts_file = os.path.join(data_dir, "accounts.txt")
    proxy_file = os.path.join(data_dir, "proxies.txt")

    accounts = _read_non_empty_lines(source_accounts_file)

    thread_count = max(1, _safe_int(settings.get("thread_count", 1), 1))
    rest_seconds = max(0, _safe_int(settings.get("thread_rest", 1), 1))
    timeout_seconds = max(5, _safe_int(settings.get("thread_timeout", 15), 15))
    headless = bool(settings.get("headless", False))

    output_paths = _build_output_paths(output_dir)

    runtime_config = RuntimeConfig(
        accounts_file=source_accounts_file,
        proxy_file=proxy_file,
        output_dir=output_dir,
        output=output_paths,
        client_id=_resolve_client_id(settings),
        use_proxy=bool(settings.get("use_proxy", False)),
        headless=headless,
        worker_rest_seconds=rest_seconds,
        timeout_seconds=timeout_seconds,
    )
    return runtime_config, thread_count, len(accounts)
