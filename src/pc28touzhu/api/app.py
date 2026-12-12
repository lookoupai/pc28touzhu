"""Minimal WSGI application for executor-facing APIs."""
from __future__ import annotations

import json
import re
from io import BytesIO
from pathlib import Path
from typing import Any, Callable, Dict, Iterable, Optional, Tuple
from urllib.parse import parse_qs

from pc28touzhu.api.ui_navigation import PAGE_ROUTES, ADMIN_PAGE_ROUTES, render_navigation, navigation_data

from pc28touzhu.auth import (
    SESSION_COOKIE_NAME,
    build_session_cookie_value,
    build_set_cookie_header,
    get_cookie_value,
    hash_password,
    parse_session_cookie_value,
    verify_password,
)
from pc28touzhu.services.job_service import heartbeat_executor, pull_jobs, report_job
from pc28touzhu.executor.db_repository import ExecutionContractError
from pc28touzhu.services.auto_trigger_service import (
    create_auto_trigger_rule,
    delete_auto_trigger_rule,
    list_auto_trigger_events,
    list_auto_trigger_rules,
    resume_auto_trigger_rule_day,
    run_auto_trigger_cycle,
    stop_auto_trigger_rule_current_run,
    update_auto_trigger_rule,
    update_auto_trigger_rule_status,
)
from pc28touzhu.services.pc28_draw_service import get_pc28_draw_clock
from pc28touzhu.services.platform_service import (
    begin_telegram_account_login,
    create_user,
    create_delivery_target,
    create_message_template,
    list_executor_instances,
    list_recent_execution_failures,
    list_platform_alerts,
    list_execution_jobs,
    list_message_templates,
    list_support_snapshot,
    retry_execution_job,
    create_telegram_account,
    create_raw_item,
    create_signal,
    create_source,
    create_subscription,
    delete_source,
    dispatch_signal,
    delete_delivery_target,
    delete_subscription,
    delete_telegram_account,
    fetch_source,
    import_telegram_account_session,
    list_users,
    list_delivery_targets,
    list_delivery_target_summaries,
    list_telegram_accounts,
    list_raw_items,
    list_signals,
    list_sources,
    list_source_summaries,
    list_subscription_daily_stats,
    list_subscription_runtime_runs,
    list_subscription_summaries,
    list_subscriptions,
    normalize_raw_item,
    restart_subscription_cycle,
    reset_subscription_runtime,
    resolve_subscription_progression,
    resolve_pending_subscription_progressions,
    settle_subscription_progression,
    update_source,
    update_source_status,
    update_delivery_target,
    update_delivery_target_status,
    update_message_template,
    update_message_template_status,
    test_delivery_target_send,
    update_subscription,
    update_subscription_status,
    update_telegram_account,
    update_telegram_account_status,
    verify_telegram_account_login_code,
    verify_telegram_account_login_password,
)
from pc28touzhu.services.telegram_bot_service import (
    clear_telegram_binding,
    create_telegram_bind_token,
    get_telegram_binding_status,
)
from pc28touzhu.services.telegram_runtime_settings_service import (
    get_telegram_runtime_settings_for_admin,
    update_telegram_runtime_settings,
)


StartResponse = Callable[[str, list], None]
UI_DIR = Path(__file__).resolve().parents[1] / "ui"
ACCOUNT_DIALOG_PLACEHOLDER = "__ACCOUNT_DIALOG__"
UI_ASSET_FILENAME_MAP = {
    "ui-text.js": "ui_text.js",
    "account-menu.js": "account_menu.js",
    "auth-guard.js": "auth_guard.js",
    "auth-panel.js": "auth_panel.js",
    "app-shell.css": "app_shell.css",
    "app-shell.js": "app_shell.js",
    "bot-binding.js": "bot_binding.js",
}
SESSION_COOKIE_MAX_AGE = 2592000


class ApiPermissionError(PermissionError):
    def __init__(self, message: str, status_code: int = 401):
        super().__init__(message)
        self.status_code = int(status_code)


def _json_response(
    start_response: StartResponse,
    status_code: int,
    payload: Dict[str, Any],
    extra_headers: Optional[list[tuple[str, str]]] = None,
) -> Iterable[bytes]:
    body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    status_text = {
        200: "200 OK",
        201: "201 Created",
        400: "400 Bad Request",
        401: "401 Unauthorized",
        403: "403 Forbidden",
        404: "404 Not Found",
        405: "405 Method Not Allowed",
        409: "409 Conflict",
        500: "500 Internal Server Error",
        503: "503 Service Unavailable",
    }.get(status_code, f"{status_code} Unknown")
    headers = [
        ("Content-Type", "application/json; charset=utf-8"),
        ("Content-Length", str(len(body))),
    ]
    if extra_headers:
        headers.extend(extra_headers)
    start_response(status_text, headers)
    return [body]


def _text_response(
    start_response: StartResponse,
    status_code: int,
    body: str,
    content_type: str,
    extra_headers: Optional[list[tuple[str, str]]] = None,
) -> Iterable[bytes]:
    data = body.encode("utf-8")
    status_text = {
        200: "200 OK",
        401: "401 Unauthorized",
        403: "403 Forbidden",
        404: "404 Not Found",
        405: "405 Method Not Allowed",
        500: "500 Internal Server Error",
    }.get(status_code, f"{status_code} Unknown")
    headers = [
        ("Content-Type", content_type),
        ("Content-Length", str(len(data))),
    ]
    if content_type.startswith("text/html") or "javascript" in content_type or content_type.startswith("text/css"):
        headers.append(("Cache-Control", "no-store, max-age=0"))
    if extra_headers:
        headers.extend(extra_headers)
    start_response(status_text, headers)
    return [data]


def _load_ui_file(filename: str) -> str:
    path = UI_DIR / filename
    if not path.exists():
        raise FileNotFoundError(filename)
    return path.read_text(encoding="utf-8")


def _resolve_ui_asset_filename(filename: str) -> str:
    return UI_ASSET_FILENAME_MAP.get(str(filename or "").strip(), str(filename or "").strip())


def _asset_version(filename: str) -> str:
    path = UI_DIR / _resolve_ui_asset_filename(filename)
    if not path.exists():
        return "0"
    return str(int(path.stat().st_mtime))


def _load_ui_html_file(filename: str, page_path: str = "") -> str:
    text = _load_ui_file(filename)
    page_path = page_path or next((path for path, page in PAGE_ROUTES.items() if page["template"] == filename), "/")
    if "__APP_SHELL__" in text:
        shell = _load_ui_file("app_shell.html")
        shell = shell.replace("__PAGE_TITLE__", PAGE_ROUTES[page_path]["title"])
        shell = shell.replace("__APP_NAVIGATION__", render_navigation(page_path))
        shell = shell.replace("__NAVIGATION_DATA__", navigation_data(page_path))
        text = text.replace("__APP_SHELL__", shell)
        text = text.replace("<body", '<body class="has-app-shell"', 1)
        text = text.replace("__PAGE_TITLE__", PAGE_ROUTES[page_path]["title"])
        if filename == "autobet.html":
            scope = page_path.rsplit("/", 1)[-1]
            text = text.replace("__WORKSPACE_CONTENT__", _load_ui_file("workspace_%s.html" % scope))
            text = text.replace('data-autobet-scope="workbench"', 'data-autobet-scope="%s"' % page_path.rsplit("/", 1)[-1])
        text = text.replace("</head>", '<link rel="stylesheet" href="/assets/app-shell.css">\n</head>')
        text = text.replace('<script src="/assets/auth-panel.js">', '<script src="/assets/app-shell.js"></script>\n    <script src="/assets/auth-panel.js">')
    if ACCOUNT_DIALOG_PLACEHOLDER in text:
        text = text.replace(ACCOUNT_DIALOG_PLACEHOLDER, _load_ui_file("account_dialog.html"))

    def replace_asset(match: re.Match[str]) -> str:
        asset_name = str(match.group(1) or "").strip()
        if not asset_name:
            return match.group(0)
        return '/assets/%s?v=%s' % (asset_name, _asset_version(asset_name))

    return re.sub(r'/assets/([A-Za-z0-9_.-]+)', replace_asset, text)


def _read_json_body(environ: Dict[str, Any]) -> Dict[str, Any]:
    raw_length = environ.get("CONTENT_LENGTH") or "0"
    try:
        content_length = int(raw_length)
    except (TypeError, ValueError):
        content_length = 0

    data = environ["wsgi.input"].read(content_length) if content_length > 0 else b""
    if not data:
        return {}

    payload = json.loads(data.decode("utf-8"))
    if not isinstance(payload, dict):
        raise ValueError("请求体必须为 JSON 对象")
    return payload


def _parse_authorization(environ: Dict[str, Any]) -> str:
    header = str(environ.get("HTTP_AUTHORIZATION") or "").strip()
    if not header.startswith("Bearer "):
        return ""
    return header[7:].strip()


def _query_value(environ: Dict[str, Any], key: str, default: str = "") -> str:
    query_string = str(environ.get("QUERY_STRING") or "")
    values = parse_qs(query_string).get(key)
    return values[0] if values else default


class PlatformApiApplication:
    def __init__(
        self,
        repository: Any,
        executor_api_token: str,
        session_secret: str,
        platform_config: Any = None,
        telegram_bot_config: Any = None,
        runtime_config: Any = None,
        rule_lab_service: Any = None,
    ):
        self.repository = repository
        self.executor_api_token = executor_api_token
        self.session_secret = session_secret
        self.platform_config = platform_config
        self.telegram_bot_config = telegram_bot_config
        self.runtime_config = runtime_config
        self.rule_lab_service = rule_lab_service
        self.executor_stale_after_seconds = int(getattr(platform_config, "executor_stale_after_seconds", 60) or 60)
        self.executor_offline_after_seconds = int(getattr(platform_config, "executor_offline_after_seconds", 300) or 300)
        self.auto_retry_max_attempts = int(getattr(platform_config, "auto_retry_max_attempts", 3) or 3)
        self.auto_retry_base_delay_seconds = int(getattr(platform_config, "auto_retry_base_delay_seconds", 30) or 30)
        self.alert_failure_streak_threshold = int(getattr(platform_config, "alert_failure_streak_threshold", 3) or 3)
        self.telegram_bind_token_ttl_seconds = int(
            getattr(telegram_bot_config, "bind_token_ttl_seconds", 600) or 600
        )

    def __call__(self, environ: Dict[str, Any], start_response: StartResponse) -> Iterable[bytes]:
        try:
            return self._dispatch(environ, start_response)
        except PermissionError as exc:
            status_code = int(getattr(exc, "status_code", 401) or 401)
            return _json_response(start_response, status_code, {"error": str(exc)})
        except ExecutionContractError as exc:
            return _json_response(start_response,exc.status_code,{'error':str(exc),'code':exc.code})
        except ValueError as exc:
            payload = getattr(exc, "payload", None)
            if isinstance(payload, dict) and payload.get("error"):
                return _json_response(start_response, 400, payload)
            return _json_response(start_response, 400, {"error": str(exc)})
        except Exception as exc:
            return _json_response(start_response, 500, {"error": str(exc)})

    def _dispatch(self, environ: Dict[str, Any], start_response: StartResponse) -> Iterable[bytes]:
        method = str(environ.get("REQUEST_METHOD") or "GET").upper()
        path = str(environ.get("PATH_INFO") or "/")
        normalized_path = path if path == "/" else path.rstrip("/")

        if normalized_path == "/autobet" or normalized_path in PAGE_ROUTES:
            if method != "GET":
                return _json_response(start_response, 405, {"error": "method not allowed"})
            if normalized_path == "/autobet" or path != normalized_path:
                destination = "/" if normalized_path == "/autobet" else normalized_path
                query = str(environ.get("QUERY_STRING") or "")
                if query:
                    destination += "?" + query
                start_response("302 Found", [("Location", destination), ("Cache-Control", "no-store"), ("Content-Length", "0")])
                return [b""]
            page = PAGE_ROUTES[normalized_path]
            if page["admin"]:
                try:
                    self._require_admin_console_user(environ)
                except PermissionError as exc:
                    status_code = int(getattr(exc, "status_code", 401))
                    return _text_response(start_response, status_code, self._render_admin_access_denied(str(exc), normalized_path), "text/html; charset=utf-8")
            return _text_response(start_response, 200, _load_ui_html_file(page["template"], normalized_path), "text/html; charset=utf-8")

        shared_assets = {
            "/assets/app-shell.css": ("app_shell.css", "text/css"),
            "/assets/app-shell.js": ("app_shell.js", "application/javascript"),
            "/assets/bot-binding.js": ("bot_binding.js", "application/javascript"),
            "/assets/live.js": ("live.js", "application/javascript"),
            "/assets/live.css": ("live.css", "text/css"),
            "/assets/workbench.css": ("workbench.css", "text/css"),
            "/assets/rule_lab.css": ("rule_lab.css", "text/css"),
            "/assets/rule_lab.js": ("rule_lab.js", "application/javascript"),
            "/assets/rule_lab_staking.js": ("rule_lab_staking.js", "application/javascript"),
            "/assets/rule_lab_self_service.js": ("rule_lab_self_service.js", "application/javascript"),
            "/assets/rule_lab_research.js": ("rule_lab_research.js", "application/javascript"),
            "/assets/rule_lab_auto_trigger.js": ("rule_lab_auto_trigger.js", "application/javascript"),
            "/assets/execution_observation.js": ("execution_observation.js", "application/javascript"),
        }
        if path in shared_assets:
            if method != "GET":
                return _json_response(start_response, 405, {"error": "method not allowed"})
            filename, content_type = shared_assets[path]
            return _text_response(start_response, 200, _load_ui_file(filename), content_type + "; charset=utf-8")

        if path == "/assets/home.css":
            if method != "GET":
                return _json_response(start_response, 405, {"error": "method not allowed"})
            return _text_response(start_response, 200, _load_ui_file("home.css"), "text/css; charset=utf-8")

        if path == "/assets/home.js":
            if method != "GET":
                return _json_response(start_response, 405, {"error": "method not allowed"})
            return _text_response(
                start_response,
                200,
                _load_ui_file("home.js"),
                "application/javascript; charset=utf-8",
            )

        if path == "/assets/records.css":
            if method != "GET":
                return _json_response(start_response, 405, {"error": "method not allowed"})
            return _text_response(start_response, 200, _load_ui_file("records.css"), "text/css; charset=utf-8")

        if path == "/assets/records.js":
            if method != "GET":
                return _json_response(start_response, 405, {"error": "method not allowed"})
            return _text_response(
                start_response,
                200,
                _load_ui_file("records.js"),
                "application/javascript; charset=utf-8",
            )

        if path == "/assets/autobet.css":
            if method != "GET":
                return _json_response(start_response, 405, {"error": "method not allowed"})
            return _text_response(start_response, 200, _load_ui_file("autobet.css"), "text/css; charset=utf-8")

        if path == "/assets/autobet.js":
            if method != "GET":
                return _json_response(start_response, 405, {"error": "method not allowed"})
            return _text_response(
                start_response,
                200,
                _load_ui_file("autobet.js"),
                "application/javascript; charset=utf-8",
            )

        if path == "/assets/auto_triggers.css":
            if method != "GET":
                return _json_response(start_response, 405, {"error": "method not allowed"})
            return _text_response(start_response, 200, _load_ui_file("auto_triggers.css"), "text/css; charset=utf-8")

        if path == "/assets/auto_triggers.js":
            if method != "GET":
                return _json_response(start_response, 405, {"error": "method not allowed"})
            return _text_response(
                start_response,
                200,
                _load_ui_file("auto_triggers.js"),
                "application/javascript; charset=utf-8",
            )

        if path == "/assets/ui-text.js":
            if method != "GET":
                return _json_response(start_response, 405, {"error": "method not allowed"})
            return _text_response(
                start_response,
                200,
                _load_ui_file("ui_text.js"),
                "application/javascript; charset=utf-8",
            )

        if path == "/assets/account-menu.js":
            if method != "GET":
                return _json_response(start_response, 405, {"error": "method not allowed"})
            return _text_response(
                start_response,
                200,
                _load_ui_file("account_menu.js"),
                "application/javascript; charset=utf-8",
            )

        if path == "/assets/auth-guard.js":
            if method != "GET":
                return _json_response(start_response, 405, {"error": "method not allowed"})
            return _text_response(
                start_response,
                200,
                _load_ui_file("auth_guard.js"),
                "application/javascript; charset=utf-8",
            )

        if path == "/assets/auth-panel.js":
            if method != "GET":
                return _json_response(start_response, 405, {"error": "method not allowed"})
            return _text_response(
                start_response,
                200,
                _load_ui_file("auth_panel.js"),
                "application/javascript; charset=utf-8",
            )

        if path == "/assets/alerts.css":
            if method != "GET":
                return _json_response(start_response, 405, {"error": "method not allowed"})
            return _text_response(start_response, 200, _load_ui_file("alerts.css"), "text/css; charset=utf-8")

        if path == "/assets/alerts.js":
            if method != "GET":
                return _json_response(start_response, 405, {"error": "method not allowed"})
            return _text_response(
                start_response,
                200,
                _load_ui_file("alerts.js"),
                "application/javascript; charset=utf-8",
            )

        if path == "/assets/dashboard.css":
            if method != "GET":
                return _json_response(start_response, 405, {"error": "method not allowed"})
            return _text_response(start_response, 200, _load_ui_file("dashboard.css"), "text/css; charset=utf-8")

        if path == "/assets/dashboard.js":
            if method != "GET":
                return _json_response(start_response, 405, {"error": "method not allowed"})
            return _text_response(
                start_response,
                200,
                _load_ui_file("dashboard.js"),
                "application/javascript; charset=utf-8",
            )

        if path == "/api/health":
            if method != "GET":
                return _json_response(start_response, 405, {"error": "method not allowed"})
            return _json_response(start_response, 200, {"status": "ok"})

        if path == "/api/auth/register":
            if method != "POST":
                return _json_response(start_response, 405, {"error": "method not allowed"})
            payload = _read_json_body(environ)
            username = str(payload.get("username") or "").strip()
            password = str(payload.get("password") or "")
            email = str(payload.get("email") or "").strip()
            if not username:
                return _json_response(start_response, 400, {"error": "username 不能为空"})
            if not password:
                return _json_response(start_response, 400, {"error": "password 不能为空"})
            existing_user = self.repository.get_user_by_username(username)
            if existing_user:
                self._ensure_active_user(existing_user, login_message="当前账号已停用，无法完成注册初始化")
                if str(existing_user.get("password_hash") or "").strip():
                    return _json_response(start_response, 400, {"error": "用户名已存在"})
                user = self.repository.update_user_password(
                    existing_user["id"],
                    hash_password(password),
                    email=email or None,
                )
                if not user:
                    return _json_response(start_response, 404, {"error": "用户不存在"})
                user = self.repository.touch_user_login(user["id"]) or user
                cookie = self._build_session_cookie_header(user, environ)
                return _json_response(
                    start_response,
                    200,
                    {"user": user, "message": "已完成历史账号密码初始化"},
                    extra_headers=[cookie],
                )
            user = create_user(
                self.repository,
                payload={
                    "username": username,
                    "email": email,
                    "password_hash": hash_password(password),
                    "role": "user",
                },
            )["item"]
            user = self.repository.touch_user_login(user["id"]) or user
            cookie = self._build_session_cookie_header(user, environ)
            return _json_response(start_response, 200, {"user": user}, extra_headers=[cookie])

        if path == "/api/auth/login":
            if method != "POST":
                return _json_response(start_response, 405, {"error": "method not allowed"})
            payload = _read_json_body(environ)
            username = str(payload.get("username") or "").strip()
            password = str(payload.get("password") or "")
            user = self.repository.get_user_by_username(username) if username else None
            if user and not str(user.get("password_hash") or "").strip():
                return _json_response(start_response, 401, {"error": "该账号尚未设置密码，请先注册完成初始化"})
            if not user or not verify_password(password, user.get("password_hash") or ""):
                return _json_response(start_response, 401, {"error": "用户名或密码错误"})
            self._ensure_active_user(user, login_message="当前账号已停用，无法登录")
            user = self.repository.touch_user_login(user["id"]) or self.repository.get_user(user["id"]) or user
            cookie = self._build_session_cookie_header(user, environ)
            return _json_response(start_response, 200, {"user": user}, extra_headers=[cookie])

        if path == "/api/auth/logout":
            if method != "POST":
                return _json_response(start_response, 405, {"error": "method not allowed"})
            cookie = self._build_cleared_session_cookie_header(environ)
            return _json_response(start_response, 200, {"message": "已退出登录"}, extra_headers=[cookie])

        if path == "/api/auth/me":
            if method != "GET":
                return _json_response(start_response, 405, {"error": "method not allowed"})
            user = self._get_current_user(environ)
            if not user:
                return _json_response(start_response, 401, {"error": "未登录"})
            self._ensure_active_user(user)
            return _json_response(start_response, 200, {"user": user})

        if path == "/api/auth/change-password":
            if method != "POST":
                return _json_response(start_response, 405, {"error": "method not allowed"})
            current_user = self._require_platform_user(environ)
            payload = _read_json_body(environ)
            current_password = str(payload.get("current_password") or "")
            next_password = str(payload.get("new_password") or "")
            confirm_password = str(payload.get("confirm_password") or "")
            if not current_password:
                return _json_response(start_response, 400, {"error": "current_password 不能为空"})
            if not next_password:
                return _json_response(start_response, 400, {"error": "new_password 不能为空"})
            if confirm_password and confirm_password != next_password:
                return _json_response(start_response, 400, {"error": "两次输入的新密码不一致"})
            current_user_with_secret = self.repository.get_user_by_username(str(current_user.get("username") or ""))
            if not current_user_with_secret or not verify_password(current_password, current_user_with_secret.get("password_hash") or ""):
                return _json_response(start_response, 401, {"error": "当前密码错误"})
            user = self.repository.update_user_password(current_user["id"], hash_password(next_password))
            if not user:
                return _json_response(start_response, 404, {"error": "用户不存在"})
            cookie = self._build_session_cookie_header(user, environ)
            return _json_response(
                start_response,
                200,
                {"user": user, "message": "密码已更新，其他旧会话已失效"},
                extra_headers=[cookie],
            )

        if path == "/api/platform/rule-lab" or path.startswith("/api/platform/rule-lab/"):
            return self._dispatch_rule_lab(environ, start_response)

        if path.startswith("/api/executor/"):
            if not self._is_executor_authorized(environ):
                return _json_response(start_response, 401, {"error": "unauthorized"})
        elif path.startswith("/api/platform/admin/"):
            current_user = self._require_admin_console_user(environ)
        elif path.startswith("/api/platform/"):
            current_user = self._require_platform_user(environ)
        else:
            current_user = None

        if (
            path.startswith("/api/")
            and path.startswith("/api/platform/") is False
            and path.startswith("/api/platform/admin/") is False
            and path.startswith("/api/executor/") is False
        ):
            return _json_response(start_response, 401, {"error": "unauthorized"})

        if path == "/api/platform/admin/support":
            if method != "GET":
                return _json_response(start_response, 405, {"error": "method not allowed"})
            payload = list_support_snapshot(
                self.repository,
                user_id=_query_value(environ, "user_id"),
            )
            return _json_response(start_response, 200, payload)

        if path == "/api/platform/admin/telegram-settings":
            if method == "GET":
                payload = get_telegram_runtime_settings_for_admin(
                    self.repository,
                    runtime_config=self.runtime_config,
                )
                return _json_response(start_response, 200, payload)
            if method == "POST":
                payload = update_telegram_runtime_settings(
                    self.repository,
                    payload=_read_json_body(environ),
                    runtime_config=self.runtime_config,
                )
                return _json_response(start_response, 200, payload)
            return _json_response(start_response, 405, {"error": "method not allowed"})

        if path == "/api/platform/admin/executors":
            if method != "GET":
                return _json_response(start_response, 405, {"error": "method not allowed"})
            payload = list_executor_instances(
                self.repository,
                limit=_query_value(environ, "limit", "20"),
                stale_after_seconds=self.executor_stale_after_seconds,
                offline_after_seconds=self.executor_offline_after_seconds,
                failure_streak_threshold=self.alert_failure_streak_threshold,
            )
            return _json_response(start_response, 200, payload)

        if path == "/api/platform/admin/alerts":
            if method != "GET":
                return _json_response(start_response, 405, {"error": "method not allowed"})
            payload = list_platform_alerts(
                self.repository,
                user_id=_query_value(environ, "user_id"),
                limit=_query_value(environ, "limit", "50"),
                stale_after_seconds=self.executor_stale_after_seconds,
                offline_after_seconds=self.executor_offline_after_seconds,
                auto_retry_max_attempts=self.auto_retry_max_attempts,
                auto_retry_base_delay_seconds=self.auto_retry_base_delay_seconds,
                failure_streak_threshold=self.alert_failure_streak_threshold,
                include_platform_health=True,
            )
            return _json_response(start_response, 200, payload)

        if path == "/api/executor/jobs/pull":
            if method != "GET":
                return _json_response(start_response, 405, {"error": "method not allowed"})
            executor_id = str(environ.get("HTTP_X_EXECUTOR_ID") or "").strip()
            limit = int(_query_value(environ, "limit", "20") or "20")
            payload = pull_jobs(
                self.repository,
                executor_id=executor_id,
                limit=limit,
                auto_retry_max_attempts=self.auto_retry_max_attempts,
                auto_retry_base_delay_seconds=self.auto_retry_base_delay_seconds,
            )
            return _json_response(start_response, 200, payload)

        if path == '/api/executor/reconciliations/pull':
            if method != 'GET':
                return _json_response(start_response,405,{'error':'method not allowed'})
            items=self.repository.claim_execution_reconciliations(
                executor_id=str(environ.get('HTTP_X_EXECUTOR_ID') or '').strip(),
                limit=int(_query_value(environ,'limit','1') or '1'))
            return _json_response(start_response,200,{'items':items})

        if path == "/api/executor/heartbeat":
            if method != "POST":
                return _json_response(start_response, 405, {"error": "method not allowed"})
            executor_id = str(environ.get("HTTP_X_EXECUTOR_ID") or "").strip()
            payload = heartbeat_executor(self.repository, executor_id=executor_id, payload=_read_json_body(environ))
            return _json_response(start_response, 200, payload)

        if path == "/api/platform/users":
            if method == "GET":
                if _query_value(environ, "scope") == "all":
                    self._require_admin_api_user(current_user, "仅管理员可查看全部用户")
                    payload = list_users(self.repository)
                else:
                    payload = {"items": [current_user]}
                return _json_response(start_response, 200, payload)
            if method == "POST":
                self._require_admin_api_user(current_user, "仅管理员可创建平台用户")
                payload = create_user(self.repository, payload=_read_json_body(environ))
                return _json_response(start_response, 200, payload)
            return _json_response(start_response, 405, {"error": "method not allowed"})

        if path == "/api/platform/sources":
            if method == "GET":
                owner_user_id = self._resolve_owner_query_scope(environ, current_user)
                payload = list_sources(self.repository, owner_user_id=owner_user_id)
                return _json_response(start_response, 200, payload)
            if method == "POST":
                payload = create_source(self.repository, payload={**_read_json_body(environ), "owner_user_id": current_user["id"]})
                return _json_response(start_response, 200, payload)
            return _json_response(start_response, 405, {"error": "method not allowed"})

        if path == "/api/platform/sources/summary":
            if method != "GET":
                return _json_response(start_response, 405, {"error": "method not allowed"})
            owner_user_id = self._resolve_owner_query_scope(environ, current_user)
            payload = list_source_summaries(self.repository, owner_user_id=owner_user_id)
            return _json_response(start_response, 200, payload)

        source_prefix = "/api/platform/sources/"
        if path.startswith(source_prefix) and path.endswith("/delete"):
            if method != "POST":
                return _json_response(start_response, 405, {"error": "method not allowed"})
            source_id = path[len(source_prefix) : -len("/delete")]
            payload = delete_source(
                self.repository,
                source_id=source_id,
                owner_user_id=self._resolve_source_owner_for_write(source_id, current_user),
            )
            return _json_response(start_response, 200, payload)
        if path.startswith(source_prefix) and path.endswith("/status"):
            if method != "POST":
                return _json_response(start_response, 405, {"error": "method not allowed"})
            source_id = path[len(source_prefix) : -len("/status")]
            payload = update_source_status(
                self.repository,
                source_id=source_id,
                owner_user_id=self._resolve_source_owner_for_write(source_id, current_user),
                status=_read_json_body(environ).get("status"),
            )
            return _json_response(start_response, 200, payload)
        if path.startswith(source_prefix) and path.endswith("/fetch"):
            if method != "POST":
                return _json_response(start_response, 405, {"error": "method not allowed"})
            source_id = path[len(source_prefix) : -len("/fetch")]
            payload = fetch_source(
                self.repository,
                source_id=source_id,
                owner_user_id=None if self._is_admin_user(current_user) else current_user["id"],
            )
            return _json_response(start_response, 200, payload)
        if path.startswith(source_prefix):
            if method != "POST":
                return _json_response(start_response, 405, {"error": "method not allowed"})
            source_id = path[len(source_prefix) :]
            payload = update_source(
                self.repository,
                source_id=source_id,
                owner_user_id=self._resolve_source_owner_for_write(source_id, current_user),
                payload=_read_json_body(environ),
            )
            return _json_response(start_response, 200, payload)

        if path == "/api/platform/telegram-accounts":
            if method == "GET":
                payload = list_telegram_accounts(
                    self.repository,
                    user_id=self._resolve_user_query_scope(environ, current_user),
                )
                return _json_response(start_response, 200, payload)
            if method == "POST":
                payload = create_telegram_account(self.repository, payload={**_read_json_body(environ), "user_id": current_user["id"]})
                return _json_response(start_response, 200, payload)
            return _json_response(start_response, 405, {"error": "method not allowed"})

        telegram_account_status_prefix = "/api/platform/telegram-accounts/"
        if path.startswith(telegram_account_status_prefix) and path.endswith("/delete"):
            if method != "POST":
                return _json_response(start_response, 405, {"error": "method not allowed"})
            telegram_account_id = path[len(telegram_account_status_prefix) : -len("/delete")]
            payload = delete_telegram_account(
                self.repository,
                telegram_account_id=telegram_account_id,
                user_id=current_user["id"],
            )
            return _json_response(start_response, 200, payload)
        if path.startswith(telegram_account_status_prefix) and path.endswith("/import-session"):
            if method != "POST":
                return _json_response(start_response, 405, {"error": "method not allowed"})
            telegram_account_id = path[len(telegram_account_status_prefix) : -len("/import-session")]
            payload = import_telegram_account_session(
                self.repository,
                telegram_account_id=telegram_account_id,
                user_id=current_user["id"],
                payload=_read_json_body(environ),
            )
            return _json_response(start_response, 200, payload)
        if path.startswith(telegram_account_status_prefix) and path.endswith("/auth/send-code"):
            if method != "POST":
                return _json_response(start_response, 405, {"error": "method not allowed"})
            telegram_account_id = path[len(telegram_account_status_prefix) : -len("/auth/send-code")]
            payload = begin_telegram_account_login(
                self.repository,
                telegram_account_id=telegram_account_id,
                user_id=current_user["id"],
                payload=_read_json_body(environ),
            )
            return _json_response(start_response, 200, payload)
        if path.startswith(telegram_account_status_prefix) and path.endswith("/auth/verify-code"):
            if method != "POST":
                return _json_response(start_response, 405, {"error": "method not allowed"})
            telegram_account_id = path[len(telegram_account_status_prefix) : -len("/auth/verify-code")]
            payload = verify_telegram_account_login_code(
                self.repository,
                telegram_account_id=telegram_account_id,
                user_id=current_user["id"],
                payload=_read_json_body(environ),
            )
            return _json_response(start_response, 200, payload)
        if path.startswith(telegram_account_status_prefix) and path.endswith("/auth/verify-password"):
            if method != "POST":
                return _json_response(start_response, 405, {"error": "method not allowed"})
            telegram_account_id = path[len(telegram_account_status_prefix) : -len("/auth/verify-password")]
            payload = verify_telegram_account_login_password(
                self.repository,
                telegram_account_id=telegram_account_id,
                user_id=current_user["id"],
                payload=_read_json_body(environ),
            )
            return _json_response(start_response, 200, payload)
        if path.startswith(telegram_account_status_prefix) and path.endswith("/status") is False:
            if method != "POST":
                return _json_response(start_response, 405, {"error": "method not allowed"})
            telegram_account_id = path[len(telegram_account_status_prefix) :]
            payload = update_telegram_account(
                self.repository,
                telegram_account_id=telegram_account_id,
                user_id=current_user["id"],
                payload=_read_json_body(environ),
            )
            return _json_response(start_response, 200, payload)

        if path.startswith(telegram_account_status_prefix) and path.endswith("/status"):
            if method != "POST":
                return _json_response(start_response, 405, {"error": "method not allowed"})
            telegram_account_id = path[len(telegram_account_status_prefix) : -len("/status")]
            payload = update_telegram_account_status(
                self.repository,
                telegram_account_id=telegram_account_id,
                user_id=current_user["id"],
                status=_read_json_body(environ).get("status"),
            )
            return _json_response(start_response, 200, payload)

        if path == "/api/platform/subscriptions":
            if method == "GET":
                payload = list_subscriptions(
                    self.repository,
                    user_id=self._resolve_user_query_scope(environ, current_user),
                    stat_date=_query_value(environ, "stat_date"),
                )
                return _json_response(start_response, 200, payload)
            if method == "POST":
                payload = create_subscription(self.repository, payload={**_read_json_body(environ), "user_id": current_user["id"]})
                return _json_response(start_response, 200, payload)
            return _json_response(start_response, 405, {"error": "method not allowed"})

        if path == "/api/platform/subscriptions/summary":
            if method != "GET":
                return _json_response(start_response, 405, {"error": "method not allowed"})
            payload = list_subscription_summaries(
                self.repository,
                user_id=self._resolve_user_query_scope(environ, current_user),
                stat_date=_query_value(environ, "stat_date"),
            )
            return _json_response(start_response, 200, payload)

        if path == "/api/platform/auto-trigger-rules":
            if method == "GET":
                payload = list_auto_trigger_rules(
                    self.repository,
                    user_id=current_user["id"],
                    stat_date=_query_value(environ, "stat_date"),
                )
                return _json_response(start_response, 200, payload)
            if method == "POST":
                payload = create_auto_trigger_rule(
                    self.repository,
                    user_id=current_user["id"],
                    payload=_read_json_body(environ),
                )
                return _json_response(start_response, 200, payload)
            return _json_response(start_response, 405, {"error": "method not allowed"})

        if path == "/api/platform/auto-trigger-events":
            if method != "GET":
                return _json_response(start_response, 405, {"error": "method not allowed"})
            payload = list_auto_trigger_events(
                self.repository,
                user_id=current_user["id"],
                rule_id=_query_value(environ, "rule_id"),
                status=_query_value(environ, "status"),
                limit=_query_value(environ, "limit", "50"),
            )
            return _json_response(start_response, 200, payload)

        if path == "/api/platform/auto-trigger-rules/run-once":
            if method != "POST":
                return _json_response(start_response, 405, {"error": "method not allowed"})
            body = _read_json_body(environ)
            payload = run_auto_trigger_cycle(
                self.repository,
                user_id=current_user["id"],
                rule_id=body.get("rule_id"),
                draw_clock=get_pc28_draw_clock(),
            )
            return _json_response(start_response, 200, payload)

        auto_trigger_rule_prefix = "/api/platform/auto-trigger-rules/"
        lab_origin_match = re.fullmatch(r'/api/platform/auto-trigger-rules/([1-9][0-9]{0,17})/lab-origin', path)
        if lab_origin_match:
            headers = [("Cache-Control", "no-store")]
            if method != 'GET':
                return _json_response(start_response,405,{'error':'请求方法不支持','code':'method_not_allowed'},headers)
            if environ.get('QUERY_STRING'):
                return _json_response(start_response,400,{'error':'此接口不接受查询参数','code':'invalid_input'},headers)
            from pc28touzhu.services.rule_lab_auto_trigger import rule_origin
            from pc28touzhu.services.rule_lab_store import RuleLabError
            try:
                payload=rule_origin(self.repository,int(current_user['id']),int(lab_origin_match.group(1)),
                    store=self.rule_lab_service.store if self.rule_lab_service is not None else None)
            except RuleLabError as exc:
                return _json_response(start_response,exc.status,{'error':exc.message,'code':exc.code},headers)
            return _json_response(start_response,200,payload,headers)
        if path.startswith(auto_trigger_rule_prefix) and path.endswith('/cycle-recoveries'):
            if method != 'GET':
                return _json_response(start_response,405,{'error':'method not allowed'})
            rule_id=int(path[len(auto_trigger_rule_prefix):-len('/cycle-recoveries')])
            rule=self.repository.get_auto_trigger_rule(rule_id)
            if not rule:
                return _json_response(start_response,404,{'error':'规则不存在'})
            if int(rule['user_id'])!=int(current_user['id']) and not self._is_admin_user(current_user):
                return _json_response(start_response,403,{'error':'无权查看该规则历史轮次'})
            from pc28touzhu.services.cycle_recovery_service import list_cycle_recoveries
            sub=_query_value(environ,'subscription_id');before=_query_value(environ,'before_id')
            if (sub and int(sub)<1) or (before and int(before)<1):
                raise ValueError('分页标识必须为正整数')
            payload=list_cycle_recoveries(self.repository,user_id=int(rule['user_id']),rule_id=rule_id,
                subscription_id=int(sub) if sub else None,before_id=int(before) if before else None,
                limit=int(_query_value(environ,'limit','20') or '20'))
            return _json_response(start_response,200,payload)
        if path.startswith(auto_trigger_rule_prefix) and path.endswith("/resume-cycle"):
            if method != "POST":
                return _json_response(start_response, 405, {"error": "method not allowed"})
            from pc28touzhu.services.auto_trigger_cycle_service import resume_rule_cycle
            body = _read_json_body(environ)
            raw_subscription_id = body.get("subscription_id")
            if isinstance(raw_subscription_id, bool) or not isinstance(raw_subscription_id, int) or raw_subscription_id < 1:
                raise ValueError("subscription_id 必须为正整数")
            payload = resume_rule_cycle(self.repository,
                rule_id=int(path[len(auto_trigger_rule_prefix):-len("/resume-cycle")]),
                user_id=int(current_user["id"]), subscription_id=raw_subscription_id)
            return _json_response(start_response, 200, payload)
        if path.startswith(auto_trigger_rule_prefix) and path.endswith("/status"):
            if method != "POST":
                return _json_response(start_response, 405, {"error": "method not allowed"})
            rule_id = path[len(auto_trigger_rule_prefix) : -len("/status")]
            payload = update_auto_trigger_rule_status(
                self.repository,
                rule_id=rule_id,
                user_id=current_user["id"],
                status=_read_json_body(environ).get("status"),
            )
            return _json_response(start_response, 200, payload)
        if path.startswith(auto_trigger_rule_prefix) and path.endswith("/resume-daily-risk"):
            if method != "POST":
                return _json_response(start_response, 405, {"error": "method not allowed"})
            rule_id = path[len(auto_trigger_rule_prefix) : -len("/resume-daily-risk")]
            body = _read_json_body(environ)
            payload = resume_auto_trigger_rule_day(
                self.repository,
                rule_id=rule_id,
                user_id=current_user["id"],
                stat_date=body.get("stat_date"),
            )
            return _json_response(start_response, 200, payload)
        if path.startswith(auto_trigger_rule_prefix) and path.endswith("/stop-current-run"):
            if method != "POST":
                return _json_response(start_response, 405, {"error": "method not allowed"})
            rule_id = path[len(auto_trigger_rule_prefix) : -len("/stop-current-run")]
            payload = stop_auto_trigger_rule_current_run(
                self.repository,
                rule_id=rule_id,
                user_id=current_user["id"],
                payload=_read_json_body(environ),
            )
            return _json_response(start_response, 200, payload)
        if path.startswith(auto_trigger_rule_prefix) and path.endswith("/delete"):
            if method != "POST":
                return _json_response(start_response, 405, {"error": "method not allowed"})
            rule_id = path[len(auto_trigger_rule_prefix) : -len("/delete")]
            payload = delete_auto_trigger_rule(
                self.repository,
                rule_id=rule_id,
                user_id=current_user["id"],
            )
            return _json_response(start_response, 200, payload)
        if path.startswith(auto_trigger_rule_prefix):
            if method != "POST":
                return _json_response(start_response, 405, {"error": "method not allowed"})
            rule_id = path[len(auto_trigger_rule_prefix) :]
            payload = update_auto_trigger_rule(
                self.repository,
                rule_id=rule_id,
                user_id=current_user["id"],
                payload=_read_json_body(environ),
            )
            return _json_response(start_response, 200, payload)

        if path == '/api/platform/live':
            import time
            from pc28touzhu.services import live_publisher, strategy_live
            uid = current_user['id']
            if method == 'GET':
                sid = _query_value(environ, 'id')
                before = _query_value(environ, 'before')
                with self.repository._connect() as db:
                    db.execute('BEGIN')
                    result = strategy_live.overview(db, uid, int(time.time()),
                        int(sid) if sid else None, int(before) if before else None)
            elif method == 'POST':
                if environ.get('CONTENT_TYPE','').split(';')[0].strip() != 'application/json':
                    raise ValueError('需要 JSON 请求')
                body = _read_json_body(environ)
                action = body.get('action')
                if not isinstance(action, str):
                    raise ValueError('操作无效')
                if action in ('private','code','chat','topic'):
                    client = live_publisher.configured_bot(self.repository, self.runtime_config) if action in ('chat','topic') else None
                    result = live_publisher.bind(self.repository, uid, body, client)
                else:
                    result = strategy_live.manage(self.repository, uid, body)
            else:
                return _json_response(start_response, 405, {'error':'method not allowed'})
            return _json_response(start_response, 200, result)

        if path == "/api/platform/telegram-binding":
            if method == "GET":
                payload = get_telegram_binding_status(
                    self.repository,
                    user_id=current_user["id"],
                )
                return _json_response(start_response, 200, payload)
            return _json_response(start_response, 405, {"error": "method not allowed"})

        if path == "/api/platform/telegram-binding/token":
            if method != "POST":
                return _json_response(start_response, 405, {"error": "method not allowed"})
            body = _read_json_body(environ)
            payload = create_telegram_bind_token(
                self.repository,
                user_id=current_user["id"],
                ttl_seconds=body.get("ttl_seconds") or self.telegram_bind_token_ttl_seconds,
            )
            return _json_response(start_response, 200, payload)

        if path == "/api/platform/telegram-binding/unbind":
            if method != "POST":
                return _json_response(start_response, 405, {"error": "method not allowed"})
            payload = clear_telegram_binding(
                self.repository,
                user_id=current_user["id"],
            )
            return _json_response(start_response, 200, payload)

        if path == "/api/platform/subscriptions/progression/resolve-batch":
            if method != "POST":
                return _json_response(start_response, 405, {"error": "method not allowed"})
            payload = resolve_pending_subscription_progressions(
                self.repository,
                user_id=current_user["id"],
                payload=_read_json_body(environ),
            )
            return _json_response(start_response, 200, payload)

        subscription_status_prefix = "/api/platform/subscriptions/"
        if path.startswith(subscription_status_prefix) and path.endswith("/daily-stats"):
            if method != "GET":
                return _json_response(start_response, 405, {"error": "method not allowed"})
            subscription_id = path[len(subscription_status_prefix) : -len("/daily-stats")]
            payload = list_subscription_daily_stats(
                self.repository,
                subscription_id=subscription_id,
                user_id=current_user["id"],
                limit=_query_value(environ, "limit", "365"),
            )
            return _json_response(start_response, 200, payload)
        if path.startswith(subscription_status_prefix) and path.endswith("/runtime-runs"):
            if method != "GET":
                return _json_response(start_response, 405, {"error": "method not allowed"})
            subscription_id = path[len(subscription_status_prefix) : -len("/runtime-runs")]
            payload = list_subscription_runtime_runs(
                self.repository,
                subscription_id=subscription_id,
                user_id=current_user["id"],
                limit=_query_value(environ, "limit", "20"),
            )
            return _json_response(start_response, 200, payload)
        if path.startswith(subscription_status_prefix) and path.endswith("/progression/resolve"):
            if method != "POST":
                return _json_response(start_response, 405, {"error": "method not allowed"})
            subscription_id = path[len(subscription_status_prefix) : -len("/progression/resolve")]
            payload = resolve_subscription_progression(
                self.repository,
                subscription_id=subscription_id,
                user_id=current_user["id"],
                payload=_read_json_body(environ),
            )
            return _json_response(start_response, 200, payload)
        if path.startswith(subscription_status_prefix) and path.endswith("/progression/settle"):
            if method != "POST":
                return _json_response(start_response, 405, {"error": "method not allowed"})
            subscription_id = path[len(subscription_status_prefix) : -len("/progression/settle")]
            payload = settle_subscription_progression(
                self.repository,
                subscription_id=subscription_id,
                user_id=current_user["id"],
                payload=_read_json_body(environ),
            )
            return _json_response(start_response, 200, payload)
        if path.startswith(subscription_status_prefix) and path.endswith("/reset"):
            if method != "POST":
                return _json_response(start_response, 405, {"error": "method not allowed"})
            subscription_id = path[len(subscription_status_prefix) : -len("/reset")]
            payload = reset_subscription_runtime(
                self.repository,
                subscription_id=subscription_id,
                user_id=current_user["id"],
                payload=_read_json_body(environ),
            )
            return _json_response(start_response, 200, payload)
        if path.startswith(subscription_status_prefix) and path.endswith("/restart"):
            if method != "POST":
                return _json_response(start_response, 405, {"error": "method not allowed"})
            subscription_id = path[len(subscription_status_prefix) : -len("/restart")]
            payload = restart_subscription_cycle(
                self.repository,
                subscription_id=subscription_id,
                user_id=current_user["id"],
                payload=_read_json_body(environ),
            )
            return _json_response(start_response, 200, payload)
        if path.startswith(subscription_status_prefix) and path.endswith("/delete"):
            if method != "POST":
                return _json_response(start_response, 405, {"error": "method not allowed"})
            subscription_id = path[len(subscription_status_prefix) : -len("/delete")]
            payload = delete_subscription(
                self.repository,
                subscription_id=subscription_id,
                user_id=current_user["id"],
            )
            return _json_response(start_response, 200, payload)
        if path.startswith(subscription_status_prefix) and path.endswith("/status") is False:
            if method != "POST":
                return _json_response(start_response, 405, {"error": "method not allowed"})
            subscription_id = path[len(subscription_status_prefix) :]
            payload = update_subscription(
                self.repository,
                subscription_id=subscription_id,
                user_id=current_user["id"],
                payload=_read_json_body(environ),
            )
            return _json_response(start_response, 200, payload)

        if path.startswith(subscription_status_prefix) and path.endswith("/status"):
            if method != "POST":
                return _json_response(start_response, 405, {"error": "method not allowed"})
            subscription_id = path[len(subscription_status_prefix) : -len("/status")]
            payload = update_subscription_status(
                self.repository,
                subscription_id=subscription_id,
                user_id=current_user["id"],
                status=_read_json_body(environ).get("status"),
            )
            return _json_response(start_response, 200, payload)

        if path == "/api/platform/message-templates":
            if method == "GET":
                payload = list_message_templates(
                    self.repository,
                    user_id=self._resolve_user_query_scope(environ, current_user),
                )
                return _json_response(start_response, 200, payload)
            if method == "POST":
                payload = create_message_template(
                    self.repository,
                    payload={**_read_json_body(environ), "user_id": current_user["id"]},
                )
                return _json_response(start_response, 200, payload)
            return _json_response(start_response, 405, {"error": "method not allowed"})

        message_template_prefix = "/api/platform/message-templates/"
        if path.startswith(message_template_prefix) and path.endswith("/status"):
            if method != "POST":
                return _json_response(start_response, 405, {"error": "method not allowed"})
            template_id = path[len(message_template_prefix) : -len("/status")]
            payload = update_message_template_status(
                self.repository,
                template_id=template_id,
                user_id=current_user["id"],
                status=_read_json_body(environ).get("status"),
            )
            return _json_response(start_response, 200, payload)
        if path.startswith(message_template_prefix):
            if method != "POST":
                return _json_response(start_response, 405, {"error": "method not allowed"})
            template_id = path[len(message_template_prefix) :]
            payload = update_message_template(
                self.repository,
                template_id=template_id,
                user_id=current_user["id"],
                payload=_read_json_body(environ),
            )
            return _json_response(start_response, 200, payload)

        if path == "/api/platform/delivery-targets":
            if method == "GET":
                payload = list_delivery_targets(
                    self.repository,
                    user_id=self._resolve_user_query_scope(environ, current_user),
                )
                return _json_response(start_response, 200, payload)
            if method == "POST":
                payload = create_delivery_target(self.repository, payload={**_read_json_body(environ), "user_id": current_user["id"]})
                return _json_response(start_response, 200, payload)
            return _json_response(start_response, 405, {"error": "method not allowed"})

        if path == "/api/platform/delivery-targets/summary":
            if method != "GET":
                return _json_response(start_response, 405, {"error": "method not allowed"})
            payload = list_delivery_target_summaries(
                self.repository,
                user_id=self._resolve_user_query_scope(environ, current_user),
            )
            return _json_response(start_response, 200, payload)

        delivery_target_status_prefix = "/api/platform/delivery-targets/"
        if path.startswith(delivery_target_status_prefix) and path.endswith("/test-send"):
            if method != "POST":
                return _json_response(start_response, 405, {"error": "method not allowed"})
            delivery_target_id = path[len(delivery_target_status_prefix) : -len("/test-send")]
            payload = test_delivery_target_send(
                self.repository,
                delivery_target_id=delivery_target_id,
                user_id=current_user["id"],
                payload=_read_json_body(environ),
            )
            return _json_response(start_response, 200, payload)
        if path.startswith(delivery_target_status_prefix) and path.endswith("/delete"):
            if method != "POST":
                return _json_response(start_response, 405, {"error": "method not allowed"})
            delivery_target_id = path[len(delivery_target_status_prefix) : -len("/delete")]
            payload = delete_delivery_target(
                self.repository,
                delivery_target_id=delivery_target_id,
                user_id=current_user["id"],
            )
            return _json_response(start_response, 200, payload)
        if path.startswith(delivery_target_status_prefix) and path.endswith("/status") is False:
            if method != "POST":
                return _json_response(start_response, 405, {"error": "method not allowed"})
            delivery_target_id = path[len(delivery_target_status_prefix) :]
            payload = update_delivery_target(
                self.repository,
                delivery_target_id=delivery_target_id,
                user_id=current_user["id"],
                payload=_read_json_body(environ),
            )
            return _json_response(start_response, 200, payload)

        if path.startswith(delivery_target_status_prefix) and path.endswith("/status"):
            if method != "POST":
                return _json_response(start_response, 405, {"error": "method not allowed"})
            delivery_target_id = path[len(delivery_target_status_prefix) : -len("/status")]
            payload = update_delivery_target_status(
                self.repository,
                delivery_target_id=delivery_target_id,
                user_id=current_user["id"],
                status=_read_json_body(environ).get("status"),
            )
            return _json_response(start_response, 200, payload)

        if path == "/api/platform/execution-jobs":
            if method == "GET":
                payload = list_execution_jobs(
                    self.repository,
                    user_id=self._resolve_user_query_scope(environ, current_user, allow_all=True),
                    signal_id=_query_value(environ, "signal_id"),
                    status=_query_value(environ, "status"),
                    limit=_query_value(environ, "limit", "100"),
                )
                return _json_response(start_response, 200, payload)
            return _json_response(start_response, 405, {"error": "method not allowed"})

        if path == "/api/platform/executors":
            if method == "GET":
                self._require_admin_api_user(current_user, "仅管理员可查看执行器状态")
                payload = list_executor_instances(
                    self.repository,
                    limit=_query_value(environ, "limit", "20"),
                    stale_after_seconds=self.executor_stale_after_seconds,
                    offline_after_seconds=self.executor_offline_after_seconds,
                    failure_streak_threshold=self.alert_failure_streak_threshold,
                )
                return _json_response(start_response, 200, payload)
            return _json_response(start_response, 405, {"error": "method not allowed"})

        if path == "/api/platform/execution-failures":
            if method == "GET":
                payload = list_recent_execution_failures(
                    self.repository,
                    user_id=self._resolve_user_query_scope(environ, current_user, allow_all=True),
                    limit=_query_value(environ, "limit", "20"),
                    auto_retry_max_attempts=self.auto_retry_max_attempts,
                    auto_retry_base_delay_seconds=self.auto_retry_base_delay_seconds,
                )
                return _json_response(start_response, 200, payload)
            return _json_response(start_response, 405, {"error": "method not allowed"})

        if path == "/api/platform/alerts":
            if method == "GET":
                payload = list_platform_alerts(
                    self.repository,
                    user_id=self._resolve_user_query_scope(environ, current_user, allow_all=True),
                    limit=_query_value(environ, "limit", "50"),
                    stale_after_seconds=self.executor_stale_after_seconds,
                    offline_after_seconds=self.executor_offline_after_seconds,
                    auto_retry_max_attempts=self.auto_retry_max_attempts,
                    auto_retry_base_delay_seconds=self.auto_retry_base_delay_seconds,
                    failure_streak_threshold=self.alert_failure_streak_threshold,
                    include_platform_health=False,
                )
                return _json_response(start_response, 200, payload)
            return _json_response(start_response, 405, {"error": "method not allowed"})

        if path == "/api/platform/signals":
            if method == "GET":
                payload = list_signals(
                    self.repository,
                    source_id=_query_value(environ, "source_id"),
                    owner_user_id=self._resolve_owner_query_scope(environ, current_user),
                    limit=_query_value(environ, "limit", "50"),
                    cursor=_query_value(environ, "cursor"),
                )
                return _json_response(start_response, 200, payload)
            if method == "POST":
                payload = create_signal(
                    self.repository,
                    payload={
                        **_read_json_body(environ),
                        "owner_user_id": None if self._is_admin_user(current_user) else current_user["id"],
                    },
                )
                return _json_response(start_response, 200, payload)
            return _json_response(start_response, 405, {"error": "method not allowed"})

        if path == "/api/platform/raw-items":
            if method == "GET":
                payload = list_raw_items(
                    self.repository,
                    source_id=_query_value(environ, "source_id"),
                    owner_user_id=self._resolve_owner_query_scope(environ, current_user),
                    limit=_query_value(environ, "limit", "50"),
                    cursor=_query_value(environ, "cursor"),
                )
                return _json_response(start_response, 200, payload)
            if method == "POST":
                payload = create_raw_item(
                    self.repository,
                    payload={
                        **_read_json_body(environ),
                        "owner_user_id": None if self._is_admin_user(current_user) else current_user["id"],
                    },
                )
                return _json_response(start_response, 200, payload)
            return _json_response(start_response, 405, {"error": "method not allowed"})

        signal_dispatch_prefix = "/api/platform/signals/"
        if path.startswith(signal_dispatch_prefix) and path.endswith("/dispatch"):
            if method != "POST":
                return _json_response(start_response, 405, {"error": "method not allowed"})
            signal_id = path[len(signal_dispatch_prefix) : -len("/dispatch")]
            payload = dispatch_signal(
                self.repository,
                signal_id=signal_id,
                owner_user_id=None if self._is_admin_user(current_user) else current_user["id"],
            )
            return _json_response(start_response, 200, payload)

        raw_normalize_prefix = "/api/platform/raw-items/"
        if path.startswith(raw_normalize_prefix) and path.endswith("/normalize"):
            if method != "POST":
                return _json_response(start_response, 405, {"error": "method not allowed"})
            raw_item_id = path[len(raw_normalize_prefix) : -len("/normalize")]
            payload = normalize_raw_item(
                self.repository,
                raw_item_id=raw_item_id,
                owner_user_id=None if self._is_admin_user(current_user) else current_user["id"],
            )
            return _json_response(start_response, 200, payload)

        retry_job_prefix = "/api/platform/execution-jobs/"
        if path.startswith(retry_job_prefix) and path.endswith("/retry"):
            if method != "POST":
                return _json_response(start_response, 405, {"error": "method not allowed"})
            job_id = path[len(retry_job_prefix) : -len("/retry")]
            body = _read_json_body(environ)
            payload = retry_execution_job(
                self.repository,
                job_id=job_id,
                user_id=self._resolve_retry_job_user(job_id, current_user, body.get("user_id")),
            )
            return _json_response(start_response, 200, payload)

        report_prefix = "/api/executor/jobs/"
        if path.startswith(report_prefix) and path.endswith('/reconcile'):
            if method != 'POST':
                return _json_response(start_response,405,{'error':'method not allowed'})
            payload=self.repository.reconcile_execution_delivery(
                job_id=int(path[len(report_prefix):-len('/reconcile')]),
                executor_id=str(environ.get('HTTP_X_EXECUTOR_ID') or '').strip(),payload=_read_json_body(environ))
            return _json_response(start_response,200,payload)
        if path.startswith(report_prefix) and path.endswith('/validate'):
            if method != 'POST':
                return _json_response(start_response,405,{'error':'method not allowed'})
            job_id=path[len(report_prefix):-len('/validate')]
            body=_read_json_body(environ)
            return _json_response(start_response,200,self.repository.validate_execution_claim(
                job_id=job_id,executor_id=str(environ.get('HTTP_X_EXECUTOR_ID') or ''),token=body.get('attempt_token')))
        if path.startswith(report_prefix) and path.endswith("/report"):
            if method != "POST":
                return _json_response(start_response, 405, {"error": "method not allowed"})
            job_id = path[len(report_prefix) : -len("/report")]
            payload = report_job(self.repository, job_id=job_id, payload=_read_json_body(environ))
            return _json_response(start_response, 200, payload)

        return _json_response(start_response, 404, {"error": "not found"})

    def _is_executor_authorized(self, environ: Dict[str, Any]) -> bool:
        if not self.executor_api_token:
            return True
        return _parse_authorization(environ) == self.executor_api_token

    def _render_admin_access_denied(self, message: str, page_path: str = "/admin") -> str:
        template = _load_ui_html_file("admin_access_denied.html", page_path)
        return template.replace("__ADMIN_ACCESS_MESSAGE__", str(message or "当前请求不具备后台访问权限。"))

    def _is_user_active(self, user: Optional[Dict[str, Any]]) -> bool:
        if not user:
            return False
        return str(user.get("status") or "").strip().lower() in {"", "active"}

    def _is_admin_user(self, user: Optional[Dict[str, Any]]) -> bool:
        if not user:
            return False
        return str(user.get("role") or "").strip().lower() == "admin"

    def _dispatch_rule_lab(self, environ: Dict[str, Any], start_response: StartResponse) -> Iterable[bytes]:
        """Keep experiment errors and lazy initialization isolated from existing routes."""
        from pc28touzhu.services.rule_lab_store import RuleLabError
        headers = [("Cache-Control", "no-store")]
        try:
            user = self._require_platform_user(environ)
            self._require_admin_api_user(user, "仅管理员可使用规则实验室")
            path = str(environ.get("PATH_INFO") or "")
            method = str(environ.get("REQUEST_METHOD") or "GET").upper()
            suffix = path[len("/api/platform/rule-lab"):]
            if suffix=='/execution-observations' or suffix.startswith('/execution-observations/'):
                return self._dispatch_execution_observations(environ,start_response,user,headers)
            management_match=re.fullmatch(r"/(batches|studies)/([1-9][0-9]{0,17})/(management|rename|edit|fork|delete-preview|delete)",suffix)
            if management_match and management_match.group(1)=='studies' and management_match.group(3) in ('edit','fork'):
                management_match=None
            job_match=re.fullmatch(r"/management-jobs/([1-9][0-9]{0,17})",suffix)
            continuation_match=re.fullmatch(r"/(batches|studies)/([1-9][0-9]{0,17})/(continuation-preview|continuation|append|segments|input-coverage)",suffix)
            queue_match=re.fullmatch(r"/queue/([1-9][0-9]{0,17})/state",suffix)
            template_match=re.fullmatch(r"/templates/([1-9][0-9]{0,17})(?:/(edit|delete))?",suffix)
            favorite_match=re.fullmatch(r"/favorites/([1-9][0-9]{0,17})/(edit|delete|create)",suffix)
            pagination={};observation_options={};template_filters={};queue_filters={}
            if environ.get("QUERY_STRING"):
                observation_route=bool(re.fullmatch(r"/(?:batches|studies)/[1-9][0-9]{0,17}",suffix))
                segment_route=continuation_match and continuation_match.group(3)=='segments'
                if method!='GET' or not (observation_route or segment_route or suffix in ('/templates','/queue','/favorites')):
                    raise RuleLabError('invalid_input','此接口不接受查询参数')
                try:query=parse_qs(str(environ['QUERY_STRING']),keep_blank_values=True,strict_parsing=True,max_num_fields=2)
                except ValueError as exc:raise RuleLabError('invalid_input','查询参数无效') from exc
                if suffix in ('/templates','/queue'):
                    allowed={'kind','metric'} if suffix=='/templates' else {'state'}
                    if not query or set(query)-allowed or any(len(v)!=1 for v in query.values()):raise RuleLabError('invalid_input','查询参数无效')
                    values={k:v[0] for k,v in query.items()}
                    if suffix=='/templates':template_filters=values
                    else:queue_filters=values
                elif observation_route:
                    if set(query)!={'observation_months','observation_partial'} or any(len(values)!=1 for values in query.values()):
                        raise RuleLabError('invalid_input','观察参数须成对提供月份和月份口径')
                    months=query['observation_months'][0];partial=query['observation_partial'][0]
                    if not re.fullmatch(r'(?:[1-9]|1[0-2])',months) or partial not in ('true','false'):
                        raise RuleLabError('invalid_input','观察月份须为1～12，月份口径须为true或false')
                    observation_options=dict(observation_months=int(months),observation_partial=partial=='true')
                else:
                    if not query or set(query)-{'limit','before_id'}:
                        raise RuleLabError('invalid_input','分段列表只接受limit和before_id')
                    for key,values in query.items():
                        if len(values)!=1 or not re.fullmatch(r'[1-9][0-9]{0,17}',values[0]):
                            raise RuleLabError('invalid_input','分段分页参数无效')
                        pagination[key]=int(values[0])
                    if pagination.get('limit',20)>50:raise RuleLabError('invalid_input','每页最多读取50个计算段')
            batch_match = re.fullmatch(r"/batches/([1-9][0-9]{0,17})(?:/(state|risk-policy|comparison-preview|export\.csv|experiments/([1-9][0-9]{0,17})(/replay(?:-preview)?)?))?", suffix)
            study_match=re.fullmatch(r"/studies/([1-9][0-9]{0,17})(?:/(state|export\.csv))?",suffix)
            if suffix in ("", "/options"):
                expected = "GET"
            elif suffix=='/research/options':expected='GET'
            elif suffix in ('/auto-trigger-preview','/auto-trigger-create','/auto-trigger-links'):expected='POST'
            elif suffix in ('/research/rankings','/research/data-quality','/management/bulk-preview','/management/bulk'):expected='POST'
            elif suffix=='/favorites':expected=method if method in ('GET','POST') else 'GET'
            elif favorite_match:expected='POST'
            elif suffix=='/queue':expected='GET'
            elif suffix=='/queue/enqueue' or queue_match:expected='POST'
            elif suffix=='/templates':expected=method if method in ('GET','POST') else 'GET'
            elif suffix in ('/templates/preview','/batches/preview','/batches/bulk','/studies/preview','/staking-studies/preview','/staking-studies','/staking-preview','/chase-studies/preview','/chase-studies'):expected='POST'
            elif template_match:expected='POST' if template_match.group(2) else 'GET'
            elif suffix=='/performance':expected=method if method in ('GET','POST') else 'GET'
            elif suffix=='/storage':expected='GET'
            elif suffix in ('/storage/reclaim','/storage/policy'):expected='POST'
            elif job_match:expected='GET'
            elif management_match:expected='GET' if management_match.group(3) in ('management','delete-preview') else 'POST'
            elif suffix == "/batches":
                expected = "POST"
            elif suffix=="/studies":expected=method if method in ('GET','POST') else 'GET'
            elif continuation_match:expected='POST' if continuation_match.group(3) in ('continuation','append') else 'GET'
            elif study_match:expected='POST' if study_match.group(2)=='state' else 'GET'
            elif batch_match:
                expected = "POST" if batch_match.group(2) in ("state","risk-policy") or batch_match.group(4)=='/replay' else "GET"
            else:
                return _json_response(start_response, 404, {"error": "实验接口不存在", "code": "not_found"}, headers)
            if method != expected:
                return _json_response(start_response, 405, {"error": "请求方法不支持", "code": "method_not_allowed"}, headers)
            if method == "POST":
                try:
                    length = int(environ.get("CONTENT_LENGTH") or 0)
                except (TypeError, ValueError):
                    raise RuleLabError("invalid_input", "请求长度无效")
                limit=131072 if suffix.startswith(("/templates","/research","/favorites","/management/bulk")) or suffix in ("/batches/preview","/batches/bulk","/studies/preview","/studies","/staking-studies/preview","/staking-studies") else 16384
                if suffix in ('/auto-trigger-preview','/auto-trigger-create','/auto-trigger-links'):limit=65536
                if not 0 <= length <= limit:
                    raise RuleLabError("invalid_input", "实验配置请求超过允许大小")
            if self.rule_lab_service is None:
                from pc28touzhu.services.rule_lab_service import RuleLabService
                self.rule_lab_service = RuleLabService(platform_repository=self.repository)
            service, user_id = self.rule_lab_service, user["id"]
            if suffix == "":
                payload = service.overview(user_id)
            elif suffix == "/options":
                payload = service.options(user_id)
            elif suffix == '/auto-trigger-preview':payload=service.preview_auto_trigger(user_id,_read_json_body(environ))
            elif suffix == '/auto-trigger-links':payload=service.auto_trigger_links(user_id,_read_json_body(environ))
            elif suffix == '/auto-trigger-create':
                payload=service.create_auto_trigger(user_id,_read_json_body(environ))
                return _json_response(start_response,201 if payload['created'] else 200,payload,headers)
            elif suffix=='/management/bulk-preview':payload=service.preview_bulk_management(user_id,_read_json_body(environ))
            elif suffix=='/management/bulk':
                payload=service.execute_bulk_management(user_id,_read_json_body(environ))
                return _json_response(start_response,202 if payload['created'] and payload['action'] in ('delete','append') else 200,payload,headers)
            elif suffix=='/research/options':payload=service.research_options(user_id)
            elif suffix=='/research/rankings':payload=service.research_rankings(user_id,_read_json_body(environ))
            elif suffix=='/research/data-quality':payload=service.research_data_quality(user_id,_read_json_body(environ))
            elif suffix=='/favorites':
                if method=='GET':payload=service.list_favorites(user_id,**pagination)
                else:
                    payload=service.save_favorite(user_id,_read_json_body(environ))
                    return _json_response(start_response,201 if payload['created'] else 200,payload,headers)
            elif favorite_match:
                fid=int(favorite_match.group(1));action=favorite_match.group(2);body=_read_json_body(environ)
                if action=='edit':payload=service.save_favorite(user_id,body,fid=fid)
                elif action=='delete':payload=service.delete_favorite(user_id,fid,body)
                else:
                    payload=service.create_from_favorite(user_id,fid,body)
                    return _json_response(start_response,201 if payload['created'] else 200,payload,headers)
            elif suffix=='/queue':payload=service.list_queue(user_id,**queue_filters)
            elif suffix=='/queue/enqueue':payload=service.enqueue(user_id,_read_json_body(environ))
            elif queue_match:payload=service.set_queue_state(user_id,int(queue_match.group(1)),_read_json_body(environ))
            elif suffix=='/templates':
                if method=='GET':payload=service.list_templates(user_id,**template_filters)
                else:
                    payload=service.save_template(user_id,_read_json_body(environ))
                    return _json_response(start_response,201 if payload['created'] else 200,payload,headers)
            elif suffix=='/templates/preview':payload=service.preview_template(user_id,_read_json_body(environ))
            elif template_match:
                tid=int(template_match.group(1));action=template_match.group(2)
                if action=='edit':payload=service.save_template(user_id,_read_json_body(environ),tid=tid)
                elif action=='delete':payload=service.delete_template(user_id,tid,_read_json_body(environ))
                else:payload=service.get_template(user_id,tid)
            elif suffix=='/performance':
                payload=service.set_performance(_read_json_body(environ)) if method=='POST' else service.performance()
            elif suffix=='/storage':payload=service.storage(user_id)
            elif suffix=='/storage/policy':payload=service.set_storage_policy(user_id,_read_json_body(environ))
            elif suffix=='/storage/reclaim':
                payload=service.request_reclaim(user_id,_read_json_body(environ))
                return _json_response(start_response,202 if payload['created'] else 200,payload,headers)
            elif job_match:payload=service.management_job(user_id,int(job_match.group(1)))
            elif management_match:
                kind='batch' if management_match.group(1)=='batches' else 'study'
                owner_id=int(management_match.group(2));action=management_match.group(3)
                if action=='management':payload=service.management_preview(user_id,kind,owner_id)
                elif action=='delete-preview':payload=service.delete_preview(user_id,kind,owner_id)
                else:
                    body=_read_json_body(environ)
                    if action=='rename':payload=service.rename_owner(user_id,kind,owner_id,body)
                    elif action=='edit':payload=service.edit_batch(user_id,owner_id,body)
                    elif action=='fork':payload=service.fork_batch(user_id,owner_id,body)
                    else:payload=service.request_delete(user_id,kind,owner_id,body)
                    status=202 if action=='delete' and payload['created'] else 201 if action=='fork' and payload['created'] else 200
                    return _json_response(start_response,status,payload,headers)
            elif suffix=='/chase-studies/preview':payload=service.preview_chase_study(user_id,_read_json_body(environ))
            elif suffix=='/chase-studies':
                payload=service.create_chase_study(user_id,_read_json_body(environ))
                return _json_response(start_response,201 if payload['created'] else 200,payload,headers)
            elif suffix=='/staking-preview':payload=service.preview_staking(user_id,_read_json_body(environ))
            elif suffix=='/staking-studies/preview':payload=service.preview_staking_study(user_id,_read_json_body(environ))
            elif suffix=='/staking-studies':
                payload=service.create_staking_study(user_id,_read_json_body(environ))
                return _json_response(start_response,201 if payload['created'] else 200,payload,headers)
            elif suffix=='/batches/preview':payload=service.preview_bulk(user_id,_read_json_body(environ))
            elif suffix=='/studies/preview':payload=service.preview_study(user_id,_read_json_body(environ))
            elif suffix=='/batches/bulk':
                payload=service.create_bulk(user_id,_read_json_body(environ))
                return _json_response(start_response,201 if payload['created'] else 200,payload,headers)
            elif suffix == "/batches":
                payload = service.create_batch(user_id, _read_json_body(environ))
                return _json_response(start_response, 201, payload, headers)
            elif suffix=="/studies":
                if method=='POST':
                    payload=service.create_study(user_id,_read_json_body(environ))
                    return _json_response(start_response,201 if payload['created'] else 200,payload,headers)
                payload=service.list_studies(user_id)
            elif continuation_match:
                owner_kind='batch' if continuation_match.group(1)=='batches' else 'study'
                owner_id=int(continuation_match.group(2));action=continuation_match.group(3)
                if action=='continuation-preview':payload=service.continuation_preview(user_id,owner_kind,owner_id)
                elif action=='segments':payload=service.list_segments(user_id,owner_kind,owner_id,**pagination)
                elif action=='input-coverage':payload=service.input_coverage(user_id,owner_kind,owner_id)
                elif action=='continuation':
                    payload=service.set_continuation(user_id,owner_kind,owner_id,_read_json_body(environ))
                    return _json_response(start_response,201 if payload['created'] else 200,payload,headers)
                else:
                    payload=service.request_append(user_id,owner_kind,owner_id,_read_json_body(environ))
                    status=202 if payload['created'] and payload['queued'] else 201 if payload['created'] and payload.get('segment') else 200
                    return _json_response(start_response,status,payload,headers)
            elif study_match:
                study_id=int(study_match.group(1));action=study_match.group(2)
                if action=='state':payload=service.set_study_state(user_id,study_id,_read_json_body(environ))
                elif action=='export.csv':
                    body=service.export_study_csv(user_id,study_id)
                    start_response('200 OK',[('Content-Type','text/csv; charset=utf-8'),('Content-Length',str(len(body))),
                        ('Content-Disposition','attachment; filename="rule-study-%s.csv"'%study_id),('X-Content-Type-Options','nosniff')]+headers)
                    return [body]
                else:payload=service.study_detail(user_id,study_id,**observation_options)
            else:
                batch_id = int(batch_match.group(1))
                action = batch_match.group(2)
                if action == "state":
                    payload = service.set_batch_state(user_id, batch_id, _read_json_body(environ))
                elif action == "risk-policy":
                    payload = service.set_risk_policy(user_id,batch_id,_read_json_body(environ))
                elif action=='comparison-preview':payload=service.comparison_preview(user_id,batch_id)
                elif action == "export.csv":
                    body = service.export_csv(user_id, batch_id)
                    start_response("200 OK", [("Content-Type", "text/csv; charset=utf-8"),
                        ("Content-Length", str(len(body))), ("Content-Disposition", 'attachment; filename="rule-lab-%s.csv"' % batch_id),
                        ("X-Content-Type-Options", "nosniff")] + headers)
                    return [body]
                elif action and action.startswith("experiments/"):
                    if batch_match.group(4)=='/replay-preview':
                        payload=service.replay_preview(user_id,batch_id,int(batch_match.group(3)))
                    elif batch_match.group(4)=='/replay':
                        payload=service.replay_experiment(user_id,batch_id,int(batch_match.group(3)),_read_json_body(environ))
                        return _json_response(start_response,201,payload,headers)
                    else:payload = service.experiment_detail(user_id, batch_id, int(batch_match.group(3)))
                else:
                    payload = service.batch_detail(user_id, batch_id, **observation_options)
            return _json_response(start_response, 200, payload, headers)
        except PermissionError as exc:
            status = int(getattr(exc, "status_code", 401) or 401)
            return _json_response(start_response, status, {"error": str(exc), "code": "unauthorized" if status == 401 else "forbidden"}, headers)
        except RuleLabError as exc:
            return _json_response(start_response, exc.status, {"error": exc.message, "code": exc.code}, headers)
        except (ValueError, UnicodeError):
            return _json_response(start_response, 400, {"error": "请求参数或 JSON 格式无效", "code": "invalid_input"}, headers)
        except Exception:
            return _json_response(start_response, 503, {"error": "规则实验室暂不可用，请稍后重试", "code": "service_unavailable"}, headers)

    def _dispatch_execution_observations(self,environ,start_response,user,headers):
        from pc28touzhu.services.rule_lab_store import RuleLabError
        from pc28touzhu.services.execution_observation_service import ExecutionObservationService
        base='/api/platform/rule-lab/execution-observations'
        suffix=str(environ.get('PATH_INFO') or '')[len(base):]
        method=str(environ.get('REQUEST_METHOD') or 'GET').upper()
        match=re.fullmatch(r'/([0-9a-f-]{36})(?:/(stop|trial|export\.jsonl))?',suffix)
        if suffix and not match:return _json_response(start_response,404,{'code':'not_found','error':'采集接口不存在'},headers)
        action=match.group(2) if match else None
        expected='POST' if action in ('stop','trial') else 'GET' if match else method if method in ('GET','POST') else 'GET'
        if method!=expected:return _json_response(start_response,405,{'code':'method_not_allowed','error':'请求方法不支持'},headers)
        query={}
        if environ.get('QUERY_STRING'):
            if method!='GET' or action:raise RuleLabError('invalid_input','此接口不接受查询参数')
            try:parsed=parse_qs(str(environ['QUERY_STRING']),keep_blank_values=True,strict_parsing=True,max_num_fields=3)
            except ValueError as exc:raise RuleLabError('invalid_input','查询参数无效') from exc
            allowed={'limit','cursor'} if match else {'limit','batch_id','experiment_id'}
            if set(parsed)-allowed or any(len(values)!=1 for values in parsed.values()):raise RuleLabError('invalid_input','查询参数无效')
            for key,values in parsed.items():
                value=values[0]
                if not re.fullmatch(r'[1-9][0-9]{0,17}',value):raise RuleLabError('invalid_input','分页或筛选参数无效')
                query[key]=value if key=='cursor' else int(value)
        if method=='POST':
            try:length=int(environ.get('CONTENT_LENGTH') or 0)
            except (TypeError,ValueError):raise RuleLabError('invalid_input','请求长度无效')
            if not 0<=length<=16384:raise RuleLabError('invalid_input','采集请求过大')
        if self.rule_lab_service is None:
            from pc28touzhu.services.rule_lab_service import RuleLabService
            self.rule_lab_service=RuleLabService(platform_repository=self.repository)
        service=ExecutionObservationService(self.rule_lab_service);uid=user['id']
        if not match:
            if method=='GET':return _json_response(start_response,200,service.list(uid,**query),headers)
            payload=service.create(uid,_read_json_body(environ))
            return _json_response(start_response,201 if payload['created'] else 200,payload,headers)
        session_id=match.group(1)
        if action=='stop':payload=service.stop(uid,session_id,_read_json_body(environ))
        elif action=='trial':payload=service.set_trial(uid,session_id,_read_json_body(environ))
        elif action=='export.jsonl':
            stream=service.export(uid,session_id)
            start_response('200 OK',[('Content-Type','application/x-ndjson; charset=utf-8'),
                ('Content-Disposition','attachment; filename="execution-observation-%s.jsonl"'%session_id),
                ('X-Content-Type-Options','nosniff')]+headers)
            return stream
        else:payload=service.detail(uid,session_id,**query)
        return _json_response(start_response,200,payload,headers)

    def _session_cookie_secure(self, environ: Dict[str, Any]) -> bool:
        return str(environ.get("wsgi.url_scheme") or "").strip().lower() == "https"

    def _build_session_cookie_header(self, user: Dict[str, Any], environ: Dict[str, Any]) -> tuple[str, str]:
        return build_set_cookie_header(
            SESSION_COOKIE_NAME,
            build_session_cookie_value(
                int(user["id"]),
                self.session_secret,
                session_version=int(user.get("session_version") or 1),
            ),
            max_age=SESSION_COOKIE_MAX_AGE,
            same_site="Lax",
            secure=self._session_cookie_secure(environ),
        )

    def _build_cleared_session_cookie_header(self, environ: Dict[str, Any]) -> tuple[str, str]:
        return build_set_cookie_header(
            SESSION_COOKIE_NAME,
            "",
            max_age=0,
            same_site="Lax",
            secure=self._session_cookie_secure(environ),
        )

    def _ensure_active_user(self, user: Optional[Dict[str, Any]], *, login_message: str = "当前账号已停用") -> None:
        if not self._is_user_active(user):
            raise ApiPermissionError(login_message, 403)

    def _require_admin_api_user(self, user: Optional[Dict[str, Any]], message: str = "当前账号无权执行该操作") -> None:
        if not self._is_admin_user(user):
            raise ApiPermissionError(message, 403)

    def _get_current_user(self, environ: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        cookie_value = get_cookie_value(environ, SESSION_COOKIE_NAME)
        if not cookie_value:
            return None
        parsed = parse_session_cookie_value(cookie_value, self.session_secret)
        if not parsed:
            return None
        user_id, session_version = parsed
        user = self.repository.get_user(user_id)
        if not user:
            return None
        if int(user.get("session_version") or 1) != int(session_version or 1):
            return None
        return user

    def _require_platform_user(self, environ: Dict[str, Any]) -> Dict[str, Any]:
        user = self._get_current_user(environ)
        if not user:
            raise ApiPermissionError("请先登录", 401)
        self._ensure_active_user(user)
        return user

    def _require_admin_console_user(self, environ: Dict[str, Any]) -> Dict[str, Any]:
        user = self._get_current_user(environ)
        if not user:
            raise ApiPermissionError("请先登录后再进入后台控制台", 401)
        self._ensure_active_user(user, login_message="当前账号已停用，无法访问后台控制台")
        if not self._is_admin_user(user):
            raise ApiPermissionError("当前账号不是管理员，无法访问后台控制台", 403)
        return user

    def _resolve_user_query_scope(
        self,
        environ: Dict[str, Any],
        current_user: Dict[str, Any],
        *,
        allow_all: bool = False,
    ) -> Optional[Any]:
        if allow_all and _query_value(environ, "scope") == "all":
            self._require_admin_api_user(current_user, "仅管理员可查看全部用户数据")
            return None
        requested_user_id = _query_value(environ, "user_id")
        if requested_user_id:
            self._require_admin_api_user(current_user, "仅管理员可查看其他用户数据")
            return requested_user_id
        return current_user["id"]

    def _resolve_owner_query_scope(self, environ: Dict[str, Any], current_user: Dict[str, Any]) -> Optional[Any]:
        if _query_value(environ, "scope") == "all":
            self._require_admin_api_user(current_user, "仅管理员可查看全部来源数据")
            return None
        requested_owner_user_id = _query_value(environ, "owner_user_id")
        if requested_owner_user_id:
            self._require_admin_api_user(current_user, "仅管理员可查看其他用户来源数据")
            return requested_owner_user_id
        return current_user["id"]

    def _resolve_source_owner_for_write(self, source_id: Any, current_user: Dict[str, Any]) -> Any:
        if not self._is_admin_user(current_user):
            return current_user["id"]
        try:
            item = self.repository.get_source(int(source_id))
        except Exception:
            item = None
        if not item:
            return current_user["id"]
        owner_user_id = item.get("owner_user_id")
        return owner_user_id if owner_user_id is not None else current_user["id"]

    def _resolve_retry_job_user(self, job_id: Any, current_user: Dict[str, Any], requested_user_id: Any = None) -> Any:
        if requested_user_id not in {None, ""}:
            self._require_admin_api_user(current_user, "仅管理员可代其他用户重试任务")
            return requested_user_id
        if not self._is_admin_user(current_user):
            return current_user["id"]
        try:
            item = self.repository.get_execution_job(int(job_id))
        except Exception:
            item = None
        if not item or item.get("user_id") is None:
            return current_user["id"]
        return item.get("user_id")


def build_testing_environ(
    path: str,
    method: str = "GET",
    body: Optional[Dict[str, Any]] = None,
    headers: Optional[Dict[str, str]] = None,
    query: str = "",
) -> Dict[str, Any]:
    payload = json.dumps(body or {}, ensure_ascii=False).encode("utf-8") if body is not None else b""
    environ = {
        "REQUEST_METHOD": method.upper(),
        "PATH_INFO": path,
        "QUERY_STRING": query,
        "CONTENT_LENGTH": str(len(payload)),
        "CONTENT_TYPE": "application/json",
        "wsgi.input": BytesIO(payload),
    }
    for key, value in (headers or {}).items():
        environ[key] = value
    return environ
