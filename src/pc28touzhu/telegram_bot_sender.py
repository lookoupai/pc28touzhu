from __future__ import annotations

import json
import urllib.request
from typing import Any, Dict, List, Optional


class TelegramBotSender:
    def __init__(self, *, bot_token: str):
        self.bot_token = str(bot_token or "").strip()

    def _require_bot_token(self) -> None:
        if not self.bot_token:
            raise ValueError("TG_BOT_TOKEN 未配置")

    def _request(self, method: str, *, payload: Optional[Dict[str, Any]] = None, timeout: int = 10) -> Dict[str, Any]:
        self._require_bot_token()
        body = None
        if payload is not None:
            body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        request = urllib.request.Request(
            "https://api.telegram.org/bot%s/%s" % (self.bot_token, method),
            data=body,
            method="POST",
            headers={
                "Content-Type": "application/json",
                "Accept": "application/json",
            },
        )
        with urllib.request.urlopen(request, timeout=timeout) as response:
            raw = response.read().decode("utf-8")
        result = json.loads(raw) if raw else {}
        if not isinstance(result, dict) or not result.get("ok"):
            description = result.get("description") if isinstance(result, dict) else None
            raise RuntimeError(str(description or "Telegram Bot API 请求失败"))
        return result

    def send_text(
        self,
        target_chat_id: str,
        message_text: str,
        *,
        reply_markup: Optional[Dict[str, Any]] = None,
        thread_id: Optional[int] = None,
        reply_to: Optional[int] = None,
    ) -> Dict[str, Any]:
        chat_id = str(target_chat_id or "").strip()
        if not chat_id:
            raise ValueError("target_chat_id 不能为空")

        payload: Dict[str, Any] = {
            "chat_id": chat_id,
            "text": str(message_text or ""),
            "disable_web_page_preview": True,
        }
        if thread_id:
            payload['message_thread_id'] = int(thread_id)
        if reply_to:
            payload['reply_parameters'] = {'message_id': int(reply_to), 'allow_sending_without_reply': False}
        if isinstance(reply_markup, dict) and reply_markup:
            payload["reply_markup"] = reply_markup
        result = self._request(
            "sendMessage",
            payload=payload,
            timeout=10,
        )
        message = result.get("result") or {}
        return {
            "message_id": message.get("message_id"),
            "chat_id": str((message.get("chat") or {}).get("id") or chat_id),
            "text": message_text,
            "target_chat_id": chat_id,
        }

    def verify_chat(self, chat_id, user_id):
        chat = self._request('getChat', payload={'chat_id':chat_id})['result']
        if chat['type'] not in ('channel','supergroup','group'):
            raise ValueError('请选择频道或群组')
        bot = self._request('getMe')['result']
        for account in (bot['id'], user_id):
            member = self._request('getChatMember', payload={'chat_id':chat['id'], 'user_id':account})['result']
            if member['status'] not in ('administrator','creator'):
                raise PermissionError('需要管理员权限')
            if chat['type'] == 'channel' and member['status'] != 'creator' and not member.get('can_post_messages'):
                raise PermissionError('需要频道发布权限')
        return chat

    def create_topic(self, chat_id, name):
        return self._request('createForumTopic', payload={'chat_id':chat_id, 'name':name})['result']['message_thread_id']

    def pin(self, chat_id, message_id):
        self._request('pinChatMessage', payload={'chat_id':chat_id, 'message_id':message_id, 'disable_notification':True})

    def edit_text(
        self,
        target_chat_id: str,
        message_id: int,
        message_text: str,
        *,
        reply_markup: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        chat_id = str(target_chat_id or "").strip()
        if not chat_id:
            raise ValueError("target_chat_id 不能为空")
        normalized_message_id = int(message_id or 0)
        if normalized_message_id <= 0:
            raise ValueError("message_id 不能为空")
        payload: Dict[str, Any] = {
            "chat_id": chat_id,
            "message_id": normalized_message_id,
            "text": str(message_text or ""),
            "disable_web_page_preview": True,
        }
        if isinstance(reply_markup, dict) and reply_markup:
            payload["reply_markup"] = reply_markup
        result = self._request("editMessageText", payload=payload, timeout=10)
        message = result.get("result") or {}
        return {
            "message_id": message.get("message_id") or normalized_message_id,
            "chat_id": str((message.get("chat") or {}).get("id") or chat_id),
            "text": message_text,
            "target_chat_id": chat_id,
        }

    def answer_callback_query(
        self,
        callback_query_id: str,
        *,
        text: str = "",
        show_alert: bool = False,
    ) -> Dict[str, Any]:
        query_id = str(callback_query_id or "").strip()
        if not query_id:
            raise ValueError("callback_query_id 不能为空")
        payload: Dict[str, Any] = {
            "callback_query_id": query_id,
            "text": str(text or ""),
            "show_alert": bool(show_alert),
        }
        result = self._request("answerCallbackQuery", payload=payload, timeout=10)
        return {"ok": bool(result.get("result"))}

    def get_updates(
        self,
        *,
        offset: Optional[int] = None,
        timeout_seconds: int = 10,
        limit: int = 100,
    ) -> List[Dict[str, Any]]:
        payload: Dict[str, Any] = {
            "timeout": max(0, int(timeout_seconds or 0)),
            "limit": max(1, min(int(limit or 100), 100)),
            "allowed_updates": ["message", "callback_query"],
        }
        if offset is not None:
            payload["offset"] = int(offset)
        result = self._request(
            "getUpdates",
            payload=payload,
            timeout=max(10, int(timeout_seconds or 0) + 5),
        )
        items = result.get("result") or []
        return [dict(item) for item in items if isinstance(item, dict)]

    def set_my_commands(
        self,
        commands: List[Dict[str, Any]],
        *,
        scope: Optional[Dict[str, Any]] = None,
        language_code: Optional[str] = None,
    ) -> Dict[str, Any]:
        normalized_commands = []
        for item in commands or []:
            if not isinstance(item, dict):
                continue
            command = str(item.get("command") or "").strip()
            description = str(item.get("description") or "").strip()
            if not command or not description:
                continue
            normalized_commands.append({"command": command, "description": description})
        if not normalized_commands:
            raise ValueError("commands 不能为空")

        payload: Dict[str, Any] = {"commands": normalized_commands}
        if isinstance(scope, dict) and scope:
            payload["scope"] = scope
        if language_code is not None and str(language_code).strip():
            payload["language_code"] = str(language_code).strip()

        result = self._request("setMyCommands", payload=payload, timeout=10)
        return {"ok": bool(result.get("result"))}
