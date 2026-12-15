"""QQ does protocol translation only; generic services own attachment understanding."""
import pytest
from app.agent_server.platforms.builtin_qq import normalize_message
from utils.connection.qq.open_platform import QQOpenPlatformConnection

pytestmark = pytest.mark.unit


def test_qq_native_voice_metadata_is_kept_through_adapter_boundary():
    attachments = QQOpenPlatformConnection._extract_attachments({"attachments": [
        {"content_type": "voice", "asr_refer_text": "你好", "filename": "a.silk"},
        {"content_type": "image/png", "url": "https://cdn.example/a", "width": 32},
        {"content_type": "application/pdf", "url": "https://cdn.example/b", "filename": "a.pdf"},
    ]})
    normalized = normalize_message({"message_type": "private", "user_id": "owner",
        "message_id": "a/+==", "attachments": attachments})
    assert normalized["text"] == ""
    assert normalized["attachments"][0]["type"] == "audio"
    assert normalized["attachments"][0]["transcript"] == "你好"
    assert normalized["attachments"][0]["name"] == "a.silk"
    assert normalized["attachments"][1]["width"] == 32
    assert normalized["attachments"][2]["type"] == "file"
