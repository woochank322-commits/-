from datetime import datetime
import json
import logging
import os
import re
import threading
import time
from zoneinfo import ZoneInfo

from dotenv import load_dotenv
from flask import Flask, request, abort
from upstash_redis import Redis

from linebot.v3 import WebhookHandler
from linebot.v3.exceptions import InvalidSignatureError
from linebot.v3.messaging import (
    Configuration,
    ApiClient,
    MessagingApi,
    ReplyMessageRequest,
    TextMessage,
    ImageMessage,
)
from linebot.v3.webhooks import (
    MessageEvent,
    TextMessageContent,
    MemberJoinedEvent,
    MemberLeftEvent,
)

load_dotenv()

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("romantic_room_bot")

CHANNEL_ACCESS_TOKEN = (os.getenv("LINE_CHANNEL_ACCESS_TOKEN") or "").strip()
CHANNEL_SECRET = (os.getenv("LINE_CHANNEL_SECRET") or "").strip()
UPSTASH_REDIS_REST_URL = (os.getenv("UPSTASH_REDIS_REST_URL") or "").strip()
UPSTASH_REDIS_REST_TOKEN = (os.getenv("UPSTASH_REDIS_REST_TOKEN") or "").strip()

if not CHANNEL_ACCESS_TOKEN or not CHANNEL_SECRET:
    raise ValueError("LINE_CHANNEL_ACCESS_TOKEN과 LINE_CHANNEL_SECRET 환경 변수를 설정해주세요.")

if not UPSTASH_REDIS_REST_URL or not UPSTASH_REDIS_REST_TOKEN:
    raise ValueError("UPSTASH_REDIS_REST_URL과 UPSTASH_REDIS_REST_TOKEN 환경 변수를 설정해주세요.")

app = Flask(__name__)
configuration = Configuration(access_token=CHANNEL_ACCESS_TOKEN)
handler = WebhookHandler(CHANNEL_SECRET)
redis_client = Redis(url=UPSTASH_REDIS_REST_URL, token=UPSTASH_REDIS_REST_TOKEN)

KST = ZoneInfo("Asia/Seoul")
RANKING_STORE_KEY = "romantic:rankings"
MEMBERS_STORE_KEY = "romantic:members"

# Redis 조회 캐시 주기(초)
REDIS_REFRESH_INTERVAL_SEC = 15.0
# 같은 유저의 연타 도배 방지 최소 간격(초). 0으로 두면 모든 유효 메시지 카운트
MIN_SPEECH_INTERVAL_SEC = 2.0
# 1개 메시지에서 인정되는 유효 단어(3글자 이상)의 최소 길이
MIN_WORD_LEN = 3

# 입장 시 먼저 보낼 환영 사진 URL
WELCOME_IMAGE_URL = (
    os.getenv("WELCOME_IMAGE_URL") or "https://i.postimg.cc/ZRrZHnXK/645409447115751789.jpg"
).strip()

WELCOME_MSG = (
    "🌸 환영합니다! ロマンチック 👺입니다. 🙇‍♂️\n\n"
    "입장하셨다면 아래 안내에 따라 진행해 주세요!\n\n"
    "1️⃣ 상단 우측 메뉴(⋮) 클릭\n"
    "2️⃣ 노트에 들어가 공지사항 필독\n"
    "3️⃣ 자기소개 작성\n"
    "4️⃣ 작성 완료 후 관리자 태그\n\n"
    "🌸 모든 절차를 완료하신 후 즐겁게 활동해 주시면 됩니다!\n\n"
    "좋은 인연과 즐거운 추억 만들어 가요.\n"
    "즐거운 방 활동 되세요! 🙇‍♂️🔥"
)

HWANCHU_MSG = (
    "🌸신입들을 위한 환츄/환찌👹\n\n"
    "1. 신입분의 고추나 가슴 사진을 올리기!\n"
    "2. 오전 7시~오후 10시 한정 ㅁㄴ 치기\n"
    "(ㅁㄴ 안하면 지목 못하니까 주의❌)\n"
    "3. 올렸던 사진을 ‘보내기 취소’\n"
    "4. 그 후 보고싶은 사람을 선택!\n"
    "5. 지목당한 사람은 똑같이 사진을 오픈\n"
    "(지목 거부 시 경고 1회🐉)\n\n"
    "👺릴레이 아닙니다.\n"
    "🐲신입분들에 한정됩니다."
)

state_lock = threading.Lock()
last_counted_at: dict[str, float] = {}
store_cache: dict[str, dict] = {}
store_loaded_at: dict[str, float] = {}


def today_key() -> str:
    return datetime.now(KST).strftime("%Y-%m-%d")


def _parse_redis_json(raw_val) -> dict:
    if raw_val is None:
        return {}
    if isinstance(raw_val, dict):
        return raw_val
    if isinstance(raw_val, (bytes, bytearray)):
        raw_val = raw_val.decode("utf-8", errors="ignore")
    if isinstance(raw_val, str):
        if not raw_val.strip():
            return {}
        parsed = json.loads(raw_val)
        return parsed if isinstance(parsed, dict) else {}
    return {}


def load_json_dict_strict(key: str) -> dict:
    raw_val = redis_client.get(key)
    data = _parse_redis_json(raw_val)
    store_cache[key] = data
    store_loaded_at[key] = time.monotonic()
    return data


def load_json_dict(key: str, force_refresh: bool = False) -> dict:
    now_ts = time.monotonic()
    cached = store_cache.get(key)
    last_ts = store_loaded_at.get(key, 0.0)
    if (
        not force_refresh
        and cached is not None
        and (now_ts - last_ts) < REDIS_REFRESH_INTERVAL_SEC
    ):
        return cached

    try:
        return load_json_dict_strict(key)
    except Exception as e:
        logger.warning("[REDIS] failed to load key=%s: %s", key, e)
        if cached is not None:
            return cached
        fallback: dict = {}
        store_cache.setdefault(key, fallback)
        return fallback


def save_json_dict(key: str, data: dict) -> None:
    safe_dict = data if isinstance(data, dict) else {}
    store_cache[key] = safe_dict
    store_loaded_at[key] = time.monotonic()
    try:
        payload = json.dumps(safe_dict, ensure_ascii=False)
        redis_client.set(key, payload)
    except Exception as e:
        logger.warning("[REDIS] failed to save key=%s: %s", key, e)


ranking_data = load_json_dict(RANKING_STORE_KEY, force_refresh=True)
members_data = load_json_dict(MEMBERS_STORE_KEY, force_refresh=True)


def normalize_command(text: str) -> str:
    tokens = [tok for tok in text.strip().split() if not tok.startswith("@")]
    return tokens[0] if tokens else ""


def get_display_name_by_ids(
    user_id: str | None,
    group_id: str | None = None,
    room_id: str | None = None,
) -> str:
    uid = user_id or "unknown"
    try:
        with ApiClient(configuration) as api_client:
            bot_api = MessagingApi(api_client)
            if group_id and uid != "unknown":
                profile = bot_api.get_group_member_profile(group_id, uid)
                display_name = getattr(profile, "display_name", None)
                if display_name:
                    return str(display_name)
            elif room_id and uid != "unknown":
                profile = bot_api.get_room_member_profile(room_id, uid)
                display_name = getattr(profile, "display_name", None)
                if display_name:
                    return str(display_name)
            elif uid != "unknown":
                profile = bot_api.get_profile(uid)
                display_name = getattr(profile, "display_name", None)
                if display_name:
                    return str(display_name)
    except Exception as e:
        logger.debug("[PROFILE] fallback for user_id=%s: %s", uid, e)

    return uid[-6:] if uid != "unknown" else "미확인"


def get_display_name(event) -> str:
    source = getattr(event, "source", None)
    user_id = getattr(source, "user_id", None)
    group_id = getattr(source, "group_id", None)
    room_id = getattr(source, "room_id", None)
    return get_display_name_by_ids(user_id=user_id, group_id=group_id, room_id=room_id)


def upsert_member(user_id: str | None, name: str | None = None) -> None:
    if not user_id:
        return
    with state_lock:
        try:
            latest = load_json_dict_strict(MEMBERS_STORE_KEY)
            members_data.update(latest)
            existing = members_data.get(user_id)
            existing_name = existing.get("name") if isinstance(existing, dict) else None
            resolved_name = name or existing_name or user_id[-6:]
            if not isinstance(existing, dict) or existing.get("name") != resolved_name:
                members_data[user_id] = {
                    "name": resolved_name,
                    "updated_at": datetime.now(KST).isoformat(),
                }
                save_json_dict(MEMBERS_STORE_KEY, members_data)
        except Exception as e:
            logger.warning("[MEMBER] skipped upsert due to redis error: %s", e)


def remove_member(user_id: str | None, remove_today_ranking: bool = True) -> None:
    """퇴장한 멤버를 멤버 목록 및 오늘 랭킹에서 자동 삭제 (푸시 미사용)"""
    if not user_id:
        return
    day = today_key()
    with state_lock:
        members_changed = False
        removed_name = None
        try:
            latest_members = load_json_dict_strict(MEMBERS_STORE_KEY)
            members_data.clear()
            members_data.update(latest_members)
            removed_entry = members_data.pop(user_id, None)
            removed_name = removed_entry.get("name") if isinstance(removed_entry, dict) else None
            members_changed = removed_name is not None or user_id in latest_members
            if members_changed:
                save_json_dict(MEMBERS_STORE_KEY, members_data)
        except Exception as e:
            logger.warning("[MEMBER_LEFT] failed to update members store: %s", e)

        ranking_changed = False
        if remove_today_ranking:
            try:
                latest_rank = load_json_dict_strict(RANKING_STORE_KEY)
                ranking_data.clear()
                ranking_data.update(latest_rank)
                day_board = ranking_data.get(day)
                if isinstance(day_board, dict) and user_id in day_board:
                    rank_info = day_board.pop(user_id, None)
                    if not removed_name and isinstance(rank_info, dict):
                        removed_name = rank_info.get("name")
                    ranking_changed = True
                    save_json_dict(RANKING_STORE_KEY, ranking_data)
            except Exception as e:
                logger.warning("[MEMBER_LEFT] failed to update ranking store: %s", e)

        if members_changed or ranking_changed:
            logger.info(
                "[MEMBER_LEFT] removed user_id=%s name=%s (members=%s, today_ranking=%s)",
                user_id,
                removed_name or user_id[-6:],
                members_changed,
                ranking_changed,
            )


def ensure_known_member(user_id: str | None, name: str) -> None:
    if not user_id:
        return
    upsert_member(user_id, name)
    day = today_key()
    with state_lock:
        try:
            latest = load_json_dict_strict(RANKING_STORE_KEY)
            ranking_data.update(latest)
            day_board = ranking_data.setdefault(day, {})
            if not isinstance(day_board, dict):
                day_board = {}
                ranking_data[day] = day_board
            if user_id not in day_board or not isinstance(day_board.get(user_id), dict):
                day_board[user_id] = {"name": name or user_id[-6:], "madit": 0}
                save_json_dict(RANKING_STORE_KEY, ranking_data)
            elif name and day_board[user_id].get("name") != name:
                day_board[user_id]["name"] = name
                save_json_dict(RANKING_STORE_KEY, ranking_data)
        except Exception as e:
            logger.warning("[RANKING] skipped ensure_known_member due to redis error: %s", e)


def add_speech_count(user_id: str, name: str, amount: int = 1) -> int:
    upsert_member(user_id, name)
    day = today_key()
    with state_lock:
        try:
            latest = load_json_dict_strict(RANKING_STORE_KEY)
            ranking_data.update(latest)
            redis_ok = True
        except Exception as e:
            logger.warning("[SPEECH] redis load failed, updating in-memory state only: %s", e)
            redis_ok = False

        day_board = ranking_data.setdefault(day, {})
        if not isinstance(day_board, dict):
            day_board = {}
            ranking_data[day] = day_board
        entry = day_board.get(user_id)
        if not isinstance(entry, dict):
            entry = {"name": name or user_id[-6:], "madit": 0}
            day_board[user_id] = entry
        if name:
            entry["name"] = name
        new_total = int(entry.get("madit", 0)) + int(amount)
        entry["madit"] = new_total
        if redis_ok:
            save_json_dict(RANKING_STORE_KEY, ranking_data)
        return new_total


def get_sorted_today_entries() -> list[tuple[str, dict]]:
    """오늘 마딧수 기준 내림차순 랭킹 목록 반환"""
    day = today_key()
    with state_lock:
        try:
            latest_rank = load_json_dict_strict(RANKING_STORE_KEY)
            if latest_rank:
                ranking_data.update(latest_rank)
        except Exception as e:
            logger.warning("[RANKING] using cached ranking_data due to redis error: %s", e)

        try:
            latest_members = load_json_dict_strict(MEMBERS_STORE_KEY)
            if latest_members:
                members_data.clear()
                members_data.update(latest_members)
        except Exception as e:
            logger.warning("[RANKING] using cached members_data due to redis error: %s", e)

        merged_today: dict[str, dict] = {}

        for uid, m_info in members_data.items():
            if not uid or not isinstance(m_info, dict):
                continue
            merged_today[uid] = {
                "name": m_info.get("name") or uid[-6:],
                "madit": 0,
            }

        day_board = ranking_data.get(day, {})
        if isinstance(day_board, dict):
            for uid, info in day_board.items():
                if not uid or not isinstance(info, dict):
                    continue
                if uid not in merged_today and int(info.get("madit", 0)) <= 0:
                    continue
                prev_name = (merged_today.get(uid) or {}).get("name") or uid[-6:]
                resolved_name = info.get("name") or prev_name
                merged_today[uid] = {
                    "name": resolved_name,
                    "madit": int(info.get("madit", 0)),
                }

        items = list(merged_today.items())

    items.sort(key=lambda kv: (-int(kv[1].get("madit", 0)), str(kv[1].get("name", ""))))
    return items


def format_all_ranking() -> str:
    day = today_key()
    sorted_items = get_sorted_today_entries()

    if not sorted_items:
        return f"🌹 [{day}] ロマンチック 랭킹\n아직 집계된 마딧수가 없습니다."

    lines = [f"🌹 [{day}] ロマンチック 랭킹 (총 {len(sorted_items)}명)"]
    for idx, (_, info) in enumerate(sorted_items, start=1):
        name = info.get("name") or "멤버"
        madit = int(info.get("madit", 0))
        medal = "🥇" if idx == 1 else ("🥈" if idx == 2 else ("🥉" if idx == 3 else f"{idx}."))
        lines.append(f"{medal} {name} — {madit}마디")

    return "\n".join(lines)


def format_my_ranking(user_id: str | None, fallback_name: str) -> str:
    day = today_key()
    sorted_items = get_sorted_today_entries()

    if not user_id or not sorted_items:
        return (
            f"🌹 [{day}] 내 랭킹\n"
            f"• 닉네임: {fallback_name}\n"
            f"• 오늘 마딧수: 0마디\n"
            f"• 현재 순위: 기록 없음\n"
            f"• 바로 윗순위: 정보 없음"
        )

    for idx, (uid, info) in enumerate(sorted_items, start=1):
        if uid == user_id:
            name = info.get("name") or fallback_name
            madit = int(info.get("madit", 0))

            if idx == 1:
                above_line = "• 바로 윗순위: 없음 (현재 1위!)"
            else:
                _, above_info = sorted_items[idx - 2]
                above_name = above_info.get("name") or "멤버"
                above_madit = int(above_info.get("madit", 0))
                diff_madit = max(0, above_madit - madit)
                above_line = (
                    f"• 바로 윗순위: {above_name} ({above_madit}마디 · {diff_madit}마디 차이)"
                )

            return (
                f"🌹 [{day}] 내 랭킹\n"
                f"• 닉네임: {name}\n"
                f"• 오늘 마딧수: {madit}마디\n"
                f"• 현재 순위: {idx}위 / {len(sorted_items)}명\n"
                f"{above_line}"
            )

    return (
        f"🌹 [{day}] 내 랭킹\n"
        f"• 닉네임: {fallback_name}\n"
        f"• 오늘 마딧수: 0마디\n"
        f"• 현재 순위: 기록 없음\n"
        f"• 바로 윗순위: 정보 없음"
    )


def calculate_message_madit(text: str) -> int:
    """
    '/'로 시작하지 않는 메시지에서 한글·영문·숫자 기준 3글자 이상인
    유효 단어의 개수를 마디 수로 계산 (없으면 0 반환)
    """
    stripped = text.strip()
    if not stripped or stripped.startswith("/"):
        return 0

    count = 0
    for token in stripped.split():
        if token.startswith("@"):
            continue
        cleaned = re.sub(r"[^가-힣A-Za-z0-9]", "", token)
        if len(cleaned) >= MIN_WORD_LEN:
            count += 1

    return count


def reply_text(reply_token: str | None, text: str) -> None:
    if not reply_token:
        return
    try:
        with ApiClient(configuration) as api_client:
            line_bot_api = MessagingApi(api_client)
            line_bot_api.reply_message_with_http_info(
                ReplyMessageRequest(
                    reply_token=reply_token,
                    messages=[TextMessage(text=text)],
                )
            )
    except Exception:
        logger.exception("[REPLY] failed to send reply_message")


@app.route("/", methods=["GET"])
def health_check():
    return "ロマンチック Bot is running.", 200


@app.route("/callback", methods=["POST"])
def callback():
    signature = request.headers.get("X-Line-Signature", "")
    body = request.get_data(as_text=True)

    try:
        handler.handle(body, signature)
    except InvalidSignatureError:
        logger.warning("[WEBHOOK] InvalidSignatureError on /callback")
        abort(400)
    except Exception:
        logger.exception("[WEBHOOK] unexpected error handling /callback")
        abort(500)

    return "OK", 200


@handler.add(MemberJoinedEvent)
def handle_member_joined(event):
    joined_members = getattr(event.joined, "members", None) or []
    group_id = getattr(event.source, "group_id", None)
    room_id = getattr(event.source, "room_id", None)

    joined_names: list[str] = []
    for m in joined_members:
        uid = getattr(m, "user_id", None)
        if uid:
            display_name = get_display_name_by_ids(uid, group_id=group_id, room_id=room_id)
            ensure_known_member(uid, display_name)
            joined_names.append(display_name)
            logger.info("[JOIN] user_id=%s name=%s", uid, display_name)

    welcome_text = (
        f"{WELCOME_MSG}\n\n• 입장 멤버: {', '.join(joined_names)}"
        if joined_names
        else WELCOME_MSG
    )

    messages = []
    if WELCOME_IMAGE_URL.startswith("https://"):
        messages.append(
            ImageMessage(
                original_content_url=WELCOME_IMAGE_URL,
                preview_image_url=WELCOME_IMAGE_URL,
            )
        )
    messages.append(TextMessage(text=welcome_text))

    if not event.reply_token:
        return

    try:
        with ApiClient(configuration) as api_client:
            line_bot_api = MessagingApi(api_client)
            line_bot_api.reply_message_with_http_info(
                ReplyMessageRequest(
                    reply_token=event.reply_token,
                    messages=messages,
                )
            )
    except Exception:
        logger.exception("[JOIN] failed to send welcome image and message")


@handler.add(MemberLeftEvent)
def handle_member_left(event):
    left_members = getattr(event.left, "members", None) or []
    for m in left_members:
        uid = getattr(m, "user_id", None)
        remove_member(uid, remove_today_ranking=True)


@handler.add(MessageEvent, message=TextMessageContent)
def handle_message(event):
    source = getattr(event, "source", None)
    user_id = getattr(source, "user_id", None)
    group_id = getattr(source, "group_id", None)
    room_id = getattr(source, "room_id", None)
    is_chat_room = bool(group_id or room_id)

    user_text = (getattr(event.message, "text", None) or "").strip()
    cmd = normalize_command(user_text)

    if cmd in ("ㅎㅉ", "ㅎㅊ"):
        reply_text(event.reply_token, HWANCHU_MSG)
        return

    if is_chat_room:
        if cmd in ("/랭킹", "/전체랭킹"):
            reply_text(event.reply_token, format_all_ranking())
            return

        if cmd == "/내랭킹":
            name = get_display_name(event)
            reply_text(event.reply_token, format_my_ranking(user_id, name))
            return

        if not user_id:
            return

        name = get_display_name(event)
        upsert_member(user_id, name)

        gained_madit = calculate_message_madit(user_text)
        if gained_madit > 0:
            now_ts = time.monotonic()
            with state_lock:
                prev_ts = last_counted_at.get(user_id, 0.0)
                if MIN_SPEECH_INTERVAL_SEC > 0 and (now_ts - prev_ts) < MIN_SPEECH_INTERVAL_SEC:
                    logger.info("[SPEECH] rate-limited user_id=%s text=%r", user_id, user_text)
                    return
                last_counted_at[user_id] = now_ts

            total = add_speech_count(user_id, name, gained_madit)
            logger.info(
                "[SPEECH] counted user_id=%s name=%s +%d (total=%d) text=%r",
                user_id,
                name,
                gained_madit,
                total,
                user_text,
            )


if __name__ == "__main__":
    port = int(os.getenv("PORT", 8000))
    app.run(host="0.0.0.0", port=port, debug=False)
