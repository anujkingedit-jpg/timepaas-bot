import inspect
import logging
from pyrogram import Client, enums

from bot.config import (
    API_ID,
    API_HASH,
    BOT_TOKEN,
    SESSION_STRING,
    USER_SESSION_STRING,
    HYBRID_LEECH,
    TELEGRAM_DC_ID,
    ROOT_DIR,
    MAX_SPLIT_SIZE_BYTES,
    PREMIUM_SPLIT_SIZE_BYTES,
)

logger = logging.getLogger(__name__)


def _filter_supported_client_kwargs(kwargs: dict) -> dict:
    """Filters Client constructor kwargs to parameters supported by installed Pyrogram/Kurigram."""
    try:
        sig = inspect.signature(Client.__init__)
        if any(p.kind == inspect.Parameter.VAR_KEYWORD for p in sig.parameters.values()):
            return kwargs
        supported = set(sig.parameters.keys())
        return {k: v for k, v in kwargs.items() if k in supported}
    except Exception:
        return kwargs


def _disabled_link_preview():
    try:
        from pyrogram.types import LinkPreviewOptions
        return LinkPreviewOptions(is_disabled=True)
    except Exception:
        return None


class TelegramManager:
    """
    Manages the primary Bot MTProto client and optional Premium User session client
    for 4GB hybrid leech uploads and high-concurrency transfers.
    """

    bot: Client = None
    user: Client = None
    is_premium_user: bool = False
    max_split_size: int = MAX_SPLIT_SIZE_BYTES

    @classmethod
    def get_effective_split_limit(cls, chat_id: int = 0, dump_channel=None) -> int:
        """
        Returns effective split threshold for a target delivery context.
        Enables 3.90 GiB uploads only when a Premium user session can actually reach the target
        (either via Dump Channel relay or direct group/channel membership).
        """
        if cls.user and cls.is_premium_user and (dump_channel or (chat_id and int(chat_id) < 0)):
            return PREMIUM_SPLIT_SIZE_BYTES
        return MAX_SPLIT_SIZE_BYTES

    @classmethod
    def get_upload_client(cls, file_size: int, fallback_client: Client, chat_id: int = 0, dump_channel=None) -> Client:
        """Selects Premium User client for >1.95 GiB uploads when eligible, otherwise Bot client."""
        if (
            HYBRID_LEECH
            and cls.user is not None
            and cls.is_premium_user
            and file_size > MAX_SPLIT_SIZE_BYTES
            and (dump_channel or (chat_id and int(chat_id) < 0))
        ):
            return cls.user
        return fallback_client

    @classmethod
    async def start_user(cls):
        """Initializes optional USER_SESSION_STRING client and checks Telegram Premium status."""
        if not USER_SESSION_STRING:
            cls.user = None
            cls.is_premium_user = False
            cls.max_split_size = MAX_SPLIT_SIZE_BYTES
            return

        logger.info("Initializing optional User session (HYBRID_LEECH / 4GB Premium support)...")
        raw_kwargs = dict(
            name=str(ROOT_DIR / "timepass_user_session"),
            api_id=API_ID,
            api_hash=API_HASH,
            session_string=USER_SESSION_STRING,
            workers=16,
            max_concurrent_transmissions=10,
            max_message_cache_size=15000,
            max_topic_cache_size=15000,
            sleep_threshold=60,
            parse_mode=enums.ParseMode.HTML,
        )
        lp = _disabled_link_preview()
        if lp is not None:
            raw_kwargs["link_preview_options"] = lp

        try:
            user_client = Client(**_filter_supported_client_kwargs(raw_kwargs))
            await user_client.start()
            cls.user = user_client
            me = getattr(user_client, "me", None) or await user_client.get_me()
            cls.is_premium_user = bool(getattr(me, "is_premium", False))
            cls.max_split_size = PREMIUM_SPLIT_SIZE_BYTES if cls.is_premium_user else MAX_SPLIT_SIZE_BYTES
            logger.info(
                f"User session active: @{getattr(me, 'username', None) or getattr(me, 'id', '?')} | "
                f"Premium={cls.is_premium_user} | Max Upload={cls.max_split_size / (1024**3):.2f} GiB"
            )
        except Exception as e:
            logger.warning(f"Failed to start USER_SESSION_STRING client: {e}. Continuing in standard Bot mode.")
            cls.user = None
            cls.is_premium_user = False
            cls.max_split_size = MAX_SPLIT_SIZE_BYTES

    @classmethod
    async def stop_user(cls):
        if cls.user is not None:
            try:
                await cls.user.stop()
            except Exception:
                pass
            cls.user = None
            cls.is_premium_user = False
            cls.max_split_size = MAX_SPLIT_SIZE_BYTES
