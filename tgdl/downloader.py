from __future__ import annotations

import asyncio
import errno
import math
import os
import re
import sqlite3
import stat
import tempfile
import time
import threading
import unicodedata
from contextlib import ExitStack, asynccontextmanager, closing, nullcontext
from collections.abc import AsyncIterable
from collections.abc import Callable, Set
from datetime import datetime, timezone
from glob import escape as glob_escape
from pathlib import Path
from weakref import WeakValueDictionary

from telethon import TelegramClient, utils
from telethon.errors import (
    AuthKeyError, AuthKeyNotFound, ChannelPrivateError, ForbiddenError, UnauthorizedError,
    FileReferenceEmptyError,
    FileReferenceExpiredError,
    FileReferenceInvalidError,
    FilerefUpgradeNeededError,
    FloodPremiumWaitError,
    FloodWaitError,
    UserAlreadyParticipantError,
    UsernameNotOccupiedError,
)
from telethon.tl.functions.messages import CheckChatInviteRequest, ImportChatInviteRequest
from telethon.tl.functions.upload import (
    GetCdnFileHashesRequest, GetCdnFileRequest, GetFileHashesRequest, GetFileRequest,
    GetWebFileRequest, ReuploadCdnFileRequest,
)
from telethon.tl.types import (
    Channel,
    Chat,
    ChatEmpty,
    ChatForbidden,
    Document,
    DocumentAttributeAudio,
    DocumentAttributeFilename,
    Message,
    MessageMediaDocument,
    MessageMediaPhoto,
    MessageMediaWebPage,
    PeerChannel,
    PeerChat,
    PeerUser,
    Photo,
    PhotoCachedSize,
    PhotoSize,
    PhotoSizeProgressive,
    PhotoStrippedSize,
    User,
    UserEmpty,
    VideoSize,
)
from tqdm import tqdm

from tgdl import preview_policy
from tgdl.realtime_race import RealtimeSiblingSaved
from tgdl.client import DiagnosticTelegramClient
from tgdl.chunk_io import ChunkWriteError
from tgdl.chunked import (
    ChunkDownloadRedirect, ChunkDownloadStalled, byte_ranges, chunkable_document,
    document_suffix, download_chunked,
)
from tgdl.media_idle import MediaIdle, MediaIdleTimeout
from tgdl.media_reference import DocumentReference, REFERENCE_REFRESH_TIMEOUT
from tgdl.media_transport import (
    REQUEST_BYTES, MediaAuthorizationUnavailable, media_transport_scope,
)
from tgdl.monitor_flow import MonitorFlow, monitor_download_document
from tgdl.monitor_rpc import (
    MediaFetchTimeout, MediaTransferFailure, exhausted_request, media_file_diagnostics,
    monitor_media_requests,
)
from tgdl.cache_budget import optional_staging_reservation
from tgdl.errors import ChannelAccessError, TGDLInputError
from tgdl.disk_probe import ensure_directory, finish_file_write, ledger_step, read_disk, read_ssd, setup_disk_folder
from tgdl.download_ledger import CompletionReceipt, completion_source
from tgdl.history import DownloadHistory, PendingMedia
from tgdl.paths import data_dir
from tgdl.slots import SlotCoordinator
from tgdl.progress import (
    NATIVE_TAIL_MIN_BYTES, NativeTailObservation,
    TDLN_DOWNLOADING, TDLN_WAITING, ProgressCallback, TransferProgress,
    format_transfer_rate, format_transfer_size,
)
from tgdl.stream_writer import StreamWriter
from tgdl.temp_cleanup import (
    CACHE_DIR, PEER_DOWNLOADS_DIR, UnsafeStagingRoot, check_private_cache, enqueue_staging_reclamation,
    is_link_or_reparse_point, own_temporary, remove_staging_tree, run_staging_write, ssd_staging_scope,
    staging_root_includes_legacy, temporary_root,
)
from tgdl.windows_volume import is_registered_windows_mount, windows_volume_guid as _windows_volume_guid


PHOTO_TYPES = {"photo"}
VIDEO_TYPES = {"video", "animation"}
ALL_TYPES = PHOTO_TYPES | VIDEO_TYPES
_COPY_LOCKS: WeakValueDictionary[tuple[asyncio.AbstractEventLoop, object], asyncio.Lock] = WeakValueDictionary()
_SSD_PREVIEW_PUBLICATION_LANE = object()

IMAGE_EXTS = {".jpg", ".jpeg", ".png", ".webp", ".bmp", ".heic", ".tif", ".tiff"}
VIDEO_EXTS = {".mp4", ".mkv", ".mov", ".webm", ".avi", ".m4v", ".ts", ".flv"}
ANIM_EXTS = {".gif"}

INVITE_RE = re.compile(
    r"(?:https?://)?t\.me/(?:\+|joinchat/)([A-Za-z0-9_\-]+)",
    re.IGNORECASE,
)
USERNAME_RE = re.compile(
    r"(?:https?://)?t\.me/([A-Za-z0-9_]+)/?$",
    re.IGNORECASE,
)


def document_filename(document: object) -> str:
    for attr in getattr(document, "attributes", None) or []:
        if isinstance(attr, DocumentAttributeFilename):
            return attr.file_name or ""
    return ""


def kind_from_name_and_mime(filename: str, mime: str) -> str | None:
    mime = (mime or "").lower()
    suffix = Path(filename or "").suffix.lower()
    if mime.startswith("image/") or suffix in IMAGE_EXTS:
        if mime == "image/gif" or suffix in ANIM_EXTS:
            return "animation"
        return "photo"
    if mime.startswith("video/") or suffix in VIDEO_EXTS:
        return "video"
    if suffix in ANIM_EXTS:
        return "animation"
    return None


def kind_from_document(document: object) -> str | None:
    if document is None:
        return None
    return kind_from_name_and_mime(
        document_filename(document),
        getattr(document, "mime_type", "") or "",
    )


def classify_message(message: Message) -> str | None:
    if message.sticker:
        return None
    voice = message.voice
    audio = None if voice else message.audio
    if (voice or audio) and not message.video:
        # Telegram documents can carry both video and audio attributes.
        # With no explicit video attribute, accept ordinary audio metadata
        # only when a specific video MIME agrees with the existing classifier.
        # A filename alone must never override an audio/voice exclusion.
        if (voice or not isinstance(audio, Document)
                or not re.fullmatch(r"video/[a-z0-9][a-z0-9!#$&^_.+-]*", (audio.mime_type or "").lower())
                or any(isinstance(attr, DocumentAttributeAudio) and attr.voice
                       for attr in audio.attributes)
                or kind_from_document(audio) != "video"):
            return None

    media = message.media
    if isinstance(media, MessageMediaWebPage):
        web = getattr(media, "webpage", None)
        if web is None:
            return None
        doc_kind = kind_from_document(getattr(web, "document", None))
        if doc_kind:
            return doc_kind
        if getattr(web, "photo", None) is not None:
            return "photo"
        return None

    if isinstance(media, MessageMediaPhoto):
        return "photo"
    if message.video:
        return "video"
    if message.gif:
        return "animation"
    if isinstance(media, MessageMediaDocument) and media.document:
        return kind_from_document(media.document)
    if message.photo:
        return "photo"
    return None


def monitor_media(message: object, types: Set[str]) -> tuple[str, str] | None:
    """Return the same eligible kind and basename for scheduled and push discovery."""
    if not isinstance(message, Message) or message.date is None or preview_policy.skips(message):
        return None
    kind = classify_message(message)
    if kind is None or kind not in types:
        return None
    return kind, f"{message.date.strftime('%Y%m%d')}_{message.id}"


def download_target(message: Message):
    media = message.media
    if isinstance(media, MessageMediaWebPage):
        web = getattr(media, "webpage", None)
        if web is None:
            return message
        document = getattr(web, "document", None)
        if document is not None and kind_from_document(document) in {"video", "animation"}:
            return document
        photo = getattr(web, "photo", None)
        if photo is not None:
            return photo
        if document is not None:
            return document
    return message


def _download_media_identity(message):
    target = download_target(message)
    media = getattr(target, "media", target)
    if not isinstance(media, (Document, Photo)):
        media = getattr(media, "document", None) or getattr(media, "photo", None)
    if isinstance(media, (Document, Photo)):
        return type(media), media.id, _media_variant(target)
    return None


async def _reference_refresh_guard(message, manual_link, require_claim, realtime_begin, preview_admission):
    if manual_link:
        manual_link()
    await ledger_step(manual_link, require_claim)
    if manual_link:
        manual_link()
    if (realtime_begin is not None and callable(getattr(realtime_begin, "current", None))
            and not realtime_begin.current()):
        raise DownloadLeaseLost("Real-time subscription changed before reference refresh")
    if preview_admission is not None:
        preview_admission.check(message)


def _document_reference(client, message, document, refresh_message, guard=None) -> DocumentReference | None:
    """How to renew this exact message's document reference mid-transfer.

    The parallel paths hand Telethon a bare document, so it cannot refetch
    the message by itself as it does for an ordinary message download.
    """
    identity = _download_media_identity(message)
    original_peer = getattr(message, "peer_id", None)
    peer = original_peer
    if (known := getattr(message, "input_chat", None)) is not None:
        try:
            if utils.get_peer_id(known) == utils.get_peer_id(original_peer):
                peer = known
        except (TypeError, ValueError):
            pass
    get_messages = getattr(client, "get_messages", None)
    if identity is None or (refresh_message is None and (peer is None or not callable(get_messages))):
        return None

    async def refetch():
        # A discussion viewer can only reach its message through the post.
        updated = await (refresh_message() if refresh_message is not None
                         else get_messages(peer, ids=message.id))
        if (updated is None or updated.id != message.id or updated.peer_id != message.peer_id
                or _download_media_identity(updated) != identity):
            return None  # Deleted, or edited to other media.
        return chunkable_document(download_target(updated), 2)

    return DocumentReference(document, refetch, guard)


def _selected_photo_size(photo: Photo):
    # Use the same selector as Telethon's download_media(thumb=None). An
    # attached VideoSize takes precedence over any JPEG and is served as MP4.
    return TelegramClient._get_thumb(photo.sizes + (photo.video_sizes or []), None)


def _media_variant(target: object) -> tuple[int | None, str | None]:
    """Return exact expected bytes and suffix for the payload Telethon will request."""
    media = getattr(target, "media", target)
    document = media if isinstance(media, Document) else getattr(media, "document", None)
    if document is not None:
        size = getattr(document, "size", None)
        return (size if isinstance(size, int) and size > 0 else None, document_suffix(document))

    photo = media if isinstance(media, Photo) else getattr(media, "photo", None)
    if not isinstance(photo, Photo):
        return None, None
    try:
        selected = _selected_photo_size(photo)
        if isinstance(selected, VideoSize):
            return (selected.size if selected.size > 0 else None, ".mp4")
        if isinstance(selected, PhotoSizeProgressive):
            size = max(selected.sizes)
        elif isinstance(selected, PhotoCachedSize):
            size = len(selected.bytes)
        elif isinstance(selected, PhotoStrippedSize):
            size = len(utils.stripped_photo_to_jpg(selected.bytes))
        elif isinstance(selected, PhotoSize):
            size = selected.size
        else:
            return None, None
        return (size if size > 0 else None, ".jpg")
    except (AttributeError, IndexError, TypeError, ValueError):
        return None, None


def _regular_media_size(path: Path) -> int | None:
    """Never read linked/reparse-point files as proof of a completed transfer."""
    try:
        entry = path.lstat()
    except (FileNotFoundError, NotADirectoryError):
        return None
    if not stat.S_ISREG(entry.st_mode):
        return None
    if getattr(entry, "st_file_attributes", 0) & stat.FILE_ATTRIBUTE_REPARSE_POINT:
        return None
    return entry.st_size


def _existing_media(dest_dir: Path, base: str, suffix: str, size: int) -> Path | None:
    # Include numbered files previously published when the original name was
    # occupied, but not other extensions or files only sharing a prefix.
    exact = dest_dir / f"{base}{suffix}"
    if _regular_media_size(exact) == size:
        return exact
    pattern = re.compile(rf"{re.escape(base)}(?:_[1-9][0-9]{{0,3}})?{re.escape(suffix)}",
                         re.IGNORECASE)
    return next((path for path in dest_dir.glob(f"{glob_escape(base)}*")
                 if pattern.fullmatch(path.name) and _regular_media_size(path) == size), None)


_NO_HARDLINK = {getattr(errno, name, errno.ENOSYS)
                for name in ("EXDEV", "EPERM", "ENOSYS", "ENOTSUP", "EOPNOTSUPP")}


class _CrossVolumePublication(OSError):
    """Only a final, not-yet-committed link/rename may request a local recopy."""


def _check_cross_volume(exc: OSError) -> None:
    if exc.errno == errno.EXDEV or getattr(exc, "winerror", None) == 17:
        raise _CrossVolumePublication(*exc.args) from exc


def _publish_noclobber(source: Path, destination: Path) -> None:
    """Publish a complete adjacent file without replacing occupied paths."""
    try:
        os.link(source, destination)
    except FileExistsError:
        raise
    except (NotImplementedError, OSError) as exc:
        if isinstance(exc, OSError):
            _check_cross_volume(exc)
        if (isinstance(exc, OSError) and exc.errno not in _NO_HARDLINK
                and getattr(exc, "winerror", None) not in {1, 50, 1314}):
            raise
        if os.name != "nt":
            raise OSError("This destination does not support safe media publication "
                          "without overwriting existing files") from exc
        # Windows rename refuses to replace an existing destination.
        try:
            source.rename(destination)
        except OSError as exc:
            _check_cross_volume(exc)
            raise


def _copy_staged_media(source: Path, destination: Path, stop: threading.Event) -> None:
    """Copy one staged file; cancellation takes effect between I/O calls."""
    with source.open("rb") as reader, destination.open("xb") as writer:
        while not stop.is_set():
            data = reader.read(4 * 1024 * 1024)
            if not data or stop.is_set():
                break
            writer.write(data)


def _publish_media(source: Path, dest_dir: Path, base: str, suffix: str, *,
                   verified_size: int | None) -> tuple[Path, bool]:
    for number in range(10_000):
        stem = f"{base}_{number}" if number else base
        candidate = dest_dir / f"{stem}{suffix}"
        if verified_size is not None and _regular_media_size(candidate) == verified_size:
            return candidate, False
        try:
            _publish_noclobber(source, candidate)
        except FileExistsError:
            # Another process just occupied it; do not overwrite its output.
            continue
        return candidate, True
    raise OSError(f"Cannot find a free media filename in {dest_dir} for {base}")


def media_origin(message: Message) -> str:
    if isinstance(message.media, MessageMediaWebPage):
        return "link-preview"
    sender = getattr(message, "sender", None)
    if getattr(sender, "bot", False):
        return "bot"
    return "attachment"


def safe_name(text: str) -> str:
    cleaned = re.sub(r'[<>:"/\\|?*]', "_", text).strip()
    cleaned = re.sub(r"\s+", " ", cleaned)
    return cleaned[:80] or "channel"


def download_peer_key(entity: object, *, account_id: str = "default") -> str:
    """Use Telegram's marked ID, and scope non-channel message IDs by account."""
    try:
        peer_id = utils.get_peer_id(entity)
    except TypeError:
        # A minimal resolved entity supplied by an offline client adapter.
        peer_id = int(entity.id)
    if isinstance(entity, (Chat, ChatEmpty, ChatForbidden, PeerChat, PeerUser, User, UserEmpty)):
        return f"{safe_name(account_id)}_{peer_id}"
    return str(peer_id)


_FOLDER_INDEX = ".tgdl-channel-folders.sqlite3"
_PEER_FOLDER_NAME = re.compile(r"(.+?) - (.+)")
_RESERVED_FOLDER = re.compile(r"(?:CON|PRN|AUX|NUL|COM[1-9¹²³]|LPT[1-9¹²³])(?:\.|$)", re.I)


def _folder_label(title: str) -> str:
    label = safe_name(str(title)).rstrip(". ") or "channel"
    if (_RESERVED_FOLDER.match(label)
            or label.casefold() in {PEER_DOWNLOADS_DIR, _FOLDER_INDEX}):
        return f"_{label}"
    return label


def _legacy_label_key(label: str) -> str:
    # Older Windows releases sometimes used full-width equivalents for
    # punctuation. Ignore spacing around parentheses, not arbitrary spaces.
    label = safe_name(unicodedata.normalize("NFKC", label)).rstrip(". ").casefold()
    return re.sub(r"\s*([()])\s*", r"\1", label)


def _real_folders(root: Path) -> list[Path]:
    if not root.is_dir():
        return []
    return sorted(p for p in root.iterdir() if not is_link_or_reparse_point(p) and p.is_dir())


def _legacy_folder_owners(folder: Path) -> set[int]:
    """Read the original destination ledger, not the legacy filename."""
    history = data_dir() / "tgdl_download_history.sqlite3"
    if not history.is_file():
        return set()
    prefixes = {p.as_posix().rstrip("/") + "/" for p in (folder, folder.absolute())}
    expression = "replace(original_path, char(92), '/')"
    with closing(sqlite3.connect(history.absolute().as_uri() + "?mode=ro",
                                 uri=True, timeout=10)) as db:
        if not db.execute("SELECT 1 FROM sqlite_master WHERE name='downloaded_media'").fetchone():
            return set()
        owners = set()
        for prefix in prefixes:
            for owner, original in db.execute(
                f"SELECT peer_id, original_path FROM downloaded_media "
                f"WHERE substr({expression}, 1, ?) = ? COLLATE NOCASE",
                (len(prefix), prefix),
            ):
                relative = original.replace(chr(92), "/")[len(prefix):]
                if relative.partition("/")[0].casefold() in {"photos", "videos"}:
                    owners.add(int(owner))
        return owners


def _select_peer_folder(root: Path, key: str, label: str, owned: set[str], peer: int) -> Path:
    namespace = root / PEER_DOWNLOADS_DIR
    if is_link_or_reparse_point(namespace):
        raise OSError(f"Refusing to use linked peer download namespace: {namespace}")
    peer_folders = _real_folders(namespace)
    prefix = f"{key} - "
    keyed = [p for p in peer_folders if p.name.startswith(prefix)]
    if keyed or "_" not in key:
        # Prefer the old flat directory when the preview already associated
        # this title with this ID (including titles the channel used before).
        # Never auto-claim a title shared by several known peer IDs.
        labels = {label, *(p.name[len(prefix):] for p in keyed)}
        label_keys = {_legacy_label_key(name) for name in labels}
        ambiguous = set()
        for path in peer_folders:
            m = _PEER_FOLDER_NAME.fullmatch(path.name)
            if m and m[1] != key:
                ambiguous.add(_legacy_label_key(m[2]))
        candidates = [
            p for p in _real_folders(root)
            if p.name != PEER_DOWNLOADS_DIR and p.name.casefold() not in owned
            and _legacy_label_key(p.name) in label_keys
        ]
        verified = []
        plausible = []
        for candidate in candidates:
            owners = _legacy_folder_owners(candidate)
            if owners == {peer} and "_" not in key:
                verified.append(candidate)
            elif not owners and keyed and _legacy_label_key(candidate.name) not in ambiguous:
                plausible.append(candidate)
        if len(verified) == 1:
            return verified[0]
        if not verified and len(plausible) == 1:
            return plausible[0]
    if keyed:
        return keyed[0]
    existing_names = {p.name.casefold() for p in root.iterdir()} if root.is_dir() else set()
    if label.casefold() not in owned | existing_names:
        return root / label
    for i in range(10_000):
        name = f"{label} - {key}" + (f"_{i}" if i else "")
        if name.casefold() not in owned | existing_names:
            return root / name
    raise OSError(f"Cannot find a free download folder for {key}")


def _unsafe_download_root(root: Path) -> bool:
    # Permit a native mounted folder only at the exact configured root.
    # Channel, media, index and cache paths remain strict non-reparse paths.
    return is_link_or_reparse_point(root) and not is_registered_windows_mount(root)


def _check_download_folder(root: Path, folder: Path) -> None:
    if _unsafe_download_root(root) or (
        folder.parent != root and is_link_or_reparse_point(folder.parent)
    ) or any(is_link_or_reparse_point(path) for path in (
        folder, folder / "photos", folder / "videos", folder / "parsed",
    )):
        raise OSError(f"Refusing to use linked download folder: {folder}")


def peer_download_folder(download_dir: Path, title: str, entity: object, *,
                         account_id: str = "default", create: bool = True,
                         bound_only: bool = False) -> Path | None:
    """Persist one folder per peer under a shared download root."""
    root = Path(download_dir)
    key = download_peer_key(entity, account_id=account_id)
    label = _folder_label(title)
    peer = getattr(entity, "id", getattr(entity, "channel_id", None))
    ledger_peer = int(peer) if peer is not None else 0
    index = root / _FOLDER_INDEX
    if _unsafe_download_root(root) or is_link_or_reparse_point(index):
        raise OSError(f"Refusing to use linked download directory or index: {root}")
    if not create and not index.is_file():
        if bound_only:
            return None
        folder = _select_peer_folder(root, key, label, set(), ledger_peer)
        _check_download_folder(root, folder)
        return folder

    if create:
        root.mkdir(parents=True, exist_ok=True)
    # BEGIN IMMEDIATE serializes the first assignment even across processes.
    location = str(index) if create else index.absolute().as_uri() + "?mode=ro"
    with closing(sqlite3.connect(location, uri=not create, timeout=10)) as db, db:
        if create:
            db.execute("BEGIN IMMEDIATE")
            db.execute("""CREATE TABLE IF NOT EXISTS folders (
                peer_key TEXT PRIMARY KEY, relative_path TEXT NOT NULL UNIQUE
            )""")
        has_table = create or db.execute(
            "SELECT 1 FROM sqlite_master WHERE name='folders'"
        ).fetchone()
        bindings = dict(db.execute("SELECT peer_key, relative_path FROM folders")) if has_table else {}
        relative = bindings.get(key)
        if relative is None:
            if not create and bound_only:
                return None
            owned = {Path(path).parts[0].casefold() for path in bindings.values() if Path(path).parts}
            folder = _select_peer_folder(root, key, label, owned, ledger_peer)
        else:
            relative = Path(relative)
            parts = relative.parts
            if relative.anchor or not parts or any(
                p in (".", "..") or ":" in p or "\\" in p for p in parts
            ) or (
                len(parts) != 1 and (len(parts) != 2 or parts[0] != PEER_DOWNLOADS_DIR
                                     or not parts[1].startswith(f"{key} - "))
            ):
                raise ValueError(f"Invalid saved download directory for {key}")
            folder = root / relative
        _check_download_folder(root, folder)
        if create:
            folder.mkdir(parents=True, exist_ok=True)
            if relative is None:
                db.execute("INSERT INTO folders VALUES (?, ?)", (key, str(folder.relative_to(root))))
        return folder


def _still_bound_monitor_folder(root: Path, peer_key: str, folder: Path) -> bool:
    """Re-read one authoritative row instead of enumerating the bindings."""
    index = root / _FOLDER_INDEX
    if _unsafe_download_root(root) or is_link_or_reparse_point(index) or not index.is_file():
        return False
    try:
        with closing(sqlite3.connect(index.absolute().as_uri() + "?mode=ro", uri=True, timeout=10)) as db:
            row = db.execute(
                "SELECT relative_path FROM folders WHERE peer_key=?", (peer_key,),
            ).fetchone()
    except sqlite3.Error:
        return False  # Preserve the authoritative normal-path handling.
    if row != (str(folder.relative_to(root)),):
        return False
    _check_download_folder(root, folder)
    return folder.is_dir()


async def monitor_download_folder(root: Path, title: str, entity: object, *,
                                  account_id: str = "default", preparation=None) -> Path:
    """Reuse a binding without a writer, or register it independently of any job/lease."""
    root = Path(root)
    peer_key = download_peer_key(entity, account_id=account_id)

    def bound_folder():
        folder = peer_download_folder(root, title, entity, account_id=account_id,
                                      create=False, bound_only=True)
        return folder if folder is not None and folder.is_dir() else None

    if preparation is None:
        bound = await read_disk(bound_folder, path=root, dedupe=("bound-folder", root, peer_key))
    else:
        def checked_binding():
            if preparation.previous is not None:
                old_root, old_peer, folder = preparation.previous
                if (old_root, old_peer) == (root, peer_key) and _still_bound_monitor_folder(root, peer_key, folder):
                    return folder
            return bound_folder()

        bound = await read_disk(
            checked_binding, path=root, dedupe=("prepared-bound-folder", root, peer_key, preparation.previous),
        )
        if bound is not None and preparation.next is not None:
            preparation.next.verified = root, peer_key, bound
    if bound is not None:
        return bound

    # This touches only the folder namespace. A cancelled job must not send
    # another request or publish media when the filesystem eventually returns.
    return await setup_disk_folder(
        lambda: peer_download_folder(root, title, entity, account_id=account_id),
        root=root, key=("bind", peer_key),
    )


def _comment_folder(channel, group, leaf):
    location = channel
    for part in ("评论", str(group), leaf):
        location = location / part
        if is_link_or_reparse_point(location):
            raise TGDLInputError("评论目录包含链接或目录联接，请更换保存位置")
    return location


async def comment_download_folder(channel, group, leaf):
    return await read_disk(_comment_folder, channel, group, leaf, path=channel)


async def manual_download_folder(root, title, entity, *, account_id=None, dry_run=False):
    """Preserve CLI semantics; GUI folder lookup/registration stays off its shared loop."""
    if account_id is None:
        return peer_download_folder(root, title, entity, create=not dry_run)
    if dry_run:
        return await read_disk(lambda: peer_download_folder(root, title, entity, account_id=account_id,
                                                            create=False), path=root)
    return await monitor_download_folder(root, title, entity, account_id=account_id)


def unique_path(path: Path) -> Path:
    if not path.exists():
        return path
    stem, suffix = path.stem, path.suffix
    for i in range(1, 10_000):
        candidate = path.with_name(f"{stem}_{i}{suffix}")
        if not candidate.exists():
            return candidate
    raise RuntimeError(f"Cannot find a free filename for {path}")


def _in_private_cache(source: Path, parent: Path) -> bool:
    # mkdtemp can return an absolute path for a relative download root.
    if not source.is_absolute():
        source = source.absolute()
    if not parent.is_absolute():
        parent = parent.absolute()
    return source.parent.parent == parent / CACHE_DIR


def _volume_identity(path: Path) -> str | int | None:
    return _windows_volume_guid(path) if os.name == "nt" else path.stat().st_dev


async def same_volume(source: Path, destination_directory: Path, *, ssd_source=False) -> bool | None:
    """True for adjacent/known same; None when independent volume IDs are unknown."""
    # This private stage was created inside the Windows target's own non-reparse
    # cache. Even on SMB, try no-clobber publication before duplicating it.
    if os.name == "nt" and _in_private_cache(source, destination_directory):
        return True
    # An SSD can hang indefinitely. Never hold a target probe while querying
    # the source (or vice versa); two mounts may both be spelled C:\...
    src = await (read_ssd if ssd_source else read_disk)(_volume_identity, source)
    if src is None:
        return None
    dest = await read_disk(_volume_identity, destination_directory)
    return None if dest is None else src == dest


def _copy_lock(device: object) -> asyncio.Lock:
    # One loop serves the GUI accounts. Values live only while a copier holds
    # or waits for the lock. Unknown volumes conservatively share one lane.
    key = asyncio.get_running_loop(), device
    lock = _COPY_LOCKS.get(key)
    if lock is None:
        lock = _COPY_LOCKS[key] = asyncio.Lock()
    return lock


async def resolve_channel(client: TelegramClient, target: str):
    target = target.strip()
    invite = INVITE_RE.search(target)
    if invite:
        invite_hash = invite.group(1)
        try:
            result = await client(ImportChatInviteRequest(invite_hash))
            chats = getattr(result, "chats", None)
            if chats:
                return chats[0]
        except UserAlreadyParticipantError:
            checked = await client(CheckChatInviteRequest(invite_hash))
            chat = getattr(checked, "chat", None)
            if chat is not None:
                return chat
        except Exception:
            pass

    username_match = USERNAME_RE.search(target)
    if username_match:
        target = username_match.group(1)

    if target.startswith("@"):
        target = target[1:]

    try:
        entity = await client.get_entity(int(target) if _looks_like_id(target) else target)
    except (ChannelPrivateError, UsernameNotOccupiedError, ValueError) as exc:
        raise ChannelAccessError(
            f"Cannot access '{target}'. Join the private channel with this account first, "
            "then pass the numeric id from `python -m tgdl list`."
        ) from exc
    if isinstance(entity, (User, UserEmpty, PeerUser)):
        raise ChannelAccessError("Choose a Telegram group or channel, not a user account.")
    return entity


def _looks_like_id(value: str) -> bool:
    return value.lstrip("-").isdigit()


MEDIA_RECHECK_SECONDS = 15.0


async def recheck_missing_media(client, entity, message_id: int, *, log=print) -> bool:
    """Only an empty Telegram reply is evidence that this account cannot read it."""
    try:
        message = await asyncio.wait_for(
            client.get_messages(entity, ids=message_id), timeout=MEDIA_RECHECK_SECONDS,
        )
    except (FloodWaitError, FloodPremiumWaitError):
        raise
    except Exception as exc:
        log(f"[取文件超时] {message_id}｜复查未完成（{type(exc).__name__}），不判为消息不可读取")
        return False
    return getattr(message, "date", None) is None


def _is_media_server_wait(exc) -> bool:
    if getattr(exc, "tgdl_confirmed_tdln_wait", False):
        return True
    request = exc.request
    # Telethon can wrap an upload request, e.g. InvokeWithoutUpdatesQuery.
    # Its internal GetMessages/GetUsers for reference or login recovery are
    # still metadata, even if an earlier request in this lease sent bytes.
    for _ in range(4):
        if isinstance(request, (GetFileRequest, GetCdnFileRequest, GetWebFileRequest,
                                GetFileHashesRequest, GetCdnFileHashesRequest, ReuploadCdnFileRequest)):
            return True
        request = getattr(request, "query", None)
        if request is None:
            break
    return False


class DownloadStats:
    @property
    def media_retry_reason(self) -> str | None:
        if self.media_timeout:
            return "下载超时"
        return "媒体传输失败" if self.media_failure else None

    def __init__(self) -> None:
        self.saved = 0
        self.skipped = 0
        self.failed = 0
        self.media_timeout = False
        self.media_failure = False
        self.backend_setup_error = False
        self.attempt_bytes = 0
        self.media_server_wait = False
        self.media_variant_key: str | None = None
        self.more_pending = False
        self.matched = 0
        self.first_message_id = 0
        self.last_message_id = 0
        self.scan_upper = 0
        self.scan_completed = 0
        self.scan_paused = False
        self.queued = 0
        self.scanned_messages = 0

    def observe_transfer_bytes(self, written: int) -> None:
        # No lifecycle status (including synthesized 100%) is transfer evidence.
        self.attempt_bytes = max(self.attempt_bytes, int(written))


class DownloadLeaseLost(RuntimeError):
    """A monitor transfer no longer owns the attempt that started it."""


class UnsupportedSharedMonitorPeer(ValueError):
    """The shared ledger requires a message counter common to all accounts."""


def history_peer_id(entity) -> int:
    """Separate Telegram Chat IDs from Channel IDs without rewriting old channels."""
    raw_id = int(entity.id)
    return -raw_id if isinstance(entity, (Chat, ChatEmpty, ChatForbidden)) else raw_id


@asynccontextmanager
async def manual_history_scope(factory, *, offload):
    """A GUI session must neither block its shared loop nor leak a late SQLite open."""
    history = None

    def remember(value):
        nonlocal history
        history = value

    try:
        if factory is not None:
            if offload:
                await finish_file_write(factory, on_result=remember)
            else:
                history = factory()
        yield history
    finally:
        if history is not None:
            if offload:
                await finish_file_write(history.close, must_run=True)
            else:
                history.close()


def manual_history_peer(entity, account_id: str) -> int | None:
    """Basic-group message numbers are local to the logged-in account."""
    if isinstance(entity, (Chat, ChatEmpty, ChatForbidden, PeerChat)) and account_id != "default":
        # Secondary basic groups are not monitored. Use their account-bound
        # folder's file checks; never consult/write the original account's ledger.
        return None
    if isinstance(entity, PeerChat):
        return -entity.chat_id
    if isinstance(entity, PeerChannel):
        return entity.channel_id
    return history_peer_id(entity)


def require_shared_monitor_peer(entity):
    # Only channel entities (broadcast channels and supergroups) have stable
    # message IDs across accounts. Basic groups have account-local message IDs.
    if not isinstance(entity, Channel):
        raise UnsupportedSharedMonitorPeer(
            "额外账号仅支持监控频道或超级群；普通群请用原账号监控"
        )


async def scan_monitor_slice(
    client: TelegramClient, *,
    target: str,
    types: set[str],
    monitor_direction: str = "newest",
    slice_size: int = 20,
    match_limit: int = 20,
    account_id: str = "default",
    stop_event: threading.Event | None = None,
    should_pause: Callable[[], bool] | None = None,
    on_channel_resolved: Callable[[str, int], None] | None = None,
) -> DownloadStats:
    """Scan only a small Telegram message slice, without downloading files.

    SQLite commits the queued media and the scan cursor together, so a crash
    cannot skip discovered media. The 20-message slice yields to other
    monitored channels even when this channel has a 500-media batch quota.
    """
    if monitor_direction not in ("newest", "oldest"):
        raise ValueError("Invalid monitor direction")
    if slice_size < 1 or match_limit < 1:
        raise ValueError("Monitor slice and match limits must be positive")
    def interrupted() -> bool:
        return ((stop_event is not None and stop_event.is_set())
                or (should_pause is not None and should_pause()))

    def paused() -> DownloadStats:
        # Do not advance the cursor or charge the batch for uncommitted work.
        stats = DownloadStats()
        stats.more_pending = True
        stats.scan_paused = True
        return stats

    if interrupted():
        return paused()
    entity = await resolve_channel(client, target)
    if interrupted():
        return paused()
    if account_id != "default":
        require_shared_monitor_peer(entity)
    title = str(getattr(entity, "title", None) or getattr(entity, "username", None) or entity.id)
    peer_id = history_peer_id(entity)
    if on_channel_resolved is not None:
        on_channel_resolved(title, peer_id)
    stats = DownloadStats()
    history = DownloadHistory()
    try:
        completed, upper, cursor, saved_direction = history.scan_state(peer_id, account_id=account_id)
        media_types = ",".join(sorted(types))
        previous_types = history.scan_media_types(peer_id, account_id=account_id)
        if previous_types not in ("", media_types) or (previous_types == "" and completed):
            completed, upper, cursor = 0, 0, 0
        elif upper and saved_direction != monitor_direction:
            cursor = 0

        starting_cycle = not upper
        if starting_cycle:
            async for latest in client.iter_messages(entity, limit=1):
                upper = int(latest.id)
                break
            if interrupted():
                return paused()
            # Old failures from the pre-queue monitor also remain retryable.
            failures = [
                PendingMedia(peer_id, mid, target, title, "", "")
                for mid in history.failures(peer_id, limit=20)
            ]
            stats.queued += history.enqueue_media(failures)
            if upper <= completed:
                stats.scan_completed = completed
                return stats
            history.save_scan_state(peer_id, completed, upper, 0, monitor_direction, media_types,
                                    account_id=account_id)

        stats.scan_upper = upper
        stats.scan_completed = completed
        if monitor_direction == "oldest":
            iterator = client.iter_messages(
                entity, reverse=True, min_id=cursor or completed,
                max_id=upper + 1, limit=slice_size,
            )
        else:
            iterator = client.iter_messages(
                entity, min_id=completed,
                max_id=cursor or (upper + 1), limit=slice_size,
            )

        discovered: list[PendingMedia] = []
        last_seen = 0
        quota_reached = False
        async for message in iterator:
            if interrupted():
                return paused()
            stats.scanned_messages += 1
            last_seen = int(message.id)
            if not stats.first_message_id:
                stats.first_message_id = last_seen
            stats.last_message_id = last_seen
            media = monitor_media(message, types)
            if media is None:
                continue
            kind, base = media
            stats.matched += 1
            if history.contains(peer_id, message.id):
                stats.skipped += 1
            else:
                discovered.append(PendingMedia(
                    peer_id, int(message.id), target, title, kind, base,
                ))
            if stats.matched >= match_limit:
                quota_reached = True
                break

        if interrupted():
            return paused()
        completed_window = not quota_reached and stats.scanned_messages < slice_size
        stats.queued += history.commit_scan_batch(
            peer_id, discovered,
            completed=upper if completed_window else completed,
            upper=0 if completed_window else upper,
            cursor=0 if completed_window else (last_seen or cursor),
            direction=monitor_direction, media_types=media_types, account_id=account_id,
        )
        stats.more_pending = not completed_window
        if completed_window:
            stats.scan_completed = upper
        return stats
    finally:
        history.close()


async def download_channel(
    client: TelegramClient,
    *,
    target: str,
    download_dir: Path,
    types: set[str],
    limit: int | None,
    since: datetime | None,
    until: datetime | None,
    skip_existing: bool = True,
    dry_run: bool = False,
    concurrency: int = 3,
    retries: int = 2,
    chunk_concurrency: int = 1,
    on_saved: Callable[[str], None] | None = None,
    monitor_direction: str | None = None,
    monitor_batch_size: int = 100,
    stop_event: threading.Event | None = None,
    on_channel_resolved: Callable[[str, int], None] | None = None,
    temp_download_dir: Path | None = None,
    on_progress: ProgressCallback | None = None,
    gui_slots: SlotCoordinator | None = None,
    account_id: str = "default",
) -> DownloadStats:
    entity = await resolve_channel(client, target)
    title = getattr(entity, "title", None) or getattr(entity, "username", None) or str(entity.id)
    if on_channel_resolved is not None:
        on_channel_resolved(str(title), history_peer_id(entity))
    def saved_with_source(detail: str) -> None:
        labeled = f"[{title}] {detail}"
        if on_saved is not None:
            on_saved(labeled)
        else:
            print(labeled)
    folder = await manual_download_folder(download_dir, title, entity, dry_run=dry_run,
                                          account_id=account_id if gui_slots is not None else None)
    photos_dir = folder / "photos"
    videos_dir = folder / "videos"
    if gui_slots is not None and not dry_run:
        await ensure_directory(photos_dir)
        await ensure_directory(videos_dir)
    elif not dry_run:
        photos_dir.mkdir(parents=True, exist_ok=True)
        videos_dir.mkdir(parents=True, exist_ok=True)

    print(f"Channel: {title}")
    if dry_run:
        print("Mode:    list only (no download)")
    else:
        print(f"Save to: {folder}")
    print(f"Types:   {', '.join(sorted(types))}")

    stats = DownloadStats()
    scanned = 0
    monitored = monitor_direction in ("newest", "oldest") and not dry_run
    if monitored and monitor_batch_size < 1:
        raise ValueError("monitor_batch_size must be positive")
    peer_id = manual_history_peer(entity, account_id) if gui_slots is not None else history_peer_id(entity)
    factory = DownloadHistory if not dry_run and peer_id is not None else None
    scan_upper = 0
    scan_completed = 0
    scan_cursor = 0
    interrupted = False
    last_seen = 0
    reached_batch_limit = False
    batch_ids: list[int] = []

    offload = gui_slots is not None
    media_types = ",".join(sorted(types))

    async def prepare_scan(history):
        nonlocal scan_upper, scan_cursor, scan_completed, interrupted
        scan_completed, scan_upper, scan_cursor, saved_direction = await ledger_step(offload, history.scan_state, peer_id)
        old_types = await ledger_step(offload, history.scan_media_types, peer_id)
        if old_types not in ("", media_types):
            # Newly enabled media types require a safe one-time full re-scan.
            scan_completed, scan_upper, scan_cursor = 0, 0, 0
        elif not old_types and scan_completed:
            # Unknown legacy scan filter: replay history rather than skip media.
            scan_completed, scan_upper, scan_cursor = 0, 0, 0
        starting_cycle = not scan_upper
        if scan_upper and saved_direction != monitor_direction:
            # A different direction needs to replay the pending window safely.
            scan_cursor = 0
        if not scan_upper:
            async for latest in client.iter_messages(entity, limit=1):
                scan_upper = int(latest.id)
                break
            if scan_upper <= scan_completed:
                scan_upper = 0
            else:
                await ledger_step(offload, history.save_scan_state, peer_id, scan_completed, scan_upper, 0, monitor_direction, media_types)
        stats.scan_upper = scan_upper
        stats.scan_completed = scan_completed
        print(
            f"[监控] {title}: 方向={'旧→新' if monitor_direction == 'oldest' else '新→旧'}"
            f"，已完成检查点={scan_completed}，区间上限={scan_upper}"
        )

        # Retry failures once per scan window, including when nothing new
        # arrived; do not retry the same failures on every 100-item batch.
        for failed_id in await ledger_step(offload, history.failures, peer_id, limit=20) if starting_cycle else []:
            if stop_event is not None and stop_event.is_set():
                interrupted = True
                break
            try:
                failed_message = await client.get_messages(entity, ids=failed_id)
                if not isinstance(failed_message, Message) or failed_message.date is None:
                    await ledger_step(offload, history.clear_failure, peer_id, failed_id)
                    continue
                failed_kind = (None if gui_slots is not None and preview_policy.skips(failed_message)
                               else classify_message(failed_message))
                if failed_kind not in types:
                    await ledger_step(offload, history.clear_failure, peer_id, failed_id)
                    continue
                failed_dir = photos_dir if failed_kind == "photo" else videos_dir
                failed_base = f"{failed_message.date.strftime('%Y%m%d')}_{failed_id}"
                await _download_with_retry(
                    client, failed_message, failed_dir, failed_base, stats,
                    skip_existing=True, retries=retries, chunk_concurrency=chunk_concurrency,
                    history=history, peer_id=peer_id, on_saved=saved_with_source,
                    temp_download_dir=temp_download_dir,
                    on_progress=on_progress,
                )
            except Exception as exc:
                print(f"[监控] 重试消息 {failed_id} 失败：{exc}")
        if not scan_upper and not interrupted:
            print(f"[监控] {title}: 没有新增消息")
        return not interrupted and bool(scan_upper)

    async def jobs():
        nonlocal scanned, interrupted, last_seen, reached_batch_limit
        if monitored:
            if monitor_direction == "oldest":
                iterator = client.iter_messages(
                    entity, reverse=True,
                    min_id=scan_cursor or scan_completed, max_id=scan_upper + 1,
                )
            else:
                iterator = client.iter_messages(
                    entity, min_id=scan_completed,
                    max_id=scan_cursor or (scan_upper + 1),
                )
        else:
            iterator = client.iter_messages(entity, offset_date=until)
        async for message in iterator:
            if stop_event is not None and stop_event.is_set():
                interrupted = True
                break
            if monitored and scanned >= monitor_batch_size:
                reached_batch_limit = True
                break
            if limit is not None and scanned >= limit:
                break
            if not isinstance(message, Message) or message.date is None:
                continue
            last_seen = int(message.id)
            if not stats.first_message_id:
                stats.first_message_id = last_seen
            stats.last_message_id = last_seen
            msg_date = message.date if message.date.tzinfo else message.date.replace(tzinfo=timezone.utc)
            if since is not None and msg_date < since:
                break
            if gui_slots is not None and preview_policy.skips(message):
                stats.skipped += 1
                continue
            kind = classify_message(message)
            if kind is None or kind not in types:
                continue
            scanned += 1
            stats.matched += 1
            if monitored:
                batch_ids.append(int(message.id))
            base = f"{msg_date.strftime('%Y%m%d')}_{message.id}"
            if dry_run:
                origin = media_origin(message)
                sender = getattr(message, "sender", None)
                sender_name = getattr(sender, "username", None) or getattr(sender, "first_name", None) or "-"
                preview = (message.raw_text or "").replace("\n", " ")[:60]
                print(f"{base}  {kind:<10}  {origin:<13}  @{sender_name}  {preview}")
                stats.saved += 1
                continue
            dest_dir = photos_dir if kind == "photo" else videos_dir
            yield message, dest_dir, base

    async with manual_history_scope(factory, offload=offload) as history:
        if monitored and history is not None and not await prepare_scan(history):
            return stats
        try:
            await download_many(
                client, jobs(), stats=stats, concurrency=concurrency,
                retries=retries, skip_existing=skip_existing,
                chunk_concurrency=chunk_concurrency,
                history=history, peer_id=peer_id,
                on_saved=saved_with_source,
                stop_event=stop_event,
                temp_download_dir=temp_download_dir,
                on_progress=on_progress, gui_slots=gui_slots, account_id=account_id,
                **({"completion_context": completion_source(
                        account_id, "scheduled" if monitored else "manual", peer_id, title)}
                   if gui_slots is not None and peer_id is not None and history is not None else {}),
            )
            if monitored and history is not None:
                # A failed download is durably queued before committing cursor.
                for message_id in batch_ids:
                    if not await ledger_step(offload, history.contains, peer_id, message_id):
                        await ledger_step(offload, history.mark_failure, peer_id, message_id)
                if last_seen and not interrupted:
                    scan_cursor = last_seen
                if not interrupted and not reached_batch_limit:
                    await ledger_step(offload, history.save_scan_state, peer_id, scan_upper, 0, 0, monitor_direction, media_types)
                    print(
                        f"[监控] {title}: 本轮区间扫描完成，检查点={scan_upper}，"
                        f"本批消息ID={stats.first_message_id or '-'}→{stats.last_message_id or '-'}"
                    )
                elif last_seen and not interrupted:
                    await ledger_step(offload, history.save_scan_state, peer_id, scan_completed, scan_upper, scan_cursor, monitor_direction, media_types)
                    stats.more_pending = True
                    print(
                        f"[监控] {title}: 批次完成，消息ID={stats.first_message_id}→{stats.last_message_id}，"
                        f"游标={scan_cursor}，匹配媒体={scanned}，等待下一批"
                    )
        except FloodWaitError as exc:
            print(f"\nRate limited. Wait {exc.seconds}s then retry this channel.")
            raise

    print(
        f"\nDone. saved={stats.saved} skipped={stats.skipped} failed={stats.failed} matched={scanned}"
    )
    return stats


@asynccontextmanager
async def _owned_staging(parent: Path, prefix: str, *, defer_delete: Callable[[], bool] | None = None,
                         cache_lease=None):
    """Keep mkdir, marker locking and cleanup off the shared download loop."""
    # This shared root owns no payload or marker; stop waiting immediately
    # if canceled even if the drive hasn't returned from root setup.
    ssd_stage = cache_lease is not None
    root = await setup_disk_folder(
        cache_lease.prepare_cache if ssd_stage else lambda: temporary_root(parent, create=True),
        root=parent, key=("ssd-cache-root", cache_lease.identity) if ssd_stage else "cache-root",
        ssd=ssd_stage,
    )
    stack = ExitStack()
    started = False
    path = None

    def enter():
        nonlocal started, path
        if ssd_stage:
            # The staging writer may have waited after the setup check.
            staging_root_includes_legacy(cache_lease.root)
            check_private_cache(root)
        started = True
        if defer_delete is None:
            path = Path(stack.enter_context(tempfile.TemporaryDirectory(prefix=prefix, dir=root)))
        else:
            # No implicit destructor can synchronously delete a deferred stage
            # if the reclaim queue is full or the event loop is shutting down.
            path = Path(tempfile.mkdtemp(prefix=prefix, dir=root))
        owner = own_temporary(path, reclaimable=True) if defer_delete is not None else own_temporary(path)
        stack.enter_context(owner)
        return path

    def close():
        if defer_delete is not None and path is not None and defer_delete():
            # Do not release the slot until the ownership handle really closes.
            stack.close()
            # If the bounded reclaimer is full, the verified marker stays for
            # normal cache cleanup without doing any more I/O in this worker.
            enqueue_staging_reclamation(path)
        else:
            try:
                stack.close()
            finally:
                if defer_delete is not None and path is not None:
                    remove_staging_tree(path)

    try:
        owned = await run_staging_write(enter, path=root, ssd_stage=ssd_stage)
        with ssd_staging_scope(owned) if ssd_stage else nullcontext():
            yield owned
    finally:
        # An unstarted setup can be dropped. If it started, it has drained
        # and every resource registered by it must now be closed.
        if started:
            try:
                await run_staging_write(close, path=root, must_run=True, ssd_stage=ssd_stage)
            except OSError as exc:
                # A locked temporary file is a cleanup issue, not a reason
                # to retry a completed download or mask its primary error.
                print(f"[缓存清理] 暂存目录清理失败：{exc}")


async def _publish_on_destination(source, folder, size, suffix, publish, *, require_current,
                                  committed, fresh_root=None, ssd_source=False, manual_link=False,
                                  on_ssd_handoff: Callable[[Callable[[], None]], bool] | None = None,
                                  on_ssd_save_started: Callable[[], None] | None = None):
    """Publish once from local bytes, staging on the actual destination if needed."""
    await ledger_step(manual_link, require_current)
    same = await same_volume(source, folder, ssd_source=ssd_source)
    cross_volume = same is False
    # Fresh pushes allocate in the controlled global cache before the channel
    # binding is known. On SMB there may be no volume ID even on the same
    # share. Try an atomic publish only for this verified root/child pair.
    # DFS or a stale mount can still reject it; independent SSDs never opt in.
    root = Path(fresh_root).absolute() if fresh_root is not None else None
    if same is True or (same is None and root is not None and _in_private_cache(source, root)
                        and folder.absolute().is_relative_to(root)):
        await ledger_step(manual_link, require_current)
        try:
            return await publish(source)
        except _CrossVolumePublication:
            # A mount can change after our probe; the OS is authoritative.
            # Only the atomic publication operation raises this exception.
            if committed():
                raise
            cross_volume = True
    await ledger_step(manual_link, require_current)
    gate = (_copy_lock(_SSD_PREVIEW_PUBLICATION_LANE)
            if cross_volume and ssd_source and on_ssd_handoff is not None else None)
    if gate is not None:
        # The next staged file still holds its network slot while queued here.
        await gate.acquire()
    handed_off = gate_released = False

    def release_own_gate():
        # Both the local exception path and the owning worker may request
        # release. An old request must never release a successor's turn.
        nonlocal gate_released
        if gate is not None and not gate_released:
            gate_released = True
            gate.release()

    try:
        # This second stage has no source SSD reservation. Only reclaim it in
        # the background after a confirmed commit and after closing its owner.
        async with _owned_staging(folder, "tgdl-publish-", defer_delete=committed) as staging:
            partial = staging / f"data{suffix}"
            # A Windows serial can collide (e.g. with a cloned volume); use
            # the same actual volume identity as the publication decision.
            device = (await read_disk(_volume_identity, folder)) or None
            async with _copy_lock(device):
                await ledger_step(manual_link, require_current)
                if gate is not None:
                    loop = asyncio.get_running_loop()
                    # The account worker releases this turn together with the
                    # publication fence, after source cleanup and SQLite finalization.
                    handed_off = bool(on_ssd_handoff(lambda: loop.call_soon_threadsafe(release_own_gate)))
                    if handed_off and on_ssd_save_started is not None:
                        on_ssd_save_started()
                for copy_attempt in range(2 if handed_off else 1):
                    await ledger_step(manual_link, require_current)
                    try:
                        stop = threading.Event()
                        await finish_file_write(_copy_staged_media, source, partial, stop, on_cancel=stop.set)
                        if handed_off and await read_disk(_regular_media_size, partial) != size:
                            raise IOError("Staged media copy size mismatch")
                        break
                    except OSError:
                        if not handed_off or copy_attempt:
                            raise
                        # Retry only the uncommitted copy, never refetch bytes
                        # or replay a link/ledger transaction without a permit.
                        await run_staging_write(partial.unlink, path=partial, missing_ok=True)
            if not handed_off and await read_disk(_regular_media_size, partial) != size:
                raise IOError("Staged media copy size mismatch")
            await ledger_step(manual_link, require_current)
            return await publish(partial)
    finally:
        if not handed_off:
            release_own_gate()


def _diagnostic_file_key(peer_id: int | None, message: Message) -> tuple[int, int] | None:
    # Use the physical ledger ID (including discussion groups), not a display
    # channel or a forwarded origin. Never label a private user as a channel.
    mid = message.id
    if type(peer_id) is not int or not peer_id or type(mid) is not int or mid <= 0:
        return None
    peer = getattr(message, "peer_id", None)
    if isinstance(peer, PeerChannel) and peer_id > 0 and peer.channel_id == peer_id:
        return peer_id, mid
    if isinstance(peer, PeerChat) and peer_id < 0 and peer.chat_id == -peer_id:
        return peer_id, mid
    return None


async def _download_one(
    client: TelegramClient,
    message: Message,
    dest_dir: Path,
    base: str,
    *,
    skip_existing: bool,
    stats: DownloadStats,
    chunk_concurrency: int = 1,
    history: DownloadHistory | None = None,
    peer_id: int | None = None,
    on_saved: Callable[[str], None] | None = None,
    temp_download_dir: Path | None = None,
    on_progress: ProgressCallback | None = None,
    on_preflight_skip: Callable[[], None] | None = None,
    monitor_flow: MonitorFlow | None = None,
    account_id: str | None = None,
    claim_token: str | None = None,
    on_claim_committed: Callable[[], None] | None = None,
    realtime_publish: Callable | None = None,
    realtime_account: str | None = None,
    realtime_begin: Callable[[], bool] | None = None,
    realtime_ticket=None,
    scheduled_tdln_settings=None,
    tdln_batches=None,
    thread_reference: bool = False,
    refresh_message: Callable | None = None,
    preview_admission: preview_policy.Admission | None = None,
    manual_link: Callable | None = None,
    claim_finalize: asyncio.Lock | None = None,
    manual_admission: Callable | None = None,
    on_ssd_handoff: Callable[[Callable[[], None]], bool] | None = None,
    completion_context=None,
) -> Path | None:
    if preview_admission is not None:
        preview_admission.check(message)
    has_claim = account_id is not None or claim_token is not None
    if has_claim and (history is None or peer_id is None or not account_id or not claim_token):
        raise ValueError("Monitor downloads require history, peer, account and claim token")

    def require_claim() -> None:
        if has_claim:
            assert history is not None and peer_id is not None and account_id and claim_token
            if not history.owns_claim(account_id, peer_id, message.id, token=claim_token):
                raise DownloadLeaseLost(f"Monitor lease no longer owns message {message.id}")

    async def record_claimed(
        publish: Callable[[], tuple[Path, bool] | None], *,
        existing: tuple[Path, int] | None = None,
    ) -> tuple[Path, bool] | None:
        from tgdl.realtime_runtime import publication_is_active

        assert history is not None and peer_id is not None and account_id and claim_token
        while True:
            intent = await ledger_step(manual_link, history.publication_intent, peer_id, message.id)
            if intent is not None and await publication_is_active(history, intent):
                return None
            recovered = (await read_disk(history._verify_local_intent, intent, path=intent[1],
                                           dedupe=("intent", intent))
                         if intent is not None else None)
            if (existing is not None and recovered is None
                    and await read_disk(_regular_media_size, existing[0]) != existing[1]):
                return None
            async with claim_finalize or nullcontext():
                matched, result = await ledger_step(manual_link, history.finish_claimed_publication,
                    peer_id, message.id, account_id, claim_token, dest_dir.name, publish,
                    intent=intent, recovered=recovered, inactive_intent=intent,
                )
                if matched:
                    if result is not None and on_claim_committed is not None:
                        on_claim_committed()
                    return result

    transfer_started = False

    def admit_lease() -> None:
        nonlocal transfer_started
        if transfer_started:
            return
        retained = getattr(realtime_begin, "used_retained", False)
        if realtime_begin is not None and not (realtime_begin.current() if retained else realtime_begin()):
            raise DownloadLeaseLost("Real-time subscription changed before the first media request")
        if has_claim:
            assert history is not None and peer_id is not None and account_id and claim_token
            guard = {"current": realtime_begin.current} if retained else {}
            if not history.begin_media_transfer(account_id, peer_id, message.id, token=claim_token, **guard):
                raise DownloadLeaseLost(f"Monitor lease cannot start media transfer for {message.id}")
        if retained and not realtime_begin():
            raise DownloadLeaseLost("Retained push changed while admitting the media lease")
        transfer_started = True

    def begin_transport() -> None:
        # Manual jobs acquire their lease off-loop before disk preparation.
        # Only the first media dispatch, not preparing an empty file, starts
        # the transfer for purposes of a live preference change.
        if preview_admission is not None:
            preview_admission.check(message)
        admit_lease()
        # Acquiring a monitored lease can wait for a SQLite writer. The UI
        # is another thread, so check again after that wait, at RPC admission.
        if preview_admission is not None:
            preview_admission.begin(message)

    def begin_manual_chunk() -> None:
        manual_link()
        begin_transport()

    def preflight_skip():
        stats.skipped += 1
        if on_preflight_skip is not None:
            on_preflight_skip()

    await ledger_step(manual_link, require_claim)
    if skip_existing and history is not None and peer_id is not None:
        if await ledger_step(manual_link, history.contains, peer_id, message.id):
            preflight_skip()
            return None
    target = download_target(message)
    tdln = None
    if has_claim and scheduled_tdln_settings is not None and realtime_publish is None:
        from tgdl.tdln_backend import select_tdln_media

        tdln = select_tdln_media(scheduled_tdln_settings, message, peer_id, account_id,
                                 dest_dir, monitor_flow)
    expected_size, expected_suffix = ((tdln.size, tdln.suffix) if tdln is not None else _media_variant(target))
    track_deferral = has_claim and monitor_flow is not None and not manual_link
    if track_deferral and (identity := _download_media_identity(message)) is not None:
        media_class, media_id, variant = identity
        stats.media_variant_key = repr((media_class.__name__, media_id, variant))


    async def adopt_existing(path: Path, size: int) -> tuple[Path, bool] | None:
        result = await record_claimed(lambda: (path, False), existing=(path, size))
        if result is None:
            await ledger_step(manual_link, require_claim)
        return result

    if skip_existing and expected_size is not None and expected_suffix is not None:
        existing = await read_disk(_existing_media, dest_dir, base, expected_suffix, expected_size)
        if existing is not None:
            if getattr(realtime_begin, "used_retained", False):
                from tgdl.realtime_runtime import RealtimeLookupInvalidated

                # A historical hint is not enough to adopt a local file.
                # The next normal read may still reuse it as usual.
                raise RealtimeLookupInvalidated
            if has_claim:
                # Recheck before the short SQLite commit, never under its lock.
                if await adopt_existing(existing, expected_size) is not None:
                    preflight_skip()
                    return None
                # Candidate changed; keep the claim and download instead.
            else:
                if history is not None and peer_id is not None:
                    history.mark_saved(peer_id, message.id, dest_dir.name, existing)
                preflight_skip()
                return None
    if realtime_publish is None:
        await ensure_directory(dest_dir)
    # Fresh push supplies configured root/kind here, before binding a channel.
    elif await read_disk(_unsafe_download_root, dest_dir.parent):
        raise OSError(f"Refusing to stage in a linked download directory: {dest_dir.parent}")
    started = time.monotonic()
    flood_snapshot = getattr(client, "flood_snapshot", None)
    flood_before = flood_snapshot() if callable(flood_snapshot) else None
    rpc_snapshot = getattr(client, "rpc_snapshot", None)
    rpc_before = rpc_snapshot() if callable(rpc_snapshot) else None
    mode = "普通下载"
    engine = "native_direct"
    chunk_timings: dict[str, float] = {}
    native_engine = (isinstance(client, DiagnosticTelegramClient) and tdln is None
                     and not ({"iter_download", "download_media"} & vars(client).keys()))
    ranges_cap = client._tgdl_transport.native_capacity() if native_engine else chunk_concurrency
    document = chunkable_document(
        target, max(2, ranges_cap) if monitor_flow is not None else ranges_cap
    )
    use_chunks = tdln is None and document is not None and callable(getattr(client, "iter_download", None))
    # A push whose reference is already dead belongs to the durable queue,
    # which may deduplicate it or find the message deleted.
    async def reference_guard():
        await _reference_refresh_guard(message, manual_link, require_claim, realtime_begin, preview_admission)

    reference = (_document_reference(client, message, document, refresh_message, reference_guard)
                 if use_chunks and realtime_publish is None else None)
    transfer = TransferProgress(
        f"{peer_id or 0}:{message.id}:{base}",
        f"{dest_dir.parent.name} / {base}",
        on_progress,
    )
    transfer.emit("等待缓存" if use_chunks and temp_download_dir is not None else "准备下载",
                  total=expected_size, force=True)
    ssd_parent = (Path(temp_download_dir).expanduser()
                  if use_chunks and temp_download_dir is not None else None)
    cache_parent = (ssd_parent if ssd_parent is not None else
                    dest_dir.parent if realtime_publish is not None else dest_dir)
    prefix = "tgdl-"
    if realtime_account is not None:
        from hashlib import sha256
        prefix += "live-" + sha256(realtime_account.encode()).hexdigest()[:12] + "-"
    completed = False

    def committed() -> bool:
        return completed

    # Only the source directory is charged to the optional SSD reservation.
    # When it is reserved, finish removing it before releasing those bytes.
    defer_source_delete = (
        committed if ssd_parent is None and (has_claim or realtime_publish is not None) else None
    )
    # Per-task directories keep failed/cancelled partial files isolated.
    async with optional_staging_reservation(
        ssd_parent,
        int(document.size) if use_chunks else 0,
        **({"wait": False} if manual_admission else {}),
    ) as cache_lease, (manual_admission(cache_lease) if manual_admission else nullcontext()) as restart:
        # Opt-in background manual transfers take a lane only after the cache
        # probe. Re-run admission for every new physical attempt, not each chunk.
        transfer.emit("准备文件")
        if tdln is not None and tdln_batches is not None:
            tdln = await tdln_batches.select(tdln)
        stage = (tdln.staging(committed) if tdln is not None else
                 _owned_staging(cache_parent, prefix, defer_delete=defer_source_delete,
                                cache_lease=cache_lease))
        async with stage as temporary:
            await ledger_step(manual_link, require_claim)
            if cache_lease is not None:
                cache_lease.track(Path(temporary))
            media_started = time.monotonic()
            governor = monitor_flow.limiter.auto_throttle if monitor_flow is not None else None
            if manual_link:
                await ledger_step(True, admit_lease)
            tdln_resumed = None
            # The native engine owns technical request permits only. Pass
            # the existing outer admission check as an opaque callback so
            # a queued request cannot outlive a user/lease invalidation.
            # Snapshot logical ranges at actual transfer start, after all
            # staging/admission awaits. The live raw gate can still shrink.
            if native_engine:
                ranges_cap = client._tgdl_transport.native_capacity()
            if native_engine and type(expected_size) is int and expected_size >= NATIVE_TAIL_MIN_BYTES:
                transfer.native_tail = NativeTailObservation(expected_size)
            native_scope = (
                media_transport_scope(
                    client, before_send=begin_manual_chunk if manual_link else begin_transport,
                    pause=monitor_flow.pause if monitor_flow is not None else None,
                    logical_cap=ranges_cap,
                    cap=lambda: min(client._tgdl_transport.request_capacity(),
                                    governor.effective_chunks if governor is not None and governor.enabled else math.inf),
                    rate=lambda: monitor_flow.limiter.bytes_per_second if monitor_flow is not None else 0,
                    # A full file may have up to one not-yet-committed
                    # block per logical lane. Subtract the entire bounded
                    # window as a conservative known-not-yet-requested size.
                    remaining=lambda: max(0, transfer.total - transfer.done
                                          - client._tgdl_transport.request_capacity() * REQUEST_BYTES),
                    summary=True,
                    native_tail=transfer.native_tail,
                    diagnostic_label=(f"｜频道ID={peer_id} 消息ID={message.id}" if peer_id is not None else ""),
                ) if native_engine else nullcontext()
            )
            with (
                realtime_ticket.transport() if realtime_ticket is not None else nullcontext(),
                media_file_diagnostics(client, _diagnostic_file_key(peer_id, message)),
                native_scope,
                (monitor_media_requests(client, governor) if monitor_flow is not None else nullcontext()),
                tqdm(unit="B", unit_scale=True, desc=base, leave=False) as bar,
            ):
                def progress(current: int, total: int) -> None:
                    if track_deferral:
                        stats.observe_transfer_bytes(current)
                    bar.total = total or bar.total
                    bar.n = current
                    bar.refresh()
                    transfer.emit("下载中", done=current, total=total)

                last_monitored_bytes: int | None = None
                idle = MediaIdle(client) if monitor_flow is not None else None

                async def monitored_progress(current: int, total: int) -> None:
                    nonlocal last_monitored_bytes
                    advanced = current > (last_monitored_bytes or 0)
                    with idle.local_wait(progress=advanced) if idle is not None else nullcontext():
                        if current > 0 and not last_monitored_bytes:
                            transfer.emit("已收到媒体数据", done=current, total=total)
                        if monitor_flow is not None:
                            await monitor_flow.pause.checkpoint()
                            await monitor_flow.limiter.consume(
                                max(0, current - (last_monitored_bytes or 0)),
                                pause=monitor_flow.pause,
                            )
                        last_monitored_bytes = current
                        progress(current, total)

                def reset_monitored_progress() -> None:
                    nonlocal last_monitored_bytes
                    last_monitored_bytes = None
                    transfer.reset_native_tail("stream_restart")

                def chunk_bytes(amount: int) -> None:
                    bar.update(amount)
                    transfer.advance(amount)
                    if track_deferral:
                        stats.observe_transfer_bytes(transfer.done)

                async def direct_transfer(file: str, callback: Callable) -> Path | str | None:
                    # MediaIdle starts this coroutine in its own task. A live
                    # mode change can still land after the caller queued it.
                    if manual_link:
                        manual_link()
                    # Standard Telethon documents and remote photos await a
                    # stream's write. Optional/custom clients keep the
                    # path-based protocol, including their returned filenames.
                    media = getattr(target, "media", target)
                    # A discussion viewer may not have standalone group history access.
                    wire_target = media if thread_reference and isinstance(target, Message) else target
                    document = media if isinstance(media, Document) else getattr(media, "document", None)
                    photo = media if isinstance(media, Photo) else getattr(media, "photo", None)
                    if not (isinstance(client, DiagnosticTelegramClient) and expected_suffix is not None
                            and isinstance(document if document is not None else photo, (Document, Photo))):
                        begin_transport()
                        return await client.download_media(wire_target, file=file, progress_callback=callback)

                    sink = StreamWriter(Path(file), idle, on_restart=reset_monitored_progress)
                    if isinstance(photo, Photo) and isinstance(
                        _selected_photo_size(photo), (PhotoCachedSize, PhotoStrippedSize),
                    ):
                        # These variants are already inline with the message,
                        # and Telethon writes them synchronously. Fetch only
                        # this bounded inline payload in memory without pacing.
                        begin_transport()
                        cached = await client.download_media(wire_target, file=bytes)
                        if not cached:
                            return None
                        await sink.write(cached)
                    else:
                        if not native_engine:
                            begin_transport()  # Custom/injected stream implementations.
                        result = await client.download_media(wire_target, file=sink, progress_callback=callback)
                        if result is None:
                            return None
                    return sink.path

                async def monitored_direct_download(file: str) -> Path | str | None:
                    if monitor_flow is not None:
                        monitor_flow.pause.register()
                    try:
                        if monitor_flow is not None:
                            await monitor_flow.pause.checkpoint()
                        if idle is not None:
                            transfer.emit("等待媒体数据", done=0, force=True)
                            try:
                                return await idle.run(direct_transfer(file, monitored_progress))
                            except ValueError as exc:
                                # An alternate Telethon client can expose the same
                                # generic error without DiagnosticTelegramClient.
                                if exhausted_request(exc):
                                    raise MediaTransferFailure("Telegram 媒体请求重试耗尽（底层原因未知）") from exc
                                raise
                        return await direct_transfer(file, progress)
                    finally:
                        if monitor_flow is not None:
                            monitor_flow.pause.unregister()

                if tdln is not None:
                    mode = "tdln（定时下载）"
                    engine = "tdln"
                    transfer.emit(TDLN_DOWNLOADING, done=0, force=True)
                    def begin_tdln():
                        require_claim()
                        begin_transport()

                    def tdln_progress(current, total, waiting, rate):
                        transfer.emit(TDLN_WAITING if waiting else TDLN_DOWNLOADING,
                                      done=current, total=total, rate=rate)

                    download, args = ((tdln.download, ()) if tdln_batches is None
                                      else (tdln_batches.download, (tdln,)))
                    try:
                        saved, tdln_resumed = await download(
                            *args, client, message, monitor_flow, begin_tdln,
                            lambda current, total: transfer.emit("核对成品", done=current, total=total, force=True),
                            live_progress=tdln_progress if on_progress is not None else None,
                        )
                    except (FloodWaitError, FloodPremiumWaitError, MediaTransferFailure) as exc:
                        if track_deferral and (isinstance(exc, MediaTransferFailure) or _is_media_server_wait(exc)):
                            # Use verified disk checkpoint evidence, independent
                            # of the best-effort UI samples emitted by the child.
                            written = await tdln.deferral_bytes()
                            if written is not None:
                                stats.observe_transfer_bytes(written)
                        raise
                elif use_chunks and monitor_flow is not None:
                    chunk_output = Path(temporary) / ("data" + document_suffix(document))
                    try:
                        saved = await monitor_download_document(
                            client, document, chunk_output, monitor_flow,
                            on_bytes=chunk_bytes,
                            before_request=None if native_engine else begin_transport,
                            reference=reference,
                        )
                        mode = "监控动态分块"
                        engine = "native_chunked"
                    except (ChunkDownloadStalled, ChunkDownloadRedirect) as exc:
                        # Preserve ordinary fallback for bounded stalls and
                        # leave CDN redirect handling to native Telethon.
                        transfer.reset_native_tail("chunk_fallback")
                        transfer.emit("普通下载回退", done=0, force=True)
                        reason = "CDN 重定向" if isinstance(exc, ChunkDownloadRedirect) else "请求停顿"
                        print(f"[监控分块] {base} {reason}：{exc}；回退普通下载")
                        await run_staging_write(chunk_output.unlink, path=chunk_output, missing_ok=True)
                        saved = await monitored_direct_download(
                            str(Path(temporary) / ("normal" + document_suffix(document)))
                        )
                        mode = "监控普通回退"
                        engine = "native_fallback"
                elif use_chunks:
                    chunk_output = Path(temporary) / ("data" + document_suffix(document))
                    try:
                        saved = await download_chunked(
                            client, document, chunk_output,
                            parts=ranges_cap, on_bytes=lambda n: (
                                bar.update(n), transfer.advance(n)
                            ),
                            timings=chunk_timings,
                            reference=reference,
                            **({"before_request": begin_manual_chunk} if manual_link and not native_engine else {}),
                            diagnostic_label=f"{dest_dir.parent.name}/{base}",
                        )
                    except (ChunkDownloadStalled, ChunkDownloadRedirect) as exc:
                        chunk_timings.clear()
                        transfer.reset_native_tail("chunk_fallback")
                        transfer.emit("普通下载回退", done=0, force=True)
                        reason = "CDN 重定向" if isinstance(exc, ChunkDownloadRedirect) else "超时/失败"
                        print(f"[分块] {base} {reason}: {exc}; 自动退回普通下载")
                        # The chunked file is preallocated at full size.
                        # Delete it BEFORE normal fallback, so SSD staging
                        # never needs space for two full copies of one media.
                        await run_staging_write(chunk_output.unlink, path=chunk_output, missing_ok=True)
                        if restart is not None:
                            # Fallback starts a fresh physical file after the
                            # preallocated stage has been removed.
                            await restart()
                        saved = await monitored_direct_download(
                            str(Path(temporary) / ("normal" + document_suffix(document)))
                        )
                        engine = "native_fallback"
                    else:
                        engine = "native_chunked"
                        mode = ("原生自动分块" if native_engine else
                                f"分块{len(byte_ranges(document.size, ranges_cap))}路")
                else:
                    file = Path(temporary)
                    if expected_suffix is not None:
                        file /= "normal" + expected_suffix
                    saved = await monitored_direct_download(str(file))
            media_elapsed = max(time.monotonic() - media_started, 0.001)
            await ledger_step(manual_link, require_claim)
            if not saved:
                if transfer_started and monitor_flow is not None:
                    raise MediaTransferFailure("媒体传输结束，但没有返回文件")
                stats.failed += 1
                transfer.emit("失败", force=True)
                return None
            saved_path = Path(saved)
            size = await (read_ssd if ssd_parent is not None else read_disk)(_regular_media_size, saved_path)
            # When the variant has no exact size metadata, use the actual
            # direct transfer's authoritative callback total if available.
            transfer_size = expected_size if expected_size is not None else transfer.total or None
            # Require two independent facts before charging a short payload:
            # Telegram's final byte progress and the staging file agree. A
            # disk/stat/publish failure by itself is not evidence against media.
            if (monitor_flow is not None and last_monitored_bytes is not None
                    and transfer_size is not None and size == last_monitored_bytes
                    and size != transfer_size):
                raise MediaTransferFailure(f"媒体传输字节数不符：{size} / {transfer_size}")
            if size is None or size <= 0:
                raise IOError("Telegram download did not produce a non-empty regular file")
            if transfer_size is not None and size != transfer_size:
                raise IOError(f"Telegram media size mismatch: {size} != {transfer_size}")
            completion = (CompletionReceipt(completion_context, engine, size, tdln_resumed)
                          if completion_context is not None else None)
            suffix = saved_path.suffix or ".bin"
            verified_size = (expected_size if skip_existing and expected_suffix
                             and suffix.lower() == expected_suffix.lower() else None)
            # Log a known outcome before asynchronous staging cleanup. A
            # stop during cleanup must not erase a committed success from logs.
            def finish(outcome: tuple[Path, bool]) -> Path | None:
                nonlocal completed
                completed = True
                final_path, published = outcome
                publish_seconds = time.monotonic() - publish_started
                if not published:
                    stats.skipped += 1
                    transfer.emit("已跳过", force=True)
                    return None
                stats.saved += 1
                transfer.emit("完成", force=True)
                elapsed = max(time.monotonic() - started, 0.001)
                size_bytes = size  # The published payload already passed exact-size validation.
                size_mib = size_bytes / 1048576
                detail = (f"[下载完成] {final_path.name} | {format_transfer_size(size_bytes)} | "
                          f"{elapsed:.1f}秒 | 全程均速{size_mib / elapsed:.2f} MiB/s | {mode}"
                          f" | 传输阶段{media_elapsed:.1f}秒，均速{size_mib / media_elapsed:.2f} MiB/s")
                if tdln_resumed is not None:
                    # Exclude resumed bytes; elapsed includes queue and publication time.
                    new_bytes = max(0, size_bytes - tdln_resumed)
                    detail = (f"[下载完成] {final_path.name} | {format_transfer_size(size_bytes)} | "
                              f"{elapsed:.1f}秒 | {mode} | 已复用 {format_transfer_size(tdln_resumed)}"
                              f" | 本次新增 {format_transfer_size(new_bytes)}"
                              f" | 全程均速 {format_transfer_rate(new_bytes / elapsed)}")
                if tdln_resumed is None and flood_before is not None and callable(flood_snapshot):
                    flood_after = flood_snapshot()
                    changes = []
                    for kind in ("FLOOD_WAIT", "FLOOD_PREMIUM_WAIT"):
                        prev = flood_before.get(kind, (0, 0))
                        new = flood_after.get(kind, (0, 0))
                        count, seconds = new[0] - prev[0], new[1] - prev[1]
                        if count:
                            changes.append(f"{kind}={count}次/{seconds}s")
                    if changes:
                        detail += " | 同期全局限流响应：" + "，".join(changes) + "（并发任务可能重叠，非实际总停顿）"
                if tdln_resumed is None and rpc_before is not None and callable(rpc_snapshot):
                    rpc_after = rpc_snapshot()
                    changes = {
                        kind: count - rpc_before.get(kind, 0)
                        for kind, count in rpc_after.items()
                        if count > rpc_before.get(kind, 0)
                    }
                    if changes:
                        total = sum(changes.values())
                        classes = "，".join(f"{kind}={count}" for kind, count in sorted(changes.items()))
                        detail += (
                            f" | 同期全局GetFile RPC异常{total}次（{classes}），"
                            f"名义重试等待约{total * 2}s"
                            "（并发或内部重试可重叠，非实际阻塞时间）"
                        )
                if chunk_timings:
                    detail += (
                        f" | 文件准备{chunk_timings.get('prepare_s', 0):.2f}秒"
                        f" / 分块传输{chunk_timings.get('transfer_s', 0):.2f}秒"
                        f" / 最终保存{publish_seconds:.2f}秒"
                    )
                if on_saved is not None:
                    on_saved(detail)
                else:
                    print(detail)
                return final_path

            async def publish_ready(source: Path) -> Path | None:
                if manual_admission and manual_link:
                    manual_link()  # Honor a hard stop before handing off final publication.
                if has_claim and verified_size is not None:
                    existing = await read_disk(_existing_media, dest_dir, base, suffix, verified_size)
                    if existing is not None:
                        adopted = await adopt_existing(existing, verified_size)
                        if adopted is not None:
                            return finish(adopted)

                if not has_claim:
                    def record(outcome):
                        if history is not None and peer_id is not None:
                            history.mark_saved(peer_id, message.id, dest_dir.name, outcome[0])
                        return finish(outcome)

                    return await finish_file_write(
                        _publish_media, source, dest_dir, base, suffix,
                        verified_size=verified_size, on_result=record,
                    )
                from tgdl.history import PendingMedia
                from tgdl.realtime_runtime import publish_staged

                job = PendingMedia(peer_id, message.id, "", "", dest_dir.name, base)
                final_path, published = await publish_staged(
                    history, job, account_id, dest_dir.name, source, size, dest_dir, suffix,
                    current=lambda: history.owns_claim(account_id, peer_id, message.id, token=claim_token),
                    claim_token=claim_token, on_commit=on_claim_committed, on_outcome=finish,
                    ssd_source=ssd_parent is not None and source == saved_path,
                    **({"completion": completion} if completion is not None else {}),
                    **({"manual_link": True, "claim_finalize": claim_finalize} if manual_link else {}),
                )
                return final_path if published else None

            publish_started = time.monotonic()
            transfer.emit("正在保存", force=True)
            # Publishing within a volume does not copy media bytes.
            if realtime_publish is not None:
                final_path, published = await realtime_publish(
                    saved_path, size, suffix, on_outcome=finish,
                    **({"completion": completion} if completion is not None else {}),
                )
                return final_path if published else None
            def handoff(release_publication_turn) -> bool:
                return (on_ssd_handoff is not None and cache_lease is not None
                        and on_ssd_handoff(release_publication_turn))

            def save_started():
                # Display errors are not publication errors and cannot revoke
                # a transferred permit or destroy validated local media.
                try:
                    transfer.emit("正在保存", done=size, total=size, force=True)
                except Exception as exc:
                    print(f"[进度] 保存状态通知失败：{type(exc).__name__}")

            return await _publish_on_destination(
                saved_path, dest_dir, size, suffix, publish_ready,
                require_current=require_claim, committed=committed, ssd_source=ssd_parent is not None,
                **({"on_ssd_handoff": handoff, "on_ssd_save_started": save_started}
                   if on_ssd_handoff is not None else {}),
                **({"manual_link": True} if manual_link else {}),
            )


async def _download_with_retry(
    client: TelegramClient,
    message: Message,
    dest_dir: Path,
    base: str,
    stats: DownloadStats,
    *,
    skip_existing: bool,
    retries: int,
    chunk_concurrency: int = 1,
    history: DownloadHistory | None = None,
    peer_id: int | None = None,
    on_saved: Callable[[str], None] | None = None,
    temp_download_dir: Path | None = None,
    on_progress: ProgressCallback | None = None,
    monitor_flow: MonitorFlow | None = None,
    account_id: str | None = None,
    claim_token: str | None = None,
    on_claim_committed: Callable[[], None] | None = None,
    realtime_publish: Callable | None = None,
    realtime_account: str | None = None,
    realtime_begin: Callable[[], bool] | None = None,
    realtime_ticket=None,
    scheduled_tdln_settings=None,
    tdln_batches=None,
    refresh_message: Callable | None = None,
    progress_source: str | None = None,
    manual_link: Callable | None = None,
    claim_finalize: asyncio.Lock | None = None,
    manual_admission: Callable | None = None,
    on_ssd_handoff: Callable[[Callable[[], None]], bool] | None = None,
    completion_context=None,
) -> Path | None:
    preview_admission = preview_policy.Admission() if monitor_flow is not None or manual_link else None
    finalized = False
    last_progress = None
    saving_without_slot = False
    saved_before, skipped_before = stats.saved, stats.skipped

    def handoff(release_publication_turn) -> bool:
        nonlocal saving_without_slot
        if on_ssd_handoff is None:
            return False
        # If admission throws, do not assume it still holds a network slot.
        # A normal False can safely preserve the original retry behavior.
        saving_without_slot = True
        saving_without_slot = bool(on_ssd_handoff(release_publication_turn))
        return saving_without_slot
    # Override only the visible text, including synthetic preflight/retry events.
    display_label = f"{progress_source} / {base}" if progress_source else None

    def progress(key, label, done, total, state, *rate):
        nonlocal finalized, last_progress
        last_progress = (key, display_label or label, done, total)
        if state in ("完成", "已跳过"):
            finalized = True
        on_progress(*last_progress, state, *rate)

    def report(state, *, existing_only=False):
        if on_progress is None or finalized or (existing_only and last_progress is None):
            return
        row = last_progress or (
            f"{peer_id or 0}:{message.id}:{base}", f"{dest_dir.parent.name} / {base}", 0, 0,
        )
        progress(*row, state)

    def require_refresh_claim():
        if account_id is not None or claim_token is not None:
            if (history is None or peer_id is None or not account_id or not claim_token
                    or not history.owns_claim(account_id, peer_id, message.id, token=claim_token)):
                raise DownloadLeaseLost(f"Monitor lease no longer owns message {message.id}")

    async def verify_reference_retry():
        await _reference_refresh_guard(message, manual_link, require_refresh_claim,
                                       realtime_begin, preview_admission)

    delay = 0
    refreshed = False
    for attempt in range(retries + 1 + int(refresh_message is not None)):
        try:
            if delay:
                # Backoff is part of this file's visible lifetime; cancellation
                # during the wait must retire its progress just like transfer cancellation.
                await asyncio.sleep(delay)
            if monitor_flow is not None and monitor_flow.pause.requested:
                # A pause requested during the last RPC can outlive a failed
                # media attempt. Register the retry's entry checkpoint so it
                # cannot fetch again after yielding its permit.
                monitor_flow.pause.register()
                try:
                    await monitor_flow.pause.checkpoint()
                finally:
                    monitor_flow.pause.unregister()
            return await _download_one(
                client, message, dest_dir, base,
                skip_existing=skip_existing, stats=stats,
                chunk_concurrency=chunk_concurrency,
                history=history, peer_id=peer_id,
                on_saved=on_saved,
                temp_download_dir=temp_download_dir,
                on_progress=progress if on_progress is not None else None,
                on_preflight_skip=lambda: report("已跳过", existing_only=True),
                monitor_flow=monitor_flow,
                account_id=account_id,
                claim_token=claim_token,
                on_claim_committed=on_claim_committed, realtime_publish=realtime_publish,
                realtime_account=realtime_account, realtime_begin=realtime_begin,
                **({"realtime_ticket": realtime_ticket} if realtime_ticket is not None else {}),
                scheduled_tdln_settings=scheduled_tdln_settings, tdln_batches=tdln_batches,
                **({"completion_context": completion_context} if completion_context is not None else {}),
                **({"manual_link": manual_link, "claim_finalize": claim_finalize} if manual_link else {}),
                **({"manual_admission": manual_admission} if manual_admission else {}),
                **({"on_ssd_handoff": handoff} if on_ssd_handoff is not None else {}),
                **({"thread_reference": True, "refresh_message": refresh_message}
                   if refresh_message is not None else {}),
                **({"preview_admission": preview_admission} if preview_admission is not None else {}),
            )
        except RealtimeSiblingSaved:
            stats.skipped += 1
            report("已跳过", existing_only=True)
            print(f"[实时去重] {peer_id}/{message.id}：另一账号已保存，停止传输")
            return None
        except preview_policy.PreviewFiltered:
            report("已跳过", existing_only=True)
            raise
        except (asyncio.CancelledError, DownloadLeaseLost):
            report("已取消", existing_only=True)
            raise
        except Exception as exc:
            if saving_without_slot:
                # No network retry is legal after returning the permit. A
                # durable publication intent, if created, belongs to recovery.
                if (stats.saved, stats.skipped) == (saved_before, skipped_before):
                    stats.failed += 1
                    report("失败")
                    print(f"[跨盘保存未完成] 消息 {message.id}：{exc}")
                return None
            # Confirmed shared authorization loss is not a transient media
            # failure. Keep its actual exception (or explicit local gate
            # diagnostic) for the caller, without a 1s/2s file retry.
            assist = getattr(client, "_tgdl_media_assist", None)
            if (isinstance(exc, MediaAuthorizationUnavailable)
                    or (getattr(assist, "authorization_invalid", False)
                        and isinstance(exc, (UnauthorizedError, AuthKeyError, AuthKeyNotFound)))):
                report("失败")
                raise
            # Retrying more files with a denied session or unwritable destination
            # cannot repair this one-off job. Surface the cause to its caller.
            if manual_admission and isinstance(exc, TGDLInputError):
                report("已取消", existing_only=True)
                raise
            if manual_link and (
                isinstance(exc, (UnauthorizedError, AuthKeyError, AuthKeyNotFound, ForbiddenError,
                                 ChannelPrivateError, UnsafeStagingRoot, ChunkWriteError,
                                 PermissionError, sqlite3.DatabaseError))
                or isinstance(exc, OSError) and exc.errno in (errno.ENOSPC, errno.EROFS)
            ):
                report("失败")
                raise
            if getattr(realtime_begin, "used_retained", False):
                from tgdl.realtime_runtime import RealtimeLookupInvalidated

                if isinstance(exc, RealtimeLookupInvalidated):
                    raise  # Preserve a neutral requeue raised before media admission.
                if isinstance(exc, (
                    FileReferenceEmptyError, FileReferenceExpiredError, FileReferenceInvalidError,
                    FilerefUpgradeNeededError,
                )):
                    # The old receipt is already consumed. Do not retry it or
                    # charge a cooldown; the durable queue will read normally.
                    report("等待刷新引用", existing_only=True)
                    raise RealtimeLookupInvalidated from None
            if refresh_message is not None and isinstance(exc, (
                FileReferenceEmptyError, FileReferenceExpiredError, FileReferenceInvalidError,
                FilerefUpgradeNeededError,
            )):
                if not refreshed:
                    refreshed = True
                    try:
                        await verify_reference_retry()
                        updated = await asyncio.wait_for(refresh_message(), REFERENCE_REFRESH_TIMEOUT)
                        await verify_reference_retry()
                    except (asyncio.CancelledError, DownloadLeaseLost):
                        report("已取消", existing_only=True)
                        raise
                    except preview_policy.PreviewFiltered:
                        report("已跳过", existing_only=True)
                        raise
                    except (FloodWaitError, FloodPremiumWaitError):
                        report("限流等待")
                        raise
                    except Exception:
                        report("失败")
                        raise
                    identity = _download_media_identity(message)
                    if (identity is not None and updated is not None and updated.id == message.id
                            and updated.peer_id == message.peer_id and _download_media_identity(updated) == identity):
                        message, delay = updated, 0
                        continue
                stats.failed += 1
                report("失败")
                return None
            if realtime_publish is not None and isinstance(
                exc, (FileReferenceEmptyError, FileReferenceExpiredError, FileReferenceInvalidError),
            ):
                # A durable retry may deduplicate or find the message deleted.
                report("等待刷新引用", existing_only=True)
                raise
            if isinstance(exc, FloodWaitError) or (
                (monitor_flow is not None or manual_link) and isinstance(exc, FloodPremiumWaitError)
            ):
                # Both raw wait classes can escape Telethon's auto-sleep
                # threshold. Don't turn a monitor wait into a short file retry.
                # Distinguish the actual payload from metadata recovery,
                # a tdln login lookup, or an already-known local deadline.
                stats.media_server_wait = _is_media_server_wait(exc)
                report("限流等待")
                raise
            if scheduled_tdln_settings is not None:
                from tgdl.tdln_backend import (
                    TdlnUnconfirmed, TdlnControlsChanged, TdlnSetupError, TdlnUnsupportedMedia,
                )

                if isinstance(exc, TdlnUnconfirmed):
                    # Not a failed file. Both workers use their ordinary deferred
                    # cooldown when there is no saved path or history record.
                    report("等待重新调度")
                    print(f"[tdln] 消息 {message.id}：{exc}；稍后重新调度，不计入文件失败轮次")
                    return None

                if isinstance(exc, (TdlnControlsChanged, TdlnSetupError, TdlnUnsupportedMedia)):
                    stats.backend_setup_error = True
                    stats.failed += 1
                    report("tdln 无法下载")
                    print(f"[tdln] 消息 {message.id} 未下载：{exc}")
                    return None
            # Do not keep a slot through multiple long local idle deadlines.
            if attempt >= retries + int(refreshed) or isinstance(exc, (MediaIdleTimeout, UnsafeStagingRoot)):
                stats.media_timeout = monitor_flow is not None and isinstance(exc, MediaFetchTimeout)
                stats.media_failure = monitor_flow is not None and isinstance(exc, MediaTransferFailure)
                stats.failed += 1
                report("失败")
                print(f"Failed message {getattr(message, 'id', '?')}: {exc}")
                return None
            delay = min(2 ** attempt, 8)
            report("重试等待")
            print(f"Retry message {getattr(message, 'id', '?')} "
                  f"({attempt + 1}/{retries}) in {delay}s: {exc}")
    return None


_MANUAL_RENEW_SECONDS = 30


class _ManualDrain(DownloadLeaseLost):
    """A graceful stop declined this file, not its already-active siblings."""


async def _claimed_manual_file(history, account, key, stats, transfer, permit_network):
    """One-off media: use the monitor's lease, never enqueue or reset retry state."""
    claim = None
    def remember(value):
        nonlocal claim
        claim = value

    try:
        # A running SQLite write must report its token even if we just cancelled.
        await finish_file_write(history.try_claim, account, *key, manual_link=True, on_result=remember)
        if claim is None:
            stats.skipped += 1
            return None

        committed = False
        finalize = asyncio.Lock()
        def mark_committed():
            nonlocal committed
            committed = True
        async def watch():
            while True:
                await asyncio.sleep(_MANUAL_RENEW_SECONDS)
                if not committed and not await finish_file_write(history.renew_claim, account, *key, token=claim):
                    # Our own commit may already have consumed the lease.
                    async with finalize:
                        if not committed:
                            raise DownloadLeaseLost(f"下载资格已变更：{key[1]}")

        job = asyncio.create_task(transfer(account_id=account, claim_token=claim,
                                          on_claim_committed=mark_committed, manual_link=permit_network,
                                          claim_finalize=finalize))
        guard = asyncio.create_task(watch())
        try:
            done, _ = await asyncio.wait((job, guard), return_when=asyncio.FIRST_COMPLETED)
            return job.result() if job in done else guard.result()
        finally:
            for task in (job, guard):
                if not task.done():
                    task.cancel()
            await asyncio.gather(job, guard, return_exceptions=True)
    finally:
        if claim is not None:
            await finish_file_write(history.release_claim, account, *key, token=claim, must_run=True)


async def download_many(
    client: TelegramClient,
    jobs: AsyncIterable[tuple[Message, Path, str]],
    *,
    stats: DownloadStats,
    concurrency: int = 3,
    retries: int = 2,
    skip_existing: bool = True,
    chunk_concurrency: int = 1,
    history: DownloadHistory | None = None,
    peer_id: int | None = None,
    on_saved: Callable[[str], None] | None = None,
    stop_event: threading.Event | None = None,
    temp_download_dir: Path | None = None,
    on_progress: ProgressCallback | None = None,
    gui_slots: SlotCoordinator | None = None,
    gallery_history: DownloadHistory | None = None,
    account_id: str = "default", completion_context=None,
) -> list[Path]:
    """Bounded multi-file concurrency (not parallel chunks of one video)."""
    if not 1 <= concurrency <= 8:
        raise ValueError("concurrency must be between 1 and 8")
    if not 0 <= retries <= 5:
        raise ValueError("retries must be between 0 and 5")
    if not 1 <= chunk_concurrency <= 8:
        raise ValueError("chunk_concurrency must be between 1 and 8")
    from tgdl.manual_queue import run_ordinary_items

    saved: list[Path] = []
    waiting_for_capacity = False

    async def transfer(message, dest_dir, base):
        nonlocal waiting_for_capacity
        token = None
        waiting = False
        ledger = history if history is not None else gallery_history
        started = False

        def permit_network():
            nonlocal started
            if not started and stop_event is not None and stop_event.is_set():
                raise _ManualDrain()
            started = True

        try:
            if gui_slots is not None:
                key = (peer_id, message.id) if peer_id is not None else None
                while True:
                    if preview_policy.skips(message):
                        raise preview_policy.PreviewFiltered
                    if stop_event is not None and stop_event.is_set():
                        return None
                    # A cooperatively paused monitor can own the SQLite lease
                    # without occupying a slot. Don't wait on its own file:
                    # the ordinary scheduler yields to manual jobs.
                    if key is not None and (not gui_slots.file_available(key) or
                            ledger is not None and await finish_file_write(ledger.has_live_claim, *key)):
                        stats.skipped += 1
                        return None
                    workers = gui_slots.account_limit(account_id, concurrency)
                    token = gui_slots.acquire(account_id, workers, file_key=key)
                    if token is not None:
                        if waiting:
                            gui_slots.wait_manual(account_id, False)
                            waiting = False
                        if waiting_for_capacity:
                            print("[手动下载] 普通名额已释放，继续下载。")
                            waiting_for_capacity = False
                        break
                    if gui_slots.ordinary_capacity(account_id, workers) == 0 and not waiting_for_capacity:
                        print("[手动下载] 正在等待普通名额：实时频道已占满本账号名额。"
                              "可暂停一个实时频道、提高并发或取消本次手动下载。")
                        waiting_for_capacity = True
                    if not waiting:
                        gui_slots.wait_manual(account_id, True)
                        waiting = True
                    await asyncio.sleep(0.1)

            async def transfer_file(**claim_options):
                return await _download_with_retry(
                    client, message, dest_dir, base, stats,
                    skip_existing=skip_existing, retries=retries,
                    chunk_concurrency=chunk_concurrency, history=ledger, peer_id=peer_id,
                    on_saved=on_saved, temp_download_dir=temp_download_dir, on_progress=on_progress,
                    **({"completion_context": completion_context}
                       if completion_context is not None and claim_options.get("claim_token") is not None else {}),
                    **claim_options,
                )
            if gui_slots is None:
                return await transfer_file()
            if peer_id is None or ledger is None:
                return await transfer_file(manual_link=permit_network)
            # A slot alone cannot fence another app's scan or a late push.
            return await _claimed_manual_file(ledger, account_id, key, stats, transfer_file, permit_network)
        except preview_policy.PreviewFiltered:
            stats.skipped += 1
            return None
        except _ManualDrain:
            return None
        except DownloadLeaseLost:
            stats.skipped += 1
            return None
        finally:
            if waiting:
                gui_slots.wait_manual(account_id, False)
            if token is not None:
                gui_slots.release(token)

    await run_ordinary_items(
        jobs, lambda item: transfer(*item), concurrency=concurrency,
        stopped=stop_event.is_set if stop_event is not None else None,
        on_result=lambda path: saved.append(path) if path is not None else None,
    )
    return saved
