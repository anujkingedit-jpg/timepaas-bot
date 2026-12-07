"""
Parallel multi-connection upload patch for Kurigram/Pyrogram Client.save_file.

Telegram throttles a single MTProto media socket to ~2.5 MB/s. Upstream SaveFile.save_file
runs multiple worker tasks over the same shared session object, so aggregate upload speed
remains capped on one TCP connection.

This patch rebinds SaveFile.save_file so big files (> 10 MiB) shard 512 KiB chunks across
N independent temporary MTProto media sessions (default: 8), using lockless pread (POSIX)
or thread-safe seek+read (Windows) to push aggregate upload speeds up to 10-29 MB/s.
"""

from __future__ import annotations

import asyncio
import functools
import inspect
import io
import logging
import math
import os
import threading
import weakref
from hashlib import md5

try:
    from pyrogram import StopTransmission, raw
    from pyrogram.errors import FloodWait
    try:
        from pyrogram.errors import FloodPremiumWait
    except ImportError:
        class FloodPremiumWait(FloodWait):
            pass
    from pyrogram.methods.advanced.save_file import SaveFile
    _PYROGRAM_AVAILABLE = True
except ImportError:
    StopTransmission = Exception
    raw = None
    FloodWait = Exception
    FloodPremiumWait = Exception
    SaveFile = None
    _PYROGRAM_AVAILABLE = False

logger = logging.getLogger(__name__)

_PATCH_FLAG = "_timepass_parallel_save_file_patched"
PART_SIZE = 512 * 1024
_BIG_UPLOAD_SEMS: weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, asyncio.Semaphore] = (
    weakref.WeakKeyDictionary()
)


def _get_big_upload_sem() -> asyncio.Semaphore:
    """Returns a per-event-loop semaphore capping concurrent multi-session big-file uploads."""
    loop = asyncio.get_running_loop()
    sem = _BIG_UPLOAD_SEMS.get(loop)
    if sem is None:
        sem = asyncio.Semaphore(_env_int("MAX_PARALLEL_BIG_UPLOADS", 2))
        _BIG_UPLOAD_SEMS[loop] = sem
    return sem


def _env_int(name: str, default: int) -> int:
    try:
        return max(1, int(os.environ.get(name, default)))
    except (TypeError, ValueError):
        return default


def _read_chunk_at(fd: int, size: int, offset: int, read_lock: threading.Lock) -> bytes:
    """Thread-safe positional read: uses os.pread on POSIX and locked lseek+read on Windows."""
    if hasattr(os, "pread"):
        return os.pread(fd, size, offset)
    with read_lock:
        os.lseek(fd, offset, os.SEEK_SET)
        return os.read(fd, size)


async def _parallel_save_file(
    self,
    path,
    file_id: int | None = None,
    file_part: int = 0,
    progress=None,
    progress_args=(),
):
    async with self.save_file_semaphore:
        if path is None:
            return None

        close_fd = False
        file_name = "file.jpg"
        fd = None

        if isinstance(path, (str, os.PathLike)):
            file_name = os.path.basename(os.fspath(path))
            flags = os.O_RDONLY | getattr(os, "O_BINARY", 0)
            fd = os.open(os.fspath(path), flags)
            close_fd = True
        elif isinstance(path, io.IOBase):
            raw_name = getattr(path, "name", "file.jpg")
            file_name = os.path.basename(raw_name) if isinstance(raw_name, str) else "file.jpg"
            try:
                fd = path.fileno()
            except (AttributeError, io.UnsupportedOperation, OSError):
                fd = None
        else:
            raise ValueError(
                "Invalid file. Expected a file path as string or a binary (not text) file pointer"
            )

        try:
            if fd is None:
                # In-memory BytesIO fallback -> use original sequential save_file
                orig_fn = getattr(SaveFile, "_orig_save_file", None)
                if orig_fn is not None:
                    return await orig_fn(self, path, file_id, file_part, progress, progress_args)
                raise ValueError("Unsupported file-like stream without fileno.")

            file_size = os.fstat(fd).st_size
            if file_size == 0:
                raise ValueError("File size equals to 0 B")

            file_size_limit_mib = 4000 if (getattr(self, "me", None) and self.me.is_premium) else 2000
            if file_size > file_size_limit_mib * 1024 * 1024:
                raise ValueError(f"Can't upload files bigger than {file_size_limit_mib} MiB")

            file_total_parts = int(math.ceil(file_size / PART_SIZE))
            is_big = file_size > 10 * 1024 * 1024
            is_missing_part = file_id is not None
            file_id = file_id or self.rnd_id()
            dc_id = await self.storage.dc_id()
            read_lock = threading.Lock()

            # Small files or single missing part -> use 1 connection and compute MD5
            if not is_big or is_missing_part:
                session = await self.get_session(dc_id, is_media=True)
                md5_sum = md5() if not is_big and not is_missing_part else None
                cur_part = file_part
                while True:
                    chunk = _read_chunk_at(fd, PART_SIZE, cur_part * PART_SIZE, read_lock)
                    if not chunk:
                        break
                    if is_big:
                        rpc = raw.functions.upload.SaveBigFilePart(
                            file_id=file_id,
                            file_part=cur_part,
                            file_total_parts=file_total_parts,
                            bytes=chunk,
                        )
                    else:
                        rpc = raw.functions.upload.SaveFilePart(
                            file_id=file_id,
                            file_part=cur_part,
                            bytes=chunk,
                        )
                    await session.invoke(rpc)
                    if is_missing_part:
                        return None
                    if md5_sum is not None:
                        md5_sum.update(chunk)
                    cur_part += 1
                    if progress:
                        func = functools.partial(
                            progress, min(cur_part * PART_SIZE, file_size), file_size, *progress_args
                        )
                        if inspect.iscoroutinefunction(progress):
                            await func()
                        else:
                            await asyncio.get_running_loop().run_in_executor(
                                getattr(self, "executor", None), func
                            )

                if is_big:
                    return raw.types.InputFileBig(id=file_id, parts=file_total_parts, name=file_name)
                md5_hex = md5_sum.hexdigest() if md5_sum is not None else ""
                return raw.types.InputFile(
                    id=file_id, parts=file_total_parts, name=file_name, md5_checksum=md5_hex
                )

            # Big files (> 10 MiB): shard across N dedicated temporary MTProto media sessions.
            # Capped via _get_big_upload_sem() (default 2 concurrent * 4 workers = 8 sockets) to avoid DC5 drops.
            fallback_to_orig = False
            workers_count = min(_env_int("UPLOAD_WORKERS", 4), file_total_parts)
            async with _get_big_upload_sem():
                sessions = []
                try:
                    for _ in range(workers_count):
                        sessions.append(await self.get_session(dc_id, is_media=True, temporary=True))
                except Exception as e:
                    logger.warning(f"Could not open {workers_count} temporary media sessions ({e}).")
                    for s in sessions:
                        try:
                            await s.stop()
                        except Exception:
                            pass
                    sessions = []

                if not sessions:
                    fallback_to_orig = True
                else:
                    part_iter = iter(range(file_part, file_total_parts))
                    failures: list[Exception] = []
                    done_bytes = file_part * PART_SIZE
                    last_report = 0
                    done_lock = asyncio.Lock()
                    session_lock = asyncio.Lock()
                    loop = asyncio.get_running_loop()

                    async def _replace_session(slot_idx: int, old_sess):
                        try:
                            await old_sess.stop()
                        except Exception:
                            pass
                        async with session_lock:
                            new_sess = await self.get_session(dc_id, is_media=True, temporary=True)
                            sessions[slot_idx] = new_sess
                            return new_sess

                    async def _worker(slot_idx: int):
                        nonlocal done_bytes, last_report
                        sess = sessions[slot_idx]
                        while not failures:
                            try:
                                part_idx = next(part_iter)
                            except StopIteration:
                                return

                            chunk = await loop.run_in_executor(
                                getattr(self, "executor", None),
                                _read_chunk_at,
                                fd,
                                PART_SIZE,
                                part_idx * PART_SIZE,
                                read_lock,
                            )
                            if not chunk:
                                return

                            rpc = raw.functions.upload.SaveBigFilePart(
                                file_id=file_id,
                                file_part=part_idx,
                                file_total_parts=file_total_parts,
                                bytes=chunk,
                            )

                            for attempt in range(4):
                                try:
                                    await asyncio.wait_for(sess.invoke(rpc), timeout=45.0)
                                    break
                                except (FloodWait, FloodPremiumWait) as fw:
                                    wait_s = int(getattr(fw, "value", 5)) + 1
                                    await asyncio.sleep(wait_s)
                                except (StopTransmission, asyncio.CancelledError):
                                    raise
                                except Exception as e:
                                    is_conn_err = isinstance(
                                        e, (BrokenPipeError, ConnectionError, TimeoutError, asyncio.TimeoutError, OSError)
                                    ) or "stopped" in str(e).lower()
                                    if attempt == 3:
                                        failures.append(e)
                                        return
                                    await asyncio.sleep(min(2.0 * (attempt + 1), 6.0))
                                    if is_conn_err:
                                        try:
                                            sess = await _replace_session(slot_idx, sess)
                                        except Exception as re_err:
                                            logger.debug(f"Temporary media session replace failed: {re_err}")

                            if progress:
                                should_report = False
                                async with done_lock:
                                    done_bytes += len(chunk)
                                    # Report progress cleanly every ~2 MB or at 100% to avoid callback lock contention
                                    if done_bytes - last_report >= 2 * 1024 * 1024 or done_bytes >= file_size:
                                        last_report = done_bytes
                                        curr_snapshot = min(done_bytes, file_size)
                                        should_report = True
                                if should_report:
                                    func = functools.partial(progress, curr_snapshot, file_size, *progress_args)
                                    if inspect.iscoroutinefunction(progress):
                                        await func()
                                    else:
                                        await loop.run_in_executor(getattr(self, "executor", None), func)
                            else:
                                async with done_lock:
                                    done_bytes += len(chunk)

                    try:
                        await asyncio.gather(*(_worker(idx) for idx in range(len(sessions))))
                    finally:
                        for sess in sessions:
                            try:
                                await sess.stop()
                            except Exception:
                                pass

                    if failures:
                        first_err = failures[0]
                        if isinstance(first_err, (StopTransmission, asyncio.CancelledError)):
                            raise first_err
                        orig_fn = getattr(SaveFile, "_orig_save_file", None)
                        if orig_fn is None:
                            raise first_err
                        logger.warning(
                            f"Multi-session upload failed for {file_name} ({first_err}); "
                            "falling back to single-session SaveFile."
                        )
                        fallback_to_orig = True
                    else:
                        return raw.types.InputFileBig(id=file_id, parts=file_total_parts, name=file_name)

            if fallback_to_orig:
                orig_fn = getattr(SaveFile, "_orig_save_file", None)
                if orig_fn is None:
                    raise RuntimeError(f"Unable to initialize media sessions for {file_name}")
                if close_fd and fd is not None:
                    try:
                        os.close(fd)
                    except OSError:
                        pass
                    fd = None
                elif isinstance(path, io.BytesIO):
                    path.seek(0)
                return await orig_fn(self, path, progress=progress, progress_args=progress_args)

        finally:
            if close_fd and fd is not None:
                try:
                    os.close(fd)
                except OSError:
                    pass


def apply_parallel_upload_patch() -> bool:
    """Applies the sharded multi-session SaveFile.save_file patch once."""
    if not _PYROGRAM_AVAILABLE or SaveFile is None:
        return False
    if getattr(SaveFile, _PATCH_FLAG, False):
        return True
    SaveFile._orig_save_file = SaveFile.save_file
    SaveFile.save_file = _parallel_save_file
    setattr(SaveFile, _PATCH_FLAG, True)
    logger.info(
        f"Multi-session parallel upload patch active (UPLOAD_WORKERS={_env_int('UPLOAD_WORKERS', 4)}, "
        f"MAX_PARALLEL_BIG_UPLOADS={_env_int('MAX_PARALLEL_BIG_UPLOADS', 2)})."
    )
    return True
