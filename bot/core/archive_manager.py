import os
import re
import shutil
import asyncio
import zipfile
import tarfile
import logging
import subprocess
from pathlib import Path
from bot.config import EXTRACT_DIR

try:
    from natsort import natsorted
except ImportError:
    natsorted = sorted

logger = logging.getLogger(__name__)

VIDEO_EXTENSIONS = {".mp4", ".mkv", ".webm", ".mov", ".avi", ".ts", ".flv", ".m4v"}
IMAGE_EXTENSIONS = {".jpg", ".jpeg", ".png", ".webp", ".bmp", ".gif"}
ARCHIVE_EXTENSIONS = {
    ".zip", ".tar", ".gz", ".bz2", ".xz", ".tgz", ".tbz2", ".txz",
    ".rar", ".7z", ".iso", ".cab", ".z", ".zst"
}
SPLIT_ARCHIVE_REGEX = re.compile(r"\.(?:part\d+\.rar|7z\.\d+|zip\.\d+|r\d+|z\d+)$", re.IGNORECASE)


def is_archive_file(file_path: Path) -> bool:
    """Checks whether the file is a recognized archive or split-archive format."""
    name_lower = file_path.name.lower()
    if SPLIT_ARCHIVE_REGEX.search(name_lower):
        return True
    suffix = file_path.suffix.lower()
    return suffix in ARCHIVE_EXTENSIONS


def is_zip_encrypted(zip_path: Path) -> bool:
    """Checks if a zip archive contains password-protected entries."""
    try:
        with zipfile.ZipFile(zip_path, "r") as zf:
            for info in zf.infolist():
                if info.flag_bits & 0x1:
                    return True
    except Exception as e:
        logger.warning(f"Error checking zip encryption for {zip_path}: {e}")
    return False


def _find_7z_binary() -> str | None:
    """Locates p7zip / 7-Zip CLI binary if installed."""
    for candidate in ("7z", "7za", "7zr", "7zz"):
        found = shutil.which(candidate)
        if found:
            return found
    return None


def _extract_with_7z(archive_path: Path, target_dir: Path, password: str = None) -> tuple[bool, bool]:
    """
    Extracts .7z, .rar, split volumes, or encrypted archives via 7z CLI.
    Returns (success, is_encrypted).
    """
    sevenz = _find_7z_binary()
    if not sevenz:
        return False, False

    pw_arg = f"-p{password}" if password else "-p"
    cmd = [
        sevenz,
        "x",
        "-y",
        "-aoa",
        pw_arg,
        f"-o{str(target_dir)}",
        str(archive_path),
    ]
    try:
        proc = subprocess.run(
            cmd,
            capture_output=True,
            text=True,
            timeout=600
        )
        if proc.returncode == 0:
            return True, False

        combined_err = (proc.stdout + "\n" + proc.stderr).lower()
        if any(tok in combined_err for tok in ("wrong password", "enter password", "encrypted", "data error in encrypted file")):
            logger.info(f"Archive {archive_path.name} is password-protected.")
            return False, True

        logger.warning(f"7z failed on {archive_path.name} (code {proc.returncode}): {combined_err[-300:]}")
        return False, False
    except Exception as e:
        logger.warning(f"7z CLI execution error for {archive_path.name}: {e}")
        return False, False


def extract_archive(archive_path: Path, task_id: str, password: str = None) -> dict:
    """
    Extracts an archive (.zip, .rar, .7z, .tar.*, split archives) into a task-specific directory
    and returns categorized media sorted in natural order.
    """
    target_dir = EXTRACT_DIR / task_id
    target_dir.mkdir(parents=True, exist_ok=True)
    suffix = archive_path.suffix.lower()
    name_lower = archive_path.name.lower()

    result = {
        "success": False,
        "is_encrypted": False,
        "videos": [],
        "images": [],
        "others": [],
        "extract_path": target_dir
    }

    try:
        # 1. Prefer 7z CLI for .rar, .7z, split volumes, or password-supplied extractions
        needs_7z = (
            bool(password)
            or suffix in {".rar", ".7z", ".iso", ".cab", ".zst"}
            or bool(SPLIT_ARCHIVE_REGEX.search(name_lower))
        )

        if needs_7z:
            ok, encrypted = _extract_with_7z(archive_path, target_dir, password=password)
            if ok:
                result["success"] = True
            elif encrypted:
                result["is_encrypted"] = True
                return result

        # 2. Native Python ZIP extraction (or fallback when 7z not installed)
        if not result["success"] and suffix == ".zip":
            if is_zip_encrypted(archive_path):
                if password:
                    try:
                        with zipfile.ZipFile(archive_path, "r") as zf:
                            zf.extractall(target_dir, pwd=password.encode("utf-8"))
                        result["success"] = True
                    except RuntimeError:
                        result["is_encrypted"] = True
                        return result
                else:
                    result["is_encrypted"] = True
                    return result
            else:
                with zipfile.ZipFile(archive_path, "r") as zf:
                    zf.extractall(target_dir)
                result["success"] = True

        # 3. Tar / Gzip / Bzip2 / XZ
        elif not result["success"] and (suffix in {".tar", ".gz", ".bz2", ".xz", ".tgz", ".tbz2", ".txz"} or ".tar." in name_lower):
            with tarfile.open(archive_path, "r:*") as tf:
                try:
                    tf.extractall(target_dir, filter="data")
                except TypeError:
                    tf.extractall(target_dir)
            result["success"] = True

        # 4. Generic fallback: 7z CLI first, then shutil.unpack_archive
        elif not result["success"]:
            ok, encrypted = _extract_with_7z(archive_path, target_dir, password=password)
            if ok:
                result["success"] = True
            elif encrypted:
                result["is_encrypted"] = True
                return result
            else:
                try:
                    shutil.unpack_archive(str(archive_path), str(target_dir))
                    result["success"] = True
                except Exception as e:
                    logger.warning(f"Could not unpack {archive_path.name}: {e}")
                    return result

    except Exception as e:
        logger.error(f"Failed to extract {archive_path.name}: {e}")
        return result

    # Scan and classify all extracted files recursively in natural order
    all_files = natsorted(
        (item for item in target_dir.rglob("*") if item.is_file() and item.stat().st_size > 0),
        key=lambda p: p.name
    )
    for item in all_files:
        ext = item.suffix.lower()
        if ext in VIDEO_EXTENSIONS:
            result["videos"].append(item)
        elif ext in IMAGE_EXTENSIONS:
            result["images"].append(item)
        else:
            result["others"].append(item)

    return result


async def async_extract_archive(archive_path: Path, task_id: str, password: str = None) -> dict:
    """Async non-blocking wrapper for archive extraction."""
    return await asyncio.to_thread(extract_archive, archive_path, task_id, password)
