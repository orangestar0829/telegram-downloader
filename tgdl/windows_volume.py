"""Resolve actual Windows volume identities, including mounted folders."""
import ctypes
import ntpath
import os
import stat
from ctypes import wintypes
from functools import lru_cache
from pathlib import Path

_MOUNT_POINT_TAG = 0xA0000003  # IO_REPARSE_TAG_MOUNT_POINT, also used by junctions.


@lru_cache(maxsize=1)
def _volume_api():
    kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
    path_for = kernel32.GetVolumePathNameW
    name_for = kernel32.GetVolumeNameForVolumeMountPointW
    for function in (path_for, name_for):
        function.argtypes = (wintypes.LPCWSTR, wintypes.LPWSTR, wintypes.DWORD)
        function.restype = wintypes.BOOL
    return path_for, name_for


def windows_volume_guid(path: Path) -> str | None:
    """Local volume GUID, not a drive letter or a possibly duplicated serial.

    Some remote providers expose no GUID. Never turn two failed lookups
    into evidence that the two paths are on the same volume.
    """
    path_for, name_for = _volume_api()
    # Win32 expects an absolute path and sufficient space for a long mount path.
    mount = ctypes.create_unicode_buffer(32768)
    guid = ctypes.create_unicode_buffer(64)
    if (path_for(str(path.absolute()), mount, len(mount))
            and name_for(mount.value.rstrip("\\") + "\\", guid, len(guid))):
        return guid.value.casefold() or None
    return None


@lru_cache(maxsize=1)
def _mount_paths_api():
    function = ctypes.WinDLL("kernel32", use_last_error=True).GetVolumePathNamesForVolumeNameW
    function.argtypes = (wintypes.LPCWSTR, wintypes.LPWSTR, wintypes.DWORD,
                         ctypes.POINTER(wintypes.DWORD))
    function.restype = wintypes.BOOL
    return function


def _mount_key(name: str) -> str:
    # Compare lexical Windows paths, not resolved targets: a junction could
    # resolve to an otherwise valid mount but must never inherit its status.
    return ntpath.normcase(name).removeprefix("\\\\?\\").rstrip("\\")


def is_registered_windows_mount(path: Path) -> bool:
    """Prove that this exact user-configured directory is a local mounted volume."""
    if os.name != "nt":
        return False
    try:
        info = path.lstat()
    except (FileNotFoundError, NotADirectoryError):
        return False
    if not (stat.S_ISDIR(info.st_mode)
            and getattr(info, "st_file_attributes", 0) & stat.FILE_ATTRIBUTE_REPARSE_POINT
            and getattr(info, "st_reparse_tag", 0) == _MOUNT_POINT_TAG):
        return False
    mount = str(path.absolute()).replace("/", "\\").rstrip("\\") + "\\"
    _, name_for = _volume_api()
    guid = ctypes.create_unicode_buffer(64)
    if not name_for(mount, guid, len(guid)) or not guid.value:
        return False
    # A directory junction has the same reparse tag. The native volume
    # mount manager must also list this precise path as a mount for the GUID.
    # Reject inconclusive results (SMB, inaccessible volumes, aliases).
    names = ctypes.create_unicode_buffer(32768)
    used = wintypes.DWORD()
    if not _mount_paths_api()(guid.value, names, len(names), ctypes.byref(used)):
        return False
    key = _mount_key(mount)
    return any(_mount_key(name) == key for name in names[:used.value].split("\0") if name)
