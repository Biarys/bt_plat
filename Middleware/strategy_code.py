"""
Strategy code as it is on disk now, so an edit shows without restarting the server.

The .py files under the code folder (BT_CODE, default the folder the server was started in) are
watched. version() changes when one of them is saved, and load_strategy imports them again then.
Backtest and Middleware are not imported again: the server itself runs on them, so a change there
reaches the server only by a restart. New worker processes and the preview always read everything
from disk.
"""
import hashlib
import importlib
import os
import sys
import threading

_SKIPPED_FOLDERS = {"__pycache__", "node_modules", "venv", "runs"}
_OWN_PACKAGES = {"Backtest", "Middleware", "__main__"}
_lock = threading.Lock()
# version() when the strategies were last imported
_imported = None


def _files():
    """{path: (time saved, size)} of the .py files under the code folder."""
    files = {}
    folders = [os.environ.get("BT_CODE") or os.getcwd()]
    while folders:
        try:
            entries = list(os.scandir(folders.pop()))
        except OSError:
            continue
        for entry in entries:
            try:
                if entry.is_dir(follow_symlinks=False):
                    if not entry.name.startswith(".") and entry.name not in _SKIPPED_FOLDERS:
                        folders.append(entry.path)
                elif entry.name.endswith(".py"):
                    stat = entry.stat()
                    files[_path(entry.path)] = (stat.st_mtime_ns, stat.st_size)
            except OSError:
                # deleted since it was listed, as editors do when they save
                continue
    return files


def _path(path):
    return os.path.normcase(os.path.abspath(path))


def _version(files):
    return hashlib.sha1(repr(sorted(files.items())).encode()).hexdigest()[:12]


def version():
    """A text that changes when a .py file under the code folder is saved, added or deleted."""
    return _version(_files())


def load_strategy(path):
    """The class at module:Class, from the code on disk now. ValueError if it can't be loaded."""
    global _imported
    module, _, name = (path or "").partition(":")
    with _lock:
        files = _files()
        current = _version(files)
        if _imported is not None and current != _imported:
            # forget every watched module, not only the strategy's: it may import others
            for key, loaded in list(sys.modules.items()):
                file = getattr(loaded, "__file__", None)
                if file and key.split(".")[0] not in _OWN_PACKAGES and _path(file) in files:
                    del sys.modules[key]
            importlib.invalidate_caches()
        _imported = current
        try:
            return getattr(importlib.import_module(module), name)
        # the code can fail in any way while it is being written
        except Exception as error:
            raise ValueError(f"can't load strategy {path!r}, a module:Class: "
                             f"{type(error).__name__}: {error}") from error


def strategy_source(path):
    """
    (file, content) of the file a strategy is in, content as bytes. (None, None) if it can't be
    loaded. Only that file: a change in another one it imports doesn't show.
    """
    try:
        name = os.path.abspath(sys.modules[load_strategy(path).__module__].__file__)
        with open(name, "rb") as file:
            return name, file.read()
    except (ValueError, KeyError, AttributeError, TypeError, OSError):
        return None, None


def source_hash(content):
    return hashlib.sha1(content).hexdigest()[:12]


def code_hash(path):
    """Hash of the file a strategy is in, or None if it can't be loaded."""
    _, content = strategy_source(path)
    return None if content is None else source_hash(content)
