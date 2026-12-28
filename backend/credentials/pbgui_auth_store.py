"""PBGui password hashing, legacy migration and local owner recovery."""

if __name__ == "__main__" and not __package__:
    import sys
    from pathlib import Path

    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from contextlib import contextmanager
import getpass
import hmac
import os
from pathlib import Path
import stat
import sys
import warnings
from uuid import UUID

from argon2 import PasswordHasher, Type, extract_parameters
from argon2.exceptions import HashingError, InvalidHashError, VerificationError, VerifyMismatchError
import toml

from backend.core.file_lock import advisory_directory_lock
from backend.core.secure_files import atomic_write_private_text, ensure_private_directory, read_regular_file_nofollow

SERVICE = "AuthStore"
_HASHER = PasswordHasher(time_cost=3, memory_cost=65536, parallelism=4, type=Type.ID)
_LEGACY_DEFAULT = "PBGui$Bot!"


@contextmanager
def auth_transaction(root: Path):
    """Serialize login, password rotation and token refresh across local processes."""
    fd = os.open(root, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        with advisory_directory_lock(fd):
            yield
    finally:
        os.close(fd)


def password_settings(password: str, *, disabled: bool = False) -> dict:
    """Build the complete password configuration without retaining plaintext."""
    if disabled:
        return {"auth_mode": "disabled"}
    if not password:
        raise ValueError("A nonempty password is required.")
    settings = {"auth_mode": "password", "password_hash": _HASHER.hash(password)}
    if password == _LEGACY_DEFAULT:
        settings["legacy_default"] = True
    return settings


def verify_password(encoded: str, password: str) -> bool:
    """Use the library's Argon2id verifier for the submitted password."""
    try:
        return _HASHER.verify(encoded, password)
    except VerifyMismatchError:
        return False
    except (InvalidHashError, VerificationError) as exc:
        raise ValueError("Invalid password hash.") from exc


def write_settings(path: Path, settings: dict) -> None:
    """Atomically persist an owner-only configuration under the installation root."""
    if path.parent.parent.is_symlink() or "password" in settings:
        raise ValueError("Unsafe authentication settings.")
    ensure_private_directory(path.parent)
    atomic_write_private_text(path, toml.dumps(settings))


def _read_settings(path: Path) -> dict:
    """Reject unreadable files, links and invalid formats without leaking TOML contents."""
    raw = read_regular_file_nofollow(path, path.parent.parent, max_bytes=65536)
    return toml.loads(raw.decode("utf-8"))


def load_settings(path: Path) -> dict:
    """Migrate the current file once, rechecking under lock before replacing it."""
    settings = _read_settings(path)
    if "password" in settings:
        with auth_transaction(path.parents[2]):
            settings = _read_settings(path)
            if "password" in settings:
                password = settings.pop("password")
                if not isinstance(password, str) or "password_hash" in settings:
                    raise ValueError("Ambiguous authentication settings.")
                mode = settings.get("auth_mode", "password" if password else "disabled")
                if not isinstance(mode, str) or mode.strip().lower() not in {"password", "disabled"}:
                    raise ValueError("Invalid authentication mode.")
                settings.pop("legacy_default", None)
                settings.update(password_settings(password, disabled=mode.strip().lower() == "disabled"))
                write_settings(path, settings)
    mode = settings.get("auth_mode")
    if mode == "disabled" and "password_hash" not in settings:
        return settings
    encoded = settings.get("password_hash")
    if mode != "password" or not isinstance(encoded, str) or not encoded.isascii():
        raise ValueError("Invalid authentication settings.")
    params = extract_parameters(encoded)
    if (params.type != Type.ID or params.version != 19 or not 1 <= params.parallelism <= 4
            or not 1 <= params.time_cost <= 3 or not 8 * params.parallelism <= params.memory_cost <= 65536
            or params.hash_len != 32 or params.salt_len != 16):
        raise ValueError("Invalid password hash parameters.")
    return settings


def install_password(root: Path, password: str) -> None:
    """Install a fresh master password using the target environment's dependencies."""
    with auth_transaction(root):
        write_settings(root / "data/auth/secrets.toml", password_settings(password))


def _check_owner(root: Path) -> None:
    """Allow only the installation owner and reject redirected storage paths."""
    for path in (root, root / "data", root / "data/auth", root / "data/api_tokens",
                 root / "data/auth/secrets.toml"):
        try:
            info = path.lstat()
        except FileNotFoundError:
            if path == root:
                raise
            continue
        expected = stat.S_ISREG if path.name == "secrets.toml" else stat.S_ISDIR
        if info.st_uid != os.geteuid() or not expected(info.st_mode):
            raise PermissionError("Run as the installation owner using ordinary files and directories.")


def session_ids(root: Path) -> list[str]:
    """List only canonical PBGui session filenames, propagating access errors."""
    directory = root / "data/api_tokens"
    try:
        info = directory.lstat()
    except FileNotFoundError:
        return []
    if not stat.S_ISDIR(info.st_mode) or info.st_uid != os.geteuid():
        raise PermissionError("Invalid session directory.")
    tokens = []
    for path in directory.iterdir():
        if path.suffix != ".json":
            continue
        try:
            identifier = UUID(path.stem)
        except ValueError:
            continue
        if identifier.version == 4 and str(identifier) == path.stem:
            tokens.append(path.stem)
    return tokens


def reset_password(root: Path) -> None:
    """Read a new password privately and invalidate sessions before publishing it."""
    _check_owner(root)
    if not sys.stdin.isatty():
        raise ValueError("An interactive terminal is required.")
    with warnings.catch_warnings():
        warnings.simplefilter("error", getpass.GetPassWarning)
        password = getpass.getpass("New password: ")
        confirmation = getpass.getpass("Confirm new password: ")
    if not hmac.compare_digest(password.encode(), confirmation.encode()):
        raise ValueError("Passwords do not match.")
    settings = password_settings(password)
    with auth_transaction(root):
        _check_owner(root)
        path = root / "data/auth/secrets.toml"
        ensure_private_directory(path.parent)
        for token in session_ids(root):
            (root / "data/api_tokens" / f"{token}.json").unlink(missing_ok=True)
        write_settings(path, settings)


def main() -> int:
    """Expose recovery only through a local interactive terminal."""
    if sys.argv[1:] != ["reset-password"]:
        sys.stderr.write("Usage: ./pbgui.sh reset-password\n")
        return 2
    try:
        reset_password(Path(__file__).resolve().parents[2])
    except ValueError as exc:
        sys.stderr.write(f"Reset failed. {exc}\n")
        return 1
    except (EOFError, KeyboardInterrupt, getpass.GetPassWarning):
        sys.stderr.write("\nReset cancelled. A private terminal is required.\n")
        return 1
    except (OSError, RuntimeError, HashingError):
        sys.stderr.write("Reset failed. Check installation ownership, permissions and storage.\n")
        return 1
    sys.stdout.write("Password authentication enabled. All existing sessions revoked.\n")
    return 0


if __name__ == "__main__":
    sys.exit(main())
