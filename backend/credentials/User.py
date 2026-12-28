import json
import socket
import hashlib
import os
import uuid
from functools import wraps
from pathlib import Path
from datetime import datetime, timezone
from backend.credentials.api_key_state import strip_runtime_extra
from backend.core.logging_helpers import human_log as _log
from backend.credentials.pb7_api_keys import PB7ApiKeysConflictError, PB7ApiKeysMergeWriter, configured_pb7_keys_path, exchange_payload
from backend.core.file_lock import advisory_file_lock
from backend.core import pbgui_purefunc
from backend.core.pbgui_purefunc import pb7dir, PBGDIR, is_pb7_installed
from backend.core.secure_files import (
    atomic_write_private_bytes,
    ensure_private_directory,
    ensure_private_directory_tree,
    read_regular_file_nofollow,
)

SERVICE = "User"

_API_KEY_SECRET_FIELDS = frozenset({
    "key",
    "apiKey",
    "api_key",
    "secret",
    "api_secret",
    "passphrase",
    "password",
    "private_key",
    "privateKey",
})


class ApiKeysPublicationError(RuntimeError):
    """Credentials were persisted, but publication/projection still needs retry."""


class ApiKeysPersistenceUnavailableError(RuntimeError):
    """The authoritative PB7 credential store is unavailable."""


def _serialized_exchange_save(func):
    """Keep local saves and cluster projection in one cross-process transaction."""
    @wraps(func)
    def wrapped(self, *args, **kwargs):
        from master.cluster_state import default_cluster_root
        from backend.cluster.cluster_sync_command import _materialize_api_keys

        if not self.api7_path or not is_pb7_installed() or not Path(self.api7_path).parent.is_dir():
            raise ApiKeysPersistenceUnavailableError("PB7 is not installed/configured; credentials were not saved")
        root = default_cluster_root(Path(PBGDIR))
        pending = root.parent / "credentials" / "exchange_publication.pending"
        with advisory_file_lock(Path(PBGDIR) / "data" / "api-keys" / ".write"):
            ensure_private_directory(pending.parent)
            result = func(self, *args, **kwargs)
            try:
                pending.unlink()
                preview = _materialize_api_keys(root, write=False)
                if preview.get("can_apply"):
                    _materialize_api_keys(root, write=True)
                elif preview.get("status") != "current":
                    raise RuntimeError("Local exchange-key projection is unavailable")
            except Exception:
                _log(SERVICE, "Credentials saved; local exchange-key projection requires retry", level="ERROR")
                raise ApiKeysPublicationError(
                    "Credentials saved; local projection is pending. PBCluster will retry; reload before editing again."
                ) from None
            return result
    return wrapped


def _exchange_publication_hash(payload: dict) -> str:
    """Identify an exchange snapshot, including its generation but excluding TradFi."""
    return hashlib.sha256(_canonical_json_bytes(exchange_payload(payload))).hexdigest()


def _exchange_publication_committed(intent: dict, payload: dict) -> bool:
    """Prove a pending write committed, or reject an unrelated credential snapshot."""
    if (
        not isinstance(intent, dict)
        or intent.get("version") != 1
        or not isinstance(intent.get("before_pending"), bool)
        or any(
            not isinstance(intent.get(key), str)
            or len(intent[key]) != 64
            or any(char not in "0123456789abcdef" for char in intent[key])
            for key in ("before_hash", "after_hash")
        )
        or intent["before_hash"] == intent["after_hash"]
    ):
        raise RuntimeError("Invalid exchange publication intent")
    current_hash = _exchange_publication_hash(payload)
    if current_hash == intent.get("after_hash"):
        return True
    if current_hash == intent.get("before_hash"):
        return intent.get("before_pending") is True
    raise PB7ApiKeysConflictError("Exchange publication intent conflicts with credential storage")


class User:
    def __init__(self):
        self._name = None
        self._exchange = None
        self._key = None
        self._secret = None
        self._passphrase = None
        # CCXT/pb7 passthrough fields (optional)
        self._quote = None
        self._options = None
        self._extra = {}
        # Hyperliquid
        self._wallet_address = None
        self._private_key = None
        self._is_vault = False
    
    @property
    def name(self): return self._name
    @property
    def key(self): return self._key
    @property
    def secret(self): return self._secret
    @property
    def passphrase(self): return self._passphrase
    @property
    def exchange(self): return self._exchange
    @property
    def wallet_address(self): return self._wallet_address
    @property
    def private_key(self): return self._private_key
    @property
    def is_vault(self): return self._is_vault
    @property
    def quote(self): return self._quote
    @property
    def options(self): return self._options
    @property
    def extra(self): return self._extra

    @name.setter
    def name(self, new_name):
        self._name = new_name
    @exchange.setter
    def exchange(self, new_exchange):
        self._exchange = new_exchange
    @key.setter
    def key(self, new_key):
        self._key = new_key
    @secret.setter
    def secret(self, new_secret):
        self._secret = new_secret
    @passphrase.setter
    def passphrase(self, new_passphrase):
        self._passphrase = new_passphrase
    @wallet_address.setter
    def wallet_address(self, new_wallet_address):
        self._wallet_address = new_wallet_address
    @private_key.setter
    def private_key(self, new_private_key):
        self._private_key = new_private_key
    @is_vault.setter
    def is_vault(self, new_is_vault):
        self._is_vault = new_is_vault
    @quote.setter
    def quote(self, new_quote):
        self._quote = new_quote
    @options.setter
    def options(self, new_options):
        self._options = new_options
    @extra.setter
    def extra(self, new_extra):
        self._extra = new_extra


class Users:
    def __init__(self):
        self.users = []
        self.index = 0
        target = configured_pb7_keys_path(pb7dir(), PBGDIR)
        self.api7_path = str(target) if target else ""
        self.api_backup = Path(f'{PBGDIR}/data/api-keys')
        self._top_level_extras = {}
        self._loaded_api_serial = 0
        self.load()
    
    def __iter__(self):
        return iter(self.users)

    def __next__(self):
        if self.index > len(self.users):
            raise StopIteration
        self.index += 1
        return next(self)
    
    def list(self):
        return list(map(lambda c: c.name, self.users))

    @property
    def api_meta(self) -> dict:
        """Return _api_serial / _api_ts / _api_by from the loaded file."""
        return {
            "api_serial": self._top_level_extras.get("_api_serial", 0),
            "api_ts":     self._top_level_extras.get("_api_ts"),
            "api_by":     self._top_level_extras.get("_api_by"),
        }
    
    def list_v7(self):
        from backend.market.Exchange import V7
        return list(map(lambda c: c.name, filter(lambda c: c.exchange in V7.list(), self.users)))

    def default(self):
        if self.users:
            return self.users[0].name
        else:
            return None

    def has_user(self, user: User):
        for u in self.users:
            if u != user and u.name == user.name:
                return True
        return False

    def remove_user(self, name: str):
        for user in self.users:
            if user.name == name:
                self.users.remove(user)
                self.save()

    def find_user(self, name: str):
        for user in self.users:
            if user.name == name:
                return user

    def find_exchange(self, name: str):
        for user in self.users:
            if user.name == name:
                return user.exchange

    def find_exchange_user(self, exchange: str):
        for user in self.users:
            if user.exchange == exchange:
                return user.name
    
    @property
    def tradfi(self) -> dict:
        """TradFi data provider config (alpaca, polygon, etc.) for stock perps backtesting."""
        val = self._top_level_extras.get("tradfi", {})
        return val if isinstance(val, dict) else {}

    @tradfi.setter
    def tradfi(self, value: dict):
        if value:
            self._top_level_extras["tradfi"] = value
        else:
            self._top_level_extras.pop("tradfi", None)

    def find_binance_user(self):
        for user in self.users:
            if user.exchange == "binance":
                if user.key and user.secret:
                    if len(user.key) > 20 and len(user.secret) > 20:
                        return user
        return None

    def find_binance_users(self):
        users = []
        for user in self.users:
            if user.exchange == "binance":
                if user.key and user.secret:
                    if len(user.key) > 20 and len(user.secret) > 20:
                        users.append(user)
        if users:
            return users
        return None

    def find_bitget_users(self):
        users = []
        for user in self.users:
            if user.exchange == "bitget":
                if user.key and user.secret and user.passphrase:
                    if len(user.key) > 20 and len(user.secret) > 20 and len(user.passphrase) > 20:
                        users.append(user)
        if users:
            return users                        
        return None

    def load(self):
        self.users = []
        users: dict = {}
        self._top_level_extras = {}
        self._loaded_api_serial = 0
        try:
            if self.api7_path and Path(self.api7_path).exists():
                with Path(self.api7_path).open(encoding="UTF-8") as f:
                    loaded = json.load(f)
                    if not isinstance(loaded, dict):
                        raise ValueError(
                            f"{self.api7_path} has invalid format: expected JSON object at top-level"
                        )
                    users = loaded
        except Exception as e:
            raise ValueError(f"Failed to load api-keys: {self.api7_path}: {e}")

        if not isinstance(users, dict):
            raise ValueError("api-keys data has invalid format: expected JSON object")

        def _get_first(dct: dict, keys: list[str]):
            for k in keys:
                if k in dct and dct[k] is not None:
                    return dct[k]
            return None

        for user_name, user_data in users.items():
            if user_name == "tradfi":
                continue
            if user_name == "referrals" or str(user_name).startswith("_"):
                self._top_level_extras[user_name] = user_data
                continue

            if not isinstance(user_data, dict):
                raise ValueError(
                    f"api-keys entry '{user_name}' has invalid format: expected object with 'exchange', got {type(user_data).__name__}"
                )

            if "exchange" in user_data:
                my_user = User()
                my_user.name = user_name
                if my_user.name not in self.list():
                    my_user.exchange = user_data["exchange"]

                    # Accept both PBGui-style and CCXT/pb7-style aliases
                    my_user.key = _get_first(user_data, ["key", "apiKey", "api_key"])
                    my_user.secret = _get_first(user_data, ["secret"])
                    my_user.passphrase = _get_first(user_data, ["passphrase", "password"])
                    my_user.wallet_address = _get_first(user_data, ["wallet_address", "walletAddress", "wallet"])
                    my_user.private_key = _get_first(user_data, ["private_key", "privateKey"])
                    if "is_vault" in user_data:
                        my_user.is_vault = user_data["is_vault"]

                    # Optional passthrough fields used by pb7/ccxt
                    if "quote" in user_data:
                        my_user.quote = user_data["quote"]
                    if "options" in user_data:
                        if isinstance(user_data["options"], dict):
                            my_user.options = user_data["options"]
                        else:
                            # Preserve invalid/unexpected types without crashing
                            my_user.options = None

                    # Preserve unknown fields so editing in PBGui doesn't break pb7 configs
                    canonical_keys = {
                        "exchange",
                        "key",
                        "apiKey",
                        "api_key",
                        "secret",
                        "passphrase",
                        "password",
                        "wallet_address",
                        "walletAddress",
                        "wallet",
                        "private_key",
                        "privateKey",
                        "is_vault",
                        "quote",
                        "options",
                    }
                    extras = {k: v for k, v in user_data.items() if k not in canonical_keys}
                    if "options" in user_data and not isinstance(user_data.get("options"), dict):
                        extras["options"] = user_data.get("options")
                    my_user.extra = extras
                    self.users.append(my_user)
        self.users.sort(key=lambda x: x.name)
        self._loaded_api_serial = int(self._top_level_extras.get("_api_serial") or 0)

    @_serialized_exchange_save
    def save(self):
        """Persist exchange credentials and require publication before reporting success."""
        save_users = dict(self._top_level_extras) if isinstance(self._top_level_extras, dict) else {}

        # Migrate old sync field names → new api field names (one-time, transparent)
        for old, new in (("_sync_serial", "_api_serial"),
                         ("_sync_ts", "_api_ts"),
                         ("_sync_by", "_api_by")):
            if old in save_users and new not in save_users:
                save_users[new] = save_users.pop(old)
            elif old in save_users:
                del save_users[old]

        # Bump api serial and record editor metadata
        save_users["_api_serial"] = self._loaded_api_serial + 1
        save_users["_api_ts"] = datetime.now(timezone.utc).isoformat()
        save_users["_api_by"] = socket.gethostname()

        for user in self.users:
            save_users[user.name] = ({
                        "exchange": user.exchange
                    })
            if user.key:
                save_users[user.name]["key"] = user.key
            if user.secret:
                save_users[user.name]["secret"] = user.secret
            if user.passphrase:
                save_users[user.name]["passphrase"] = user.passphrase
            if user.wallet_address:
                save_users[user.name]["wallet_address"] = user.wallet_address
            if user.private_key:
                save_users[user.name]["private_key"] = user.private_key
            if user.exchange == "hyperliquid":
                save_users[user.name]["is_vault"] = user.is_vault
            if user.quote:
                save_users[user.name]["quote"] = user.quote
            if isinstance(user.options, dict) and user.options:
                save_users[user.name]["options"] = user.options
            clean_extra = strip_runtime_extra(user.extra)
            if clean_extra:
                for k, v in clean_extra.items():
                    if k not in save_users[user.name]:
                        save_users[user.name][k] = v
        # Backup api-keys and save new version
        date = datetime.now().strftime("%Y-%m-%d_%H-%M-%S")
        ensure_private_directory(self.api_backup)

        # Backup api-keys7 and save new version
        if is_pb7_installed():
            destination = Path(f'{self.api_backup}/api-keys7_{date}.json')
            writer = PB7ApiKeysMergeWriter(
                Path(self.api7_path),
                Path(PBGDIR) / "data" / "credentials" / "pb7_projection.json",
            )
            pending = writer.projection_status_path.with_name("exchange_publication.pending")
            with writer._locked():
                before = writer.read()
                if int(before.get("_api_serial") or 0) != self._loaded_api_serial:
                    raise PB7ApiKeysConflictError("Exchange API-key generation changed before save")
                previous = (
                    read_regular_file_nofollow(pending, pending.parent) if pending.exists() else None
                )
                intent = {
                    "version": 1,
                    "before_hash": _exchange_publication_hash(before),
                    "after_hash": _exchange_publication_hash(save_users),
                    "before_pending": (
                        _exchange_publication_committed(json.loads(previous), before) if previous else False
                    ),
                }
                try:
                    atomic_write_private_bytes(pending, json.dumps(intent, indent=4).encode("utf-8"))
                    merged = writer.write_exchange_payload(
                        save_users,
                        expected_generation=self._loaded_api_serial,
                        backup_path=destination if Path(self.api7_path).exists() else None,
                    )
                except Exception:
                    try:
                        if _exchange_publication_hash(writer.read()) == intent["before_hash"]:
                            if previous is None:
                                pending.unlink(missing_ok=True)
                            else:
                                atomic_write_private_bytes(pending, previous)
                    except Exception:
                        _log(SERVICE, "Could not resolve failed exchange write; publication intent retained", level="ERROR")
                    raise
            self._loaded_api_serial = int(save_users["_api_serial"])
            self._top_level_extras.update({
                "_api_serial": save_users["_api_serial"],
                "_api_ts": save_users["_api_ts"],
                "_api_by": save_users["_api_by"],
            })
            _record_cluster_api_keys_update(exchange_payload(merged))
        else:
            raise ApiKeysPersistenceUnavailableError("PB7 is not installed/configured; credentials were not saved")


def _record_cluster_api_keys_update(payload: dict, cluster_root: Path | None = None) -> None:
    """Publish exchange credentials, surfacing failures for durable retry."""

    try:
        from master.cluster_state import append_operation, default_cluster_root, ensure_local_identity, rebuild_materialized_state

        cluster_root = cluster_root or default_cluster_root(Path(PBGDIR))
        ensure_local_identity(cluster_root, role="master", pbname=_cluster_pbname())
        payload = exchange_payload(payload)
        raw_secret = json.dumps(payload, indent=4).encode("utf-8")
        redacted = _redact_api_keys_payload(payload)
        raw_payload = _canonical_json_bytes(redacted)
        payload_hash = _write_cluster_blob(cluster_root / "config_blobs", raw_payload, secret=False)
        secret_blob_hash = _write_cluster_blob(cluster_root / "secret_blobs", raw_secret, secret=True)
        append_operation(
            cluster_root,
            "UPSERT_API_KEYS",
            {
                "api_serial": int(payload.get("_api_serial") or 1),
                "payload_hash": payload_hash,
                "secret_blob_hash": secret_blob_hash,
                "sanitized": True,
                "credential_protocol_version": 2,
            },
        )
        state = rebuild_materialized_state(cluster_root)
        if (state.get("desired_state", {}).get("api_keys") or {}).get("secret_blob_hash") != secret_blob_hash:
            raise RuntimeError("Published exchange credentials are not the current desired state")
    except Exception:
        _log(SERVICE, "Credentials saved; Cluster API-key publication requires retry", level="ERROR")
        raise ApiKeysPublicationError(
            "Credentials saved; cluster publication is pending. PBCluster will retry; reload before editing again."
        ) from None


def _redact_api_keys_payload(value):
    """Return API-key JSON with credential values removed for non-secret hash metadata."""

    if isinstance(value, dict):
        result = {}
        for key, item in value.items():
            if str(key) in _API_KEY_SECRET_FIELDS:
                result[key] = "<redacted>" if item not in {None, ""} else item
            else:
                result[key] = _redact_api_keys_payload(item)
        return result
    if isinstance(value, list):
        return [_redact_api_keys_payload(item) for item in value]
    return value


def _canonical_json_bytes(value) -> bytes:
    """Return canonical JSON bytes for Cluster Sync content hashes."""

    return json.dumps(value, sort_keys=True, separators=(",", ":")).encode("utf-8")


def _write_cluster_blob(base_dir: Path, raw: bytes, *, secret: bool) -> str:
    """Write one content-addressed Cluster Sync blob atomically."""

    digest = hashlib.sha256(raw).hexdigest()
    target = Path(base_dir) / "sha256" / digest[:2] / f"{digest}.json"
    if secret:
        ensure_private_directory_tree(Path(base_dir), target.parent)
        atomic_write_private_bytes(target, raw)
        return f"sha256:{digest}"
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp = target.with_name(f"{target.name}.{os.getpid()}.{uuid.uuid4().hex}.tmp")
    mode = 0o600 if secret else 0o644
    try:
        tmp.write_bytes(raw)
        os.chmod(tmp, mode)
        os.replace(tmp, target)
        os.chmod(target, mode)
    finally:
        tmp.unlink(missing_ok=True)
    return f"sha256:{digest}"


def _cluster_pbname() -> str:
    """Return the configured PBGui name for Cluster Sync identity creation."""

    try:
        snapshot = pbgui_purefunc.load_ini_snapshot()
        if snapshot.has_option("main", "pbname"):
            value = snapshot.get("main", "pbname").strip()
            if value:
                return value
    except Exception:
        pass
    return socket.gethostname()
