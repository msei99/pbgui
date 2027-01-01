"""Typed PB9 parameter edits shared by result variants and reviewed config saves."""
import copy
import json
import re

from fastapi import HTTPException

_SECTIONS = {'bot', 'backtest', 'optimize', 'live', 'logging', 'monitor', 'coin_overrides'}
_PROTECTED = {'pbgui', 'config_version', 'base_dir', 'path', 'source', 'user', 'username',
              'account_id', 'wallet_address', 'organillo_csv', 'organillo_sha256', 'dir', 'file', 'directory'}
_SECRET = ('apikey', 'password', 'privatekey', 'secret', 'token', 'credential',
           'authorization', 'cookie', 'sshkey')


def _protected(key):
    """Keep file/runtime bindings and credentials outside parameter editing."""
    name = str(key).lower()
    plain = re.sub(r'[^a-z0-9]', '', name)
    return (name in _PROTECTED or name.endswith(('_path', '_dir', '_file', '_directory'))
            or any(part in plain for part in _SECRET))


def _safe_tree(value, depth=0):
    """Bound nesting and reject protected fields even inside whole-object replacements."""
    if depth > 32:
        raise HTTPException(422, 'Parameter value is nested too deeply')
    if isinstance(value, dict):
        for key, item in value.items():
            if not isinstance(key, str) or _protected(key):
                raise HTTPException(422, 'Credentials, paths and runtime bindings are protected')
            _safe_tree(item, depth + 1)
    elif isinstance(value, list):
        for item in value:
            _safe_tree(item, depth + 1)


def _parts(path):
    """Accept dotted keys or JSON pointers, including explicit list indices."""
    if not isinstance(path, str) or not 1 <= len(path) <= 512:
        raise HTTPException(422, 'Specify a bounded config parameter path')
    if path.startswith('/'):
        if re.search(r'~(?![01])', path):
            raise HTTPException(422, 'Invalid JSON pointer escape')
        parts = [p.replace('~1', '/').replace('~0', '~') for p in path[1:].split('/')]
    else:
        parts = path.split('.')
    if (not 2 <= len(parts) <= 32 or parts[0] not in _SECTIONS
            or any(not p or p in {'.', '..'} or '/' in p or '\\' in p
                   or any(ord(c) < 32 for c in p) or _protected(p) for p in parts)):
        raise HTTPException(422, 'Use native config parameters; credentials, paths and runtime metadata are protected')
    return parts


def _read(value, parts):
    """Traverse exact dictionary keys and canonical in-range list indices."""
    for key in parts:
        if isinstance(value, dict) and key in value:
            value = value[key]
        elif isinstance(value, list) and re.fullmatch(r'0|[1-9][0-9]*', key) and int(key) < len(value):
            value = value[int(key)]
        else:
            raise KeyError(key)
    return value


def replace_parameter(source, path, value, *, template=None):
    """Return one sparse edit; callers must validate the whole config natively before use."""
    parts = _parts(path)
    try:
        encoded = json.dumps(value, allow_nan=False, separators=(',', ':'))
    except (ValueError, TypeError, OverflowError, RecursionError) as exc:
        raise HTTPException(422, 'Use finite JSON parameter values') from exc
    if len(encoded.encode('utf-8')) > 1024 * 1024:
        raise HTTPException(422, 'Parameter value is too large')
    _safe_tree(value)
    metadata = None

    def native_metadata():
        """Resolve registry/defaults only for absent or ambiguous nullable/numeric fields."""
        nonlocal metadata
        if metadata is None:
            metadata = template() if callable(template) else (template or {})
        return metadata

    def native_field():
        """Use declared types instead of inferring float fields from integer defaults."""
        return next((field for field in native_metadata().get('fields', [])
                     if field.get('path') == parts), None)

    present = True
    try:
        old = _read(source, parts)
    except KeyError:
        present = False
        try:
            defaults = native_metadata()
            old = _read(defaults.get('template', defaults), parts)
        except KeyError as exc:
            raise HTTPException(422, 'Parameter is absent from the source and native template') from exc
    _safe_tree(old)
    field = native_field() if (not present or old is None or value is None
                                or type(old) is int and type(value) is float) else None
    if field:
        kind = ('boolean' if type(value) is bool else 'integer' if type(value) is int
                else 'float' if type(value) is float else 'string' if isinstance(value, str)
                else 'array' if isinstance(value, list) else 'object' if isinstance(value, dict) else None)
        types = field.get('types', [])
        valid = (field.get('nullable') is True if value is None else kind in types
                 or kind == 'integer' and 'float' in types)
        if not valid:
            raise HTTPException(422, 'Preserve the native registry type and nullability')
    elif old is not None and value is not None:
        same_type = type(old) is type(value) or type(old) is float and type(value) is int
        if not same_type:
            raise HTTPException(422, 'Preserve the native parameter type; no boolean/number coercion')
    elif value is None and old is not None:
        raise HTTPException(422, 'Native metadata must confirm that this parameter is nullable')
    if present and old == value and type(old) is type(value):
        raise HTTPException(422, 'Parameter needs a different value')
    config = copy.deepcopy(source)
    parent = config
    for key in parts[:-1]:
        if isinstance(parent, dict):
            parent = parent.setdefault(key, {})
        elif isinstance(parent, list):
            parent = parent[int(key)]
        else:
            raise HTTPException(422, 'Parameter parent is not a config container')
    if isinstance(parent, list):
        parent[int(parts[-1])] = copy.deepcopy(value)
    elif isinstance(parent, dict):
        parent[parts[-1]] = copy.deepcopy(value)
    else:
        raise HTTPException(422, 'Parameter parent is not a config container')
    json.dumps(config, allow_nan=False)
    detail = {'path': '.'.join(parts), 'before': copy.deepcopy(old), 'after': copy.deepcopy(value)}
    if not present:
        detail['kind'] = 'added'
        detail['before_is_native_default'] = True
    return config, detail
