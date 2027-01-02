"""Provider-neutral, reviewed changes to public market-data refresh settings."""

import copy
import hashlib
import json
import math

from fastapi import HTTPException

ACTION = 'configure_coin_refresh'
FIELDS = {
    'interval_seconds': ('integer', 60, 604800),
    'coin_pause_seconds': ('number', 0, 10),
    'api_timeout_seconds': ('number', 10, 120),
    'min_lookback_days': ('integer', 1, 10),
    'max_lookback_days': ('integer', 1, 30),
}
NOTE = ('Saving queues a refresh request; PBData must be running to process it. '
        'This does not start PBData or build full historical data. Refresh uses the configured '
        'lookback and the exchange API history limit. Automatic activation includes all current '
        'and future mapped coins and can substantially increase API requests and local storage.')


def _digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, allow_nan=False).encode()).hexdigest()


def _state(exchange):
    """Project only refresh settings, never AWS/Tiingo credentials or archive paths."""
    from api import market_data as market
    payload = market._build_market_data_settings_payload(exchange)
    return dict(exchange=payload['exchange'], enabled_coins=sorted(payload['enabled_coins']),
                missing_saved_coins=sorted(payload['missing_saved_coins']),
                auto_enable_new_coins=payload['auto_enable_new_coins'],
                settings={key: payload['settings'][key] for key in FIELDS},
                coin_data_available=payload['coin_data_available'],
                coin_options=sorted(payload['coin_options']))


def _public(state):
    return {key: copy.deepcopy(value) for key, value in state.items() if key != 'coin_options'}


def read_settings(args):
    if set(args) != {'exchange'} or not isinstance(args['exchange'], str):
        raise HTTPException(422, 'Specify one exchange')
    from api import market_data as market
    state = _state(args['exchange'])
    return dict(**_public(state), available_coin_count=len(state['coin_options']),
                defaults=dict(market._get_exchange_settings_meta(state['exchange'])[1]['defaults']), note=NOTE)


def _validate_settings(settings):
    if not isinstance(settings, dict) or set(settings) - FIELDS.keys():
        raise HTTPException(422, 'Unsupported Coin Refresh settings')
    for key, value in settings.items():
        kind, low, high = FIELDS[key]
        if (type(value) not in (int, float) or not low <= value <= high
                or not math.isfinite(value) or kind == 'integer' and type(value) is not int):
            raise HTTPException(422, f'{key} must be a {kind} between {low} and {high}')


def plan_change(args):
    from api import market_data as market
    allowed = {'exchange', 'enabled_coins', 'auto_enable_new_coins', 'settings', 'use_defaults'}
    if (set(args) - allowed or not isinstance(args.get('exchange'), str)
            or set(args) == {'exchange'}):
        raise HTTPException(422, 'Specify an exchange and a Coin Refresh change')
    before = _state(args['exchange'])
    if not before['coin_data_available']:
        raise HTTPException(409, 'Coin Data is unavailable; update the exchange mapping first')
    after = _public(before)
    if 'auto_enable_new_coins' in args:
        if type(args['auto_enable_new_coins']) is not bool:
            raise HTTPException(422, 'auto_enable_new_coins must be a boolean')
        after['auto_enable_new_coins'] = args['auto_enable_new_coins']
    if 'use_defaults' in args and type(args['use_defaults']) is not bool:
        raise HTTPException(422, 'use_defaults must be a boolean')
    if args.get('use_defaults'):
        if args.get('settings'):
            raise HTTPException(422, 'Choose defaults or explicit settings, not both')
        after['settings'] = dict(market._get_exchange_settings_meta(before['exchange'])[1]['defaults'])
    if 'settings' in args:
        _validate_settings(args['settings'])
        after['settings'].update(args['settings'])
    _validate_settings(after['settings'])
    if after['settings']['min_lookback_days'] > after['settings']['max_lookback_days']:
        raise HTTPException(422, 'Min lookback must not exceed max lookback')
    if 'enabled_coins' in args:
        coins = args['enabled_coins']
        if (not isinstance(coins, list) or len(coins) > 5000
                or any(not isinstance(coin, str) or coin not in before['coin_options'] for coin in coins)
                or len(set(coins)) != len(coins)):
            raise HTTPException(422, 'Use distinct coins from the local exchange mapping; [] disables selection')
        if after['auto_enable_new_coins']:
            raise HTTPException(422, 'Disable automatic activation before selecting individual coins')
        after['enabled_coins'] = sorted(coins)
        after['missing_saved_coins'] = []
    if after['auto_enable_new_coins']:
        if not before['coin_options']:
            raise HTTPException(409, 'No available coins in the local exchange mapping')
        after['enabled_coins'] = before['coin_options']
        after['missing_saved_coins'] = []
    changes = [dict(path=f'coin_refresh.{key}', kind='changed', before=_public(before)[key], after=value)
               for key, value in after.items() if _public(before)[key] != value]
    if not changes:
        raise HTTPException(409, 'Coin Refresh already matches the requested settings; nothing was queued')
    return dict(before_digest=_digest(before), after=after), changes


async def propose_change(service, owner, conversation, args):
    plan, changes = await service._to_thread_uncancellable(plan_change, args)
    after = plan['after']
    scope = ('all current and future mapped coins' if after['auto_enable_new_coins']
             else f"{len(after['enabled_coins'])} selected coins")
    preview = dict(action=ACTION, name=f"Coin Refresh: {plan['after']['exchange']}",
                   exchange=after['exchange'], changed_count=len(changes), changes=changes,
                   effect=f"Save Coin Refresh for {scope}. Requests an update when PBData is running; "
                          "no full historical download or service start.", note=NOTE)
    return await service._create_custom_proposal(owner, conversation, ACTION, preview['name'], plan, preview)


def execute_change(proposal):
    """Reject stale previews under both existing reentrant configuration locks."""
    from api import market_data as market
    from backend.core.file_lock import advisory_file_lock
    from backend.core.pbgui_purefunc import pbgui_ini_path
    from backend.market.market_data import get_market_data_config_path
    plan = proposal.config
    after = plan['after']
    with advisory_file_lock(get_market_data_config_path()), advisory_file_lock(pbgui_ini_path()):
        if _digest(_state(after['exchange'])) != plan['before_digest']:
            raise HTTPException(409, 'Coin Refresh settings or mapping changed; read again and create a new proposal')
        market._save_market_data_settings(after['exchange'], dict(
            enabled_coins=after['enabled_coins'] + after['missing_saved_coins'],
            auto_enable_new_coins=after['auto_enable_new_coins'],
            settings=after['settings']), refresh_only=True)
        actual = _public(_state(after['exchange']))
        if actual != after:
            raise HTTPException(409, 'Saved settings differ from the approved preview; inspect Coin Refresh')
    return dict(proposal_id=proposal.id, action=ACTION, status='executed', settings=actual,
                note=NOTE)


def specs():
    """Shared transport contracts: read, then review one exchange at a time."""
    def obj(properties, required=()):
        return dict(type='object', properties=properties, required=list(required), additionalProperties=False)
    exchange = dict(type='string', enum=['binance', 'binanceusdm', 'binance-usdm', 'bybit', 'hyperliquid', 'okx', 'bitget'])
    return [dict(name='get_coin_refresh_settings', description='Read current Coin Refresh settings and defaults '
                 'for one exchange. No mutation or download. Never returns AWS/Tiingo settings.',
                 schema=obj(dict(exchange=exchange), ['exchange'])),
            dict(name='propose_coin_refresh_settings', effect='write',
                 description='Review Coin Refresh configuration for one exchange before saving. Use defaults '
                 'when requested; omitted fields stay unchanged. For all current and future coins set '
                 'auto_enable_new_coins=true and omit enabled_coins. For a limited selection set false and '
                 'supply enabled_coins. For multiple exchanges repeat after each approval. Saving queues '
                 'a refresh request, not a full historical download, and does not start PBData. '
                 'Approval required. Read back settings after execution; never claim candles are downloaded from a save.',
                 schema=obj(dict(exchange=exchange, enabled_coins=dict(type='array', maxItems=5000,
                     uniqueItems=True, items=dict(type='string', maxLength=80)),
                     auto_enable_new_coins=dict(type='boolean'), use_defaults=dict(type='boolean'),
                     settings=obj({key: dict(type=kind, minimum=low, maximum=high)
                                   for key, (kind, low, high) in FIELDS.items()})), ['exchange']))]
