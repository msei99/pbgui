"""PB9 market routes reusing the common offline editor data services."""
import json

from fastapi import APIRouter, Depends, HTTPException, Query, Request
from api.auth import SessionToken, require_auth
from api import editor_market_data as markets
from api.pb9 import _execute, _request_envelope
from backend.pb9.pb9_market import get_market_identifiers, validate_selection
from backend.pb9.pb9_config import PB9ConfigError
from backend.core.logging_helpers import human_log as _log

SERVICE = 'V9Instances'
router = APIRouter()


def _operation(operation, cancel_event, payload):
    """Read published mappings in the existing bounded PB9 request owner."""
    if cancel_event.is_set():
        raise PB9ConfigError('helper_cancelled')
    keys = {'symbols': {'exchange'}, 'tags': {'exchange'},
            'status': {'exchanges', 'coins'},
            'filter': {'exchange', 'market_cap', 'vol_mcap', 'only_cpt', 'notices_ignore', 'tags'}}
    keys['filter_age'] = keys['filter'] | {'minimum_coin_age_days', 'short_age_days', 'end_date'}
    body = _request_envelope(payload, keys[operation])
    exchanges = body['exchanges'] if operation == 'status' else [body['exchange']]
    identifiers = body['coins'] if operation == 'status' else []
    try:
        validate_selection(exchanges, identifiers)
    except (TypeError, ValueError):
        raise HTTPException(422, 'Invalid exchange or market selection') from None
    if operation == 'tags':
        return {'tags': markets.tags(body['exchange'])}
    from api.pb9 import _read_paths
    try:
        catalog = get_market_identifiers(_read_paths(), exchanges, identifiers, cancel_event)
    except HTTPException:
        raise
    except PB9ConfigError as exc:
        messages = {
            'market_metadata_missing': 'PB9 market metadata is unavailable. Wait for Coin Data to finish loading the selected exchanges; check PBCoinData.log if it fails.',
            'runtime_not_detected': 'PB9 is not installed or its installation is incomplete. Check Install/Update PB9 on the local master.',
            'runtime_upgrade_required': 'Update PB9 on the local master before using the market resolver.',
            'native_metadata_failed': 'The native PB9 market resolver failed. Check the metadata stage and error category in PBGui.log; update PB9 if its resolver API is incompatible.',
        }
        code = exc.error_codes[0]
        if code not in messages:
            raise
        _log(SERVICE, 'PB9 market lookup unavailable', level='WARNING',
             meta={'operation': operation, 'error_codes': [code], **exc.diagnostic})
        raise HTTPException(503, messages[code], headers={
            'Cache-Control': 'no-store', 'X-PBGUI-Error-Codes': code}) from None
    except Exception as exc:
        # Exception text may contain URLs, credentials or arbitrary native output.
        # Fixed stage and exception class locate the failure without exposing it.
        _log(SERVICE, 'PB9 market lookup failed', level='ERROR',
             meta={'operation': operation, 'stage': 'market_catalog',
                   'kind': type(exc).__name__[:80], 'error_codes': ['market_lookup_failed']})
        raise HTTPException(503,
            'PB9 market lookup failed. Check the market_catalog diagnostic in PBGui.log and the selected exchange metadata.',
            headers={'Cache-Control': 'no-store', 'X-PBGUI-Error-Codes': 'market_lookup_failed'}) from None
    if operation == 'status':
        return catalog
    exchange = body['exchange']
    if operation == 'symbols':
        return catalog
    approved, ignored = markets.filter_symbols(exchange, body['market_cap'], body['vol_mcap'],
                                               body['only_cpt'], body['notices_ignore'], body['tags'])
    result = markets.project_filtered_catalog(catalog, approved, ignored)
    return markets.filter_age(result, exchange, 'pb9', body.get('minimum_coin_age_days', 0),
                              body.get('short_age_days'), body.get('end_date'), catalog)


async def _get(request, operation, body):
    """Serialize server-validated query values for the request-owned worker."""
    return await _execute(request, 'market_' + operation, json.dumps(body, allow_nan=False).encode())


@router.get('/symbols')
async def symbols(request: Request, exchange: str = Query(...), session: SessionToken = Depends(require_auth)):
    """Use native coin names and exact identifiers only where collisions require them."""
    return await _get(request, 'symbols', {'exchange': exchange})


@router.get('/tags')
async def tags(request: Request, exchange: str = Query(...), session: SessionToken = Depends(require_auth)):
    """Return shared published Coin Data tags."""
    return await _get(request, 'tags', {'exchange': exchange})


@router.get('/coins/filter')
async def filter_coins(request: Request, exchange: str = Query(...), market_cap: int = Query(0),
                       vol_mcap: float = Query(10.0), only_cpt: bool = Query(False),
                       notices_ignore: bool = Query(False), tags: str = Query(''),
                       minimum_coin_age_days: float = Query(0, ge=0, allow_inf_nan=False),
                       short_age_days: float | None = Query(None, ge=0, allow_inf_nan=False),
                       end_date: str | None = None,
                       session: SessionToken = Depends(require_auth)):
    """Project shared coin filters back onto exact native market IDs."""
    return await _get(request, 'filter_age', dict(exchange=exchange, market_cap=market_cap,
                      minimum_coin_age_days=minimum_coin_age_days, short_age_days=short_age_days, end_date=end_date,
                      vol_mcap=vol_mcap, only_cpt=only_cpt, notices_ignore=notices_ignore, tags=tags))


@router.post('/coins/status')
async def statuses(request: Request, session: SessionToken = Depends(require_auth)):
    """Classify bounded selections without external market requests."""
    body = bytearray()
    async for chunk in request.stream():
        if len(body) + len(chunk) > 384 * 1024:
            raise HTTPException(413, 'Market selection is too large')
        body.extend(chunk)
    return await _execute(request, 'market_status', bytes(body))
