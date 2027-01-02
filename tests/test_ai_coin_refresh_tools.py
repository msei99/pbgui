"""Real isolated persistence behind shared AI dispatch and durable approval."""

import asyncio
import json

import pytest

from backend.ai.ai_capabilities import AICapabilityError, AICapabilityService
from backend.ai import ai_coin_refresh_tools as tools

OWNER, CHAT = 'a' * 32, 'b' * 32


@pytest.fixture
def refresh(tmp_path, monkeypatch):
    from api import market_data as market
    from backend.core import pbgui_purefunc as pure
    from backend.market import market_data as md

    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(market, 'PBGDIR', tmp_path)
    monkeypatch.setattr(md, '_COIN_SNAPSHOT_CACHE', {})
    monkeypatch.setattr(md, 'get_market_data_config_path', lambda: tmp_path / 'refresh.json')
    monkeypatch.setattr(pure, 'pbgui_ini_path', lambda: tmp_path / 'pbgui.ini')
    monkeypatch.setattr(market, '_settings_tiingo_identity', lambda: ('', False, ''))
    monkeypatch.setattr(market, 'load_aws_profile_credentials', lambda _: {})
    monkeypatch.setattr(market, 'load_aws_profile_region', lambda _: 'test-region')

    def forbidden(**kwargs):
        raise AssertionError('Coin Refresh must never modify AWS credentials or region')

    monkeypatch.setattr(market, 'save_aws_profile_credentials', forbidden)
    monkeypatch.setattr(market, 'save_aws_profile_region', forbidden)
    flags = []
    monkeypatch.setattr(market, '_touch_exchange_refresh_flag', flags.append)
    for exchange in market.SETTINGS_EXCHANGES:
        path = tmp_path / 'data' / 'coindata' / exchange / 'mapping.json'
        path.parent.mkdir(parents=True)
        path.write_text(json.dumps([dict(coin=coin, quote='USDT', active=True, linear=True, swap=True)
                                    for coin in ['BTC', 'HYPE', 'SOL']]))
    (tmp_path / 'pbgui.ini').write_text('[market_data]\nl2book_archive_enabled = true\n'
                                      'l2book_archive_dir = /private/keep-me\n')
    service = AICapabilityService(tmp_path / 'review')
    yield service, market, md, flags


@pytest.mark.parametrize('exchange', ['binance', 'binanceusdm', 'binance-usdm', 'bybit', 'hyperliquid', 'okx', 'bitget'])
def test_real_approval_defaults_all_coins_and_durable_replay(refresh, exchange):
    service, market, md, flags = refresh
    canonical = market._normalize_settings_exchange(exchange)

    async def scenario():
        before = await service.dispatch(OWNER, CHAT, 'get_coin_refresh_settings', dict(exchange=exchange))
        assert before['available_coin_count'] == 3
        assert not before['auto_enable_new_coins']
        assert 'private' not in json.dumps(before) and 'aws' not in before['settings']
        proposal = await service.dispatch(OWNER, CHAT, 'propose_coin_refresh_settings', dict(
            exchange=exchange, use_defaults=True, auto_enable_new_coins=True))
        assert not flags and not md.load_market_data_config().auto_enable_new_coins.get(canonical)
        pending = service.proposals[proposal['proposal_id']]
        assert pending.preview['changes']
        result = await service.approve(OWNER, pending.id, pending.payload_digest, CHAT)
        assert result['status'] == 'executed'
        assert result['settings']['enabled_coins'] == ['BTC', 'HYPE', 'SOL']
        assert result['settings']['settings'] == before['defaults']
        assert flags == [canonical]
        after = await service.dispatch(OWNER, CHAT, 'get_coin_refresh_settings', dict(exchange=exchange))
        assert after['auto_enable_new_coins'] and after['enabled_coins'] == ['BTC', 'HYPE', 'SOL']
        restarted = AICapabilityService(service.root)
        assert await restarted.approve(OWNER, pending.id, pending.payload_digest, CHAT) == result
        assert flags == [canonical]
        # Future mapped coins are included by the product's real automatic-selection logic.
        path = market.PBGDIR / 'data' / 'coindata' / canonical / 'mapping.json'
        rows = json.loads(path.read_text())
        rows.append(dict(coin='NEW', quote='USDT', active=True, linear=True, swap=True))
        path.write_text(json.dumps(rows))
        latest = tools.read_settings(dict(exchange=exchange))
        assert 'NEW' in latest['enabled_coins']
        if canonical == 'hyperliquid':
            from backend.core.pbgui_purefunc import load_ini
            assert load_ini('market_data', 'l2book_archive_enabled') == 'true'
            assert load_ini('market_data', 'l2book_archive_dir') == '/private/keep-me'
        await service.shutdown()
        await restarted.shutdown()
    asyncio.run(scenario())


def test_partial_settings_and_explicit_selection_preserve_other_values(refresh):
    service, market, md, flags = refresh
    md.set_auto_enable_new_coins('bybit', True)

    async def scenario():
        created = await service.dispatch(OWNER, CHAT, 'propose_coin_refresh_settings', dict(
            exchange='bybit', enabled_coins=['HYPE'], auto_enable_new_coins=False,
            settings=dict(interval_seconds=600)))
        proposal = service.proposals[created['proposal_id']]
        await service.approve(OWNER, proposal.id, proposal.payload_digest, CHAT)
        read = tools.read_settings(dict(exchange='bybit'))
        assert read['enabled_coins'] == ['HYPE'] and not read['auto_enable_new_coins']
        assert read['settings'] == dict(read['defaults'], interval_seconds=600)
        assert flags == ['bybit']
        await service.shutdown()
    asyncio.run(scenario())


def test_interval_change_retains_saved_coins_temporarily_absent_from_mapping(refresh):
    """Changing timings must not silently prune the user's saved selection."""
    service, _, md, flags = refresh
    md.set_enabled_coins('bybit', ['BTC', 'ABSENT'])

    async def scenario():
        created = await service.dispatch(OWNER, CHAT, 'propose_coin_refresh_settings', dict(
            exchange='bybit', settings=dict(interval_seconds=600)))
        proposal = service.proposals[created['proposal_id']]
        assert len(proposal.preview['changes']) == 1
        await service.approve(OWNER, proposal.id, proposal.payload_digest, CHAT)
        assert md.load_market_data_config().enabled_coins['bybit'] == ['ABSENT', 'BTC']
        read = tools.read_settings(dict(exchange='bybit'))
        assert read['enabled_coins'] == ['BTC'] and read['missing_saved_coins'] == ['ABSENT']
        assert flags == ['bybit']
        await service.shutdown()
    asyncio.run(scenario())


@pytest.mark.parametrize('patch', [
    {}, dict(exchange='../bad'), dict(enabled_coins=['ALL']), dict(enabled_coins=['UNKNOWN']),
    dict(enabled_coins=['HYPE', 'HYPE']), dict(auto_enable_new_coins='true'),
    dict(enabled_coins=['BTC'], auto_enable_new_coins=True), dict(use_defaults=1),
    dict(settings=dict(aws_profile='forbidden')), dict(settings=dict(interval_seconds=True)),
    dict(settings=dict(interval_seconds=59)), dict(settings=dict(interval_seconds=60.5)),
    dict(settings=dict(coin_pause_seconds=float('nan'))), dict(settings=dict(api_timeout_seconds=0)),
    dict(settings=dict(min_lookback_days=8, max_lookback_days=7)), dict(settings=None),
    dict(use_defaults=True, settings=dict(interval_seconds=600)), dict(unknown='x'),
])
def test_invalid_plans_never_write(refresh, patch):
    _, _, md, flags = refresh
    from fastapi import HTTPException
    with pytest.raises((HTTPException, ValueError)):
        tools.plan_change(dict(exchange='bybit', **{k: v for k, v in patch.items() if k != 'exchange'})
                          if 'exchange' not in patch else patch)
    assert not flags and not md.get_market_data_config_path().exists()


@pytest.mark.parametrize('change', ['settings', 'mapping'])
def test_stale_proposals_and_owner_boundaries(refresh, change):
    service, market, md, flags = refresh

    async def scenario():
        created = await service.dispatch(OWNER, CHAT, 'propose_coin_refresh_settings', dict(
            exchange='binance', auto_enable_new_coins=True))
        proposal = service.proposals[created['proposal_id']]
        with pytest.raises(AICapabilityError):
            await service.approve('c' * 32, proposal.id, proposal.payload_digest, CHAT)
        with pytest.raises(AICapabilityError):
            await service.approve(OWNER, proposal.id, proposal.payload_digest, 'd' * 32)
        with pytest.raises(AICapabilityError, match='explicit approval'):
            await service.approve(OWNER, proposal.id, proposal.payload_digest, CHAT, automatic=True)
        if change == 'settings':
            md.set_enabled_coins('binance', ['BTC'])
        else:
            path = market.PBGDIR / 'data/coindata/binance/mapping.json'
            path.write_text('[]')
        with pytest.raises(AICapabilityError, match='changed'):
            await service.approve(OWNER, proposal.id, proposal.payload_digest, CHAT)
        assert not flags
        assert not md.load_market_data_config().auto_enable_new_coins.get('binance')
        await service.shutdown()
    asyncio.run(scenario())


def test_missing_mapping_and_noop_do_not_trigger_refresh(refresh):
    _, market, _, flags = refresh
    from fastapi import HTTPException
    path = market.PBGDIR / 'data/coindata/binance/mapping.json'
    path.unlink()
    with pytest.raises(HTTPException, match='Coin Data'):
        tools.plan_change(dict(exchange='binance', auto_enable_new_coins=True))
    with pytest.raises(HTTPException, match='already matches'):
        tools.plan_change(dict(exchange='bybit', use_defaults=True))
    assert not flags


def test_refresh_contract_is_identical_across_provider_transports(refresh):
    service, _, _, _ = refresh
    expected = {item['name']: item['schema'] for item in tools.specs()}
    responses = {item['name']: item['parameters'] for item in service.responses_tools()}
    messages = {item['name']: item['input_schema'] for item in service.messages_tools()}
    completion = {item['function']['name']: item['function']['parameters'] for item in service.chat_completion_tools()}
    codex = {item['name']: item for item in service.codex_dynamic_tools()[0]['tools']}
    for name, schema in expected.items():
        assert responses[name] == messages[name] == completion[name] == schema
        assert codex[name]['inputSchema'] == schema


def test_analysis_only_can_read_but_never_configure(refresh):
    service, _, _, flags = refresh
    service.restrict_to_analysis(OWNER, CHAT)

    async def scenario():
        read = await service.dispatch(OWNER, CHAT, 'get_coin_refresh_settings', dict(exchange='bybit'))
        assert read['exchange'] == 'bybit'
        with pytest.raises(AICapabilityError, match='analysis-only'):
            await service.dispatch(OWNER, CHAT, 'propose_coin_refresh_settings', dict(
                exchange='bybit', auto_enable_new_coins=True))
        assert not flags and not service.proposals
        await service.shutdown()
    asyncio.run(scenario())
