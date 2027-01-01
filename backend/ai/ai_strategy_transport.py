"""One isolated, bounded study decision through the explicitly reviewed provider."""
import asyncio
import json
import tempfile

import aiohttp

SERVICE = 'AIChat'
PROVIDERS = frozenset({'claude-code', 'chatgpt', 'opencode-go', 'opencode-zen', 'deepseek', 'openrouter'})
MAX_REPLY = 20000


def validate_selection(settings):
    """Reject unavailable routes instead of substituting a different model or interpolation."""
    if (settings.get('provider') not in PROVIDERS or not isinstance(settings.get('model'), str)
            or not settings['model'].strip()):
        raise ValueError('Selected provider cannot make adaptive study decisions')
    for key in ('effort', 'profile', 'service_tier'):
        if not isinstance(settings.get(key, ''), str):
            raise ValueError('Invalid study model settings')


def _text(service, payload, protocol, budget):
    """Never accept a partial response or tool request as a strategy decision."""
    service._validate_opencode_completion(payload, protocol, budget)
    if protocol == 'chat':
        if any((c.get('message') or {}).get('tool_calls') or (c.get('message') or {}).get('function_call')
               for c in payload.get('choices', [])):
            raise ValueError('Study model requested an unavailable tool')
        return service._chat_completion_text(payload)
    if protocol == 'messages':
        if any(p.get('type') not in {'text', 'thinking', 'redacted_thinking'} for p in payload.get('content', [])):
            raise ValueError('Study model requested an unavailable tool')
        return service._messages_text(payload)
    if any(p.get('type') not in {'message', 'reasoning'} for p in payload.get('output', [])):
        raise ValueError('Study model requested an unavailable tool')
    return service._response_text(payload)


async def reply(service, proposal, evidence, instructions, schema):
    """Pin owner, provider, model, profile and reasoning to the approved study, not today's chat."""
    settings = proposal.config['advisor']
    validate_selection(settings)
    async with asyncio.timeout(150):
        text = await _reply(service, proposal, evidence, instructions, schema)
    if not isinstance(text, str) or not text.strip() or len(text) > MAX_REPLY:
        raise ValueError('Empty or oversized study decision')
    return text


async def _reply(service, proposal, evidence, instructions, schema):
    from backend.ai.ai_chat import CodexRuntime, _OPENCODE_PROVIDERS

    s = proposal.config['advisor']
    provider, model, owner = s['provider'], s['model'], proposal.owner
    profile, effort, tier = s.get('profile') or 'default', s.get('effort', ''), s.get('service_tier', '')
    metadata = await service._validate_provider_model(owner, provider, model, profile)
    service._validate_model_effort(metadata, effort)
    service._validate_model_service_tier(metadata, provider, tier)
    if metadata.get('decision'):
        raise ValueError('Selected model is not a general strategy model')
    message = json.dumps(evidence, allow_nan=False)
    if provider == 'claude-code':
        return await service._claude_reply(owner, model, [{'role': 'user', 'content': message}],
            instructions, output_schema=schema, effort=effort, timeout_seconds=150,
            output_tokens=4096, max_reply_chars=MAX_REPLY)
    instructions += '\nReturn only one JSON object, without Markdown, matching this schema: ' + json.dumps(schema)
    if provider == 'chatgpt':
        existing = service._profile_runtime(owner, profile)
        runtime = CodexRuntime(owner, existing.root)
        runtime.research_mode = True
        runtime.research_analysis_only = True
        runtime.loop_instructions = instructions
        with tempfile.TemporaryDirectory(prefix='pbgui-study-decision-') as workspace:
            runtime.research_cwd = workspace
            try:
                thread = await runtime.start_thread(model)
                return await runtime.chat(thread, message, model, effort, tier)
            finally:
                await runtime.close()
    protocol = metadata.get('protocol', 'chat' if provider in {'deepseek', 'openrouter'} else None)
    body = {'model': model}
    user = {'role': 'user', 'content': message}
    if protocol == 'responses':
        body.update(instructions=instructions, input=[user], store=False)
        endpoint = 'responses'
    elif protocol == 'messages':
        body.update(system=instructions, messages=[user])
        endpoint = 'messages'
    elif protocol == 'chat':
        body.update(messages=[{'role': 'system', 'content': instructions}, user])
        endpoint = 'chat/completions'
    else:
        raise ValueError('Selected model protocol is unsupported')
    if provider == 'openrouter':
        from backend.ai.ai_openrouter_chat import apply_reasoning, request
        apply_reasoning(body, effort)
    else:
        variant = service._selected_reasoning_variant(metadata, effort)
        service._apply_reasoning_variant(body, protocol, model, variant)
    # Bound cost while leaving advertised reasoning space, using the shared context guard.
    output_limit = metadata.get('output_limit')
    budget = service._apply_opencode_output_budget(body, protocol,
        {**metadata, 'output_limit': min(output_limit, 32768) if type(output_limit) is int and output_limit > 0 else 32768})
    session = await service._http_session()
    if provider == 'openrouter':
        key = service.credentials.load_openrouter_key(owner)
        payload = await request(session, key, body, metadata,
            data_collection=lambda: service._openrouter_data_collection(owner, key, metadata))
    elif provider == 'deepseek':
        from backend.ai.ai_deepseek import request, validate_finish
        payload = await request(session, service.credentials.load_deepseek_key(owner), body)
        validate_finish(payload)
    else:
        config = _OPENCODE_PROVIDERS[provider]
        headers = service._opencode_request_headers(service.credentials.load_go_key(owner), proposal.id, protocol)
        async with session.post(config['base_url'] + '/' + endpoint, headers=headers, json=body,
                                allow_redirects=False, timeout=aiohttp.ClientTimeout(total=150, connect=30)) as response:
            payload = await service._read_json_response(response, expected_status=200, max_bytes=2 * 1024 * 1024)
    return _text(service, payload, protocol, budget)
