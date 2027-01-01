"""Server-owned routine-action approvals and grounded approval presentation."""

import re


def automatic_allowed(proposal):
    """Default to manual approval; never trust model-authored preview risk labels."""
    config = proposal.config or {}
    if not isinstance(config, dict):
        return False
    if proposal.action == 'download_market_data':
        return (config.get('exchange') in {'bybit', 'binance'} and config.get('refetch') is False
                and isinstance(config.get('coins'), list) and 1 <= len(config['coins']) <= 4)
    if proposal.action == 'start_backtest_queue':
        return True  # Executor binds this exact local job to an already approved queue receipt.
    if proposal.action in {'queue', 'start_optimize_queue'}:
        return True  # Native local executors reject Vast jobs; existing admission limits remain.
    if proposal.action == 'queue_backtests':
        return config.get('version') in {'v7', 'v8', 'v9'}
    if proposal.action == 'create_dashboard':
        return True
    if proposal.action in {'save', 'save_and_queue'}:
        gui = config.get('pbgui') or {}
        return (proposal.create_only is True and proposal.expected_digest is None
                and isinstance(gui, dict) and gui.get('execution', 'local') == 'local')
    # Includes deletion, overwrites, live bots/accounts, transfers, host control,
    # cloud rentals/settings, arbitrary Python, publication and unknown future actions.
    return False


_CLAIM = re.compile(
    r'\b(?:please\s+(?:review\s+and\s+)?approve|approve\s+(?:the|this|it|my)|'
    r'(?:proposal|review\s+card)\s+(?:is\s+)?(?:now\s+)?(?:ready|created|waiting|available)|'
    r'(?:created|prepared)\s+(?:the|a|your)\s+(?:download\s+|backtest\s+)?proposal|'
    r'bitte\s+(?:prüf\w*\s+und\s+)?(?:genehmig\w*|bestätig\w*|freigeb\w*)|'
    r'(?:vorschlag|freigabekarte)\s+(?:ist\s+)?(?:jetzt\s+)?(?:erstellt|bereit|vorhanden))\b',
    re.IGNORECASE,
)


def claims_pending_approval(text):
    """Detect an assertion of an actionable approval, rather than explaining the concept."""
    return bool(_CLAIM.search(str(text or '')))


CORRECTION = (
    '[PBGui approval verification]\n'
    'There is no pending approval proposal in this conversation. Your last reply claimed otherwise. '
    'Only if the current user request authorizes that action, call the appropriate propose_* tool now '
    'and use its actual result. Never invent a task just to repair your wording. '
    'If Approve for me already executed it, use that execution receipt and continue the request. '
    'Do not ask for approval of a nonexistent or already executed proposal. '
    'If blocked or a real user decision is missing, explain that accurately. Do not invent a proposal ID.'
)
NO_PENDING = 'There is no pending approval proposal. No approval card was created. Check Activity for actions already completed.'
