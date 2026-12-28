"""Features enabled only for verified, published immutable worker images."""

SERVICE = "VastRunner"

# Verified offline against the published CUDA Growth image (guard protocol 3).
# Pin the digest independently so a future image must pass its own guard check.
PUBLISHED_WORKER_CAPABILITIES: dict[str, frozenset[str]] = {
    'ghcr.io/msei99/pbgui-pb9-worker@sha256:d7a04bbd56f781fab4f2ab3b58f6baa1ef3cbfa85bcfd22e151c0baeb2516099':
        frozenset({'multi_day'}),
    'ghcr.io/msei99/pbgui-pb9-worker@sha256:a96a0c9d61a64bdbe7b86efdee14a8ea5761e265a56f5e0c0ba66233a5daa441':
        frozenset({'multi_day'}),
    'ghcr.io/msei99/pbgui-pb9-worker@sha256:66d91fcc830f35dd966cfb814b5186ff3cef39623a2ab7226598380ca2ecb43f':
        frozenset({'multi_day'}),
    'ghcr.io/msei99/pbgui-pb9-worker@sha256:c548499b9e10a8be341bfe13157aadac0661b3845a38c545e6bc7b227af09af3':
        frozenset({'multi_day'}),
}


def supports(image: str, feature: str) -> bool:
    """Return whether a published image explicitly supports this feature."""
    return feature in PUBLISHED_WORKER_CAPABILITIES.get(image, frozenset())


def multi_day_guard(intent: dict) -> bool:
    """Only new leases launched with a budget-bound guard can cross 24 hours."""
    return intent.get('multi_day_guard') is True and supports(intent.get('image', ''), 'multi_day')


def maximum_rental_hours(runtime: str = 'pb8') -> float | None:
    """Expose the active published image's duration limit; None means budget-bound."""
    from backend.vast.vast_worker_profiles import worker_profile
    return None if supports(worker_profile(runtime).image, 'multi_day') else 24
