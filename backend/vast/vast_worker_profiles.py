"""Explicit immutable worker contracts; unpublished native images never rent GPUs."""
from dataclasses import dataclass
import re

from backend.vast.vast_provider import VastError
from backend.core.passivbot_runtime import pb9_release_commit

SERVICE = 'Vast'


@dataclass(frozen=True)
class WorkerProfile:
    """Bind one schema generation to a reviewed source and immutable image."""
    runtime: str
    revision: str
    image: str | None
    schema: str
    repository: str = 'https://github.com/enarjord/passivbot'

    @property
    def published(self):
        """A tag or missing digest is never an executable paid worker contract."""
        return bool(self.image and re.fullmatch(r'ghcr\.io/msei99/pbgui-pb[89]-worker@sha256:[0-9a-f]{64}',self.image))

    def require_published(self):
        """Stop before job publication, credential lookup or any provider request."""
        if not self.published:
            raise VastError('PB9 Vast worker is not published yet. Local optimization is available; cloud rental stays disabled until the native worker image is built, verified and published.',503)
        return self


PB9 = WorkerProfile('pb9',pb9_release_commit(),
                    'ghcr.io/msei99/pbgui-pb9-worker@sha256:d7a04bbd56f781fab4f2ab3b58f6baa1ef3cbfa85bcfd22e151c0baeb2516099','v9.0.0',
                    'https://github.com/enarjord/passivbot')


PB9_EC674B9 = WorkerProfile(
    'pb9', 'ec674b99519068a3f56a5be74a50f530c03c5801',
    'ghcr.io/msei99/pbgui-pb9-worker@sha256:a96a0c9d61a64bdbe7b86efdee14a8ea5761e265a56f5e0c0ba66233a5daa441', 'v9.0.0',
)

PB9_LAST_GROWTH = WorkerProfile('pb9','8cdfeca8bd00bfdc6978e665daf94bc5b05f3478',
                    'ghcr.io/msei99/pbgui-pb9-worker@sha256:66d91fcc830f35dd966cfb814b5186ff3cef39623a2ab7226598380ca2ecb43f','v9.0.0',
                    'https://github.com/enarjord/passivbot')


# This image shares the source pin but has an earlier CUDA tuning overlay.
PB9_PRIOR_GROWTH = WorkerProfile(
    'pb9', '8cdfeca8bd00bfdc6978e665daf94bc5b05f3478',
    'ghcr.io/msei99/pbgui-pb9-worker@sha256:c548499b9e10a8be341bfe13157aadac0661b3845a38c545e6bc7b227af09af3', 'v9.0.0',
)

# Keep existing rentals bound to the previous official source and worker.
PB9_PREVIOUS = WorkerProfile(
    'pb9', 'bb93d8d9f95658d9c2933dd2da32ad3216df3e58',
    'ghcr.io/msei99/pbgui-pb9-worker@sha256:a6b690a270caa7d7c73b5a7ec63fe5f44c522f3967aae196404138561bf4d930', 'v9.0.0',
)


PB9_ARCHIVED_CALIBRATION = (PB9_EC674B9, PB9_LAST_GROWTH, PB9_PRIOR_GROWTH)
PB9_ARCHIVED_RENTALS = (PB9_PREVIOUS, *PB9_ARCHIVED_CALIBRATION)


def pb9_result_profile(intent, lease_intent):
    """Accept prior CUDA results only when job and rental pin the same image."""
    for profile in PB9_ARCHIVED_CALIBRATION:
        if all(item.get('image') == profile.image and item.get('pb8_revision') == profile.revision
               for item in (intent, lease_intent)):
            return profile
    return worker_profile('pb9')


def worker_profile(runtime='pb8'):
    """Keep the existing PB8 contract and fail closed for unknown generations."""
    if runtime=='pb8':
        from backend.vast.vast_jobs import IMAGE,REVISION
        return WorkerProfile('pb8',REVISION,IMAGE,'v8')
    if runtime=='pb9':
        return PB9
    raise VastError('Unsupported optimizer runtime',422)


def config_runtime(config):
    """A PB9 schema can never fall through to legacy package-version detection."""
    schema=config.get('config_version') if isinstance(config,dict) else None
    if isinstance(schema,str) and re.fullmatch(r'v9\.\d+\.\d+',schema):return 'pb9'
    if schema is None or isinstance(schema,str) and re.fullmatch(r'v8\.\d+\.\d+',schema):return 'pb8'
    raise VastError('Unsupported cloud config schema',422)
