# Historical PB9 CPU-preparation overlay

[Passivbot PR #2363](https://github.com/enarjord/passivbot/pull/2363) was merged
into official v9 at `4c278756e0c85450cee8e12f3a788ad3e3372168`. The official
worker rebuild uses this clean upstream source and a rebuilt Rust wheel; it does
not apply this overlay. Use the normal build-context command without
`--native-preparation` for current workers. Official rebuilds remove the old
overlay artifacts and check clean source, Rust identity and both strategies
offline. Existing rentals retain their original image/revision identity.

The files and instructions below retain the historical worker's reproducible
inputs. They are not an additional patch for the merged upstream source.

The historical worker retained official revision `9004fcd799586a217c65d6d71500b2672694687f`.
Its Python-only overlay implemented the CPU-preparation and compact result-wire
improvements submitted in [Passivbot PR #2363](https://github.com/enarjord/passivbot/pull/2363).
The source/config admission checks are unchanged. The overlay is declared separately
from the official base in `worker_candidate_pb9_native_preparation.json`, with patch
and source-file hashes. Rust, strategy/risk calculations and CUDA kernels are unchanged.
There is one GPU runtime owner; existing CPU preparation workers remain CPU-only.

Build from the reviewed immutable dependency base:

```bash
python setup/vast_gpu_benchmark/build_worker_context.py --runtime pb9 \
  --output /tmp/pb9-production-build --reuse-runtime-base --native-preparation \
  --revision 9004fcd799586a217c65d6d71500b2672694687f
docker build --network=none -t pbgui-pb9-worker:native-preparation /tmp/pb9-production-build
```

The image verifies patch integrity, exact Python-file changes, actual import locations,
unchanged source-stamped Rust, synthetic backtests for both strategies, and calibration
protocols. `PYTHONPATH` deliberately selects the modified source over the previously
installed Python wheel. A different official source requires a reviewed new patch;
the builder refuses automatic rebasing or double application.

The production image is selected by digest in `vast_worker_profiles.py`. Register the
new digest for its supported calibration protocols only after publication and anonymous
manifest verification. Existing rentals keep their own image/revision pair. Existing
calibration evidence does not transfer to the new image automatically. Physical GPU
comparisons apply to the earlier tested equivalent preparation code, not a new paid
qualification of every rebuilt image or a guarantee of continuous GPU utilization.
