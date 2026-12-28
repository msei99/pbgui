"""Offline verification of PBGui's pipeline protocol; never a physical GPU benchmark."""
from pathlib import Path
import tempfile


def verify():
    """Verify real native diagnostics, monotonic boundaries and independent search axes."""
    import io
    import logging
    from optimization.progress import CohortDiagnostics
    if __package__:
        from backend.vast.vast_native_pipeline import NativePipelineReader, case_settings, validate_case, pipeline_plan
    else:
        from vast_native_pipeline import NativePipelineReader, case_settings, validate_case, pipeline_plan
    text = io.StringIO(); handler = logging.StreamHandler(text); logger = logging.getLogger()
    logger.setLevel(logging.INFO); logger.addHandler(handler)
    counts = {'completed': 0, 'screened': 0, 'prefilter_rejected': 0}
    class Session:
        """Expose the exact native diagnostics API without CUDA or external data."""
        service = None
        def diagnostics_snapshot(self):
            """Return cumulative GPU rows for the synthetic scenario."""
            return {'replay_rows': counts['completed'] * 4}
    try:
        now = [0.0]; case = case_settings(128, 1024)
        reader = NativePipelineReader(case, clock=lambda: now[0])
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp)/'native.log'
            for generation in (1, 2):
                d = CohortDiagnostics(generation=generation, phase='generation',
                                      counts=lambda: dict(counts), session=Session())
                d.started = (d.started[0]-301, d.started[1]); counts['completed'] += 1024
                d.finish('complete')
                if generation == 1:
                    path.write_text(text.getvalue()); assert reader.read(path) is None
                    text.seek(0); text.truncate(); now[0] = 360.0
                    text.write('GPU replay start | phase=gpu_backtest group=1/1 replay=1 | batch_candidates=927\n')
                else:
                    with path.open('a') as f: f.write(text.getvalue())
            result = reader.read(path); validate_case(result, case, 300)
            assert result['completed_candidates'] == 1024 and result['gpu_rows'] == 4096
            assert result['rate_window_seconds'] == 360.0 and result['dispatch_max'] == 927
            assert pipeline_plan()['batch_sizes'] == [128, 512, 1024, 2048, 4096, 6144, 8192]
            assert pipeline_plan(protocol=7)['population_sizes'][-1] == 8192
            assert case_settings(8192, 1024)['search_cohort_size'] == 8192
    finally:
        logger.removeHandler(handler)
    print('PB9 pipeline protocols 6/7 verified offline; no CUDA or paid rental executed.')


if __name__ == '__main__':
    verify()
