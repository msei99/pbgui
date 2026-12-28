"""Native Auto sizing keeps authored inputs separate from rental-time defaults."""
from copy import deepcopy

import pytest

from backend.vast.vast_pb9 import automatic_population, resolve_gpu_settings


@pytest.fixture
def no_profiles(monkeypatch):
    """Offline tests never consult the user's accepted calibration profiles."""
    from backend.vast import vast_calibration
    class Profiles:
        """Empty isolated calibration catalog."""
        def __init__(self, *args, **kwargs):
            """Accept the production catalog constructor without reading disk."""
        def match(self, *args):
            """Return no measured evidence for fallback tests."""
            return None
    monkeypatch.setattr(vast_calibration, 'CalibrationProfiles', Profiles)


@pytest.mark.parametrize('vram,workers,expected', [
    (12,21,128),(24,8,128),(12,4,128),(8,21,128),(None,21,128),(12,None,128),
])
def test_native_fallback_does_not_invent_proxy_scaling(vram, workers, expected):
    """A wide proxy heuristic cannot leak into native complete evaluations."""
    state={'workers':workers,'hardware':{'vram_bytes':vram*1024**3} if vram else {}}
    assert automatic_population(state,{}) == expected


def test_actual_vram_has_precedence_over_offer():
    """A smaller assigned device wins over a larger advertised allocation."""
    assert automatic_population({'workers':21,'hardware':{'vram_bytes':8*1024**3}}, {'vram_gb':24}) == 128


def test_native_auto_resolves_at_execution_without_claiming_measurement(no_profiles):
    """Unmeasured Auto stays native rather than silently pinning 128 survivors."""
    config={'config_version':'v9.0.0','optimize':{'population_size':None,'gpu':{'batch_size':None,'tuning_mode':'conservative'}}}
    source=deepcopy(config)
    record=resolve_gpu_settings(config,{'workers':21,'hardware':{'vram_bytes':12*1024**3}}, {})
    assert source['optimize']['population_size'] is None
    assert config['optimize']['population_size'] is None
    assert config['optimize']['gpu'] == source['optimize']['gpu']
    assert record['applied_by'] == 'native_pb9'
    assert record['calibration_profile_id'] is None
    assert record['automatic'] == {}
    assert 'population_size' not in record['preserved']
    assert 'Native conservative Auto preserved' in record['sizing_reason']


@pytest.mark.parametrize('population,batch,mode,cohort', [
    (128,None,'conservative',None),(512,256,'conservative',None),
    (None,64,'conservative',None),(None,None,'off',None),
    (None,None,'max',512),(128,None,'max',None),
    (None,None,'refresh',None),
])
def test_explicit_native_values_and_max_policy_remain_authoritative(no_profiles, population,batch,mode,cohort):
    """Default equality never implies permission to replace a saved explicit value."""
    config={'config_version':'v9.0.0','optimize':{'population_size':population,
        'gpu':{'batch_size':batch,'tuning_mode':mode,'search_cohort_size':cohort}}}
    source=deepcopy(config)
    record=resolve_gpu_settings(config,{'workers':21,'hardware':{'vram_bytes':12*1024**3}}, {})
    assert config == source
    assert not record['automatic']
    if population is not None:
        assert record['authored_population_size'] == population
    assert record['preserved'] == source['optimize']['gpu']


@pytest.mark.parametrize('population,batch', [(None,'auto'),('auto',None),('AUTO','auto'),('null',None)])
def test_native_auto_aliases_do_not_pin_width(no_profiles,population,batch):
    """Native accepted Auto spellings have the same runtime selection semantics."""
    config={'config_version':'v9.0.0','optimize':{'population_size':population,'gpu':{'batch_size':batch}}}
    result=resolve_gpu_settings(config,{'workers':21},{'vram_gb':12})
    assert result['automatic'] == {}
    assert config['optimize']['population_size'] == population


def test_unmeasured_max_leaves_all_three_native_auto_axes_unpinned(monkeypatch):
    """Max must size wide work supply independently of retained survivor count."""
    from backend.vast import vast_native_pipeline
    monkeypatch.setattr(vast_native_pipeline, 'matching_profile', lambda *_args: None)
    config = {'config_version': 'v9.0.0', 'optimize': {'population_size': None,
        'gpu': {'tuning_mode': 'max', 'batch_size': None, 'search_cohort_size': None}}}
    before = deepcopy(config)
    result = resolve_gpu_settings(config, {'workers': 21}, {'vram_gb': 12})
    assert config == before
    assert result['automatic'] == {}
    assert result['calibration_profile_id'] is None
    assert 'Native max Auto preserved' in result['sizing_reason']
