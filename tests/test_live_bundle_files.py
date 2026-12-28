"""Security and rollback checks for framework-independent live bundle files."""

import json
from pathlib import Path

import pytest

from backend.services import live_bundle_files as bundles


@pytest.mark.parametrize('failure', ['placement', 'publication'])
def test_failed_publication_restores_the_complete_previous_bundle(tmp_path, monkeypatch, failure):
    """A failed rename or callback preserves both previous config and sidecar together."""
    target, stage = tmp_path / 'fixture', tmp_path / '.stage'
    target.mkdir()
    stage.mkdir()
    for filename in ['config.json', 'pbgui.json']:
        (target / filename).write_text('previous ' + filename)
        (stage / filename).write_text('next ' + filename)
    original_replace = bundles.os.replace

    def replace(source, destination):
        """Fail only the new bundle placement, leaving rollback available."""
        if failure == 'placement' and Path(source) == stage:
            raise OSError('Synthetic placement failure')
        return original_replace(source, destination)

    def publish():
        """Fail after placement but before the durable operation is published."""
        if failure == 'publication':
            raise RuntimeError('Synthetic publication failure')

    monkeypatch.setattr(bundles.os, 'replace', replace)
    with pytest.raises((OSError, RuntimeError), match='Synthetic'):
        bundles.publish_staged_bundle(stage, target, generation_prefix='.test', label='PB9', on_publish=publish)
    assert {path.name: path.read_text() for path in target.iterdir()} == {
        'config.json': 'previous config.json', 'pbgui.json': 'previous pbgui.json',
    }
    assert list(tmp_path.glob('.test-old-*')) == []


@pytest.mark.parametrize('unsafe', ['config_symlink', 'sidecar_symlink', 'oversized_sidecar', 'nonfinite', 'wrong_runtime'])
def test_read_bundle_rejects_unsafe_or_invalid_storage(tmp_path, unsafe):
    """Moving the reader out of the API must retain its bounded no-follow checks."""
    target = tmp_path / 'fixture'
    target.mkdir()
    config, sidecar = target / 'config.json', target / 'pbgui.json'
    config.write_text('{"config_version":"v9.0.0"}')
    sidecar.write_text(json.dumps({'runtime': 'pb9', 'version': 1, 'enabled_on': 'disabled'}))
    if unsafe.endswith('_symlink'):
        path = config if unsafe == 'config_symlink' else sidecar
        outside = tmp_path / 'outside.json'
        outside.write_text(path.read_text())
        path.unlink()
        path.symlink_to(outside)
    elif unsafe == 'oversized_sidecar':
        sidecar.write_text(' ' * (bundles.MAX_PB9_SIDECAR_BYTES + 1))
    elif unsafe == 'nonfinite':
        config.write_text('{"value":NaN}')
    else:
        sidecar.write_text('{"runtime":"pb8","version":1,"enabled_on":"disabled"}')
    with pytest.raises((OSError, ValueError)):
        bundles.read_pb9_bundle(target)
