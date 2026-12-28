"""Bounded native editor tags retain meaningful, unique catalog names."""
import pytest

from backend.pb9.pb9_gui_preferences import filter_preferences


@pytest.mark.parametrize('key', ['market_cap', 'vol_mcap'])
@pytest.mark.parametrize('value', [None, 0, 5.5, 10**12])
def test_numeric_filters_accept_unset_editor_values(key, value):
    """Blank numeric inputs are unset, while explicit zero and limits survive."""
    source = {key: value, 'only_cpt': False, 'tags': ['defi']}
    expected = {'only_cpt': False, 'tags': ['defi']}
    if value is not None:
        expected[key] = value
    assert filter_preferences(source) == expected
    assert source[key] is value


@pytest.mark.parametrize('key', ['market_cap', 'vol_mcap'])
@pytest.mark.parametrize('value', [True, False, '', '25', [], {}, -1, 10**12 + 1,
                                 pytest.param(10**1000, id='oversized_integer'),
                                 float('nan'), float('inf'), -float('inf')])
def test_numeric_filters_reject_explicit_invalid_values(key, value):
    """Unset support must not relax the numeric persistence boundary."""
    with pytest.raises(ValueError, match='Invalid PB9 editor filter value'):
        filter_preferences({key: value})


@pytest.mark.parametrize('tag', ['', '   ', '\t', '\n', 'a\x00b'])
def test_reject_empty_looking_or_control_tags(tag):
    """Reject invisible filter constraints at the common persistence boundary."""
    with pytest.raises(ValueError):
        filter_preferences({'tags': [tag]})


def test_tags_are_trimmed_and_stably_deduplicated():
    """Keep catalog case and order while avoiding redundant or padded values."""
    source = {'tags': [' defi ', 'defi', 'Layer 1', 'DEFI']}
    assert filter_preferences(source) == {'tags': ['defi', 'Layer 1', 'DEFI']}
    assert source['tags'][0] == ' defi '
