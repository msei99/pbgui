"""Pure admission checks for reviewed native EMA Anchor search ceilings."""
from __future__ import annotations

import copy
import math

from backend.ai.ai_loop_hard_constraints import required_search_constraints, search_ceiling_for_path

SERVICE = 'AILoopSearchLimits'


def validate_search_constraints(settings, config):
    """Check authored bounds, runtime pins and effective override policies before work."""
    constraints = required_search_constraints(settings, config)
    if not constraints:
        return []
    from backend.loops.loop_runtime import side_policy
    from backend.loops.pb9_loop_policy import direction
    selected = direction(config)

    def inspect(node, prefix=''):
        """Every authored value remains bounded, including currently shadowed scopes."""
        if not isinstance(node, dict):
            raise ValueError('Cannot verify reviewed search ceilings: expected a native policy object')
        for key, value in node.items():
            path = prefix + '.' + key if prefix else key
            ceiling = search_ceiling_for_path(constraints, path)
            if ceiling is not None:
                values = value[:2] if isinstance(value, list) and len(value) in {2, 3} else [value]
                if any(type(number) not in (int, float) or not math.isfinite(number)
                       or not 0 <= number <= ceiling for number in values):
                    raise ValueError('Preserve the reviewed search ceiling: ' + path + ' <= ' + str(ceiling))
            elif isinstance(value, dict):
                inspect(value, path)

    def check(candidate):
        """Replacing a parent policy must not reset a required field to an unknown default."""
        inspect(candidate.get('bot') or {}, 'bot')
        if (candidate.get('bot', {}).get('portfolio') or {}).get('strategy_kind') != 'ema_anchor':
            raise ValueError('Reviewed EMA Anchor search ceilings require the EMA Anchor strategy')
        for side in ('long', 'short'):
            policy = side_policy(candidate, side)
            if selected not in {'both', side} and not policy.get('enabled', False):
                continue
            for item in constraints:
                value = policy
                for part in item['parameter'].split('.'):
                    value = value.get(part) if isinstance(value, dict) else None
                if type(value) not in (int, float) or not math.isfinite(value) or not 0 <= value <= item['maximum']:
                    raise ValueError('Cannot verify reviewed search ceiling: bot.' + side + '.'
                                     + item['parameter'] + ' must be explicit and <= ' + str(item['maximum']))

    def apply(candidate, patch):
        """Nested maps are leaf patches; dotted selectors can replace a containing object."""
        result = copy.deepcopy(candidate)
        def visit(mapping, prefix=()):
            """Resolve native selectors without interpreting keys as code or filesystem paths."""
            for key, value in mapping.items():
                path = prefix + tuple(key.split('.'))
                if isinstance(value, dict) and '.' not in key:
                    visit(value, path)
                elif path[:1] == ('bot',):
                    target = result
                    for part in path[:-1]:
                        if not isinstance(target.get(part), dict):
                            target[part] = {}
                        target = target[part]
                    target[path[-1]] = copy.deepcopy(value)
        visit(patch)
        check(result)
        return result

    check(config)
    optimize = config.get('optimize') or {}
    inspect(optimize.get('bounds') or {})
    base = {'config_version': config['config_version'], 'bot': config['bot']}
    fixed = apply(base, optimize.get('fixed_runtime_overrides') or {})
    coins = list((config.get('coin_overrides') or {}).values())
    for patch in coins:
        apply(fixed, patch)
    for scenario in (config.get('backtest') or {}).get('scenarios') or []:
        patch = scenario.get('overrides') or {}
        view = apply(fixed, patch)
        for coin in coins:
            apply(view, coin)
            apply(apply(fixed, coin), patch)
    return constraints
