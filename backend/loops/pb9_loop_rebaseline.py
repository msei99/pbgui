"""Explicit, owner-scoped recovery of retained local PB9 optimizer proposals."""
from __future__ import annotations

import copy
import re

from backend.core.file_lock import advisory_file_lock
from backend.loops.pb8_loop_store import digest, run_deletable

SERVICE = 'PB8Loop'


def eligible(record):
    """Only fully collected input-guard failures can supply an unfinished local round."""
    reason = record.get('reason') or ''
    code = (record.get('termination_details') or {}).get('code')
    guarded = code in {'input_data_changed', 'runtime_changed'} or (
        'version or input data changed' in reason and 'before a new launch' in reason)
    return (record['status'] == 'unconfirmed' and guarded and run_deletable(record)
            and record['settings']['execution'] == 'gpu' and bool(record.get('rubric'))
            and any(job['kind'] == 'optimizer' and job['status'] in {'complete', 'completed'}
                    for job in record.get('jobs', [])))


def prepare(controller, owner, loop_id, settings, number=None):
    """Re-read retained artifacts and bind proposals/settings to a fresh native input identity."""
    from backend.loops.pb8_loop_fingerprint import comparable, difference
    parent = controller.store.read(owner, loop_id)
    if not eligible(parent):
        raise ValueError('Re-baseline requires a collected local GPU input-verification failure with completed optimizer results')
    from backend.ai.ai_loop_windows import require_holdout_evidence_policy
    require_holdout_evidence_policy(parent)
    number = parent['round'] if number is None else number
    sources = [job for job in parent['jobs'] if job['round'] == number and job['kind'] == 'optimizer'
               and job['status'] in {'complete', 'completed'}]
    if not sources or any(entry.get('round') == number and entry.get('winner_operation') for entry in parent['history']):
        raise ValueError('Select an unfinished round with completed optimizer results; qualified rounds use Continue')
    config, overrides, fingerprint, holdouts, comparison = controller.backend.initial(
        settings['config_name'], settings,
        {'config':copy.deepcopy(parent['initial_config']), 'override_configs':copy.deepcopy(parent['initial_overrides'])})
    if not fingerprint.get('pb8') or fingerprint['pb8'] != parent['fingerprint'].get('pb8'):
        raise ValueError('Re-baseline requires the same PB9 commit as the completed optimizer. Select that PB9 version or create a new Loop.')
    if not fingerprint.get('data') or fingerprint.get('data_status') != 'verified_files':
        raise ValueError('Re-baseline requires verified current training data')
    candidates = []
    for source in sources:
        for proposal in controller.backend.candidates(parent, source):
            proposal = copy.deepcopy(proposal)
            # Saved optimizer statistics may nominate proposals but are never
            # current comparison evidence after a new dataset is accepted.
            prior = {key:proposal.pop(key) for key in ('metrics','metric_statistics','metric_basis','assessment','native_semantics') if key in proposal}
            proposal.update(metrics={}, prior_evidence={'status':'unvalidated_previous_dataset', **prior})
            proposal.setdefault('source', {}).update(parent_loop=loop_id, recovery='rebaseline_unvalidated')
            candidates.append(proposal)
    if not candidates:
        raise ValueError('No retained optimizer candidate configurations are available for this round')
    if len({candidate['id'] for candidate in candidates}) != len(candidates):
        raise ValueError('Retained optimizer candidates have ambiguous identities')
    if settings['max_validations'] < 2:
        raise ValueError('Allow at least two validation backtests for a fresh baseline and candidate validation')
    identity = {key:fingerprint.get(key) for key in ('pb8','runtime','data','data_status','data_signature_version')}
    token = digest([owner, loop_id, number, parent['control_generation'], parent['fingerprint'],parent['ai_instructions'],
                    parent.get('training_exclusions'),parent['holdouts'],parent.get('optimizer_research_version'),
                    settings, config, overrides, identity, candidates])
    preview = {'preview_digest':token, 'parent':loop_id, 'round':number,
               'candidate_count':len(candidates), 'source_commit':fingerprint['pb8'],
               'dataset_changed':not comparable(fingerprint,parent['fingerprint']),
               'input_change':difference(parent['fingerprint'],fingerprint) if not comparable(fingerprint,parent['fingerprint']) else None,
               'settings':{key:settings.get(key) for key in ('execution','max_rounds','max_runs','hours','max_validations',
                         'ai_decision_token_limit','ai_decision_usd_limit')},
               'fresh_baseline_required':True, 'previous_reports_preserved':True, 'queued_only':True}
    return {'parent':parent, 'round':number, 'settings':settings, 'config':config, 'overrides':overrides,
            'fingerprint':fingerprint, 'holdouts':holdouts, 'comparison':comparison,
            'candidates':candidates, 'sources':[job['operation'] for job in sources], 'preview':preview}


def create(controller, owner, prepared, expected):
    """Serialize one reviewed child per source round, retaining retry/crash idempotency."""
    store = controller.store
    parent_id, token = prepared['parent']['id'], prepared['preview']['preview_digest']
    if token != expected:
        raise ValueError('Re-baseline inputs changed. Prepare and review a new preview.')
    with advisory_file_lock(store.path(owner,parent_id)):
        parent = store.read(owner,parent_id)
        if not eligible(parent) or parent['control_generation'] != prepared['parent']['control_generation']:
            raise ValueError('The source Loop changed. Prepare a new re-baseline preview.')
        key = str(prepared['round'])
        known = (parent.get('rebaseline_children') or {}).get(key)
        if known:
            if known['preview_digest'] != token:
                raise ValueError('This round already has a re-baseline run. Use the existing linked Queue entry.')
            return store.read(owner,known['id'])
        # Recover a child committed before an interrupted parent-link write.
        existing = None
        for path in store.owner_dir(owner).glob('*.json'):
            if not re.fullmatch(r'[a-f0-9]{32}',path.stem):
                continue
            row = store.read(owner,path.stem,fields={'settings'})
            if (row['settings'].get('source') or {}).get('rebaseline_request') == token:
                existing = store.read(owner,path.stem)
                break
        if existing is None:
            from backend.loops.pb8_loop_fingerprint import comparable
            actual = controller.backend.fingerprint(prepared['config'])
            if not comparable(actual,prepared['fingerprint']):
                raise ValueError('Training inputs changed after review. Prepare a new re-baseline preview.')
            settings = copy.deepcopy(prepared['settings'])
            settings['source']['rebaseline_request'] = token
            recovery = {'rubric':copy.deepcopy(parent['rubric']), 'ai_instructions':copy.deepcopy(parent['ai_instructions']),
                        'interpretation':parent.get('interpretation',''), 'candidates':prepared['candidates'],
                        'rebaseline':{'parent':parent_id,'parent_round':prepared['round'],
                            'source_operations':prepared['sources'],'candidate_count':len(prepared['candidates']),
                            'preview_digest':token,'fresh_baseline_required':True}}
            existing = store.create(owner,settings,prepared['config'],prepared['overrides'],actual,
                prepared['holdouts'],prepared['comparison'],queued=True,
                training_exclusions=parent.get('training_exclusions',[]) + parent['holdouts'], recovery=recovery,
                optimizer_research_version=parent.get('optimizer_research_version'))
        def link(row):
            """Link without altering the terminal source's results, comparison or fingerprint."""
            row.setdefault('rebaseline_children',{})[key] = {'id':existing['id'],'preview_digest':token}
        store.update(owner,parent_id,link)
        return existing
