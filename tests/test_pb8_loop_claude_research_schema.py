"""SDK output constraints must admit the actual versioned research decision contract."""
import copy
import json
from pathlib import Path
from types import SimpleNamespace

import pytest
from jsonschema import Draft202012Validator
from backend.loops.pb8_loop_claude import _decision_schema
from backend.loops.pb8_loop_ai_v2 import validate_decision
from tests.test_pb8_loop_optimizer import record
from tests.test_pb8_loop_research import research, optimizer, observation, assessment


def schema(row, stage='evaluate', evidence=None):
    """Build the actual Claude SDK schema without a provider or runtime."""
    active = {'session': SimpleNamespace(snapshot={'phase': stage, 'data': {'evidence': evidence or {}}})}
    value = _decision_schema(active, row)
    Draft202012Validator.check_schema(value)
    return Draft202012Validator(value)


@pytest.mark.parametrize('native', [False, True])
@pytest.mark.parametrize('compact', [False, True])
@pytest.mark.parametrize('stage', ['bootstrap', 'evaluate'])
def test_research_decisions_support_full_and_compact_native_variants(record, native, compact, stage):
    """Both generations can submit the experiment and boundary plan the domain requires."""
    _, row = record
    row['optimizer_research_version'] = 1
    if native:
        row['initial_config'] = json.loads((Path(__file__).parent / 'fixtures/pb9_optimize_metadata.json').read_text())['template']
    config = copy.deepcopy(row['initial_config'])
    config['optimize']['seed'] = None
    variant = {'reason':'A distinct scoring hypothesis', 'experiment':{'purpose':'explore','budget_fraction':1},
               'boundary_response':[{'id':'edge','action':'retain','reason':'Test scoring instead'}]}
    if compact:
        variant.update(base_optimizer='initial',optimizer_patch={'scoring':[{'metric':'gain','goal':'max'}]})
    else:
        variant.update(config=config,overrides={})
    decision = {'reason':'Separate research from the bot winner','variants':[variant]}
    if stage == 'evaluate':
        decision.update(winner_operation=None,finish=False,optimizer_assessment=assessment())
    schema(row,stage).validate(decision)


def test_domain_valid_measured_assessment_is_sdk_representable(research):
    """Regress the live failure: a real qualified research decision must pass both validators."""
    _, row, controller = research
    optimizer(row,controller,'optimizer',fraction=1)
    candidate = observation(row,'optimizer','cpu',3)
    row['phase']='evaluate'
    evidence={'observations':[candidate],'winner_options':{'cpu':candidate},'remaining_rounds':0}
    decision={'reason':'A measured optimizer recommendation is separate from the winning bot',
              'winner_operation':'cpu','finish':True,'variants':[], 'optimizer_assessment':assessment()}
    validate_decision(row,'evaluate',evidence,json.dumps(decision))
    schema(row,evidence=evidence).validate(decision)
    missing=copy.deepcopy(decision); del missing['optimizer_assessment']
    assert not schema(row,evidence=evidence).is_valid(missing)


@pytest.mark.parametrize('change', ['repeat','fraction','seed','unknown','both_forms','missing_plan'])
def test_schema_rejects_unreviewed_research_controls(record, change):
    """Adding research fields never permits arbitrary tools, RNG or unequal budgets."""
    _, row = record; row['optimizer_research_version']=1
    variant={'reason':'Distinct bounds', 'experiment':{'purpose':'explore','budget_fraction':1},
             'boundary_response':[], 'base_optimizer':'initial', 'optimizer_patch':{'bounds':{}}}
    if change=='repeat':variant['experiment']['purpose']='replicate'
    elif change=='fraction':variant['experiment']['budget_fraction']=.5
    elif change=='seed':variant['optimizer_patch']['seed']=42
    elif change=='unknown':variant['command']='do something'
    elif change=='both_forms':variant.update(config=row['initial_config'],overrides={})
    else:del variant['experiment']
    assert not schema(row,'bootstrap').is_valid({'reason':'Bounded test','variants':[variant]})


def test_adaptive_compact_assessment_policy_is_sdk_representable(record):
    """The schema admits the documented domain-supported all-candidate policy."""
    _, row=record
    evidence={'evaluation_policy':{'mode':'adaptive'}}
    decision={'reason':'Common training criteria','winner_operation':None,'finish':True,'variants':[],
              'evaluation_criteria':assessment()['criteria'],
              'candidate_assessment_policy':{'scope':'all_training_candidates','reason':'Controller assesses every option'}}
    schema(row,evidence=evidence).validate(decision)
    del decision['candidate_assessment_policy']
    assert not schema(row,evidence=evidence).is_valid(decision)
