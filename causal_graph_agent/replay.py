"""Trace projection does not invoke actions; execution replay is explicit."""
import copy


def trace_replay(events):
    state, statuses = {}, {}
    for event in events:
        kind = event['type']
        if kind in {'run_started','checkpoint_restored','intervention_applied'}:
            state = copy.deepcopy(event['state'])
        elif kind == 'state_updated':
            state.update(copy.deepcopy(event['changes']))
            for key in event.get('invalidated', []):
                statuses[key] = 'INVALIDATED'
        elif kind == 'tasks_cancelled':
            for key in event['task_ids']:
                if statuses.get(key) != 'SUCCEEDED':
                    statuses[key] = 'CANCELLED'
        elif kind == 'graph_patch':
            for key in event['invalidated']:
                statuses[key] = 'INVALIDATED'
        elif kind == 'task_finished':
            statuses[event['task_id']] = event['status']
            if event['status'] == 'SUCCEEDED':
                state.update(copy.deepcopy(event['outputs']))
        elif kind == 'run_finished':
            statuses = dict(event['statuses'])
    return {'state': state, 'statuses': statuses, 'kind': 'recorded_trace_replay'}


async def execution_replay(environment, snapshot, actions):
    if not getattr(environment,'isolated',False):
        raise PermissionError('execution replay requires an isolated environment')
    environment.restore(snapshot)
    outcomes=[]
    for action in actions:
        outcomes.append(await environment.execute(copy.deepcopy(action)))
    return {'kind':'sandbox_execution_replay', 'outcomes':outcomes,
            'environment_version':environment.version, 'final_state':environment.observe()}
