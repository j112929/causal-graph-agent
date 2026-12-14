"""Connect the durable deployment registry to the local agent runtime."""
from .evaluation.agents import learn_memory, solve
from .evaluation.environments import manifest


class PolicyRunner:
    def __init__(self,authority,memory):
        self.authority,self.memory=authority,memory

    @classmethod
    async def create(cls,authority):
        return cls(authority,await learn_memory(manifest('development',range(3))))

    async def run(self,case):
        if self.authority.is_stopped():
            raise PermissionError('emergency stop active')
        deployment=self.authority.deployment()
        result=await solve(case,deployment['policy']['planning_strategy'],self.memory,stop_check=self.authority.is_stopped)
        result['policy_version']=deployment['version']
        for event in result['execution_trace']:
            event['policy_version']=deployment['version']
        return result
