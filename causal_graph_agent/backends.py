"""Pluggable HTTP worker drivers: local async, processes, and Ray tasks."""
import asyncio
import json
from pathlib import Path
import subprocess
import sys
from typing import Protocol
from .worker import worker_loop


class Backend(Protocol):
    def run(self,url,token,workers=2,namespaces=('production',)) -> list[dict]: ...


class AsyncBackend:
    def run(self,url,token,workers=2,namespaces=('production',)):
        async def drive():
            return await asyncio.gather(*(asyncio.to_thread(worker_loop,url,token,f'async-{i}',namespaces) for i in range(workers)))
        return asyncio.run(drive())


class ProcessBackend:
    def run(self,url,token,workers=2,namespaces=('production',)):
        # Spawn isolated interpreters; token is not exposed in command arguments.
        import os,tempfile
        with tempfile.TemporaryDirectory(prefix='cga-workers-') as directory:
            path=Path(directory)/'worker.token'
            path.write_text(token)
            path.chmod(0o600)
            children=[subprocess.Popen([sys.executable,'-m','causal_graph_agent.worker','--url',url,
                '--token-file',str(path),'--worker-id',f'process-{i}','--namespace',namespaces[i%len(namespaces)]],
                stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True) for i in range(workers)]
            try:
                results=[]
                for child in children:
                    out,err=child.communicate(timeout=30)
                    if child.returncode: raise RuntimeError('worker process failed: '+err)
                    results.append(json.loads(out))
                return results
            finally:
                for child in children:
                    if child.poll() is None: child.kill()
                    child.wait()


class RayBackend:
    def __init__(self,address=None): self.address=address
    def run(self,url,token,workers=2,namespaces=('production',)):
        import os,tempfile
        if self.address is None and 'RAY_AUTH_TOKEN_PATH' not in os.environ:
            directory=Path(tempfile.gettempdir())/('cga-ray-'+str(os.getuid()))
            directory.mkdir(mode=0o700,exist_ok=True)
            path=directory/'auth_token'
            if not path.exists():
                import secrets
                try:
                    fd=os.open(str(path),os.O_CREAT|os.O_EXCL|os.O_WRONLY,0o600)
                except FileExistsError: pass
                else:
                    with os.fdopen(fd,'w') as handle: handle.write(secrets.token_hex(32))
            os.environ['RAY_AUTH_TOKEN_PATH']=str(path)
        import ray
        owned=not ray.is_initialized()
        if owned:
            ray.init(address=self.address,**({} if self.address else {'num_cpus':workers}),include_dashboard=False,logging_level='ERROR')
        try:
            remote=ray.remote(num_cpus=1)(worker_loop)
            refs=[remote.remote(url,token,f'ray-{i}',namespaces,2) for i in range(workers)]
            return ray.get(refs,timeout=60)
        finally:
            if owned: ray.shutdown()
