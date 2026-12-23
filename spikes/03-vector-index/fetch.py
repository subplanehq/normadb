"""Download runs of rows with HTTP range requests. fetch_run(i) -> float16 array (2048,1024)."""
import json, os, time, urllib.request
import numpy as np
D=os.path.expanduser('~/.cache/normadb-spikes/03'); REV='e78737fe92ac1b783211b705c12207ca75fcc9b7'
R='CohereLabs/msmarco-v2.1-embed-english-v3'; RUN=2048; DIM=1024
def plan():
    p=f'{D}/files.json'
    if not os.path.exists(p):
        u=f'https://huggingface.co/api/datasets/{R}/tree/{REV}/passages_npy'
        fs=json.load(urllib.request.urlopen(u)); json.dump([(f['path'],f['size']) for f in fs],open(p,'w'))
    fs=json.load(open(p)); runs=[(f,s) for f,(n,z) in enumerate(fs) for s in range((z-128)//2048//RUN)]
    o=np.random.Generator(np.random.PCG64(3)).permutation(len(runs))
    return fs,[runs[i] for i in o]
_p=None
def fetch_run(i):
    global _p
    if _p is None:_p=plan()
    fs,runs=_p; f,s=runs[i]; a=128+s*RUN*DIM*2; n=RUN*DIM*2
    u=f'https://huggingface.co/datasets/{R}/resolve/{REV}/{fs[f][0]}'
    for t in range(12):
        try:
            b=urllib.request.urlopen(urllib.request.Request(u,headers={'Range':f'bytes={a}-{a+n-1}'}),timeout=90).read()
            if len(b)==n: return np.frombuffer(b,'<f2').reshape(RUN,DIM)
        except Exception as e: print('retry',i,repr(e)[:100],flush=True)
        time.sleep(min(60,2**t))
    raise RuntimeError(i)
