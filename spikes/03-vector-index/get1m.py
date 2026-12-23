"""Rows for x.f16. The finished spike uses only the first 195,000 rows (96 runs, then truncate)."""
import sys,os; sys.path.insert(0,os.path.dirname(os.path.abspath(__file__)))
from fetch import *; from concurrent.futures import ThreadPoolExecutor
import pyarrow.parquet as pq
if not os.path.exists(f'{D}/q.npy'):
    urllib.request.urlretrieve(f'https://huggingface.co/datasets/{R}/resolve/{REV}/queries_parquet/queries.parquet',f'{D}/queries.parquet')
    t=pq.read_table(f'{D}/queries.parquet',columns=['emb'])['emb'].to_pylist(); q=np.array(t,'f4')
    q=q[np.random.Generator(np.random.PCG64(3)).permutation(len(q))]; np.save(f'{D}/q.npy',q); print(q.shape,flush=True)
NR=96; m=np.memmap(f'{D}/x.f16','<f2','r+' if os.path.exists(f'{D}/x.f16') else 'w+',shape=(NR*RUN,DIM))
dp=f'{D}/done1m.json'; done=set(json.load(open(dp))) if os.path.exists(dp) else set(); t0=time.time(); fetch_run.__globals__['_p']=plan()
def g(i): m[i*RUN:(i+1)*RUN]=fetch_run(i); return i
with ThreadPoolExecutor(16) as ex:
    for i in ex.map(g,[i for i in range(NR) if i not in done]):
        done.add(i)
        if i%20==19: m.flush(); json.dump(sorted(done),open(dp,'w')); print(i,time.time()-t0,flush=True)
m.flush(); json.dump(sorted(done),open(dp,'w')); print('done',flush=True)
