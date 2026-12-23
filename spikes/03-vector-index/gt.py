"""Ground truth and filter bitmaps for the 150k base set. Filter bitmaps cover 195k ids, only base ids set."""
import sys,os; sys.path.insert(0,os.path.dirname(os.path.abspath(__file__)))
from lib import *
x=X(); q=Q(); nq=len(q); N=NB
n=np.linalg.norm(np.asarray(x[:20000],'f4'),axis=1); print('norms',n.min(),n.max(),flush=True)
# unfiltered, all queries
top=np.full((nq,10),-9,'f4'); ids=np.zeros((nq,10),'i8')
for i in range(0,N,50000):
    s=q@np.asarray(x[i:i+50000],'f4').T; k=np.argpartition(-s,9,1)[:,:10]; v=np.take_along_axis(s,k,1)
    a=np.concatenate([top,v],1); b=np.concatenate([ids,k+i],1); o=np.argsort(-a,1)[:,:10]; top=np.take_along_axis(a,o,1); ids=np.take_along_axis(b,o,1)
np.savez(f'{D}/gt_all.npz',s=top,i=ids); print('unfiltered done',flush=True)
LV=[0.3,0.1,0.03,0.01,0.003,0.001]; g=np.random.default_rng(33); os.makedirs(f'{D}/bm',exist_ok=True)
W=NT//8+(-(NT//8))%8
for split,qs,lv in (('tune',np.arange(100),LV),('test',np.arange(477,877),[0.1,0.01,0.001])):
    f={(k,l):np.lib.format.open_memmap(f'{D}/bm/{split}_{k}_{l}.npy','w+','u1',(len(qs),W)) for k in ('random','topic','shell') for l in lv}
    G={k:np.zeros((len(qs),10),'f4') for k in f}; meta={'anchor_sim':[],'median_sim':[]}
    for b in range(0,len(qs),50):
        qb=qs[b:b+50]; S=np.empty((len(qb),N),'f4')
        for i in range(0,N,50000): S[:,i:i+50000]=q[qb]@np.asarray(x[i:i+50000],'f4').T
        cut=np.partition(S,N//10,1)[:,N//10]; an=np.array([g.choice(np.flatnonzero(S[j]<cut[j])) for j in range(len(qb))]); A=np.asarray(x[an],'f4')
        T=np.empty_like(S)
        for i in range(0,N,50000): T[:,i:i+50000]=A@np.asarray(x[i:i+50000],'f4').T
        for j in range(len(qb)):
            meta['anchor_sim'].append(float(S[j,an[j]])); meta['median_sim'].append(float(np.median(S[j])))
            to=np.argpartition(-T[j],[int(N*l) for l in lv]); so=np.argpartition(S[j],[int(N*l) for l in lv])
            for l in lv:
                m=int(N*l)
                for k,r in (('random',g.choice(N,m,replace=False)),('topic',to[:m]),('shell',so[:m])):
                    z=np.zeros(W*8,bool); z[r]=1; f[k,l][b+j]=np.packbits(z,bitorder='little'); v=S[j][r]; G[k,l][b+j]=-np.sort(np.partition(-v,9)[:10])
        print(split,b,flush=True)
    for k in f: f[k].flush()
    np.savez(f'{D}/gt_{split}.npz',**{f'{k}_{l}':v for (k,l),v in G.items()}); json.dump(meta,open(f'{D}/gt_{split}_meta.json','w'))
