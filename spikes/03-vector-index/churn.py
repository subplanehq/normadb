"""Replace 30% in 100 batches. Usage: churn.py random|drift. Reads chosen.json."""
import sys,os; sys.path.insert(0,os.path.dirname(os.path.abspath(__file__)))
from lib import *
sc=sys.argv[1]; ch=json.load(open(f'{H}/chosen.json')); nl,bits,pl=ch['nl'],ch['bits'],ch['planes']; x=X(); q=Q(); x8_,s8=x8(); g=np.random.default_rng(5); ND=NT-NB; allr=np.arange(NT)
qs=q[TEST]; qf=q[477:677]; cases=[(k,float(l)) for l in ch['levels'] if float(l)<1 and ch['levels'][l] for k in ('random','topic')]
if sc=='random': base=np.arange(NB); ins=NB+g.permutation(NT-NB); dele=g.choice(NB,ND,replace=False); tag='base'
else:
    with lock('s'): c=kmeans(x,allr,100,seed=11); a=assign(x,allr,c)
    o=g.permutation(100); rank=np.argsort(o)[a]; r=np.lexsort((g.random(NT),rank)); ins=r[:ND]; dele=r[ND:2*ND]; base=np.sort(r[ND:]); tag='drift'
    ti=np.searchsorted(np.cumsum(np.bincount(rank,minlength=100)),ND); print('topics held back',ti)
final=np.sort(np.concatenate([np.setdiff1d(base,dele),ins])); keep=np.intersect1d(base,final)
al={'before':np.isin(allr,base),'after':np.isin(allr,final)}
# ground truth on each live set, plus the same filters on each
def truth():
    top={v:np.full((len(qs),10),-9,'f4') for v in al}
    for i in range(0,NT,50000):
        S=qs@np.asarray(x[i:i+50000],'f4').T
        for v,m in al.items(): W=np.where(m[i:i+50000],S,-9); top[v]=-np.sort(-np.concatenate([top[v],np.partition(W,W.shape[1]-10,1)[:,-10:]],1),1)[:,:10]
    F={(v,k,l):[] for v in al for k,l in cases}; BM={k:[] for k in F}
    for b in range(0,200,50):
        S=np.concatenate([qf[b:b+50]@np.asarray(x[i:i+50000],'f4').T for i in range(0,NT,50000)],1); an=[]
        for j in range(50): cut=np.quantile(S[j][keep[::10]],0.1); an.append(g.choice(keep[S[j][keep]<cut]))
        A=np.asarray(x[an],'f4'); T=np.concatenate([A@np.asarray(x[i:i+50000],'f4').T for i in range(0,NT,50000)],1)
        for j in range(50):
            u=g.random(NT)
            for v,m in al.items():
                for k,l in cases:
                    z=m&(u<l) if k=='random' else m&(T[j]>=np.partition(T[j][m],int(m.sum()*(1-l)))[int(m.sum()*(1-l))])
                    F[v,k,l].append(-np.sort(np.partition(-S[j][z],9)[:10])); BM[v,k,l].append(np.pad(np.packbits(z,bitorder='little'),(0,8)))
    return top,{k:np.stack(v) for k,v in F.items()},BM
with lock('s'): top,F,BM=truth()
print('truth',flush=True); rot=None; res=dict(env=env(),scenario=sc,chosen=ch,rows=[])
def ev(name,v,rows,cen,asg):
    global rot
    with lock('s'):
        ix=Index(x,x8_,s8,rows,cen,asg[rows],bits,pl,rot); rot=ix.rot; n=np.bincount(asg[rows],minlength=len(cen)); row=dict(name=name,clusters=len(cen),max_cluster=int(n.max()),min_cluster=int(n.min()),recall={},scored={})
        for key,Qs,b,gt,l in [('all',qs,None,top[v],1.0)]+[(f'{k}_{l}',qf,BM[v,k,l],F[v,k,l],l) for k,l in cases]:
            c=ch['levels'][str(l)]; idx=np.array_split(np.arange(len(Qs)),16); O=pmap(lambda i:ix.search(Qs[i],None if b is None else [b[t] for t in i],c['P'],c['T'],c['R'],c['mode'],c.get('R2',40)),idx)
            o=np.concatenate([a[0] for a in O]); row['recall'][key]=recall(x,Qs,o,gt)[0].mean(); row['scored'][key]=np.concatenate([a[2] for a in O])[:,1].mean()
    res['rows'].append(row); print(row,flush=True); save(f'churn_{sc}',res)
with lock('s'): cen,asg=clusters(nl,base,tag)
ev('before','before',base,cen,asg); size=len(base)//nl
A=Dyn(x,base,cen,asg[base],size); N0=Dyn(x,base,cen,asg[base],size); t=time.time(); busy=0
bi=np.array_split(ins,100); bd=np.array_split(dele if sc=='random' else dele,100)
for b in range(100):
    with lock('s'):
        t=time.time(); A.delete(bd[b]); A.insert(bi[b]); A.maintain(); busy+=time.time()-t; N0.delete(bd[b]); N0.insert(bi[b])
    if b%20==19: print('batch',b,A.stats,len(A.cen),busy,flush=True)
    if b in (24,49,74): res.setdefault('progress',[]).append(dict(batch=b+1,clusters=len(A.cen),**A.stats))
assert (np.flatnonzero(A.asg>=0)==final).all()
res['maintenance']=dict(A.stats,seconds=busy,recoded_per_insert=A.stats['recoded']/A.stats['inserts'])
ev('after, with splits and merges','after',final,A.cen,A.asg); ev('after, no splits or merges','after',final,N0.cen,N0.asg)
with lock('s'): cr,ar=clusters(nl,final,tag+'_rebuild')
ev('full rebuild','after',final,cr,ar)
r={n['name']:n['recall'] for n in res['rows']}; res['drop']={k:r['before'][k]-r['after, with splits and merges'][k] for k in r['before']}; res['vs_rebuild']={k:r['full rebuild'][k]-r['after, with splits and merges'][k] for k in r['before']}; save(f'churn_{sc}',res); print(res['drop'],res['vs_rebuild'],res['maintenance'])
