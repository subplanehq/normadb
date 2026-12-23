"""Test queries, once, at the settings in chosen.json. Then the switch-over timing on tuning queries, and interpreter overhead."""
import sys,os; sys.path.insert(0,os.path.dirname(os.path.abspath(__file__)))
from lib import *
ch=json.load(open(f'{H}/chosen.json')); x=X(); q=Q(); x8_,s8=x8(); g=np.load(f'{D}/gt_all.npz')['s']; G={s:np.load(f'{D}/gt_{s}.npz') for s in ('tune','test')}
with lock('s'): cen,asg=clusters(ch['nl']); ix=Index(x,x8_,s8,np.arange(NB),cen,asg[:NB],ch['bits'],ch['planes'])
res=dict(env=env(),chosen=ch,clusters=ix.nl,mem=ix.mem(),int8_bytes=NB*(DIM+4),f16_bytes=NB*DIM*2,test=[],switch=[],python={})
BM=lambda s,k,l:np.load(f'{D}/bm/{s}_{k}_{l}.npy')
def arg(c): return c['P'],c['T'],c['R'],c['mode'],c.get('R2',40)
def one(split,k,l,path,n=None):
    s={'tune':slice(0,100),'test':slice(477,877)}[split]
    if k=='all': s=slice(0,100) if split=='tune' else TEST; b=None; gt=g[s]
    else: b=list(BM(split,k,l)); gt=G[split][f'{k}_{l}']
    Qs=q[s]; run=(lambda a,bb:ix.search(a,bb,*arg(ch['levels'][str(l)]))) if path=='index' else (lambda a,bb:ix.exact(a,bb,path))
    with Busy() as bz:
        run(Qs[:200],None if b is None else b[:200]); T=[run(Qs,b) for _ in range(3)]
    o=T[0][0]; r,loss=recall(x,Qs,o,gt); row=dict(split=split,kind=k,level=l,path=path,recall=r.mean(),p5=np.percentile(r,5),worst=r.min(),sim_loss=loss.mean(),others=bz.others,n=len(Qs),**pct([t[1] for t in T]))
    if path=='index': st=T[0][2]; row.update(visited=st[:,0].mean(),scored=st[:,1].mean(),route_ms=st[:,2].mean()/1e6,scan_ms=st[:,3].mean()/1e6,rescore_ms=st[:,4].mean()/1e6)
    return row
def add(key,row): res[key].append(row); print({k:(round(v,4) if isinstance(v,float) else v) for k,v in row.items()},flush=True); save('final',res)
qq=quiet(1.5,1200); qq.__enter__()
for k,l in [('all',1.0),('all','1.0-rule')]+[(k,l) for l in (0.1,0.01,0.001) for k in ('random','topic','shell')]:
    for path in ('index','f16','int8+f16'):
        if k=='all' and path!='index': continue
        if path=='index' and not ch['levels'].get(str(l)): continue
        add('test',one('test',k,l,path))
for l in (0.3,0.1,0.03,0.01,0.003,0.001):
    for k in ('random','topic'):
        for path in ('index','f16','int8+f16'):
            if path=='index' and not ch['levels'].get(str(l)): continue
            add('switch',one('tune',k,l,path))
c=arg(ch['levels']['1.0']); ns=[]; inn=[]
if 1:
    for j in range(200): ix.search(q[j:j+1],None,*c)
    for j in range(200): t=time.perf_counter_ns(); inn.append(ix.search(q[j:j+1],None,*c)[1][0]); ns.append(time.perf_counter_ns()-t)
qq.__exit__(None,None,None); res['python']=dict(call=pct(ns),kernel=pct(inn),overhead_us=float(np.median(np.array(ns)-np.array(inn))/1e3)); print(res['python']); save('final',res)
