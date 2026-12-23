"""Tuning only. Recall of every setting under the shared lock, then one exclusive hold to time the useful ones."""
import sys,os; sys.path.insert(0,os.path.dirname(os.path.abspath(__file__)))
from lib import *
from itertools import product
x=X(); q=Q(); x8_,s8=x8(); rows=np.arange(NB); g=np.load(f'{D}/gt_all.npz')['s']; gf=np.load(f'{D}/gt_tune.npz')
LV=[0.3,0.1,0.03,0.01,0.003,0.001]; KD=['random','topic','shell']; bm={(k,l):list(np.load(f'{D}/bm/tune_{k}_{l}.npy')) for k in KD for l in LV}
LAY=[(300,1024,1),(300,1024,2),(300,512,1),(150,1024,1),(600,1024,1)]; IX={}; out=[]; info={}
for y in LAY:
    with lock('s'): cen,asg=clusters(y[0]); t=time.time(); ix=IX[y]=Index(x,x8_,s8,rows,cen,asg[:NB],y[1],y[2]); info[str(y)]=dict(build_s=time.time()-t,clusters=ix.nl,mem=ix.mem())
    nc=ix.nl
    def f(c):
        o,ns,st=ix.search(q[TUNE],None,*c); r=recall(x,q[TUNE],o,g[TUNE])[0]; return dict(layout=y,level=1.0,P=c[0],T=0,R=c[2],mode=c[3],recall={'all':r.mean()},scored=st[:,1].mean())
    cfg=[(P_,0,R,m) for P_,R,m in product([4,8,16,24,32,48,64,96,128,256],[20,50,100,200,400],MODE) if P_<=nc]
    with lock('s'): out+=pmap(f,cfg)
    if y in LAY[:2]:
        def f2(c):
            l,*c2=c; r={k:recall(x,q[:100],ix.search(q[:100],bm[k,l],*c2)[0],gf[f'{k}_{l}'])[0].mean() for k in KD}; return dict(layout=y,level=l,P=c[1],T=c[2],R=c[3],mode=c[4],recall=r)
        cfg=[c for c in product(LV,[8,16,32,64,128,256],[0,1000,3000,10000],[20,50,100,200,400],['int8','int8+f16']) if c[2]<=c[0]*NB]
        with lock('s'): out+=pmap(f2,cfg)
    print(y,info[str(y)],flush=True)
def low(o): return min(v for k,v in o['recall'].items() if k!='shell')
S=[o for o in out if 0.94<=low(o)<=0.985 or (low(o)>0.985 and o['R']<=200)]; print(len(out),'settings,',len(S),'timed',flush=True); save('sweep',dict(info=info,rows=out))
n=50
with quiet(2,240) as b0, Busy() as bz:
    t0=time.time()
    for o in S:
        ix=IX[tuple(o['layout'])]; c=(o['P'],o['T'],o['R'],o['mode'])
        if time.time()-t0>540: break
        o['ms']={k:pct(best2(lambda:ix.search(q[:n],None if k=='all' else bm[k,o['level']][:n],*c)[1])) for k in (['all'] if o['level']==1 else ['random','topic'])}
save('sweep',dict(env=env(),others=bz.others,timing_s=time.time()-t0,info=info,rows=out)); print('others',bz.others,'took',time.time()-t0)
for y in LAY:
    for l in [1.0]+LV:
        for o in sorted([o for o in S if o['layout']==y and o['level']==l and low(o)>=0.96 and 'ms' in o],key=lambda o:max(v['mean'] for v in o['ms'].values()))[:2]: print(o['layout'],l,o['P'],o['T'],o['R'],o['mode'],{k:round(float(v),3) for k,v in o['recall'].items()},{k:round(v['mean'],3) for k,v in o['ms'].items()})
