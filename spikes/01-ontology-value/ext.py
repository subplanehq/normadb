"""Shared pieces for the added tests. Importing prime_eval loads the data and fits the ada models."""
import sys; sys.path.insert(0,'.')
import prime_eval as P, numpy as np, json
from common import *
RES='results_%s.json'
def tune(ix,c,grid,passes=1):
    best=P.run(ix,c)[:,0].mean(); tries=1
    for _ in range(passes):
        c0=c
        for k,vs in grid.items():
            for v in vs:
                if c[k]==v: continue
                s=P.run(ix,{**c,k:v})[:,0].mean(); tries+=1
                if s>best: best,c=s,{**c,k:v}
        if c==c0: break
    P.log('tuned',round(best,4),tries,c); return c,best
D=dict(alias=True,m=10,beta=.3,a=.5,g2=.3,gw=1,alpha=.3,wmin=.05,tau=.1)
G1=dict(gw=[.5,2,4],a=[0,.5,1],g2=[0,.3,1],m=[0,10,30],beta=[.1,.3,1]); G2=dict(gw=[.5,2,4],alpha=[.15,.3,.5],m=[0,10,30],beta=[.1,.3,1])
def ci(d,n=5000,seed=0):
    d=np.asarray(d)*100; r=np.random.default_rng(seed); m=d[r.integers(len(d),size=(n,len(d)))].mean(1); return [round(float(x),2) for x in(d.mean(),*np.percentile(m,[2.5,97.5]))]
def summ(r): return dict(zip(('R20','H1','R5','MRR'),np.round(r.mean(0)*100,2).tolist()))
# ---- learned linear fusion. features: scaled vector, BM25 and graph score, then reciprocal ranks
def feats(a):
    ix,c=a; out=[]; G=None
    if c['algo']: G=np.asarray(P.gscore(ix,c)[0])
    for b,q in enumerate(ix):
        m=P.tmask(q,c); Ls=[]
        for I,S in((P.VI[q],P.VS[q]),(P.BI[q],P.BS[q])):
            s=(S-S[-1])/max(S[0]-S[-1],1e-6)
            if m is not None: k=m[P.nt[I]]; I,s=I[k],s[k]
            Ls.append((I,s))
        if G is not None:
            g=G[b].copy(); g[[x for z in P.links[c['alias']][q] for x in z]]=0
            if m is not None: g[~m[P.nt]]=0
            g/=max(g.max(),1e-9); k=np.argpartition(-g,TOPL)[:TOPL]; k=k[g[k]>0]; k=k[np.argsort(-g[k])]; Ls.append((k,g[k]))
        cand=np.unique(np.concatenate([I[:TOPL] for I,_ in Ls])); F=np.zeros((len(cand),6),np.float32)
        for j,(I,s) in enumerate(Ls):
            p=np.searchsorted(cand,I); p[p==len(cand)]=0; ok=cand[p]==I if len(cand) else np.zeros(0,bool)
            F[p[ok],j]=s[ok]; F[p[ok],3+j]=61/(61+np.arange(len(I))[ok])
        out.append((cand,F))
    return out
def getf(ix,c):
    ch=[ix[z:z+32] for z in range(0,len(ix),32)]
    with P.mp.get_context('fork').Pool(6) as pool: return [x for r in pool.map(feats,[(x,c) for x in ch],chunksize=1) for x in r]
def train_fusion(ix,F,cols,ep=400):
    X=[];Y=[];S=[]
    for n,(q,(cand,f)) in enumerate(zip(ix,F)):
        y=np.isin(cand,P.ans[q])
        if y.any(): X.append(f[:,cols]);Y.append(y);S.append(np.full(len(y),n))
    X,Y,S=torch.from_numpy(np.concatenate(X)),torch.from_numpy(np.concatenate(Y)),torch.from_numpy(np.concatenate(S))
    _,S=torch.unique(S,return_inverse=True); n=int(S.max())+1; w=torch.ones(len(cols),requires_grad=True); op=torch.optim.Adam([w],lr=.1)
    def lse(z,s): 
        mx=torch.full((n,),-1e9).scatter_reduce(0,s,z.detach(),'amax'); return torch.log(torch.zeros(n).index_add(0,s,torch.exp(z-mx[s])))+mx
    for _ in range(ep): op.zero_grad(); z=X@w; l=(lse(z,S)-lse(z[Y],S[Y])).mean(); l.backward(); op.step()
    return w.detach().numpy()
def score_fusion(ix,F,w,cols): return np.array([metrics(cand[np.argsort(-(f[:,cols]@w),kind='stable')],P.ans[q]) for q,(cand,f) in zip(ix,F)])
