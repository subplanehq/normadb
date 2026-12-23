import sys; sys.path.insert(0,'.')
from common import *
import multiprocessing as mp, itertools
torch.manual_seed(0)
p=pickle.load(open(O+'prime.pkl','rb')); N=len(p['names']); nt=p['nt']; R=18; NT=10
e=np.load(O+'edges.npz'); ei,et=e['ei'],e['et']
pos={i:k for k,i in enumerate(p['qid'])}; SP={s:np.array([pos[i] for i in v]) for s,v in p['sp'].items()}
ans=p['ans']; T0=time.time()
def log(*a): print(f'[{time.time()-T0:.0f}s]',*a,flush=True)
base=[a+' '+' '.join(b)+' '+d for a,b,d in zip(p['names'],p['aliases'],p['desc'])]
ada_d=np.load(O+'ada_d.npy',mmap_mode='r'); ada_q=np.load(O+'ada_q.npy')
VI,VS=vec(ada_d,ada_q,'ada'); B0=bm25(base,p['q'],'base'); B1=bm25([a+' '+b for a,b in zip(base,p['reltxt'])],p['q'],'rel'); log('retrieval')
STOP=set(bm25s.tokenization.STOPWORDS_EN)|set('gene genes protein proteins disease diseases drug drugs pathway pathways effect effects phenotype phenotypes condition conditions symptom symptoms syndrome disorder can has was not are all set for the and how who what which target targets enzyme carrier transporter cell binding process function heart skin pain'.split())
LK=Linker(p['names'],p['aliases'],STOP)
links={a:[LK.link(q,a) for q in p['q']] for a in(True,False)}
log('linked frac',np.mean([len(x)>0 for x in links[True]]),np.mean([len(x)>0 for x in links[False]]),'mean',np.mean([len(x) for x in links[True]]))
def graph(ei,et):
    return [sp.csr_matrix((np.ones((et==r).sum(),np.float32),(ei[0,et==r],ei[1,et==r])),shape=(N,N)) for r in range(R)]
def damage(kind,f,seed=0):
    rng=np.random.default_rng(seed); u=ei[0]<=ei[1]; s,t,r=ei[0][u].copy(),ei[1][u].copy(),et[u]; m=rng.random(len(r))<f
    if kind=='remove': s,t,r=s[~m],t[~m],r[~m]
    else: # new endpoint of the same type, so the ontology still accepts the fact
        for ty in range(NT):
            k=np.where(m&(nt[t]==ty))[0]; t[k]=rng.choice(np.where(nt==ty)[0],len(k))
    return np.array([np.r_[s,t],np.r_[t,s]]),np.r_[r,r]
# ---- question understanding, learned on train only
def fit(X,Y,tr,multi,ep=300):
    X=torch.from_numpy(np.array(X)); Y=torch.from_numpy(Y); m=torch.nn.Linear(X.shape[1],Y.shape[1] if multi else NT); op=torch.optim.AdamW(m.parameters(),lr=.02,weight_decay=.01); 
    lf=torch.nn.BCEWithLogitsLoss() if multi else torch.nn.CrossEntropyLoss()
    for _ in range(ep): op.zero_grad(); l=lf(m(X[tr])*10,Y[tr]); l.backward(); op.step()
    return m
def predict(m,X,multi):
    with torch.no_grad(): z=m(torch.from_numpy(np.array(X)))*10; return (torch.sigmoid(z) if multi else torch.softmax(z,1)).numpy()
A=graph(ei,et)
Yt=np.array([np.bincount(nt[a],minlength=NT).argmax() for a in ans]); Yr=np.zeros((len(ans),R),np.float32)
for i,(a,l) in enumerate(zip(ans,links[True])):
    s=[x for z in l for x in z]
    if s:
        a=np.array(a)
        for r in range(R):
            if A[r][s][:,a].nnz: Yr[i,r]=1
mt=fit(ada_q,Yt,SP['train'],0); mr=fit(ada_q,Yr,SP['train'],1); PT=predict(mt,ada_q,0); PR=predict(mr,ada_q,1)
log('answer type acc test',(PT.argmax(1)==Yt)[SP['test']].mean(),'answer 1 hop from a linked entity',(Yr.sum(1)>0)[SP['test']].mean())
WG=Yr[SP['train']].mean(0); WG=WG/WG.max()          # 4a: global relation weights
def setup(gr):
    global A,DEG; A=gr; DEG=np.stack([np.asarray(a.sum(1)).ravel() for a in A]).astype(np.float32)
def seeds(ix,c):
    row,col,val=[],[],[]
    for b,q in enumerate(ix):
        for ent in links[c['alias']][q]:
            for x in ent: row.append(b);col.append(x);val.append(1/len(ent))
        if c['m']:
            for r,x in enumerate(rrf([VI[q][:c['m']],BI[q][:c['m']]],[1,1])[:c['m']]): row.append(b);col.append(x);val.append(c['beta']/(r+1))
    return sp.csr_matrix((np.array(val,np.float32),(row,col)),shape=(len(ix),N))
def step(X,W,a):
    """one hop. X: sparse or dense BxN, W: BxR relation weights"""
    out=np.zeros((X.shape[0],N),np.float32); dense=not sp.issparse(X)
    for r in range(R):
        if W[:,r].max()<1e-3: continue
        d=np.where(DEG[r]>0,np.maximum(DEG[r],1)**-a,0).astype(np.float32)
        if dense: out+=(A[r]@((X*d)*W[:,r:r+1]).T).T   # symmetric relations
        else: 
            Z=(sp.diags(W[:,r]).tocsr().astype(np.float32)@X@sp.diags(d).tocsr().astype(np.float32)@A[r]).tocoo(); out[Z.row,Z.col]+=Z.data
    return out
UNI=np.ones(R,np.float32)
def untyped_step(X,a):
    d=DEG.sum(0); d=np.where(d>0,np.maximum(d,1)**-a,0).astype(np.float32)
    if sp.issparse(X): return np.asarray((X@sp.diags(d).tocsr().astype(np.float32)@AU).todense())
    return (AU@(X*d).T).T
def gscore(ix,c):
    S=seeds(ix,c); W={'static':np.tile(WG,(len(ix),1)),'intent':PR[ix]}.get(c['w'])
    if W is not None: W=(W*(W>c.get('wmin',0))).astype(np.float32)
    if c['algo']=='exp':
        f=(lambda X:untyped_step(X,c['a'])) if W is None else (lambda X:step(X,W,c['a']))
        g=f(S)
        if c['g2']: 
            h=g if g.shape else g; h=h/np.maximum(h.max(1,keepdims=True),1e-9); g=h; h2=h.copy()
            # keep only the strongest 300 intermediates per question, as a real engine would
            cap=c.get('cap',300); th=np.partition(h2,-cap,axis=1)[:,-cap][:,None]; h2[h2<th]=0
            h2=f(sp.csr_matrix(h2)); g=g+c['g2']*h2/np.maximum(h2.max(1,keepdims=True),1e-9)
        return g,S
    W2=np.ones((len(ix),R),np.float32) if W is None else W+1e-6
    dw=W2@DEG; S0=np.asarray(S.todense()); S0/=np.maximum(S0.sum(1,keepdims=True),1e-9); x=S0
    for _ in range(4):
        y=x/np.maximum(dw,1e-9)
        nx=(AU@y.T).T if W is None else sum((A[r]@(y*W2[:,r:r+1]).T).T for r in range(R) if W2[:,r].max()>1e-3)
        x=c['alpha']*S0+(1-c['alpha'])*nx
    return x,S
def tmask(q,c): # allowed answer types
    return PT[q]>=min(c['tau'],PT[q].max()) if c.get('t') else None
def work(a):
    ix,c=a; res=[]
    G=None
    if c['algo']: G,S=gscore(ix,c); G=np.asarray(G)
    for b,q in enumerate(ix):
        m=tmask(q,c); v,bm=VI[q],BI[q]
        if m is not None: v,bm=v[m[nt[v]]],bm[m[nt[bm]]]
        L,w=[v[:TOPL],bm[:TOPL]],list(c.get("hw",(1,1)))
        if c.get('setup')==1: w=[1,0]
        if G is not None:
            g=G[b].copy(); g[[x for z in links[c['alias']][q] for x in z]]=0
            if m is not None: g[~m[nt]]=0
            g/=max(g.max(),1e-9); g[VI[q]]*=1+1e-1*np.clip((VS[q]-VS[q][-1])/max(VS[q][0]-VS[q][-1],1e-6),0,1)
            k=np.argpartition(-g,TOPL)[:TOPL]; k=k[g[k]>0]; L.append(k[np.argsort(-g[k])]); w.append(c['gw'])
        res.append(metrics(rrf(L,w),ans[q]))
    return res
def run(ix,c):
    ch=[ix[z:z+32] for z in range(0,len(ix),32)]
    with mp.get_context('fork').Pool(6) as P: return np.array([m for r in P.map(work,[(x,c) for x in ch],chunksize=1) for m in r])
def boot(a,b,n=5000):
    d=(a-b)[:,0]*100; r=np.random.default_rng(0); m=d[r.integers(len(d),size=(n,len(d)))].mean(1); return round(d.mean(),2),[round(float(x),2) for x in np.percentile(m,[2.5,97.5])]
def init():
    global AU,BI; setup(A); AU=sum(A[1:],A[0]).tocsr()
if __name__=='__main__':
    torch.set_num_threads(1); BI=B0[0]; init(); out={}
    val=SP['val'][np.random.default_rng(0).permutation(len(SP['val']))[:900]]; test=SP['test']
    bs=[]
    for n,x in(('base',B0),('rel',B1)): BI=x[0]; bs.append(run(val,dict(algo=None))[:,0].mean()); log('val hybrid bm25',n,bs[-1])
    BI=(B0,B1)[int(np.argmax(bs))][0]; 
    D=dict(alias=True,m=10,beta=.3,a=.5,g2=.3,gw=1,alpha=.3,wmin=.05,tau=.1)
    def tune(c,grid):
        best=run(val,c)[:,0].mean()
        for _ in range(1):
            for k,vs in grid.items():
                for v in vs:
                    if c[k]==v: continue
                    s=run(val,{**c,k:v})[:,0].mean()
                    if s>best: best,c=s,{**c,k:v}
        log('tuned',best,c); return c
    G1=dict(gw=[.5,2,4],a=[0,1],g2=[0,1],m=[0,30],beta=[.1,1]); G2=dict(gw=[.5,2,4],alpha=[.15,.5],m=[0,30],beta=[.1,1])
    C={'1 vector':dict(D,algo=None,setup=1),'2 hybrid':dict(D,algo=None),'2t hybrid+type':tune(dict(D,algo=None,t=1),dict(tau=[.02,.3])),
     '3 untyped':tune(dict(D,algo='exp',w=None),G1),'3t untyped+type':tune(dict(D,algo='exp',w=None,t=1),G1),
     '4a typed static':tune(dict(D,algo='exp',w='static'),G1),'4b typed intent':tune(dict(D,algo='exp',w='intent',t=1),{**G1,'wmin':[.01,.2]}),
     '5 typed PPR':tune(dict(D,algo='ppr',w='intent',t=1),G2),'5u untyped PPR':tune(dict(D,algo='ppr',w=None),G2)}
    C['4b no aliases']={**C['4b typed intent'],'alias':False}
    Rz={n:run(test,c) for n,c in C.items()}
    for n,r in Rz.items(): out[n]=dict(cfg=C[n],R20=r[:,0].mean()*100,H1=r[:,1].mean()*100,R5=r[:,2].mean()*100,MRR=r[:,3].mean()*100,vs_hybrid=boot(r,Rz['2 hybrid']),vs_untyped=boot(r,Rz['3 untyped'])); log(n,{k:v for k,v in out[n].items() if k!='cfg'})
    A0=A
    for kind in('remove','miswire'):
        for f in(.1,.25,.5):
            A=graph(*damage(kind,f)); init()
            for n in('3 untyped','4a typed static','4b typed intent','5 typed PPR'):
                r=run(test,C[n]); out[f'{kind} {f} {n}']=dict(R20=r[:,0].mean()*100,vs_hybrid=boot(r,Rz['2 hybrid'])); log(kind,f,n,out[f'{kind} {f} {n}'])
    json.dump(out,open('results_prime.json','w'),indent=1,default=float); np.savez(O+'prime_perq.npz',**{k.replace(' ','_'):v for k,v in Rz.items()})
