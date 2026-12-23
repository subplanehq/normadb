"""Added STaRK-Prime ablations, damage on the type-aware untyped setups, learned fusion. Usage: prime_ext.py tune|test|fusion|damage KIND FRACTION"""
import os,sys; from ext import *
W=O.replace('work/','01/'); torch.set_num_threads(1)
P.BI,P.BS=P.B1; P.init(); val=P.SP['val'][np.random.default_rng(0).permutation(len(P.SP['val']))[:900]]; test=P.SP['test']
CF='configs.json'
def load(): return json.load(open(CF))
if sys.argv[1]=='tune':     # resumable, one setup at a time
    C=load() if os.path.exists(CF) else {}
    todo={'2 hybrid':(dict(D,algo=None),{},1),'1 vector':(dict(D,algo=None,setup=1),{},1),
     '2w hybrid tuned':(dict(D,algo=None,hw=[1,1]),dict(hw=[[1,.25],[1,.5],[1,2],[1,4]]),1),
     '2t hybrid+type':(dict(D,algo=None,t=1),dict(tau=[.02,.1,.3]),1),
     '3 untyped':(dict(D,algo='exp',w=None),G1,2),'3t untyped+type':(dict(D,algo='exp',w=None,t=1),G1,2),
     '4a typed static':(dict(D,algo='exp',w='static'),G1,1),'4at static+type':(dict(D,algo='exp',w='static',t=1),G1,1),
     '4bn intent, no type':(dict(D,algo='exp',w='intent'),{**G1,'wmin':[.01,.05,.2]},1),'4b typed intent':(dict(D,algo='exp',w='intent',t=1),{**G1,'wmin':[.01,.05,.2]},1),
     '5 typed PPR':(dict(D,algo='ppr',w='intent',t=1),G2,1),'5u untyped PPR':(dict(D,algo='ppr',w=None),G2,2),'5ut untyped PPR+type':(dict(D,algo='ppr',w=None,t=1),G2,2)}
    for n,(c,g,k) in todo.items():
        if n in C: continue
        if P.time.time()-P.T0>420: sys.exit(3)
        P.log(n); c,s=tune(val,c,g,k); C[n]=dict(cfg=c,val=s); json.dump(C,open(CF,'w'),indent=1,default=float)
if sys.argv[1]=='test':
    C=load(); rz={}
    for n,c in C.items(): rz[n]=P.run(test,c['cfg']); P.log(n,summ(rz[n]))
    c=C['4at static+type']['cfg']     # expansion depth and intermediate limit, for the engine design
    for n,x in {'4at one hop':dict(g2=0),'4at cap 30':dict(cap=30),'4at cap 100':dict(cap=100),'4at cap 1000':dict(cap=1000),'4at no search seeds':dict(m=0),'4at no aliases':dict(alias=False)}.items(): rz[n]=P.run(test,{**c,**x}); P.log(n,summ(rz[n]))
    rz['4b no aliases']=P.run(test,{**C['4b typed intent']['cfg'],'alias':False}); np.savez(W+'perq_test.npz',**rz)
if sys.argv[1]=='damage':
    C=load(); kind,f=sys.argv[2],float(sys.argv[3]); P.A=P.graph(*P.damage(kind,f)); P.init(); rz={}
    for n in('3 untyped','3t untyped+type','4a typed static','4b typed intent','5 typed PPR','5ut untyped PPR+type'): rz[n]=P.run(test,C[n]['cfg']); P.log(kind,f,n,summ(rz[n]))
    np.savez(W+f'perq_{kind}_{f}.npz',**rz)
if sys.argv[1]=='fusion':
    C=load(); tr=P.SP['train'][np.random.default_rng(0).permutation(len(P.SP['train']))[:3000]]; out={}; pq={}
    for n in('2 hybrid','2t hybrid+type','3t untyped+type','4at static+type','5 typed PPR'):
        c=C[n]['cfg']; k=3 if c['algo'] else 2; Ft,Fv,Fe=[getf(ix,c) for ix in(tr,val,test)]
        best=None
        for name,cols in(('scores',list(range(k))),('scores+ranks',list(range(k))+[3+j for j in range(k)])):
            w=train_fusion(tr,Ft,cols); v=score_fusion(val,Fv,w,cols)[:,0].mean()
            P.log(n,name,'val',round(v,4),'rrf val',round(C[n]['val'],4),np.round(w,2))
            if best is None or v>best[0]: best=(v,name,cols,w)
        # weighted RRF tuned on val, so learned weights are not only compared with untuned RRF
        g=[(a,b) for a in(.25,.5,1,2,4) for b in((.5,1,2,4,8) if k==3 else(0,))]; rr=lambda F,ix,a,b:score_fusion(ix,F,np.array([1,a,b][:k],np.float32),[3,4,5][:k])
        bw=max(g,key=lambda z:rr(Fv,val,*z)[:,0].mean())
        r=score_fusion(test,Fe,best[3],best[2]); rw=rr(Fe,test,*bw); r0=P.run(test,c); pq[n+' learned']=r; pq[n+' rrf']=r0; pq[n+' rrf tuned']=rw
        out[n]=dict(features=best[1],cols=best[2],weights=best[3].tolist(),rrf=summ(r0),rrf_tuned=summ(rw),rrf_tuned_weights=bw,learned=summ(r),learned_vs_rrf=ci(r[:,0]-r0[:,0]),learned_vs_tuned_rrf=ci(r[:,0]-rw[:,0])); P.log(n,out[n])
        json.dump(out,open(RES%'fusion','w'),indent=1,default=float)
    np.savez(W+'perq_fusion.npz',**pq)
