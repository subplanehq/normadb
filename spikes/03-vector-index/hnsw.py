"""HNSW baseline (faiss). Tuning and test in one go: the graph is expensive to build and its only search knob is efSearch."""
import sys,os; sys.path.insert(0,os.path.dirname(os.path.abspath(__file__)))
import faiss; from lib import *
x=X(); q=Q(); x8_,s8=x8(); g=np.load(f'{D}/gt_all.npz')['s']; G={s:np.load(f'{D}/gt_{s}.npz') for s in ('tune','test')}
M=int(sys.argv[1]); f=f'{D}/hnsw{M}.graph'; nt=10
faiss.omp_set_num_threads(nt); ix=faiss.IndexHNSWSQ(DIM,faiss.ScalarQuantizer.QT_fp16,M,faiss.METRIC_INNER_PRODUCT); ix.hnsw.efConstruction=200
with lock('s'): ix.train(np.asarray(x[:10000],'f4'))
bt=0
for i in range(0,NB,10000):
    with lock('s'): t=time.time(); ix.add(np.asarray(x[i:i+10000],'f4')); bt+=time.time()-t
    if i%50000==0: print('built',i,bt,flush=True)
links=faiss.vector_to_array(ix.hnsw.neighbors).nbytes+faiss.vector_to_array(ix.hnsw.offsets).nbytes+faiss.vector_to_array(ix.hnsw.levels).nbytes
sq=faiss.IndexScalarQuantizer(DIM,faiss.ScalarQuantizer.QT_8bit,faiss.METRIC_INNER_PRODUCT)
with lock('s'):
    sq.train(np.asarray(x[:100000],'f4'))
    for i in range(0,NB,50000): sq.add(np.asarray(x[i:i+50000],'f4'))
store={'f16':ix.storage,'int8':sq}; EF=[16,32,64,128,256,512,1024,2048]
def srch(Qs,bms,ef,st,timed):
    """int8 storage is followed by float16 rescoring of the top 40, as for clusters"""
    k=10 if st=='f16' else 40; out=np.empty((len(Qs),10),'u4'); ns=np.empty(len(Qs),'i8')
    def one(j):
        sel=None if bms is None else faiss.IDSelectorBitmap(NB//8,faiss.swig_ptr(bms[j][:NB//8])); pr=faiss.SearchParametersHNSW(sel=sel,efSearch=max(ef,k)); t=time.perf_counter_ns()
        I=ix.search(Qs[j:j+1],k,params=pr)[1]
        if st=='int8':
            r=I[I>=0].astype('u4')[None]; s=np.empty(r.shape,'f4'); L.dots(p(Qs[j:j+1]),1,p(x),p(r),r.shape[1],p(s)); I=r[:,np.argsort(-s[0])[:10]]
        ns[j]=time.perf_counter_ns()-t; o=np.full(10,0xffffffff,'u4'); v=I[0][I[0]>=0]; o[:len(v)]=v; out[j]=o
    if timed: [one(j) for j in range(len(Qs))]
    else: pmap(one,range(len(Qs)),nt)
    return out,ns
faiss.omp_set_num_threads(1); res=dict(env=env(),M=M,efC=200,build_s=bt,build_threads=nt,link_bytes=links,rows=[])
def case(split,kind,l):
    if kind=='all': s=slice(0,100) if split=='tune' else TEST; return q[s],None,g[s]
    s=slice(0,100) if split=='tune' else slice(477,877); return q[s],np.load(f'{D}/bm/{split}_{kind}_{l}.npy'),G[split][f'{kind}_{l}']
jobs=[]
for st in store:
    ix.storage=store[st]
    for kind,l in [('all',1.0)]+[(k,l) for l in (0.1,0.01,0.001) for k in ('random','topic','shell')]:
        Qs,b,gt=case('tune',kind,l); pickd=None
        for ef in EF:
            with lock('s'): o,_=srch(Qs,b,ef,st,False)
            r=recall(x,Qs,o,gt)[0].mean(); row=dict(split='tune',storage=st,kind=kind,level=l,ef=ef,recall=r); res['rows'].append(row)
            if r>=0.96 and pickd is None: pickd=ef; break
        ef=pickd or EF[-1]; Qs,b,gt=case('test',kind,l); n=len(Qs) if kind=='all' else 200
        with lock('s'): o,_=srch(Qs,b,ef,st,False); r=recall(x,Qs,o,gt)[0]
        res['rows'].append(dict(split='test',storage=st,kind=kind,level=l,ef=ef,reached=pickd is not None,recall=r.mean()))
        jobs.append((res['rows'][-1],Qs[:200],b,ef,st)); print(res['rows'][-1],flush=True); save(f'hnsw_{M}',res)
with quiet(1.5,600), Busy() as bz:
    for row,Qs,b,ef,st in jobs: ix.storage=store[st]; srch(Qs[:50],b,ef,st,True); row.update(timed_queries=len(Qs),**pct(srch(Qs,b,ef,st,True)[1]))
res['others']=bz.others; save(f'hnsw_{M}',res)
for r in res['rows']:
    if r['split']=='test': print(r)
ix.storage=store['f16']
