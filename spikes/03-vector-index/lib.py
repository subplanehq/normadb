import os, sys, json, time, ctypes as C, numpy as np
H=os.path.dirname(os.path.abspath(__file__)); D=os.path.expanduser('~/.cache/normadb-spikes/03'); DIM=1024; NT=195_000; NB=150_000
os.makedirs(f'{H}/results',exist_ok=True)
L=C.CDLL(f'{H}/eng.so'); p=lambda a: None if a is None else a.ctypes.data_as(C.c_void_p)
L.ix_new.restype=C.c_void_p
class P(C.Structure): _fields_=[(k,C.c_int) for k in ('minc','mincodes','R','R2','mode')]
MODE={'int8':0,'f16':1,'int8+f16':2}
def X(): return np.memmap(f'{D}/x.f16','<f2','r',shape=(NT,DIM))
def x8():
    if not os.path.exists(f'{D}/x.i8'):
        x=X(); o=np.empty((NT,DIM),'i1'); s=np.empty(NT,'f4'); L.quant8(p(x),C.c_int64(NT),p(o),p(s)); o.tofile(f'{D}/x.i8'); s.tofile(f'{D}/x.s8'); del o
    return np.memmap(f'{D}/x.i8','i1','r',shape=(NT,DIM)), np.fromfile(f'{D}/x.s8','f4')
def Q(): return np.load(f'{D}/q.npy')
TUNE=slice(0,477); TEST=slice(477,1677)
def norm(a): return a/np.linalg.norm(a,axis=1,keepdims=True)
def kmeans(x,rows,k,seed=3,niter=10,per=100):
    import faiss
    r=np.random.default_rng(seed).choice(rows,min(len(rows),max(per*k,50000),300000),replace=False); r.sort(); t=np.asarray(x[r],'f4')
    km=faiss.Kmeans(DIM,k,niter=niter,spherical=True,seed=seed,max_points_per_centroid=10**9,min_points_per_centroid=1); km.train(t); return norm(km.centroids.copy())
def assign(x,rows,cen,topk=1):
    import faiss
    f=faiss.IndexFlatIP(DIM); f.add(cen.astype('f4')); o=np.empty((len(rows),topk),'i8')
    for i in range(0,len(rows),32768): o[i:i+32768]=f.search(np.asarray(x[rows[i:i+32768]],'f4'),topk)[1]
    return o if topk>1 else o[:,0]
def rotation(x,bits,seed=3):
    g=np.random.default_rng(seed); o=np.linalg.qr(g.standard_normal((bits,bits)))[0].astype('f4')
    if bits==DIM: return o
    s=np.asarray(x[np.sort(g.choice(NB,100000,replace=False))],'f4'); w,v=np.linalg.eigh(s.T@s); return (o@v[:,::-1][:,:bits].T.astype('f4')).astype('f4')
class Index:
    """rows: ids (rows of x.f16) that are alive; asg: cluster of each"""
    def __init__(s,x,x8_,s8,rows,cen,asg,bits=1024,planes=1,rot=None,n=NT):
        nl=len(cen); s.bits=bits; s.planes=planes; s.nl=nl
        s.rot=np.ascontiguousarray(rotation(x,bits) if rot is None else rot); rc=np.ascontiguousarray(cen@s.rot.T); cb=planes*bits//8
        un=np.empty((len(rows),cb),'u1'); fa=np.empty(len(rows),'f4'); fb=np.empty(len(rows),'f4')
        for i in range(0,len(rows),65536):
            e=min(len(rows),i+65536); b=np.asarray(x[rows[i:e]],'f4'); a=asg[i:e].astype('i8'); r=np.ascontiguousarray(b@s.rot.T-rc[a]); rd=(np.einsum('ij,ij->i',b,cen[a])-np.einsum('ij,ij->i',cen[a],cen[a])).astype('f4')
            L.encode(p(r),p(rc),p(a),p(rd),C.c_int64(e-i),bits,planes,p(un[i:e]),p(fa[i:e]),p(fb[i:e]))
        s.finish(x,x8_,s8,rows,cen,asg,un,fa,fb,n)
    def finish(s,x,x8_,s8,rows,cen,asg,un,fa,fb,n):
        nl=s.nl; cb=un.shape[1]; s.cnt=np.bincount(asg,minlength=nl).astype('i4'); pad=(s.cnt+31)//32*32; s.off=np.concatenate([[0],np.cumsum(pad)]).astype('i8'); slots=int(s.off[-1])
        o=np.argsort(asg,kind='stable'); st=np.concatenate([[0],np.cumsum(s.cnt)])[:-1]; pos=s.off[:-1][asg[o]]+np.arange(len(rows))-st[asg[o]]
        rw=np.zeros(slots,'u4'); rw[pos]=o
        s.ids=np.zeros(slots,'u4'); s.codes=np.zeros(slots*cb+64,'u1'); s.fa=np.zeros(slots,'f4'); s.fb=np.zeros(slots,'f4')
        s.codes=s.codes[(-s.codes.ctypes.data)%64:]
        L.pack(p(un),s.bits,s.planes,p(rw),p(s.off),p(s.cnt),nl,p(fa),p(fb),p(np.asarray(rows,'u4')),p(s.ids),p(s.codes),p(s.fa),p(s.fb))
        m=np.abs(cen).max(1); s.c8=np.rint(cen*(127/m)[:,None]).astype('i1'); s.cs=(m/127).astype('f4'); s.keep=(x,x8_,s8)
        s.h=C.c_void_p(L.ix_new(C.c_int64(n),nl,s.bits,s.planes,p(s.rot),p(s.c8),p(s.cs),p(s.off),p(s.cnt),p(s.ids),p(s.codes),p(s.fa),p(s.fb),p(x8_),p(s8),p(x)))
    def mem(s): return dict(codes=slots_b(s.codes),ids=s.ids.nbytes,factors=s.fa.nbytes*2,centroids=s.c8.nbytes,rotation=s.rot.nbytes)
    def _bm(s,bms): return None if bms is None else (C.c_void_p*len(bms))(*[b.ctypes.data for b in bms])
    def search(s,q,bms,minc,mincodes,R,mode='int8',R2=40):
        n=len(q); out=np.empty((n,10),'u4'); sc=np.empty((n,10),'f4'); ns=np.empty(n,'i8'); st=np.empty((n,5),'i8')
        L.search(s.h,p(q),n,s._bm(bms),C.byref(P(minc,mincodes,R,R2,MODE[mode])),p(out),p(sc),p(ns),p(st)); return out,ns,st
    def exact(s,q,bms,mode='f16',R2=40):
        n=len(q); out=np.empty((n,10),'u4'); sc=np.empty((n,10),'f4'); ns=np.empty(n,'i8')
        L.exact(s.h,p(q),n,s._bm(bms),C.byref(P(0,0,0,R2,MODE[mode])),p(out),p(sc),p(ns)); return out,ns
def slots_b(a): return int(a.nbytes)
EPS=2e-7
def recall(x,q,out,gts):
    """gts: (nq,10) exact top-10 sims, descending"""
    s=np.empty(out.shape,'f4'); L.dots(p(q),len(q),p(x),p(out),out.shape[1],p(s))
    n=(gts>-8).sum(1); return ((s>=gts[np.arange(len(q)),n-1][:,None]-EPS).sum(1)/n), (gts.mean(1)-s.mean(1))
def save(name,o): json.dump(o,open(f'{H}/results/{name}.json','w'),indent=1,default=lambda v:v.item() if hasattr(v,'item') else v.tolist())
def env():
    import subprocess; return dict(load=os.getloadavg(),time=time.strftime('%F %T'),cpu='i5-10500T',git='uncommitted')
import fcntl, contextlib
@contextlib.contextmanager
def lock(kind):
    f=open(os.path.expanduser('~/.cache/normadb-spikes/cpu.lock'),'r'); fcntl.flock(f,fcntl.LOCK_EX if kind=='x' else fcntl.LOCK_SH)
    try: yield
    finally: fcntl.flock(f,fcntl.LOCK_UN); f.close()
@contextlib.contextmanager
def pinned():
    a=os.sched_getaffinity(0); os.sched_setaffinity(0,{3})
    try: yield
    finally: os.sched_setaffinity(0,a)
def pmap(f,items,n=8):
    from concurrent.futures import ThreadPoolExecutor
    with ThreadPoolExecutor(n) as ex: return list(ex.map(f,items))
def pct(ns): ns=np.asarray(ns).ravel()/1e6; return dict(p50=float(np.percentile(ns,50)),p99=float(np.percentile(ns,99)),mean=float(ns.mean()))
class Dyn:
    """Clusters under inserts and deletes, with splits, merges and local reassignment (as in SPFresh)."""
    def __init__(s,x,rows,cen,asg,size,n=NT):
        s.x=x; s.size=size; s.cen=cen.copy(); s.asg=np.full(n,-1,'i4'); s.asg[rows]=asg; s.stats=dict(splits=0,merges=0,moved=0,recoded=0,inserts=0); s.rng=np.random.default_rng(3); s.log=[]
    def V(s,r): return np.asarray(s.x[r],'f4')
    def near(s,r):
        o=np.empty(len(r),'i4')
        for i in range(0,len(r),16384): o[i:i+16384]=(s.V(r[i:i+16384])@s.cen.T).argmax(1)
        return o
    def insert(s,r): s.asg[r]=s.near(r); s.stats['inserts']+=len(r); s.stats['recoded']+=len(r)
    def delete(s,r): s.asg[r]=-1
    def split(s,c):
        m=np.flatnonzero(s.asg==c); v=s.V(m); ctr=norm(v.mean(0,keepdims=True)); a=v[(v@ctr[0]).argmin()]; b=v[(v@a).argmin()]; k=np.stack([a,b])
        for _ in range(12):
            l=(v@k.T).argmax(1); 
            if l.min()==l.max(): break
            k=norm(np.stack([v[l==0].mean(0),v[l==1].mean(0)]))
        l=(v@k.T).argmax(1)
        if min((l==0).sum(),(l==1).sum())<len(m)*0.02: return False # one dense blob (duplicates): leave whole
        new=len(s.cen); old=s.cen[c].copy(); s.cen[c]=k[0]; s.cen=np.vstack([s.cen,k[1:]]); s.asg[m]=np.where(l==0,c,new); s.stats['splits']+=1; s.stats['recoded']+=len(m)
        # members may now belong elsewhere; members of the 32 nearest clusters may belong to a new half
        n1=s.near(m); mv=n1!=s.asg[m]; s.asg[m[mv]]=n1[mv]; s.stats['moved']+=int(mv.sum())
        nb=np.argsort(-(s.cen@old))[:34]; nb=nb[(nb!=c)&(nb!=new)]; r=np.flatnonzero(np.isin(s.asg,nb))
        for i in range(0,len(r),16384):
            q=r[i:i+16384]; v=s.V(q); cur=np.einsum('ij,ij->i',v,s.cen[s.asg[q]]); d=v@k.T; b=d.argmax(1); mv=d.max(1)>cur; s.asg[q[mv]]=np.where(b[mv]==0,c,new); s.stats['moved']+=int(mv.sum()); s.stats['recoded']+=int(mv.sum())
        return True
    def maintain(s):
        stuck=set()
        while True:
            n=np.bincount(s.asg[s.asg>=0],minlength=len(s.cen)); big=[c for c in np.flatnonzero(n>2*s.size) if c not in stuck]
            if not big: break
            for c in big:
                if (s.asg==c).sum()>2*s.size and not s.split(c): stuck.add(c)
        small=np.flatnonzero(n<s.size//4)
        if len(small):
            keep=np.ones(len(s.cen),bool); keep[small]=False; r=np.flatnonzero((s.asg>=0)&np.isin(s.asg,small)); ren=np.cumsum(keep)-1; al=s.asg>=0; al[r]=False
            s.cen=s.cen[keep]; s.asg[al]=ren[s.asg[al]]; s.stats['merges']+=len(small)
            if len(r): s.asg[r]=s.near(r); s.stats['moved']+=len(r); s.stats['recoded']+=len(r)
    def sizes(s): return np.bincount(s.asg[s.asg>=0],minlength=len(s.cen))
def clusters(nl,rows=None,tag='base'):
    """cached: k-means then the same split/merge rule the live index uses"""
    f=f'{D}/clu_{tag}_{nl}.npz'
    if not os.path.exists(f):
        x=X(); rows=np.arange(NB) if rows is None else rows; t=time.time(); c=kmeans(x,rows,nl); a=assign(x,rows,c); t1=time.time()-t; d=Dyn(x,rows,c,a,len(rows)//nl); d.maintain(); n=d.sizes()
        print(tag,nl,'kmeans',t1,'total',time.time()-t,d.stats,'clusters',len(n),'min/med/max',n.min(),np.median(n),n.max(),flush=True); np.savez(f,cen=d.cen,asg=d.asg)
    z=np.load(f); return z['cen'],z['asg']
def cpu_busy(dt=1.0):
    """cores busy across the whole machine, over dt seconds"""
    def r(): v=list(map(int,open('/proc/stat').readline().split()[1:9])); return sum(v)-v[3]-v[4]
    a=r(); time.sleep(dt); return (r()-a)/100/dt
class Busy:
    """average number of cores used by other processes during a block"""
    def __enter__(s): s.a=s.r(); s.t=time.time(); s.c=time.process_time(); return s
    def r(s): v=list(map(int,open('/proc/stat').readline().split()[1:9])); return (sum(v)-v[3]-v[4])/100
    def __exit__(s,*a): dt=time.time()-s.t; s.others=(s.r()-s.a-(time.process_time()-s.c))/dt
@contextlib.contextmanager
def quiet(limit=1.5,wait=1800):
    """exclusive lock, taken only once the rest of the machine is nearly idle"""
    t=time.time()
    while True:
        cm=lock('x'); cm.__enter__(); b=min(cpu_busy(),cpu_busy())
        if b<limit or time.time()-t>wait: break
        cm.__exit__(None,None,None); time.sleep(5)
    try:
        with pinned(): yield b
    finally: cm.__exit__(None,None,None)
def best2(f): a=f(); b=f(); return np.minimum(a,b)
