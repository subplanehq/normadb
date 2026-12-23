import numpy as np,pickle,os,re,json,time,scipy.sparse as sp,bm25s,Stemmer,torch
O=os.path.expanduser('~/.cache/normadb-spikes/work/')
K=20; TOPL=200
def metrics(ranked,gold):
    g=set(gold); r=list(ranked[:K]); h=[x in g for x in r]
    rr=next((1/(i+1) for i,z in enumerate(h) if z),0)
    return (sum(h)/len(g), float(h[0]) if h else 0., sum(h[:5])/len(g), rr)
def bm25(texts,queries,name,k=1000):
    f=O+f'bm25_{name}.npz'
    if os.path.exists(f): z=np.load(f); return z['i'],z['s']
    st=Stemmer.Stemmer('english'); b=bm25s.BM25(); b.index(bm25s.tokenize(texts,stopwords='en',stemmer=st,show_progress=False),show_progress=False)
    i,s=b.retrieve(bm25s.tokenize(queries,stopwords='en',stemmer=st,show_progress=False),k=k,n_threads=6,show_progress=False)
    np.savez(f,i=i.astype(np.int32),s=s.astype(np.float32)); return i,s
def vec(D,Q,name,k=1000):
    f=O+f'vec_{name}.npz'
    if os.path.exists(f): z=np.load(f); return z['i'],z['s']
    D=torch.from_numpy(np.array(D)); Q=torch.from_numpy(np.array(Q)); I=[];S=[]
    for z in range(0,len(Q),256):
        s,i=torch.topk(Q[z:z+256]@D.T,min(k,len(D))); I.append(i.numpy().astype(np.int32)); S.append(s.numpy())
    I,S=np.concatenate(I),np.concatenate(S); np.savez(f,i=I,s=S); return I,S
def rrf(lists,weights,c=60):
    d={}
    for l,w in zip(lists,weights):
        if w:
            for r,x in enumerate(l): x=int(x); d[x]=d.get(x,0)+w/(c+r+1)
    return sorted(d,key=lambda x:-d[x])
TOK=re.compile(r"[A-Za-z0-9]+(?:[-'][A-Za-z0-9]+)*|[^\sA-Za-z0-9]")
def norm(s): return ' '.join(TOK.findall(s))
class Linker:
    """longest exact match; short names must match case"""
    def __init__(s,names,aliases,stop):
        s.full={}; s.al={}; s.maxn=12
        for d,it in((s.full,((i,n) for i,n in enumerate(names))),(s.al,((i,a) for i,l in enumerate(aliases) for a in l))):
            for i,n in it:
                k=norm(n)
                if len(k)<3 or k.lower() in stop: continue
                k=k if len(k)<=4 else k.lower(); d.setdefault(k,set()).add(i)
    def link(s,q,use_alias):
        t=TOK.findall(q); out=[]; i=0
        while i<len(t):
            hit=None
            for n in range(min(s.maxn,len(t)-i),0,-1):
                raw=' '.join(t[i:i+n]); k=raw if len(raw)<=4 else raw.lower()
                h=s.full.get(k) or (s.al.get(k) if use_alias else None)
                if h and len(h)<=20: hit=(n,h); break
            if hit: out.append(sorted(hit[1])); i+=hit[0]
            else: i+=1
        return out
