import torch,os,pickle,re,numpy as np,pandas as pd,json,ast
D=os.path.expanduser('~/.cache/normadb-spikes/stark-prime/'); O=os.path.expanduser('~/.cache/normadb-spikes/work/'); os.makedirs(O,exist_ok=True)
class U(pickle.Unpickler):
    def find_class(s,m,n): raise pickle.UnpicklingError(f'blocked {m}.{n}')
P=D+'skb/processed/'; L=lambda f:U(open(P+f,'rb')).load()
ni=L('node_info.pkl'); ntd=L('node_type_dict.pkl'); etd=L('edge_type_dict.pkl')
nt=torch.load(P+'node_types.pt',weights_only=True).numpy(); ei=torch.load(P+'edge_index.pt',weights_only=True).numpy(); et=torch.load(P+'edge_types.pt',weights_only=True).numpy()
N=len(ni); names=[]; aliases=[]; desc=[]
SKIP={'query','_id','_score','alias','genomic_pos','mondo_id','mondo_name','group_id_bert','group_name_bert'}
def flat(v,out):
    if isinstance(v,dict):
        for k,x in v.items():
            if k not in SKIP: flat(x,out)
    elif isinstance(v,(list,tuple)):
        for x in v: flat(x,out)
    elif isinstance(v,str) and v.strip() and v!='nan': out.append(v.strip())
for i in range(N):
    x=ni[i]; names.append(str(x['name'])); d=x.get('details') or {}
    a=d.get('alias',[]) if isinstance(d,dict) else []; a=[a] if isinstance(a,str) else list(a or [])
    if isinstance(d,dict) and isinstance(d.get('name'),str): a.append(d['name'])
    aliases.append([str(z) for z in a]); o=[]; flat(d,o); desc.append(' '.join(dict.fromkeys(o))[:4000])
# neighbour text, grouped by relation, capped so hubs do not explode
rng=np.random.default_rng(0); perm=rng.permutation(ei.shape[1]); cnt={}; rel=[{} for _ in range(N)]
for j in perm:
    s,t,r=int(ei[0,j]),int(ei[1,j]),int(et[j]); l=rel[s].setdefault(r,[])
    if len(l)<100: l.append(names[t])
reltxt=[' '.join(etd[r]+': '+', '.join(l) for r,l in d.items()) for d in rel]
q=pd.read_csv(D+'stark_qa.csv'); ans=[ast.literal_eval(a) for a in q.answer_ids]
sp={s:[int(x) for x in open(D+s+'.index').read().split()] for s in('train','val','test')}
pickle.dump(dict(names=names,aliases=aliases,desc=desc,reltxt=reltxt,nt=nt,ntd=ntd,etd=etd,q=list(q['query']),qid=list(q['id']),ans=ans,sp=sp),open(O+'prime.pkl','wb'))
np.savez(O+'edges.npz',ei=ei,et=et)
pos={i:k for k,i in enumerate(q['id'])}
qe=torch.load(D+'ada/query.pt',weights_only=True); de=torch.load(D+'ada/doc.pt',weights_only=True)
np.save(O+'ada_q.npy',np.concatenate([qe[i].numpy() for i in q['id']])); np.save(O+'ada_d.npy',np.concatenate([de[i].numpy() for i in range(N)]))
print({s:len(v) for s,v in sp.items()},np.mean([len(d)>80 for d in desc]))
print('dup edges',ei.shape[1]-len(np.unique(ei[0].astype(np.int64)*N*18+ei[1].astype(np.int64)*18+et)))
s=set(zip(ei[0,:200000].tolist(),ei[1,:200000].tolist())); print('dir sym sample', et[:5],ei[:,:5])
