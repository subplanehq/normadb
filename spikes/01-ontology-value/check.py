import sys; sys.path.insert(0,'.')
from common import *
import collections
p=pickle.load(open(O+'prime.pkl','rb')); N=len(p['names']); e=np.load(O+'edges.npz'); ei,et=e['ei'].astype(np.int64),e['et']; nt=p['nt']
print('types',p['ntd'],p['etd'],{s:len(v) for s,v in p['sp'].items()})
k=ei[0]*N*18+ei[1]*18+et; kr=ei[1]*N*18+ei[0]*18+et
print('edges',len(k),'unique',len(np.unique(k)),'symmetric',np.isin(k,kr).mean(),'self loops',(ei[0]==ei[1]).sum())
for r in range(18):
    m=et==r; c=collections.Counter(zip(nt[ei[0,m]].tolist(),nt[ei[1,m]].tolist())); print(r,m.sum(),c.most_common(3))
pos={i:k for k,i in enumerate(p['qid'])}; SP={s:np.array([pos[i] for i in v]) for s,v in p['sp'].items()}
print('split overlap',len(set(SP['train'])&set(SP['test'])),'dup text',len(set(p['q'][i] for i in SP['train'])&set(p['q'][i] for i in SP['test'])))
tr={tuple(sorted(p['ans'][i])) for i in SP['train']}; print('test answer sets also in train',np.mean([tuple(sorted(p['ans'][i])) in tr for i in SP['test']]))
print('mixed-type answers',np.mean([len(set(nt[a]))>1 for a in p['ans']]),'n answers',np.percentile([len(a) for a in p['ans']],[50,90,99,100]))
print('ceil R20',np.mean([min(20,len(p['ans'][i]))/len(p['ans'][i]) for i in SP['test']]))
VI=np.load(O+'vec_ada.npz')['i']; print('ada test R20,H1,R5,MRR (R@20-truncated MRR)',np.mean([metrics(VI[i],p['ans'][i]) for i in SP['test']],0))
for b in('base','rel'):
    I=np.load(O+f'bm25_{b}.npz')['i']; print('bm25',b,np.mean([metrics(I[i],p['ans'][i]) for i in SP['test']],0))
nm=[p['names'][a[0]].lower() for a in p['ans']]; print('single-answer questions naming the answer',np.mean([len(a)==1 and len(n)>4 and n in q.lower() for a,n,q in zip(p['ans'],nm,p['q'])]))
print('answer type counts test',collections.Counter(nt[p['ans'][i][0]] for i in SP['test']))
