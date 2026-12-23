"""Paired bootstrap intervals (5,000 resamples, Recall@20 points) from saved per-question scores."""
import numpy as np,json,os
W=os.path.expanduser('~/.cache/normadb-spikes/01/'); z=np.load(W+'perq_test.npz'); C=json.load(open('configs.json'))
def ci(a,b,k=0):
    d=(z[a]-z[b])[:,k]*100; r=np.random.default_rng(0); m=np.array([d[r.integers(len(d),size=len(d))].mean() for _ in range(5000)]); return [round(float(x),2) for x in(d.mean(),*np.percentile(m,[2.5,97.5]))]
S={k:dict(zip(('R20','H1','R5','MRR'),(z[k].mean(0)*100).round(2).tolist())) for k in z.files}
P=[('5 typed PPR','2 hybrid'),('4b typed intent','2 hybrid'),('4a typed static','2 hybrid'),('5 typed PPR','3 untyped'),('4a typed static','3 untyped'),('2t hybrid+type','2 hybrid'),('3 untyped','2 hybrid'),('3t untyped+type','2 hybrid'),('3t untyped+type','3 untyped'),
('5 typed PPR','3t untyped+type'),('5 typed PPR','5ut untyped PPR+type'),('4b typed intent','3t untyped+type'),('4bn intent, no type','3 untyped'),('4at static+type','3t untyped+type'),('4at static+type','5 typed PPR'),('4at static+type','4at one hop'),('4at cap 30','4at static+type'),('4at static+type','4at no aliases'),('4at static+type','4at no search seeds')]
D={f'{a} - {b}':ci(a,b) for a,b in P}
json.dump(dict(scores=S,val={k:round(v['val']*100,2) for k,v in C.items()},paired_R20=D,paired_H1={'5 typed PPR - 3t untyped+type':ci('5 typed PPR','3t untyped+type',1),'4at static+type - 3t untyped+type':ci('4at static+type','3t untyped+type',1)}),open('results_ablations.json','w'),indent=1)
for k,v in D.items(): print(k,v)
print(json.load(open('results_ablations.json'))['paired_H1'])
