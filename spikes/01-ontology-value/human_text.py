"""Answer-type model on human questions (finished bge question vectors), and a text-only proxy: BM25 with and without the graph. Settings carried over."""
import csv; from ext import *
C=json.load(open('configs.json')); B=lambda n:np.load(O+f'bge_{n}.npy')
H=[(r['query'],json.loads(r['answer_ids'])) for r in csv.DictReader(open(O.replace('work/','stark-prime/')+'stark_qa_human_generated_eval.csv'))]; KI=json.load(open(O+'known.json')); nq=len(P.ans)
txt=[a+' '+b for a,b in zip(P.base,P.p['reltxt'])]; hq,ki=[q for q,_ in H],[s for _,s in KI]; Q=np.concatenate([B('q'),B('hq'),B('ki')])
bh,bk=bm25(txt,hq,'01rel_hq'),bm25(txt,ki,'01rel_ki'); P.BI,P.BS=[np.concatenate([P.B1[j],bh[j],bk[j]]) for j in(0,1)]; P.VI,P.VS=P.BI,P.BS   # no vector list: RRF over BM25 twice equals BM25
P.links={a:P.links[a]+[P.LK.link(q,a) for q in hq+ki] for a in(True,False)}; P.ans=P.ans+[a for _,a in H]+[[i] for i,_ in KI]
P.PT=P.predict(P.fit(Q,P.Yt,P.SP['train'],0),Q,0); P.PR=P.predict(P.fit(Q,P.Yr,P.SP['train'],1),Q,1); torch.set_num_threads(1); P.init(); out={}
for s,ix in {'synthetic test':P.SP['test'],'human':np.arange(nq,nq+len(H)),'known-item':np.arange(nq+len(H),nq+len(H)+len(KI))}.items():
    gt=np.array([P.nt[P.ans[q][0]] for q in ix]); o=out[s]=dict(n=len(ix),type_top1=float((P.PT[ix].argmax(1)==gt).mean()),type_kept=float(np.mean([P.tmask(q,dict(t=1,tau=.1))[g] for q,g in zip(ix,gt)])),linked=float(np.mean([len(P.links[True][q])>0 for q in ix])))
    rz={n:P.run(ix,C[n]['cfg']) for n in('2 hybrid','2t hybrid+type','3 untyped','3t untyped+type','4a typed static','4at static+type','4b typed intent','5 typed PPR')}; rz['1 BM25']=rz.pop('2 hybrid')
    for n,r in rz.items(): o[n]=dict(**summ(r),vs_bm25=ci((r-rz['1 BM25'])[:,0]),H1_vs_bm25=ci((r-rz['1 BM25'])[:,1]))
    o['4at vs 3t']=ci((rz['4at static+type']-rz['3t untyped+type'])[:,0]); P.log(s,json.dumps(o,indent=0).replace('\n',''))
json.dump(out,open(RES%'text_proxy','w'),indent=1)
