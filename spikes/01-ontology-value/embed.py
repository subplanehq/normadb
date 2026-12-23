import onnxruntime as ort,numpy as np,pickle,os,json,re,time,sys,csv
from tokenizers import Tokenizer
C=os.path.expanduser('~/.cache/normadb-spikes/'); O=C+'work/'
tk=Tokenizer.from_file(C+'bge/tokenizer.json'); tk.enable_truncation(256); tk.enable_padding()
so=ort.SessionOptions(); so.intra_op_num_threads=6
S=ort.InferenceSession(C+'bge/model.onnx',so,providers=['CPUExecutionProvider'])
QP='Represent this sentence for searching relevant passages: '
LIMIT=float(os.environ.get('LIMIT_S','480')); T0=time.time(); CK=C+'01/ckpt/'; os.makedirs(CK,exist_ok=True)
def emb(T,name,b=64,part=50):
    """length-sorted batches; every `part` batches go to a checkpoint. Exits with code 3 when the time limit is reached, rerun to resume."""
    order=sorted(range(len(T)),key=lambda i:len(T[i])); step=b*part; out=np.zeros((len(T),384),np.float32)
    for z in range(0,len(T),step):
        f=f'{CK}{name}_{z}.npy'; ix=order[z:z+step]
        if not os.path.exists(f):
            if time.time()-T0>LIMIT: print('time limit, resume later',name,z,len(T),flush=True); sys.exit(3)
            H=[]
            for y in range(0,len(ix),b):
                e=tk.encode_batch([T[i] for i in ix[y:y+b]])
                ids=np.array([x.ids for x in e]); m=np.array([x.attention_mask for x in e])
                h=S.run(None,{'input_ids':ids,'attention_mask':m,'token_type_ids':np.zeros_like(ids)})[0][:,0]
                H.append(h/np.linalg.norm(h,axis=1,keepdims=True))
            np.save(f+'.tmp.npy',np.concatenate(H)); os.replace(f+'.tmp.npy',f); print(name,z+len(ix),len(T),round(time.time()-T0),flush=True)
        out[ix]=np.load(f)
    return out
p=pickle.load(open(O+'prime.pkl','rb')); inv={v:k for k,v in p['ntd'].items()} if isinstance(next(iter(p['ntd'])),str) else p['ntd']
# known-item questions
rng=np.random.default_rng(1); used={a for l in p['ans'] for a in l}; ki=[]
for i in rng.permutation(len(p['names'])):
    if len(ki)==1000: break
    if i in used or len(p['desc'][i])<120: continue
    ss=[s for s in re.split(r'(?<=[.!?])\s+',p['desc'][i]) if 60<len(s)<400]
    if not ss: continue
    s=ss[rng.integers(len(ss))]
    for n in [p['names'][i]]+p['aliases'][i]:
        if len(n)>2: s=re.sub(re.escape(n),'this',s,flags=re.I)
    if len(s)>=50: ki.append((int(i),s))
json.dump(ki,open(O+'known.json','w'))
# MuSiQue
rows=[json.loads(l) for l in open(C+'musique/musique_ans_v1.0_dev.jsonl')]; par={}; Q=[]
for r in rows:
    g=[]
    for x in r['paragraphs']:
        k=(x['title'],x['paragraph_text']); pid=par.setdefault(k,len(par))
        if x['is_supporting']: g.append((x['idx'],pid))
    m=dict(g); d=r['question_decomposition']
    Q.append(dict(q=r['question'],gold=[b for _,b in g],hops=len(d),sub=d[0]['question'],subgold=m[d[0]['paragraph_support_idx']]))
json.dump(dict(par=[list(k) for k in par],q=Q),open(O+'musique.json','w'))
human=[r['query'] for r in csv.DictReader(open(C+'stark-prime/stark_qa_human_generated_eval.csv'))]
for n,T in [('q',[QP+s for s in p['q']]),('ki',[QP+s for _,s in ki]),('mq',[QP+x['q'] for x in Q]),('ms',[QP+x['sub'] for x in Q]),('hq',[QP+s for s in human]),('mp',[a+'. '+b for a,b in par]),
            ('d',[f"{n} ({inv[int(t)]}). {d[:1500]}" for n,t,d in zip(p['names'],p['nt'],p['desc'])])]:
    if os.path.exists(O+f'bge_{n}.npy'): continue
    np.save(O+f'bge_{n}.npy',emb(T,n)); print('done',n,len(T),flush=True)
