"""Fetch evenly spaced pieces of the public DPR Wikipedia passages. Finds strings by opcode; never unpickles."""
import os, struct, subprocess
from concurrent.futures import ThreadPoolExecutor
U="https://storage.googleapis.com/huggingface-nlp/datasets/wiki_dpr/psgs_w100.tsv.pkl"
SIZE=13781941960; N=32; LEN=74_000_000
def part(i):
    at=i*(SIZE-LEN)//(N-1)
    b=subprocess.run(["curl","-sS","--retry","4","-r",f"{at}-{at+LEN-1}",U],capture_output=True,check=True).stdout
    assert len(b)==LEN,(i,len(b))
    out=[];p=0
    while True:
        p=b.find(b"X",p)
        if p<0 or p+5>len(b): break
        n=struct.unpack_from("<I",b,p+1)[0]
        if 150<=n<20000 and p+5+n<len(b) and b[p+5+n]==0x94:
            t=b[p+5:p+5+n]
            try: s=t.decode()
            except UnicodeDecodeError: p+=1; continue
            out.append(" ".join(s.split())); p+=5+n
        else: p+=1
    open(f"wiki/{i:02d}.txt","w").write("\n".join(out)+"\n")
    return len(out)
os.makedirs("wiki", exist_ok=True)
with ThreadPoolExecutor(4) as ex: c=list(ex.map(part,range(N)))
print(sum(c),c[:5])

# Then: cat wiki/*.txt > passages.txt
