"""Timed benchmarks for spike 2. bench.py scan|http OUT.jsonl [ARGS]. Run it without the lock:
it takes cpu.lock exclusively per block and measures CPU used by everything else during each run.
A run with outside load over LIMIT cores is marked dirty and repeated."""
import sys,os,time,json,subprocess,fcntl,resource,re,statistics as S
B=os.path.expanduser('~/.cache/normadb-spikes/'); O=B+'02/'; HZ=os.sysconf('SC_CLK_TCK'); LIMIT=.3
lockf=open(B+'cpu.lock'); gate=open(B+'cpu.gate','a')
def busy():
    f=[int(x) for x in open('/proc/stat').readline().split()[1:]]; return (sum(f[:8])-f[3]-f[4]-f[5]-f[6])/HZ   # interrupt time is left out: loopback traffic causes it, and no process is charged
def quiet(limit=LIMIT):
    a=busy(); time.sleep(1); return busy()-a<limit
def take(wait=7200):
    """Exclusive lock on a quiet machine; lets go again if somebody works without the lock."""
    end=time.time()+wait
    while time.time()<end:
        fcntl.flock(gate,fcntl.LOCK_EX); fcntl.flock(lockf,fcntl.LOCK_EX); fcntl.flock(gate,fcntl.LOCK_UN)
        for _ in range(5):
            if quiet(): return
        fcntl.flock(lockf,fcntl.LOCK_UN); time.sleep(15)
    sys.exit('machine never went quiet')
def drop(): fcntl.flock(lockf,fcntl.LOCK_UN)
def cpus(w): return ','.join(map(str,range(min(w,12))))   # 0-5 are separate cores, 6-11 their siblings
def run(cmd,w,env={}):
    r0=resource.getrusage(resource.RUSAGE_CHILDREN); b=busy(); t=time.time()
    p=subprocess.run(['taskset','-c',cpus(w)]+cmd,capture_output=True,text=True,env={**os.environ,**env})
    dt=time.time()-t; r=resource.getrusage(resource.RUSAGE_CHILDREN); own=r.ru_utime+r.ru_stime-r0.ru_utime-r0.ru_stime
    return p.stdout+p.stderr,(busy()-b-own)/dt,r,dt
def scancmd(lang,mode,w,nq,passes,f): return [O+('bscan' if lang=='blood' else 'cscan-clang' if lang=='clang' else 'cscan'),mode,str(w),str(nq),str(passes),f]
def rec(out,**k): print(json.dumps(k),file=out,flush=True); print(k,flush=True)
def scan(out,rounds=5,data=B+'v1g.dat'):
    top={}
    for rd in range(rounds):
        for nq in (1,8):
            take(); held=time.time()
            for w in (1,2,4,6):
                for mode in ('mmap','pread'):
                    L=['blood','c','clang']; L=L[rd%3:]+L[:rd%3]
                    for lang in L:
                        for attempt in range(4):
                            if time.time()-held>480: drop(); time.sleep(2); take(); held=time.time()
                            o,outside,_,_=run(scancmd(lang,mode,w,nq,15 if nq==1 else 5,data),w,{'BLOOD_THREADS':str(max(w,1))} if lang=='blood' else {})
                            if outside<LIMIT: break
                            time.sleep(3)
                        ms=[len_ms(x) for x in re.findall(r'vecq_per_us=(\d+)',o)]; mb=[int(x) for x in re.findall(r'mbps=(\d+)',o)]
                        t=re.search(r'top (.*)',o).group(1); assert top.setdefault(nq,t)==t,'answers differ'
                        rec(out,round=rd,nq=nq,w=w,mode=mode,lang=lang,mbps=mb,outside=round(outside,2),dirty=outside>=LIMIT)
            drop()
def http(out,rounds=5):
    P=7811
    for rd in range(rounds):
        for f,name in ((B+'v64m.dat','64MB'),(O+'v1m.dat','1MB')):
            take()
            for lang in (['blood','c'] if rd%2 else ['c','blood']):
                p=subprocess.Popen(['taskset','-c','0-11',O+('bscan' if lang=='blood' else 'cserve'),'serve','6',str(P),f],stderr=subprocess.DEVNULL); time.sleep(1)
                for conns in (1,6,12,48):
                    b=busy(); c0=cpu(p.pid); r0=resource.getrusage(resource.RUSAGE_CHILDREN); t=time.time()
                    o=subprocess.run([O+'chload',str(P),str(conns),'4',f],capture_output=True,text=True).stdout
                    dt=time.time()-t; r=resource.getrusage(resource.RUSAGE_CHILDREN); srv=cpu(p.pid)-c0
                    outside=(busy()-b-srv-(r.ru_utime+r.ru_stime-r0.ru_utime-r0.ru_stime))/dt
                    k=dict(x.split('=') for x in o.split()); rec(out,round=rd,data=name,lang=lang,server_cpu=round(srv/dt,2),outside=round(outside,2),dirty=outside>=LIMIT,**k)
                p.terminate(); p.wait(10); time.sleep(.5)
            drop()
def cpu(pid):
    f=open(f'/proc/{pid}/stat').read().rsplit(')',1)[1].split(); return (int(f[11])+int(f[12]))/HZ
def len_ms(x): return int(x)
def summary(path,key=('nq','w','mode')):
    R=[json.loads(l) for l in open(path)]; G={}
    for r in R:
        if not r['dirty']: G.setdefault(tuple(r[k] for k in key),{}).setdefault(r['lang'],[]).append(S.median(r['mbps'][1:]))   # first pass warms up
    print('nq  w mode   | Blood GB/s med [min-max] n | gcc                 | clang               | gcc/Blood')
    for k,g in sorted(G.items()):
        f=lambda v:f'{S.median(v)*k[0]/1000:6.1f} [{min(v)*k[0]/1000:5.1f}-{max(v)*k[0]/1000:5.1f}] {len(v)}' if v else '-'
        print(f'{k[0]:2} {k[1]:2} {k[2]:6} |',' | '.join(f(g.get(l,[])) for l in ('blood','c','clang')),f'| {S.median(g["c"])/S.median(g["blood"]):.2f}')
if __name__=='__main__':
    if sys.argv[1]=='sum': summary(sys.argv[2])
    else:
        with open(sys.argv[2],'a') as out: globals()[sys.argv[1]](out,*[eval(x) for x in sys.argv[3:]])
