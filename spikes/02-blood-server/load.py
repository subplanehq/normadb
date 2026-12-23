"""Load and abuse client. load.py PORT SECONDS CLIENTS ABUSERS DATAFILE CSCAN PID [LOG_EVERY]
Ends with one SUMMARY line and exits 0 only if every check passed.
Checks every answer against the C reference. Abusers disconnect mid-request and send garbage."""
import sys,socket,threading,time,random,subprocess,os,json,statistics
port,secs,nc,na=map(int,sys.argv[1:5]); data,cscan,pid=sys.argv[5:8]; every=int(sys.argv[8]) if len(sys.argv)>8 else 10
D=1024; NQ=32; n=os.path.getsize(data)//D
f=open(data,'rb'); Q=[]
for j in range(NQ): f.seek((j*7919%n)*D); Q.append(f.read(D))
exp=[x.strip() for x in subprocess.run([cscan,'mmap','6',str(NQ),'1',data],capture_output=True,text=True).stdout.split('top ')[1].split('|')][:NQ]
end=time.time()+secs; lock=threading.Lock(); C=dict(ok=0,wrong=0,http=0,conn=0,abuse=0); lat=[]
def con(): s=socket.create_connection(('127.0.0.1',port),10); s.setsockopt(6,1,1); s.settimeout(30); return s
def recv(s):
    b=b''
    while b'\r\n\r\n' not in b:
        r=s.recv(65536)
        if not r: raise ConnectionError
        b+=r
    h,b=b.split(b'\r\n\r\n',1); L=next((int(x.split(b':')[1]) for x in h.split(b'\r\n') if x.lower().startswith(b'content-length')),0)
    while len(b)<L:
        r=s.recv(65536)
        if not r: raise ConnectionError
        b+=r
    return int(h.split()[1]),b.decode()
def client(i):
    r=random.Random(i); s=None
    while time.time()<end:
        j=r.randrange(NQ); t=time.perf_counter()
        try:
            s=s or con(); s.sendall(b'POST /search HTTP/1.1\r\nHost: x\r\nContent-Length: 1024\r\n\r\n'+Q[j]); c,b=recv(s); dt=time.perf_counter()-t
            with lock:
                if c!=200: C['http']+=1
                elif b.strip()==exp[j]: C['ok']+=1; lat.append(dt)
                else: C['wrong']+=1
        except OSError:
            s=None
            with lock: C['conn']+=1
            time.sleep(.05)
def abuser(i):
    r=random.Random(1000+i); P=b'POST /search HTTP/1.1\r\nHost: x\r\nContent-Length: '
    while time.time()<end:
        try:
            s=con(); k=r.randrange(10)
            s.sendall([P+b'1024\r\n\r\n'+Q[0], P+b'1024\r\n\r\n'+Q[0][:r.randrange(1024)], P[:r.randrange(1,len(P))], r.randbytes(r.randrange(1,4000)),
              P+b'99999999999999999999\r\n\r\n', P+b'-5\r\n\r\n', b'GET /'+b'a'*9000+b' HTTP/1.1\r\n\r\n', b'POST /search HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\nZZ\r\n',
              P+b'3000000\r\n\r\n'+Q[0]*64, P+b'1024\r\n\r\n'+Q[0][:10]][k])
            if k==9: time.sleep(r.random()*5)   # half a request, then silence
            if r.random()<.5: s.settimeout(.2); s.recv(100)
            if r.random()<.3: s.setsockopt(socket.SOL_SOCKET,socket.SO_LINGER,b'\x01\0\0\0\0\0\0\0')
            s.close()
        except OSError: pass
        with lock: C['abuse']+=1
        time.sleep(r.random()*.1)
def rss(): 
    # Swapped pages count too: under memory pressure Anonymous alone shrinks and would hide a leak.
    try: return sum(int(l.split()[1]) for l in open(f'/proc/{pid}/smaps_rollup') if l.startswith(('Anonymous:','Swap:')))
    except Exception: return -1
def nfd():
    try: return len(os.listdir(f'/proc/{pid}/fd'))
    except OSError: return -1
T=[threading.Thread(target=client,args=(i,),daemon=True) for i in range(nc)]+[threading.Thread(target=abuser,args=(i,),daemon=True) for i in range(na)]
rows=[]; t0=time.time(); [t.start() for t in T]; last=0
while time.time()<end:
    time.sleep(min(every,max(end-time.time(),.01)))
    with lock: l=sorted(lat); lat.clear(); c=dict(C)
    p=lambda q:round(l[int(len(l)*q)]*1000,1) if l else None
    print(f't={time.time()-t0:.0f} qps={(c["ok"]-last)/every:.1f} p50={p(.5)} p99={p(.99)} anon_kb={rss()} fds={nfd()} {c}',flush=True); rows.append((rss(),nfd(),p(.99),(c['ok']-last)/every)); last=c['ok']
    if rss()<0: print('SERVER GONE'); break
for t in T: t.join(35)
# Memory: skip the first tenth as warm-up, then compare the median of the first and last quarter.
gone=any(r[0]<0 for r in rows); z=rows[len(rows)//10:]; q=max(1,len(z)//4); med=lambda v,i:statistics.median(r[i] or 0 for r in v)
a,b=med(z[:q],0),med(z[-q:],0); fa,fb=med(z[:q],1),med(z[-q:],1)
checks=dict(server_alive=not gone,answers_checked=C['ok']>0,no_wrong_answers=C['wrong']==0,no_http_errors=C['http']==0,no_lost_connections=C['conn']==0,
  memory_flat=b-a<=max(1024,a*.1),open_files_flat=fb-fa<=20)
print('SUMMARY '+json.dumps(dict(passed=all(checks.values()),checks=checks,counts=C,anon_kb_first_last=[a,b],anon_kb_max=max(r[0] for r in rows),fds_first_last=[fa,fb],p99_ms_first_last=[med(z[:q],2),med(z[-q:],2)],qps_first_last=[med(z[:q],3),med(z[-q:],3)])),flush=True)
sys.exit(0 if all(checks.values()) else 1)
