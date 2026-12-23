"""Overload and shutdown test. overload.py BSCAN DATAFILE. Starts its own server.
Tries 12 to 1000 connections (the server allows 64 requests in flight and 512 connections), checks
that it recovers, then sends SIGTERM under load and counts what happens to requests in flight."""
import asyncio,sys,time,collections,subprocess,signal,os
P=7790; D=1024; b,data=sys.argv[1:3]; q=open(data,'rb').read(D); R=b'POST /search HTTP/1.1\r\nHost: x\r\nContent-Length: 1024\r\n\r\n'+q
srv=subprocess.Popen([b,'serve','6',str(P),data],stderr=subprocess.PIPE,text=True); time.sleep(1)
good=None
async def one(end,C,lat,stop):
    global good
    w=None
    while time.time()<end and not stop.is_set():
        t=time.perf_counter(); sent=False
        try:
            if w is None: r,w=await asyncio.wait_for(asyncio.open_connection('127.0.0.1',P),5)
            w.write(R); sent=True; h=await asyncio.wait_for(r.readuntil(b'\r\n\r\n'),20); s=int(h.split()[1])
            L=int(h.lower().split(b'content-length: ')[1].split(b'\r')[0]); body=await r.readexactly(L)
            if s==200:
                good=good or body; C['200' if body==good else 'WRONG']+=1; lat.append(time.perf_counter()-t)
            else: C[str(s)]+=1
            if b'connection: close' in h.lower(): w.close(); w=None
            if s!=200: await asyncio.sleep(.05)
        except Exception as e:
            C[('after send ' if sent else 'connect ')+type(e).__name__]+=1
            if w: w.close()
            w=None; await asyncio.sleep(.05)
    if w: w.close()
async def load(n,secs,kill=None):
    C=collections.Counter(); lat=[]; stop=asyncio.Event(); T=[asyncio.create_task(one(time.time()+secs,C,lat,stop)) for _ in range(n)]
    if kill:
        await asyncio.sleep(kill); before=dict(C); srv.send_signal(signal.SIGTERM); t=time.time()
        while srv.poll() is None and time.time()-t<30: await asyncio.sleep(.01)
        stop.set(); print(f'SIGTERM with {n} connections busy: exit {srv.poll()} after {(time.time()-t)*1000:.0f} ms; before {before}')
    await asyncio.gather(*T); lat.sort(); pc=lambda x:round(lat[int(len(lat)*x)]*1000) if lat else None
    anon=next((l.split()[1] for l in open(f'/proc/{srv.pid}/smaps_rollup') if l.startswith('Anonymous')),None) if srv.poll() is None else None
    print(f'conns={n} {dict(C)} ok/s={C["200"]/secs:.0f} p50={pc(.5)}ms p99={pc(.99)}ms anon_kb={anon} fds={len(os.listdir(f"/proc/{srv.pid}/fd")) if srv.poll() is None else None}',flush=True)
for n in (12,64,128,400,1000,12): asyncio.run(load(n,8))
asyncio.run(load(48,6,kill=3)); print('server said:',srv.stderr.read().split('\n'))
