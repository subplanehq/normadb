"""Graceful shutdown test. drain.py BSCAN DATAFILE [CONNS] [DELAY_MS=30]. Each connection sends one request, then
SIGTERM arrives while they are queued. A graceful drain answers all of them."""
import socket,sys,time,subprocess,signal,collections
P=7791; n=int(sys.argv[3]) if len(sys.argv)>3 else 48; q=open(sys.argv[2],'rb').read(1024); R=b'POST /search HTTP/1.1\r\nHost: x\r\nContent-Length: 1024\r\n\r\n'+q
for warm in (0,1):
    p=subprocess.Popen([sys.argv[1],'serve','6',str(P),sys.argv[2]],stderr=subprocess.PIPE,text=True); time.sleep(1); S=[socket.create_connection(('127.0.0.1',P)) for _ in range(n)]
    if warm:
        for s in S: s.sendall(R); s.recv(4096)
    for s in S: s.sendall(R)
    time.sleep(int(sys.argv[4])/1000 if len(sys.argv)>4 else .03); p.send_signal(signal.SIGTERM); t=time.time(); C=collections.Counter()
    for s in S:
        s.settimeout(20); b=b''
        try:
            while True:
                r=s.recv(4096)
                if not r: break
                b+=r
            C[(b[9:12].decode() or 'closed without an answer')+(' +close' if b'onnection: close' in b else '')]+=1
        except OSError as e: C[type(e).__name__+(' after answer' if b else '')]+=1
    print('keep-alive reused' if warm else 'first request',dict(C),'exit',p.wait(20),f'{(time.time()-t)*1000:.0f} ms',p.stderr.read().split('\n')[1:])
