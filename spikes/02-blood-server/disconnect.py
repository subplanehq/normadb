"""Does the server notice clients that leave? disconnect.py BSCAN DATAFILE.
Sends 60 searches, closes every connection at once, and measures the CPU the server still spends.
Also checks how a body over the limit is answered."""
import socket,sys,time,subprocess,os
P=7792; q=open(sys.argv[2],'rb').read(1024); H=b'POST /search HTTP/1.1\r\nHost: x\r\nContent-Length: %d\r\n\r\n'
p=subprocess.Popen([sys.argv[1],'serve','2',str(P),sys.argv[2]],stderr=subprocess.DEVNULL); time.sleep(1)
def cpu(): f=open(f'/proc/{p.pid}/stat').read().rsplit(')',1)[1].split(); return (int(f[11])+int(f[12]))/os.sysconf('SC_CLK_TCK')
def con(): return socket.create_connection(('127.0.0.1',P),5)
def settle():
    a=cpu()
    while True:
        time.sleep(.5); b=cpu()
        if b-a<.02: return b
        a=b
c0=cpu(); s=con()
for _ in range(60): s.sendall(H%1024+q); s.recv(4096)
s.close(); full=settle()-c0; c0=cpu()
S=[con() for _ in range(60)]
for s in S: s.sendall(H%1024+q)
time.sleep(.02)
for s in S: s.close()
print(f'server CPU for 60 answered searches: {full:.2f} s; for 60 abandoned ones: {settle()-c0:.2f} s')
for n in (1025,3000000):
    s=con(); s.sendall(H%n+q); print(n,'byte body:',s.recv(200).split(b'\r\n')[0]); s.close()
p.terminate(); print('exit',p.wait(20))
