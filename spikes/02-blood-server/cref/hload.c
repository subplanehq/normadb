// Closed-loop HTTP load generator. hload PORT CONNS SECONDS DATAFILE. One thread, keep-alive.
// Prints rate, latency percentiles, answers that changed, and a hash of all answers.
#define _GNU_SOURCE
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <stdint.h>
#include <time.h>
#include <unistd.h>
#include <fcntl.h>
#include <sys/epoll.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#define NQ 32
static uint8_t req[NQ][1200];static char first[NQ][512];static int rl;
typedef struct{int fd,j,n;uint64_t t;char b[4096];}C;
static uint64_t now(){struct timespec t;clock_gettime(CLOCK_MONOTONIC,&t);return t.tv_sec*1000000000ull+t.tv_nsec;}
static int cmp(const void*a,const void*b){uint32_t x=*(uint32_t*)a,y=*(uint32_t*)b;return x<y?-1:x>y;}
static void go(C*c){static unsigned s=1;c->j=(s=s*1103515245u+12345u)/65536%NQ;c->n=0;c->t=now();if(send(c->fd,req[c->j],rl,MSG_NOSIGNAL)!=rl)exit(3);}
int main(int ac,char**a){int nc=atoi(a[2]);double secs=atof(a[3]);int f=open(a[4],O_RDONLY);struct stat st;fstat(f,&st);uint64_t n=st.st_size/1024;for(int j=0;j<NQ;j++){rl=sprintf((char*)req[j],"POST /search HTTP/1.1\r\nHost: x\r\nContent-Length: 1024\r\n\r\n");if(pread(f,req[j]+rl,1024,(j*7919ull%n)*1024)!=1024)return 1;rl+=1024;}
 int ep=epoll_create1(0),one=1;struct sockaddr_in sa={AF_INET,htons(atoi(a[1])),{htonl(INADDR_LOOPBACK)}};C*cs=calloc(nc,sizeof(C));for(int i=0;i<nc;i++){cs[i].fd=socket(AF_INET,SOCK_STREAM,0);if(connect(cs[i].fd,(void*)&sa,sizeof sa))return perror("connect"),1;setsockopt(cs[i].fd,IPPROTO_TCP,TCP_NODELAY,&one,4);struct epoll_event e={EPOLLIN,{.ptr=cs+i}};epoll_ctl(ep,EPOLL_CTL_ADD,cs[i].fd,&e);go(cs+i);}
 uint32_t*lat=malloc(4*(size_t)20000000);uint64_t t0=now(),end=t0+secs*1e9,ok=0,bad=0,changed=0;while(now()<end){struct epoll_event v[256];int k=epoll_wait(ep,v,256,100);for(int i=0;i<k;i++){C*c=v[i].data.ptr;ssize_t r=recv(c->fd,c->b+c->n,sizeof c->b-1-c->n,0);if(r<=0){printf("connection lost\n");return 2;}c->n+=r;c->b[c->n]=0;char*h=strstr(c->b,"\r\n\r\n"),*l=strcasestr(c->b,"content-length:");if(!h||!l||c->n<h+4-c->b+atoi(l+15))continue;if(strncmp(c->b+9,"200",3))bad++;else{if(!first[c->j][0])strncpy(first[c->j],h+4,511);else if(strcmp(first[c->j],h+4))changed++;lat[ok++]=(now()-c->t)/1000;}go(c);}}
 double el=(now()-t0)/1e9;qsort(lat,ok,4,cmp);uint64_t hs=1469598103934665603ull;for(int j=0;j<NQ;j++)for(char*p=first[j];*p;p++)hs=(hs^(uint8_t)*p)*1099511628211ull;printf("conns=%d qps=%.0f p50us=%u p99us=%u p999us=%u non200=%lu changed=%lu hash=%lx\n",nc,ok/el,lat[ok/2],lat[ok*99/100],lat[ok*999/1000],bad,changed,hs);}
