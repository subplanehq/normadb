// C reference server for spike 2: one epoll thread parses HTTP, WORKERS scan threads take jobs
// from a queue and write the reply. serve WORKERS PORT FILE. Keep-alive, no timeouts: benchmark only.
#define main scan_main
#include "scan.c"
#undef main
#include <sys/epoll.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
typedef struct{int fd;int n;uint8_t b[8192];uint8_t q[D];}Conn;
static Conn*jobs[4096];static int jh,jt;static pthread_mutex_t mu=PTHREAD_MUTEX_INITIALIZER;static pthread_cond_t cv=PTHREAD_COND_INITIALIZER;static int ep;
static void*scanner(void*o){for(;;){pthread_mutex_lock(&mu);while(jh==jt)pthread_cond_wait(&cv,&mu);Conn*c=jobs[jh++%4096];pthread_mutex_unlock(&mu);Top t={0};for(uint64_t v=0;v<len/D;v++)offer(&t,((uint64_t)dot(c->q,map+v*D)<<32)|(4294967295ull-v));char body[512],out[1024];int n=0;for(int k=0;k<t.n;k++)n+=sprintf(body+n,"%lu:%lu ",4294967295ull-(t.k[k]&4294967295ull),t.k[k]>>32);int m=sprintf(out,"HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nContent-Length: %d\r\n\r\n%s",n,body);struct epoll_event e={EPOLLIN|EPOLLONESHOT,{.ptr=c}};if(send(c->fd,out,m,MSG_NOSIGNAL)!=m){close(c->fd);free(c);}else epoll_ctl(ep,EPOLL_CTL_MOD,c->fd,&e);}return o;}
int main(int ac,char**a){int w=atoi(a[2]);fd=open(a[4],O_RDONLY);struct stat st;fstat(fd,&st);len=st.st_size;map=mmap(0,len,PROT_READ,MAP_SHARED,fd,0);int ls=socket(AF_INET,SOCK_STREAM,0),one=1;setsockopt(ls,SOL_SOCKET,SO_REUSEADDR,&one,4);struct sockaddr_in sa={AF_INET,htons(atoi(a[3])),{htonl(INADDR_LOOPBACK)}};if(bind(ls,(void*)&sa,sizeof sa)||listen(ls,512))return perror("bind"),1;ep=epoll_create1(0);struct epoll_event e={EPOLLIN,{0}};epoll_ctl(ep,EPOLL_CTL_ADD,ls,&e);pthread_t th;for(int i=0;i<w;i++)pthread_create(&th,0,scanner,0);
 for(;;){struct epoll_event v[64];int n=epoll_wait(ep,v,64,-1);for(int i=0;i<n;i++){Conn*c=v[i].data.ptr;if(!c){c=calloc(1,sizeof*c);c->fd=accept(ls,0,0);setsockopt(c->fd,IPPROTO_TCP,TCP_NODELAY,&one,4);e=(struct epoll_event){EPOLLIN|EPOLLONESHOT,{.ptr=c}};epoll_ctl(ep,EPOLL_CTL_ADD,c->fd,&e);continue;}
  ssize_t r=recv(c->fd,c->b+c->n,sizeof c->b-c->n,0);if(r<=0){close(c->fd);free(c);continue;}c->n+=r;uint8_t*h=memmem(c->b,c->n,"\r\n\r\n",4);if(h&&c->b+c->n-h-4>=(long)D){memcpy(c->q,h+4,D);c->n=0;pthread_mutex_lock(&mu);jobs[jt++%4096]=c;pthread_cond_signal(&cv);pthread_mutex_unlock(&mu);}else{e=(struct epoll_event){EPOLLIN|EPOLLONESHOT,{.ptr=c}};epoll_ctl(ep,EPOLL_CTL_MOD,c->fd,&e);}}}}
