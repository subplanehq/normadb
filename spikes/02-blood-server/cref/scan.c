// C reference for spike 2: same chunks, same kernel, same top-10 rule as scan/main.blood
#define _GNU_SOURCE
#include <immintrin.h>
#include <stdio.h>
#include <stdlib.h>
#include <stdint.h>
#include <string.h>
#include <time.h>
#include <pthread.h>
#include <stdatomic.h>
#include <fcntl.h>
#include <unistd.h>
#include <sys/mman.h>
#include <sys/stat.h>
#define D 1024ull
#define K 10
#define CH 1024ull
static inline int dot(const uint8_t*a,const uint8_t*b){__m256i c=_mm256_setzero_si256();for(int i=0;i<D;i+=16)c=_mm256_add_epi32(c,_mm256_madd_epi16(_mm256_cvtepu8_epi16(_mm_loadu_si128((void*)(a+i))),_mm256_cvtepu8_epi16(_mm_loadu_si128((void*)(b+i)))));int t[8];_mm256_storeu_si256((void*)t,c);int r=0;for(int i=0;i<8;i++)r+=t[i];return r;}
typedef struct{uint64_t k[K];int n;}Top;
static inline void offer(Top*t,uint64_t k){if(t->n==K){if(k<=t->k[K-1])return;t->k[K-1]=k;}else t->k[t->n++]=k;for(int i=t->n-1;i>0&&t->k[i]>t->k[i-1];i--){uint64_t x=t->k[i];t->k[i]=t->k[i-1];t->k[i-1]=x;}}
static uint8_t*map,*qs;static uint64_t len,nq;static int fd,usemap;static atomic_ulong next;
static void*worker(void*o){Top*tops=o;uint8_t*buf=usemap?0:aligned_alloc(4096,CH*D);uint64_t chunks=(len/D+CH-1)/CH;for(;;){uint64_t c=atomic_fetch_add(&next,1);if(c>=chunks)break;uint64_t from=c*CH*D,want=len-from<CH*D?len-from:CH*D;const uint8_t*b=map+from;if(!usemap){uint64_t g=0;while(g<want){ssize_t r=pread(fd,buf+g,want-g,from+g);if(r<=0)abort();g+=r;}b=buf;}
 for(uint64_t j=0;j<nq;j++)for(uint64_t v=0;v<want/D;v++)offer(&tops[j],((uint64_t)dot(qs+j*D,b+v*D)<<32)|(4294967295ull-(c*CH+v)));}free(buf);return 0;}
static uint64_t now(){struct timespec t;clock_gettime(CLOCK_MONOTONIC,&t);return t.tv_sec*1000000000ull+t.tv_nsec;}
int main(int c,char**a){ // mmap|mmapseq|pread|direct WORKERS NQ PASSES FILE | gen VECTORS FILE
 if(!strcmp(a[1],"gen")){uint64_t n=strtoull(a[2],0,10);FILE*f=fopen(a[3],"wb");static uint64_t b[131072];uint64_t s=88172645463325252ull;for(uint64_t z=0;z<n/1024;z++){for(int i=0;i<131072;i++){s^=s<<13;s^=s>>7;s^=s<<17;b[i]=s&0x7f7f7f7f7f7f7f7full;}if(fwrite(b,8,131072,f)!=131072)return 1;}return fclose(f);}
 int w=atoi(a[2]);nq=atoi(a[3]);int p=atoi(a[4]);fd=open(a[5],O_RDONLY|(!strcmp(a[1],"direct")?O_DIRECT:0));struct stat st;fstat(fd,&st);len=st.st_size;usemap=!strncmp(a[1],"mmap",4);map=mmap(0,len,PROT_READ,MAP_SHARED,fd,0);if(!strcmp(a[1],"mmapseq"))madvise(map,len,MADV_SEQUENTIAL);qs=malloc(nq*D);for(uint64_t j=0;j<nq;j++)memcpy(qs+j*D,map+(j*7919%(len/D))*D,D);
 for(int z=0;z<p;z++){uint64_t t0=now();next=0;Top*t=calloc(w*nq,sizeof(Top));pthread_t th[64];for(int i=0;i<w;i++)pthread_create(th+i,0,worker,t+i*nq);for(int i=0;i<w;i++)pthread_join(th[i],0);Top*o=calloc(nq,sizeof(Top));for(int i=0;i<w;i++)for(uint64_t j=0;j<nq;j++)for(int k=0;k<t[i*nq+j].n;k++)offer(o+j,t[i*nq+j].k[k]);uint64_t ns=now()-t0;
 printf("c %s w=%d nq=%lu pass=%d ms=%lu mbps=%lu vecq_per_us=%lu\n",a[1],w,nq,z,ns/1000000,len*1000/ns,len/D*nq*1000/ns);if(!z){printf("top ");for(uint64_t j=0;j<nq;j++){for(int k=0;k<o[j].n;k++)printf("%lu:%lu ",4294967295ull-(o[j].k[k]&4294967295ull),o[j].k[k]>>32);printf("| ");}puts("");}}}
