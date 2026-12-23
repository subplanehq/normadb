// Spike 3 search kernels. AVX2, single-threaded per query. Disposable.
#include <immintrin.h>
#include <cstdint>
#include <cstring>
#include <cmath>
#include <vector>
#include <algorithm>
#include <numeric>
#include <time.h>
typedef uint32_t u32; typedef uint8_t u8; typedef int64_t i64;
static const int D=1024;
static inline i64 now(){timespec t;clock_gettime(CLOCK_MONOTONIC,&t);return t.tv_sec*1000000000LL+t.tv_nsec;}
static inline float hsum(__m256 v){__m128 a=_mm_add_ps(_mm256_castps256_ps128(v),_mm256_extractf128_ps(v,1));a=_mm_hadd_ps(a,a);a=_mm_hadd_ps(a,a);return _mm_cvtss_f32(a);}
static inline float dotf(const float*a,const float*b,int d){__m256 s0=_mm256_setzero_ps(),s1=s0,s2=s0,s3=s0;for(int i=0;i<d;i+=32){
 s0=_mm256_fmadd_ps(_mm256_loadu_ps(a+i),_mm256_loadu_ps(b+i),s0);s1=_mm256_fmadd_ps(_mm256_loadu_ps(a+i+8),_mm256_loadu_ps(b+i+8),s1);
 s2=_mm256_fmadd_ps(_mm256_loadu_ps(a+i+16),_mm256_loadu_ps(b+i+16),s2);s3=_mm256_fmadd_ps(_mm256_loadu_ps(a+i+24),_mm256_loadu_ps(b+i+24),s3);}
 return hsum(_mm256_add_ps(_mm256_add_ps(s0,s1),_mm256_add_ps(s2,s3)));}
static inline float doth(const float*q,const uint16_t*x){__m256 s[4]={_mm256_setzero_ps(),_mm256_setzero_ps(),_mm256_setzero_ps(),_mm256_setzero_ps()};
 for(int i=0;i<D;i+=32)for(int k=0;k<4;k++)s[k]=_mm256_fmadd_ps(_mm256_loadu_ps(q+i+8*k),_mm256_cvtph_ps(_mm_loadu_si128((const __m128i*)(x+i+8*k))),s[k]);
 return hsum(_mm256_add_ps(_mm256_add_ps(s[0],s[1]),_mm256_add_ps(s[2],s[3])));}
// int8 row times int16 query
static inline int dot8(const int16_t*q,const int8_t*x){__m256i a=_mm256_setzero_si256(),b=a;for(int i=0;i<D;i+=32){
 a=_mm256_add_epi32(a,_mm256_madd_epi16(_mm256_cvtepi8_epi16(_mm_loadu_si128((const __m128i*)(x+i))),_mm256_loadu_si256((const __m256i*)(q+i))));
 b=_mm256_add_epi32(b,_mm256_madd_epi16(_mm256_cvtepi8_epi16(_mm_loadu_si128((const __m128i*)(x+i+16))),_mm256_loadu_si256((const __m256i*)(q+i+16))));}
 a=_mm256_add_epi32(a,b);__m128i s=_mm_add_epi32(_mm256_castsi256_si128(a),_mm256_extracti128_si256(a,1));s=_mm_hadd_epi32(s,s);s=_mm_hadd_epi32(s,s);return _mm_cvtsi128_si32(s);}
static float quantq(const float*q,int16_t*o){float m=1e-9f;for(int i=0;i<D;i++)m=std::max(m,fabsf(q[i]));float s=8191.f/m;for(int i=0;i<D;i++)o[i]=(int16_t)lrintf(q[i]*s);return 1/s;}

struct Index{ i64 n; int nl,bits,planes; const float*rot; const int8_t*cen; const float*cscale; const i64*off; const int32_t*cnt;
 const u32*ids; const u8*codes; const float*fa; const float*fb; const int8_t*x8; const float*s8; const uint16_t*xf; };
struct Cand{float s;u32 id;}; static bool cgt(const Cand&a,const Cand&b){return a.s>b.s;}
struct Top{ std::vector<Cand> v; size_t k; float thr; Top(size_t k_):k(k_),thr(-1e30f){v.reserve(4*k+64);}
 inline void add(float s,u32 id){v.push_back({s,id}); if(v.size()>=4*k+32)cut();}
 void cut(){if(v.size()>k){std::nth_element(v.begin(),v.begin()+k-1,v.end(),cgt);v.resize(k);thr=v[k-1].s;}}
 void fin(){cut();std::sort(v.begin(),v.end(),cgt);} };
extern "C" {
Index* ix_new(i64 n,int nl,int bits,int planes,const float*rot,const int8_t*cen,const float*cs,const i64*off,const int32_t*cnt,const u32*ids,const u8*codes,const float*fa,const float*fb,const int8_t*x8,const float*s8,const uint16_t*xf){
 return new Index{n,nl,bits,planes,rot,cen,cs,off,cnt,ids,codes,fa,fb,x8,s8,xf};}
void ix_free(Index*p){delete p;}
void quant8(const uint16_t*x,i64 n,int8_t*o,float*sc){
 #pragma omp parallel for schedule(static)
 for(i64 r=0;r<n;r++){float t[D],m=1e-9f;for(int i=0;i<D;i+=8)_mm256_storeu_ps(t+i,_mm256_cvtph_ps(_mm_loadu_si128((const __m128i*)(x+r*D+i))));
  for(int i=0;i<D;i++)m=std::max(m,fabsf(t[i]));float s=127.f/m;for(int i=0;i<D;i++)o[r*D+i]=(int8_t)lrintf(t[i]*s);sc[r]=m/127.f;}}
// r: rotated residuals (n x d), rc: rotated centroid per row, rdc: full <x-c,c>. codes out unpacked: planes x d/8 bytes per row
void encode(const float*r,const float*rc,const i64*cl,const float*rdc,i64 n,int d,int planes,u8*out,float*fa,float*fb){
 #pragma omp parallel for schedule(static)
 for(i64 i=0;i<n;i++){const float*v=r+i*d,*c=rc+cl[i]*d;u8*o=out+i*planes*d/8;memset(o,0,planes*d/8);std::vector<float> s(d);double nn=0;for(int j=0;j<d;j++)nn+=v[j]*v[j];
  if(planes==1){for(int j=0;j<d;j++){bool b=v[j]>0;s[j]=b?1:-1;if(b)o[j>>3]|=1<<(j&7);}}
  else{float rms=sqrt(nn/d)+1e-12f,best=-1,bt=1;for(float t=0.7f;t<1.35f;t+=0.05f){double a=0,b=0;for(int j=0;j<d;j++){float w=floorf(v[j]/(rms*t));w=std::min(1.f,std::max(-2.f,w))+.5f;a+=w*v[j];b+=w*w;}float g=a/sqrt(b);if(g>best){best=g;bt=t;}}
   for(int j=0;j<d;j++){float w=floorf(v[j]/(rms*bt));w=std::min(1.f,std::max(-2.f,w));s[j]=w+.5f;int u=(int)w+2;if(u&2)o[j>>3]|=1<<(j&7);if(u&1)o[d/8+(j>>3)]|=1<<(j&7);}}
  double sr=0,sc=0;for(int j=0;j<d;j++){sr+=s[j]*v[j];sc+=s[j]*c[j];}double a=sr>1e-12?nn/sr:0;fa[i]=a;fb[i]=-a*sc+rdc[i];}}
// pack rows ord[] (cluster order) into 32-row blocks. Block: planes x (bits/8) x 32 bytes, byte = two 4-bit groups
void pack(const u8*un,int bits,int planes,const u32*rows,const i64*off,const int32_t*cnt,int nl,const float*fa,const float*fb,const u32*rowid,u32*ids,u8*codes,float*oa,float*ob){
 int cb=planes*bits/8;
 #pragma omp parallel for schedule(dynamic,8)
 for(int c=0;c<nl;c++){i64 st=0;st=off[c];const u32*r=rows; // rows laid out at same slot offsets
  for(int k=0;k<cnt[c];k++){i64 s=st+k;u32 row=r[s];ids[s]=rowid?rowid[row]:row;oa[s]=fa[row];ob[s]=fb[row];u8*b=codes+(s/32)*32*cb;for(int m=0;m<cb;m++)b[m*32+(s&31)]=un[(i64)row*cb+m];}}}
}
static inline void scanblock(const u8*b,const u8*lut,int bytes,__m256i&lo,__m256i&hi){ // u16 sums, lo: rows even.. unpacked to 0-15,16-31
 const __m256i m=_mm256_set1_epi8(15);__m256i e=_mm256_setzero_si256(),o=e;
 for(int i=0;i<bytes;i++){__m256i c=_mm256_loadu_si256((const __m256i*)(b+32*i));__m256i l0=_mm256_broadcastsi128_si256(_mm_load_si128((const __m128i*)(lut+32*i))),l1=_mm256_broadcastsi128_si256(_mm_load_si128((const __m128i*)(lut+32*i+16)));
  __m256i a=_mm256_shuffle_epi8(l0,_mm256_and_si256(c,m)),d=_mm256_shuffle_epi8(l1,_mm256_and_si256(_mm256_srli_epi16(c,4),m));
  e=_mm256_add_epi16(e,_mm256_add_epi16(a,d));o=_mm256_add_epi16(o,_mm256_add_epi16(_mm256_srli_epi16(a,8),_mm256_srli_epi16(d,8)));}
 e=_mm256_sub_epi16(e,_mm256_slli_epi16(o,8)); // e: even bytes sum, o: odd bytes sum
 __m256i x=_mm256_unpacklo_epi16(e,o),y=_mm256_unpackhi_epi16(e,o); // rows 0-7|16-23 , 8-15|24-31
 lo=_mm256_permute2x128_si256(x,y,0x20);hi=_mm256_permute2x128_si256(x,y,0x31);}
static inline u32 permmask(const u32*ids,const u32*bm){u32 r=0;const __m256i t=_mm256_set1_epi32(31);for(int k=0;k<4;k++){__m256i i=_mm256_loadu_si256((const __m256i*)(ids+8*k));
 __m256i w=_mm256_i32gather_epi32((const int*)bm,_mm256_srli_epi32(i,5),4);w=_mm256_sllv_epi32(w,_mm256_sub_epi32(t,_mm256_and_si256(i,t)));r|=(u32)_mm256_movemask_ps(_mm256_castsi256_ps(w))<<(8*k);}return r;}
struct P{int minc;int mincodes;int R;int R2;int mode;}; // mode 0: 8-bit only, 1: f16 only, 2: 8-bit then f16 on R2
static void rescore(const Index&x,const float*q,const int16_t*q16,float qs,Top&t,const P&p,u32*out,float*os){
 std::vector<Cand>&v=t.v;int n=v.size();
 if(p.mode!=1){for(int i=0;i<n;i++){if(i+6<n)for(int l=0;l<D;l+=64)_mm_prefetch((const char*)(x.x8+(i64)v[i+6].id*D+l),_MM_HINT_T0);v[i].s=dot8(q16,x.x8+(i64)v[i].id*D)*x.s8[v[i].id]*qs;}
  int k=std::min(n,p.mode==2?p.R2:10);std::partial_sort(v.begin(),v.begin()+k,v.end(),cgt);v.resize(k);n=k;}
 if(p.mode!=0){for(int i=0;i<n;i++){if(i+4<n)for(int l=0;l<2*D;l+=64)_mm_prefetch((const char*)(x.xf+(i64)v[i+4].id*D)+l,_MM_HINT_T0);v[i].s=doth(q,x.xf+(i64)v[i].id*D);}
  int k=std::min(n,10);std::partial_sort(v.begin(),v.begin()+k,v.end(),cgt);v.resize(k);}
 for(int i=0;i<10;i++){out[i]=i<(int)v.size()?v[i].id:0xffffffffu;os[i]=i<(int)v.size()?v[i].s:-9;}}
extern "C" {
// bms: one bitmap pointer per query, or null. stats: clusters visited, permitted codes scored, ns for route, scan, rescore
void search(const Index*xp,const float*Q,int nq,const u32*const*bms,const P*pp,u32*out,float*os,i64*ns,i64*stats){
 const Index&x=*xp;const P p=*pp;int d=x.bits,B=d/8;std::vector<float> y(d);alignas(32) static thread_local u8 lut[128*32];int16_t q16[D];std::vector<Cand> cs(x.nl);
 for(int qi=0;qi<nq;qi++){i64 t0=now();const float*q=Q+(i64)qi*D;const u32*bm=bms?bms[qi]:nullptr;float qs=quantq(q,q16);
  for(int c=0;c<x.nl;c++)cs[c]={dot8(q16,x.cen+(i64)c*D)*x.cscale[c]*qs,(u32)c};
  int sorted=std::min(x.nl,std::max(p.minc,16));std::partial_sort(cs.begin(),cs.begin()+sorted,cs.end(),cgt);
  for(int i=0;i<d;i++)y[i]=dotf(x.rot+(i64)i*D,q,D);
  float base=0,rng=0,sum=0,mn[256];for(int g=0;g<d/4;g++){float a=0,b=0;for(int j=0;j<4;j++){float v=y[4*g+j];sum+=v;if(v<0)a+=v;else b+=v;}mn[g]=a;base+=a;rng=std::max(rng,b-a);}
  float sc=255.f/rng;for(int g=0;g<d/4;g++)for(int e=0;e<16;e++){float s=0;for(int j=0;j<4;j++)if(e>>j&1)s+=y[4*g+j];lut[16*g+e]=(u8)lrintf((s-mn[g])*sc);}
  float ds=1/sc;i64 t1=now();Top t(p.R);i64 vis=0,sco=0;int cb=x.planes*B;
  float mul=x.planes==1?2*ds:ds,add=x.planes==1?2*base-sum:3*base-1.5f*sum;__m256 vm=_mm256_set1_ps(mul),va=_mm256_set1_ps(add);
  for(int ci=0;ci<x.nl;ci++){ if(vis>=p.minc&&sco>=p.mincodes)break;
   if(ci>=sorted){int s2=std::min(x.nl,sorted*4);std::partial_sort(cs.begin()+sorted,cs.begin()+s2,cs.end(),cgt);sorted=s2;}
   int c=cs[ci].id;int n=x.cnt[c];i64 o=x.off[c];__m256 vc=_mm256_set1_ps(cs[ci].s);i64 before=sco;
   for(int k=0;k<n;k+=32){u32 mask=n-k>=32?0xffffffffu:((1u<<(n-k))-1);if(bm){mask&=permmask(x.ids+o+k,bm);if(!mask)continue;}sco+=__builtin_popcount(mask);
    const u8*b=x.codes+(o+k)/32*32*cb;_mm_prefetch((const char*)b+32*cb,_MM_HINT_T0);__m256i l,h;scanblock(b,lut,B,l,h);__m256i s[4]={_mm256_cvtepu16_epi32(_mm256_castsi256_si128(l)),_mm256_cvtepu16_epi32(_mm256_extracti128_si256(l,1)),_mm256_cvtepu16_epi32(_mm256_castsi256_si128(h)),_mm256_cvtepu16_epi32(_mm256_extracti128_si256(h,1))};
    if(x.planes==2){scanblock(b+32*B,lut,B,l,h);__m256i z[4]={_mm256_cvtepu16_epi32(_mm256_castsi256_si128(l)),_mm256_cvtepu16_epi32(_mm256_extracti128_si256(l,1)),_mm256_cvtepu16_epi32(_mm256_castsi256_si128(h)),_mm256_cvtepu16_epi32(_mm256_extracti128_si256(h,1))};for(int j=0;j<4;j++)s[j]=_mm256_add_epi32(_mm256_slli_epi32(s[j],1),z[j]);}
    alignas(32) float e[32];u32 gt=0;__m256 th=_mm256_set1_ps(t.thr);for(int j=0;j<4;j++){__m256 f=_mm256_fmadd_ps(_mm256_cvtepi32_ps(s[j]),vm,va);f=_mm256_fmadd_ps(f,_mm256_loadu_ps(x.fa+o+k+8*j),_mm256_add_ps(vc,_mm256_loadu_ps(x.fb+o+k+8*j)));_mm256_store_ps(e+8*j,f);gt|=(u32)_mm256_movemask_ps(_mm256_cmp_ps(f,th,_CMP_GT_OQ))<<(8*j);}
    mask&=gt;while(mask){int j=__builtin_ctz(mask);mask&=mask-1;t.add(e[j],x.ids[o+k+j]);}}
   if(sco>before)vis++;}
  t.fin();i64 t2=now();rescore(x,q,q16,qs,t,p,out+qi*10,os+qi*10);i64 t3=now();ns[qi]=t3-t0;if(stats){i64*s=stats+qi*5;s[0]=vis;s[1]=sco;s[2]=t1-t0;s[3]=t2-t1;s[4]=t3-t2;}}}
// scan permitted rows directly. mode 0: 8-bit, 1: f16, 2: 8-bit then top R2 with f16
void exact(const Index*xp,const float*Q,int nq,const u32*const*bms,const P*pp,u32*out,float*os,i64*ns){
 const Index&x=*xp;const P p=*pp;int16_t q16[D];
 for(int qi=0;qi<nq;qi++){i64 t0=now();const float*q=Q+(i64)qi*D;const u32*bm=bms?bms[qi]:nullptr;float qs=quantq(q,q16);std::vector<u32> L;L.reserve(4096);
  for(i64 w=0;w<(x.n+31)/32;w++){u32 m=bm?bm[w]:~0u;while(m){int j=__builtin_ctz(m);m&=m-1;L.push_back(w*32+j);}} while(L.size()&&L.back()>=x.n)L.pop_back();
  Top t(p.mode==2?p.R2:10);size_t n=L.size();for(size_t i=0;i<n;i++){u32 id=L[i];float s;if(p.mode==1){if(i+4<n)for(int l=0;l<2*D;l+=64)_mm_prefetch((const char*)(x.xf+(i64)L[i+4]*D)+l,_MM_HINT_T0);s=doth(q,x.xf+(i64)id*D);}
   else{if(i+6<n)for(int l=0;l<D;l+=64)_mm_prefetch((const char*)(x.x8+(i64)L[i+6]*D+l),_MM_HINT_T0);s=dot8(q16,x.x8+(i64)id*D)*x.s8[id]*qs;}if(s>t.thr)t.add(s,id);}
  t.fin();if(p.mode==2)for(auto&c:t.v)c.s=doth(q,x.xf+(i64)c.id*D);std::sort(t.v.begin(),t.v.end(),cgt);
  for(int i=0;i<10;i++){out[qi*10+i]=i<(int)t.v.size()?t.v[i].id:0xffffffffu;os[qi*10+i]=i<(int)t.v.size()?t.v[i].s:-9;}ns[qi]=now()-t0;}}
void dots(const float*Q,int nq,const uint16_t*xf,const u32*ids,int k,float*out){for(int i=0;i<nq;i++)for(int j=0;j<k;j++){u32 id=ids[i*k+j];out[i*k+j]=id==0xffffffffu?-9:doth(Q+(i64)i*D,xf+(i64)id*D);}}
}
