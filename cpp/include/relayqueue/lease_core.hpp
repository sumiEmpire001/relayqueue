#pragma once
#include <cstdint>
#include <cstddef>
namespace relayqueue {
static inline bool expired(uint32_t now,uint32_t deadline){return uint32_t(now-deadline)<0x80000000u;}
struct Lease { uint32_t token; uint32_t deadline; uint8_t attempts; bool active; };
class LeaseCore {
 Lease leases_[16];
public:
 LeaseCore(){for(size_t i=0;i<16;++i) leases_[i]=Lease{0,0,0,false};}
 bool claim(size_t slot,uint32_t token,uint32_t now,uint32_t ttl,uint8_t maxAttempts){
  if(slot>=16||token==0||ttl==0||ttl>=0x80000000u||maxAttempts==0)return false;
  Lease &l=leases_[slot];
  if(l.active&&!expired(now,l.deadline))return false;
  if(l.attempts>=maxAttempts)return false;
  ++l.attempts;l.token=token;l.deadline=now+ttl;l.active=true;return true;
 }
 bool complete(size_t slot,uint32_t token,uint32_t now){
  if(slot>=16||token==0)return false;
  Lease &l=leases_[slot];
  if(!l.active||l.token!=token||expired(now,l.deadline))return false;
  l.active=false;return true;
 }
 bool fail(size_t slot,uint32_t token,uint32_t now){
  if(slot>=16||token==0)return false;
  Lease &l=leases_[slot];
  if(!l.active||l.token!=token||expired(now,l.deadline))return false;
  l.active=false;return true;
 }
 uint8_t attempts(size_t slot)const{return slot<16?leases_[slot].attempts:0;}
};
}