#include "relayqueue/lease_core.hpp"
#include <cassert>
int main(){relayqueue::LeaseCore q;assert(!q.claim(16,1,0,10,3));assert(q.claim(0,7,0xfffffff0u,20,3));assert(!q.complete(0,8,0xfffffff1u));assert(q.complete(0,7,0xfffffff1u));assert(q.claim(0,9,100,10,3));assert(!q.complete(0,9,110));assert(q.claim(0,10,110,10,3));assert(q.attempts(0)==3);assert(!q.claim(0,11,120,10,3));}
