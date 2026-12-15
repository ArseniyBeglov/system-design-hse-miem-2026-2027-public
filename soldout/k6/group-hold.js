import http from 'k6/http';
import { check } from 'k6';
import exec from 'k6/execution';
import { Counter, Rate, Trend } from 'k6/metrics';
import { BASE_URL, uuid, createOrder, pay, tickets } from './lib.js';

const serverErrors = new Counter('server_errors');
const unexpected = new Counter('unexpected_responses');
const conflicts = new Counter('group_conflicts');
const purchases = new Rate('purchase_success');
const groupOK = new Trend('group_success_ms', true);
const json = { 'Content-Type': 'application/json' };
export const options = {
 scenarios: { groups: { executor: 'constant-arrival-rate', rate: 12, timeUnit: '1s',
  duration: '90s', preAllocatedVUs: 30, maxVUs: 100 } },
 thresholds: {
  server_errors: ['count==0'], unexpected_responses: ['count==0'],
  purchase_success: ['rate>=0.95'], dropped_iterations: ['count==0'],
  group_success_ms: ['p(99)<300'], 'http_req_duration{name:queue_join}': ['p(99)<100'],
  'http_req_duration{name:group}': ['p(99)<300'], 'http_req_duration{name:tickets}': ['p(99)<500'],
  'http_req_duration{name:order}': ['p(99)<500'],
  'http_req_duration{name:pay}': ['p(99)<1000'],
 },
 summaryTrendStats: ['avg','p(50)','p(95)','p(99)','max'],
};

function record(r, expected) {
 serverErrors.add(r.status >= 500 ? 1 : 0);
 unexpected.add(expected.includes(r.status) ? 0 : 1);
}
function purchase() {
 const i = exec.scenario.iterationInTest;
 // Фиксированное распределение по четырём сидячим секторам.
 const bucket = (i * 37) % 100;
 const eventNo = bucket < 60 ? 1 : 2;
 const sectorNo = bucket < 35 ? 1 : bucket < 60 ? 2 : bucket < 80 ? 1 : 2;
 const event = '10000000-0000-4000-8000-00000000000' + eventNo;
 const sector = '30000000-0000-4000-8000-' + (eventNo*1000+sectorNo).toString(16).padStart(12,'0');
 const sizeBucket = (Math.floor(i/100)*3 + i*7) % 10;
 const n = sizeBucket < 2 ? 1 : sizeBucket < 7 ? 2 : sizeBucket < 9 ? 3 : 4;
 const user = uuid();
  const j=http.post(BASE_URL+'/v1/events/'+event+'/queue/join',JSON.stringify({user_id:user}),
   {headers:json,tags:{name:'queue_join'}});
  record(j,[200]); if(j.status!==200) return false;
  const key=uuid();
  const g=http.post(BASE_URL+'/v1/holds/group',JSON.stringify({event_id:event,user_id:user,sector_id:sector,count:n}),
   {headers:{...json,'X-Admission-Token':j.json('token'),'Idempotency-Key':key},tags:{name:'group'}});
  record(g,[201,409]);
  if(g.status===409) { conflicts.add(1); return false; }
  if(g.status!==201) return false;
  groupOK.add(g.timings.duration);
  const holds=g.json('holds');
  const ids=holds.map(h=>h.seat_id);
  const valid=ids.length===n && ids.every((id,k)=>k===0 || id===ids[0]+k)
   && Math.floor((ids[0]-1)%1000/50)===Math.floor((ids[n-1]-1)%1000/50);
  check(g,{'состав группы':()=>valid});
  if(!valid) { unexpected.add(1); return false; }
  const o=createOrder(user,holds.map(h=>h.id)); record(o,[201]); if(o.status!==201) return false;
  const p=pay(o.json('id'),uuid()); record(p,[200]); if(p.status!==200 || p.json('status')!=='paid') return false;
  const t=tickets(user); record(t,[200]);
  if(t.status!==200) return false;
  const ticketsList=t.json('tickets')||[];
  const matches=ids.every(id=>ticketsList.some(ticket=>ticket.seat_id===id && ticket.event_id===event));
  check(t,{'билеты на удержанные места':()=>matches});
  return matches;
}

export default function () {
 purchases.add(purchase());
}
