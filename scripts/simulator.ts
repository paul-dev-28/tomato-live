import 'dotenv/config';
import crypto from 'node:crypto';

const TARGET_URL=(process.env['TARGET_URL']??`http://127.0.0.1:${process.env['PORT']??3000}`).replace(/\/$/,'');
const WEBHOOK_SECRET=process.env['PAYMENT_WEBHOOK_SECRET']??'';
const RIDERS=Number(process.env['RIDERS']??100);
const ORDERS=Number(process.env['ORDERS']??200);
const DURATION_SEC=Number(process.env['DURATION_SEC']??60);
const CENTER={lat:Number(process.env['CENTER_LAT']??22.5726),lng:Number(process.env['CENTER_LNG']??88.3639)};

if(!WEBHOOK_SECRET){
  throw new Error('Set PAYMENT_WEBHOOK_SECRET in .env or env before running simulator');
}

function pct(values:number[],p:number):number{
  if(values.length===0)return 0;
  const s=[...values].sort((a,b)=>a-b);
  const idx=Math.min(s.length-1,Math.max(0,Math.ceil((p/100)*s.length)-1));
  return Math.round(s[idx]!);
}

function sign(raw:string):string{
  const t=Math.floor(Date.now()/1000);
  const v1=crypto.createHmac('sha256',WEBHOOK_SECRET).update(`${t}.${raw}`).digest('hex');
  return `t=${t},v1=${v1}`;
}

async function http(path:string,init:RequestInit&{raw?:boolean}={}){
  const t0=performance.now();
  const res=await fetch(`${TARGET_URL}${path}`,init);
  const ms=performance.now()-t0;
  const text=await res.text();
  let json:Record<string,unknown>|null=null;
  try{
    json=JSON.parse(text) as Record<string,unknown>;
  }catch{}
  return{status:res.status,json,text,ms};
}

interface Actors{
  riders:{id:string;token:string;capacity:number;lat:number;lng:number}[];
  restaurants:{id:string;token:string}[];
  customers:{id:string;token:string}[];
}

const stats={
  ordersPlaced:0,
  ordersReady:0,
  offersAccepted:0,
  offersRaced409:0,
  delivered:0,
  errors:0,
  rateLimited:0,
  orderLatMs:[] as number[],
  dispatchLatMs:[] as number[],
};

const readyAtMap=new Map<string,number>();
const orderOwners=new Map<string,{riders:Set<string>;batchId:string|null;surge:number}>();

async function run(){
  console.log(`Tomato Live G2 Simulator -> ${TARGET_URL} (${RIDERS} riders, ${ORDERS} orders, ${DURATION_SEC}s)`);
  const actorRes=await http('/api/eval/actors',{
    method:'POST',
    headers:{'Content-Type':'application/json'},
    body:JSON.stringify({
      riders:RIDERS,
      restaurants:Math.max(5,Math.ceil(ORDERS/25)),
      customers:Math.max(20,Math.ceil(ORDERS/5)),
      near:CENTER,
      rider_capacity:2,
    }),
  });
  if(actorRes.status!==200||!actorRes.json){
    throw new Error(`Failed to spawn actors: ${actorRes.status} ${actorRes.text}`);
  }
  const rawActors=actorRes.json as unknown as {
    riders:{id:string;token:string;capacity:number}[];
    restaurants:{id:string;token:string}[];
    customers:{id:string;token:string}[];
  };
  const actors:Actors={
    riders:rawActors.riders.map(r=>({
      ...r,
      lat:CENTER.lat+(Math.random()-0.5)*0.02,
      lng:CENTER.lng+(Math.random()-0.5)*0.02,
    })),
    restaurants:rawActors.restaurants,
    customers:rawActors.customers,
  };

  let stopRiders=false;
  const riderState=new Map<string,number>();

  const pingLoop=setInterval(()=>{
    if(stopRiders)return;
    for(const r of actors.riders){
      r.lat+=(Math.random()-0.5)*0.0012;
      r.lng+=(Math.random()-0.5)*0.0012;
      void http(`/api/riders/${r.id}/location`,{
        method:'POST',
        headers:{'Content-Type':'application/json',authorization:`Bearer ${r.token}`},
        body:JSON.stringify({lat:r.lat,lng:r.lng,speed_mps:6+Math.random()*3}),
      }).then(res=>{
        if(res.status===429)stats.rateLimited++;
      }).catch(()=>{});
    }
  },5000);

  const acceptOrder=async(rider:Actors['riders'][number],offerId:string,orderId:string)=>{
    const res=await http(`/api/riders/${rider.id}/offers/${offerId}/accept`,{
      method:'POST',
      headers:{authorization:`Bearer ${rider.token}`},
    });
    if(res.status===429){
      stats.rateLimited++;
      return;
    }
    if(res.status===409){
      stats.offersRaced409++;
      return;
    }
    if(res.status!==200){
      stats.errors++;
      return;
    }
    stats.offersAccepted++;
    const rTime=readyAtMap.get(orderId);
    if(rTime)stats.dispatchLatMs.push(performance.now()-rTime);
    const meta=orderOwners.get(orderId)??{riders:new Set<string>(),batchId:null,surge:1};
    meta.riders.add(rider.id);
    if(typeof res.json?.['batch_id']==='string')meta.batchId=res.json['batch_id'];
    orderOwners.set(orderId,meta);
    riderState.set(rider.id,(riderState.get(rider.id)??0)+1);

    setTimeout(()=>{
      void http(`/api/orders/${orderId}/status`,{
        method:'POST',
        headers:{'Content-Type':'application/json',authorization:`Bearer ${rider.token}`},
        body:JSON.stringify({status:'PICKED_UP'}),
      }).then(pRes=>{
        if(pRes.status===200){
          setTimeout(()=>{
            void http(`/api/orders/${orderId}/status`,{
              method:'POST',
              headers:{'Content-Type':'application/json',authorization:`Bearer ${rider.token}`},
              body:JSON.stringify({status:'DELIVERED'}),
            }).then(dRes=>{
              if(dRes.status===200)stats.delivered++;
            }).catch(()=>{});
          },1500);
        }
      }).catch(()=>{});
    },600);
  };

  let polling=false;
  const offerLoop=setInterval(()=>{
    if(stopRiders||polling)return;
    polling=true;
    void Promise.all(actors.riders.map(async r=>{
      const res=await http(`/api/riders/${r.id}/offers`,{
        headers:{authorization:`Bearer ${r.token}`},
      });
      if(res.status===429){
        stats.rateLimited++;
        return;
      }
      const offers=(res.json?.['offers'] as {offer_id:string;order_id:string}[]|undefined)??[];
      for(const off of offers){
        await acceptOrder(r,off.offer_id,off.order_id);
      }
    })).finally(()=>{polling=false;});
  },1200);

  const spacingMs=Math.max(20,Math.floor((DURATION_SEC*1000)/Math.max(1,ORDERS)));
  const launchPromises:Promise<void>[]=[];
  const tStart=performance.now();

  for(let i=0;i<ORDERS;i++){
    const cust=actors.customers[i%actors.customers.length]!;
    const rest=actors.restaurants[i%actors.restaurants.length]!;
    const total=15000+(i%10)*2500;
    const delivery={
      lat:CENTER.lat+(Math.random()-0.5)*0.025,
      lng:CENTER.lng+(Math.random()-0.5)*0.025,
    };
    const p=(async()=>{
      const createRes=await http('/api/orders',{
        method:'POST',
        headers:{
          'Content-Type':'application/json',
          authorization:`Bearer ${cust.token}`,
          'idempotency-key':`sim-${crypto.randomUUID()}`,
        },
        body:JSON.stringify({restaurant_id:rest.id,total,items:[{name:'Meal',qty:1,unit_price:total}],delivery}),
      });
      stats.orderLatMs.push(createRes.ms);
      if(createRes.status===429){
        stats.rateLimited++;
        return;
      }
      if(createRes.status!==201||!createRes.json?.['id']){
        stats.errors++;
        return;
      }
      stats.ordersPlaced++;
      const orderId=String(createRes.json['id']);

      const raw=JSON.stringify({id:`sim-wh-${crypto.randomUUID()}`,type:'payment.succeeded',data:{order_id:orderId,amount:total}});
      const whRes=await http('/api/payments/webhook',{
        method:'POST',
        headers:{'Content-Type':'application/json','x-signature':sign(raw)},
        body:raw,
      });
      if(whRes.status!==200){
        stats.errors++;
        return;
      }

      const rdyRes=await http(`/api/orders/${orderId}/status`,{
        method:'POST',
        headers:{'Content-Type':'application/json',authorization:`Bearer ${rest.token}`},
        body:JSON.stringify({status:'READY'}),
      });
      if(rdyRes.status!==200){
        stats.errors++;
        return;
      }
      readyAtMap.set(orderId,performance.now());
      stats.ordersReady++;
    })();
    launchPromises.push(p);
    await new Promise(r=>setTimeout(r,spacingMs));
  }

  await Promise.allSettled(launchPromises);
  const drainMs=Math.min(25000,Math.max(10000,ORDERS*40));
  await new Promise(r=>setTimeout(r,drainMs));

  stopRiders=true;
  clearInterval(pingLoop);
  clearInterval(offerLoop);

  const snapRes=await http('/api/ops/snapshot');
  const snap=(snapRes.json??{}) as {
    double_assignments?:number;
    batched_orders?:number;
    surge_cells?:{multiplier:number}[];
  };
  const doubleClient=[...orderOwners.values()].filter(v=>v.riders.size>1).length;
  const maxSurge=Math.max(1,...(snap.surge_cells??[]).map(c=>c.multiplier));
  const elapsedSec=((performance.now()-tStart)/1000).toFixed(1);

  console.log('\n### G2 Simulator Report');
  console.log('| Metric | Value |');
  console.log('| :--- | :--- |');
  console.log(`| Target | \`${TARGET_URL}\` |`);
  console.log(`| Workload | ${RIDERS} riders, ${ORDERS} orders (${elapsedSec}s) |`);
  console.log(`| Orders placed / READY | ${stats.ordersPlaced} / ${stats.ordersReady} |`);
  console.log(`| Offers accepted / raced (409) | ${stats.offersAccepted} / ${stats.offersRaced409} |`);
  console.log(`| Orders delivered | ${stats.delivered} |`);
  console.log(`| Double assignments (client / DB) | **${doubleClient} / ${snap.double_assignments??0}** |`);
  console.log(`| Batched orders (DB cumulative) | ${snap.batched_orders??0} |`);
  console.log(`| Max active surge multiplier | ${maxSurge}x |`);
  console.log(`| Order HTTP latency p50 / p95 / p99 | ${pct(stats.orderLatMs,50)}ms / ${pct(stats.orderLatMs,95)}ms / ${pct(stats.orderLatMs,99)}ms |`);
  console.log(`| Dispatch READY->accept p50 / p95 / p99 | ${pct(stats.dispatchLatMs,50)}ms / ${pct(stats.dispatchLatMs,95)}ms / ${pct(stats.dispatchLatMs,99)}ms |`);
  console.log(`| Errors / 429 rate-limited | ${stats.errors} / ${stats.rateLimited} |`);

  if(doubleClient>0||Number(snap.double_assignments??0)>0){
    process.exitCode=1;
  }
}

run().catch(err=>{
  console.error(err);
  process.exit(1);
});
