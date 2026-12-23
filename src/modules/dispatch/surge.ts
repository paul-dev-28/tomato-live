import {pool} from '../../db/index.js';
import {redis} from '../../redis/index.js';
import {REDIS_KEYS} from '../../redis/keys.js';
import {surgeCellId} from '../../common/geo.js';

export interface SurgeInfo{
  cellId:string;
  waitingOrders:number;
  freeRiders:number;
  ratio:number;
  multiplier:number;
}

function multiplierFromRatio(ratio:number):number{
  if(ratio>=4)return 2.0;
  if(ratio>=3)return 1.75;
  if(ratio>=2)return 1.5;
  if(ratio>=1.2)return 1.25;
  return 1.0;
}

export async function computeSurgeForPoint(lat:number,lng:number):Promise<SurgeInfo>{
  const cellId=surgeCellId(lat,lng);
  const res=await pool.query<{waiting_orders:string;free_riders:string}>(
    `SELECT
       (SELECT COUNT(*) FROM orders o
        JOIN restaurants rs ON rs.id=o.restaurant_id
        WHERE o.status='READY' AND o.rider_id IS NULL
          AND ABS(rs.lat-$1)<=0.02 AND ABS(rs.lng-$2)<=0.02) AS waiting_orders,
       (SELECT COUNT(*) FROM riders r
        WHERE r.is_online=TRUE AND r.active_order_count<r.capacity
          AND r.last_lat IS NOT NULL AND r.last_lng IS NOT NULL
          AND ABS(r.last_lat-$1)<=0.03 AND ABS(r.last_lng-$2)<=0.03) AS free_riders`,
    [lat,lng],
  );
  const waitingOrders=Number(res.rows[0]?.waiting_orders??0);
  const freeRiders=Number(res.rows[0]?.free_riders??0);
  const ratio=Number((waitingOrders/Math.max(1,freeRiders)).toFixed(2));
  const multiplier=multiplierFromRatio(ratio);

  const key=REDIS_KEYS.surgeCell(cellId);
  await redis.hset(key,{
    waiting_orders:String(waitingOrders),
    free_riders:String(freeRiders),
    ratio:String(ratio),
    multiplier:String(multiplier),
    updated_at:new Date().toISOString(),
  });
  await redis.expire(key,120);

  return{cellId,waitingOrders,freeRiders,ratio,multiplier};
}
