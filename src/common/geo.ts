import type {OrderStatus} from '../modules/orders/state-machine.js';

const EARTH_RADIUS_KM=6371;
const ROAD_FACTOR=1.35;
const MIN_SPEED_MPS=4.5;
const MAX_SPEED_MPS=11.0;
const DEFAULT_SPEED_MPS=7.0;
const PICKUP_BUFFER_SEC=120;
const DROPOFF_BUFFER_SEC=45;
const DISPATCH_WAIT_SEC=120;

export function haversineKm(lat1:number,lng1:number,lat2:number,lng2:number):number{
  const toRad=(d:number)=>(d*Math.PI)/180;
  const dLat=toRad(lat2-lat1);
  const dLng=toRad(lng2-lng1);
  const a=Math.sin(dLat/2)**2+Math.cos(toRad(lat1))*Math.cos(toRad(lat2))*Math.sin(dLng/2)**2;
  return 2*EARTH_RADIUS_KM*Math.asin(Math.min(1,Math.sqrt(a)));
}

export function roadDistanceKm(lat1:number,lng1:number,lat2:number,lng2:number):number{
  return haversineKm(lat1,lng1,lat2,lng2)*ROAD_FACTOR;
}

export function clampEtaSpeed(speedMps?:number|null):number{
  if(speedMps===undefined||speedMps===null||!Number.isFinite(speedMps)||speedMps<=0){
    return DEFAULT_SPEED_MPS;
  }
  return Math.max(MIN_SPEED_MPS,Math.min(MAX_SPEED_MPS,speedMps));
}

export function surgeCellId(lat:number,lng:number):string{
  return `${Math.floor(lat/0.02)}:${Math.floor(lng/0.02)}`;
}

export function computeEtaSec(input:{
  status:OrderStatus;
  restLat:number;
  restLng:number;
  deliveryLat:number;
  deliveryLng:number;
  riderLat?:number|null;
  riderLng?:number|null;
  riderSpeedMps?:number|null;
  avgPrepSec?:number|null;
  surgeMultiplier?:number|null;
  createdAtMs?:number|null;
}):number|null{
  if(input.status==='DELIVERED')return 0;
  if(input.status==='CANCELLED')return null;

  const v=clampEtaSpeed(input.riderSpeedMps);
  const surge=Math.max(1,input.surgeMultiplier??1);
  const traffic=Math.min(1.35,1+(surge-1)*0.35);
  const restToDropSec=(roadDistanceKm(input.restLat,input.restLng,input.deliveryLat,input.deliveryLng)*1000)/v;

  if(input.status==='PLACED'||input.status==='ACCEPTED'){
    const prep=input.avgPrepSec??600;
    const elapsedSec=input.createdAtMs?Math.max(0,(Date.now()-input.createdAtMs)/1000):0;
    const remPrep=Math.max(60,prep-elapsedSec);
    return Math.round((remPrep+DISPATCH_WAIT_SEC+restToDropSec)*traffic);
  }

  if(input.status==='READY'){
    if(input.riderLat!==null&&input.riderLat!==undefined&&input.riderLng!==null&&input.riderLng!==undefined){
      const toRestSec=(roadDistanceKm(input.riderLat,input.riderLng,input.restLat,input.restLng)*1000)/v;
      return Math.round((toRestSec+PICKUP_BUFFER_SEC+restToDropSec)*traffic);
    }
    return Math.round((DISPATCH_WAIT_SEC+PICKUP_BUFFER_SEC+restToDropSec)*traffic);
  }

  if(input.riderLat!==null&&input.riderLat!==undefined&&input.riderLng!==null&&input.riderLng!==undefined){
    const toDropSec=(roadDistanceKm(input.riderLat,input.riderLng,input.deliveryLat,input.deliveryLng)*1000)/v;
    return Math.round((toDropSec+DROPOFF_BUFFER_SEC)*traffic);
  }
  return Math.round((restToDropSec+DROPOFF_BUFFER_SEC)*traffic);
}
