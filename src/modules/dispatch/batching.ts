import {roadDistanceKm} from '../../common/geo.js';

export interface ActiveLeg{
  status:'READY'|'PICKED_UP';
  restLat:number;
  restLng:number;
  dropLat:number;
  dropLng:number;
}

export interface BatchCheckResult{
  eligible:boolean;
  detourKm:number;
  scoreAdjustKm:number;
}

const MAX_DETOUR_KM=2.5;
const MAX_PICKUP_SPREAD_KM=1.5;

export function evaluateBatchCandidate(
  riderLat:number,
  riderLng:number,
  existing:ActiveLeg,
  newRestLat:number,
  newRestLng:number,
  newDropLat:number,
  newDropLng:number,
  underSurge=false,
):BatchCheckResult{
  const pickupSpread=roadDistanceKm(existing.restLat,existing.restLng,newRestLat,newRestLng);
  const riderToNewRest=roadDistanceKm(riderLat,riderLng,newRestLat,newRestLng);
  if(pickupSpread>MAX_PICKUP_SPREAD_KM&&riderToNewRest>MAX_PICKUP_SPREAD_KM){
    return{eligible:false,detourKm:Infinity,scoreAdjustKm:Infinity};
  }

  let baseA:number;
  let route1:number;
  let route2:number;

  if(existing.status==='READY'){
    baseA=roadDistanceKm(riderLat,riderLng,existing.restLat,existing.restLng)
      +roadDistanceKm(existing.restLat,existing.restLng,existing.dropLat,existing.dropLng);
    const toARest=roadDistanceKm(riderLat,riderLng,existing.restLat,existing.restLng);
    const aToB=roadDistanceKm(existing.restLat,existing.restLng,newRestLat,newRestLng);
    route1=toARest+aToB
      +roadDistanceKm(newRestLat,newRestLng,existing.dropLat,existing.dropLng)
      +roadDistanceKm(existing.dropLat,existing.dropLng,newDropLat,newDropLng);
    route2=toARest+aToB
      +roadDistanceKm(newRestLat,newRestLng,newDropLat,newDropLng)
      +roadDistanceKm(newDropLat,newDropLng,existing.dropLat,existing.dropLng);
  }else{
    baseA=roadDistanceKm(riderLat,riderLng,existing.dropLat,existing.dropLng);
    const toBRest=roadDistanceKm(riderLat,riderLng,newRestLat,newRestLng);
    route1=toBRest
      +roadDistanceKm(newRestLat,newRestLng,existing.dropLat,existing.dropLng)
      +roadDistanceKm(existing.dropLat,existing.dropLng,newDropLat,newDropLng);
    route2=toBRest
      +roadDistanceKm(newRestLat,newRestLng,newDropLat,newDropLng)
      +roadDistanceKm(newDropLat,newDropLng,existing.dropLat,existing.dropLng);
  }

  const standaloneNew=roadDistanceKm(newRestLat,newRestLng,newDropLat,newDropLng);
  const detourKm=Math.max(0,Math.min(route1,route2)-(baseA+standaloneNew));
  if(detourKm>MAX_DETOUR_KM){
    return{eligible:false,detourKm,scoreAdjustKm:Infinity};
  }

  const scoreAdjustKm=underSurge
    ?(pickupSpread<=0.5?-0.4:0.4+detourKm*0.35)
    :(pickupSpread<=0.5?0.6:1.0+detourKm*0.5);
  return{eligible:true,detourKm:Number(detourKm.toFixed(2)),scoreAdjustKm:Number(scoreAdjustKm.toFixed(2))};
}
