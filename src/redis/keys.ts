export const REDIS_KEYS={
  ridersGeo:'riders:geo',
  ridersHeartbeat:'riders:heartbeat',
  ridersDirty:'riders:dirty',
  riderMeta:(id:string)=>`rider:meta:${id}`,
  orderTrackChannel:(id:string)=>`track:order:${id}`,
  orderTrackStream:(id:string)=>`stream:order:${id}`,
  surgeCell:(cell:string)=>`surge:cell:${cell}`,
  rateLimit:(scope:string,id:string)=>`rl:${scope}:${id}`,
  opsEventsChannel:'ops:events',
};
