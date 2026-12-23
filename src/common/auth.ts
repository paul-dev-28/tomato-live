import crypto from 'node:crypto';
import type {FastifyRequest} from 'fastify';
import {z} from 'zod';
import {env} from '../config/env.js';
import {AppError} from './errors.js';

export const ROLES=['CUSTOMER','RESTAURANT','RIDER','ADMIN'] as const;
export type Role=(typeof ROLES)[number];

export interface AuthUser{
  userId:string;
  role:Role;
  riderId?:string;
  restaurantId?:string;
}

declare module 'fastify'{
  interface FastifyRequest{
    user?:AuthUser;
  }
}

const jwtPayloadSchema=z.object({
  sub:z.string().uuid(),
  role:z.enum(ROLES),
  rider_id:z.string().uuid().optional(),
  restaurant_id:z.string().uuid().optional(),
  iat:z.number().int(),
  exp:z.number().int(),
});

function parseDurationSec(raw:string):number{
  const m=/^(\d+)([smhd]?)$/.exec(raw.trim());
  if(!m||!m[1])return 86400;
  const n=Number(m[1]);
  const u=m[2]||'s';
  if(u==='m')return n*60;
  if(u==='h')return n*3600;
  if(u==='d')return n*86400;
  return n;
}

const defaultTtlSec=parseDurationSec(env.JWT_EXPIRES_IN);
const jwtHeaderB64=Buffer.from(JSON.stringify({alg:'HS256',typ:'JWT'})).toString('base64url');

function hmacSign(data:string):Buffer{
  return crypto.createHmac('sha256',env.JWT_SECRET).update(data).digest();
}

export function signJwt(user:AuthUser,ttlSec=defaultTtlSec):string{
  const now=Math.floor(Date.now()/1000);
  const payload={
    sub:user.userId,
    role:user.role,
    ...(user.riderId?{rider_id:user.riderId}:{}),
    ...(user.restaurantId?{restaurant_id:user.restaurantId}:{}),
    iat:now,
    exp:now+ttlSec,
  };
  const bodyB64=Buffer.from(JSON.stringify(payload)).toString('base64url');
  const sigB64=hmacSign(`${jwtHeaderB64}.${bodyB64}`).toString('base64url');
  return `${jwtHeaderB64}.${bodyB64}.${sigB64}`;
}

export function verifyJwt(token:string):AuthUser{
  const parts=token.split('.');
  const h=parts[0];
  const p=parts[1];
  const s=parts[2];
  if(parts.length!==3||!h||!p||!s)throw new AppError(401,'INVALID_TOKEN','Malformed JWT');
  let alg:unknown;
  try{
    alg=(JSON.parse(Buffer.from(h,'base64url').toString('utf8')) as {alg?:unknown}).alg;
  }catch{
    throw new AppError(401,'INVALID_TOKEN','Invalid JWT header');
  }
  if(alg!=='HS256')throw new AppError(401,'INVALID_TOKEN','Unsupported JWT algorithm');
  const expected=hmacSign(`${h}.${p}`);
  const actual=Buffer.from(s,'base64url');
  if(actual.length!==expected.length||!crypto.timingSafeEqual(actual,expected)){
    throw new AppError(401,'INVALID_TOKEN','Invalid JWT signature');
  }
  let raw:unknown;
  try{
    raw=JSON.parse(Buffer.from(p,'base64url').toString('utf8'));
  }catch{
    throw new AppError(401,'INVALID_TOKEN','Invalid JWT payload');
  }
  const parsed=jwtPayloadSchema.safeParse(raw);
  if(!parsed.success)throw new AppError(401,'INVALID_TOKEN','Invalid JWT claims');
  if(parsed.data.exp<=Math.floor(Date.now()/1000))throw new AppError(401,'TOKEN_EXPIRED','JWT expired');
  return{
    userId:parsed.data.sub,
    role:parsed.data.role,
    ...(parsed.data.rider_id?{riderId:parsed.data.rider_id}:{}),
    ...(parsed.data.restaurant_id?{restaurantId:parsed.data.restaurant_id}:{}),
  };
}

function scryptAsync(password:string,salt:string):Promise<Buffer>{
  return new Promise((resolve,reject)=>{
    crypto.scrypt(password,salt,64,(err,key)=>{
      if(err)reject(err);
      else resolve(key);
    });
  });
}

export async function hashPassword(password:string):Promise<string>{
  const salt=crypto.randomBytes(16).toString('hex');
  const derived=await scryptAsync(password,salt);
  return `${salt}:${derived.toString('hex')}`;
}

export async function verifyPassword(password:string,stored:string):Promise<boolean>{
  if(stored.startsWith('!'))return false;
  const parts=stored.split(':');
  const salt=parts[0];
  const hashHex=parts[1];
  if(!salt||!hashHex)return false;
  const derived=await scryptAsync(password,salt);
  const expected=Buffer.from(hashHex,'hex');
  if(derived.length!==expected.length)return false;
  return crypto.timingSafeEqual(derived,expected);
}

export function extractBearer(req:FastifyRequest):string{
  const auth=req.headers.authorization;
  if(!auth||!auth.startsWith('Bearer '))throw new AppError(401,'UNAUTHORIZED','Missing Bearer token');
  const token=auth.slice(7).trim();
  if(!token)throw new AppError(401,'UNAUTHORIZED','Empty Bearer token');
  return token;
}

export async function authenticate(req:FastifyRequest){
  req.user=verifyJwt(extractBearer(req));
}

export function requireRoles(...roles:Role[]){
  return async(req:FastifyRequest)=>{
    if(!req.user)req.user=verifyJwt(extractBearer(req));
    if(!roles.includes(req.user.role)){
      throw new AppError(403,'FORBIDDEN',`Role ${req.user.role} cannot access this resource`);
    }
  };
}
