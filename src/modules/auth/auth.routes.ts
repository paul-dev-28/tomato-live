import type {FastifyInstance} from 'fastify';
import type {ZodTypeProvider} from '@fastify/type-provider-zod';
import {z} from 'zod';
import {pool} from '../../db/index.js';
import {AppError} from '../../common/errors.js';
import {authenticate,hashPassword,signJwt,verifyPassword} from '../../common/auth.js';

const registerBody=z.object({
  email:z.email(),
  password:z.string().min(6).max(128),
  name:z.string().min(1).max(120),
  role:z.enum(['CUSTOMER','RESTAURANT','RIDER']),
  restaurant_name:z.string().min(1).max(120).optional(),
  lat:z.number().min(-90).max(90).optional(),
  lng:z.number().min(-180).max(180).optional(),
  capacity:z.number().int().min(1).max(10).optional(),
});

const loginBody=z.object({
  email:z.email(),
  password:z.string().min(1).max(128),
});

const userOut=z.object({
  id:z.string().uuid(),
  email:z.string(),
  name:z.string(),
  role:z.enum(['CUSTOMER','RESTAURANT','RIDER','ADMIN']),
  rider_id:z.string().uuid().optional(),
  restaurant_id:z.string().uuid().optional(),
});

export async function authRoutes(app:FastifyInstance){
  const r=app.withTypeProvider<ZodTypeProvider>();

  r.post('/api/auth/register',{
    schema:{
      tags:['auth'],
      summary:'Register a customer, restaurant, or rider',
      body:registerBody,
      response:{201:z.object({token:z.string(),user:userOut})},
    },
  },async(req,reply)=>{
    const body=req.body;
    const pwHash=await hashPassword(body.password);
    const client=await pool.connect();
    try{
      await client.query('BEGIN');
      const uRes=await client.query<{id:string;email:string;name:string;role:'CUSTOMER'|'RESTAURANT'|'RIDER'}>(
        'INSERT INTO users(email,password_hash,role,name) VALUES($1,$2,$3,$4) RETURNING id,email,name,role',
        [body.email.toLowerCase(),pwHash,body.role,body.name],
      );
      const u=uRes.rows[0]!;
      let riderId:string|undefined;
      let restaurantId:string|undefined;
      if(body.role==='RIDER'){
        const rdRes=await client.query<{id:string}>(
          'INSERT INTO riders(user_id,capacity) VALUES($1,$2) RETURNING id',
          [u.id,body.capacity??2],
        );
        riderId=rdRes.rows[0]!.id;
      }else if(body.role==='RESTAURANT'){
        const rsRes=await client.query<{id:string}>(
          'INSERT INTO restaurants(owner_id,name,lat,lng) VALUES($1,$2,$3,$4) RETURNING id',
          [u.id,body.restaurant_name??`${body.name} Kitchen`,body.lat??22.5726,body.lng??88.3639],
        );
        restaurantId=rsRes.rows[0]!.id;
      }
      await client.query('COMMIT');
      const token=signJwt({userId:u.id,role:u.role,riderId,restaurantId});
      return reply.code(201).send({
        token,
        user:{
          id:u.id,
          email:u.email,
          name:u.name,
          role:u.role,
          ...(riderId?{rider_id:riderId}:{}),
          ...(restaurantId?{restaurant_id:restaurantId}:{}),
        },
      });
    }catch(err){
      await client.query('ROLLBACK');
      const code=(err as {code?:string})?.code;
      if(code==='23505')throw new AppError(409,'EMAIL_EXISTS','Email is already registered');
      throw err;
    }finally{
      client.release();
    }
  });

  r.post('/api/auth/login',{
    schema:{
      tags:['auth'],
      summary:'Authenticate and receive JWT',
      body:loginBody,
      response:{200:z.object({token:z.string(),user:userOut})},
    },
  },async(req)=>{
    const {email,password}=req.body;
    const res=await pool.query<{
      id:string;email:string;name:string;role:'CUSTOMER'|'RESTAURANT'|'RIDER'|'ADMIN';
      password_hash:string;rider_id:string|null;restaurant_id:string|null;
    }>(
      `SELECT u.id,u.email,u.name,u.role,u.password_hash,
              rd.id AS rider_id,rs.id AS restaurant_id
       FROM users u
       LEFT JOIN riders rd ON rd.user_id=u.id
       LEFT JOIN restaurants rs ON rs.owner_id=u.id
       WHERE u.email=$1
       LIMIT 1`,
      [email.toLowerCase()],
    );
    const u=res.rows[0];
    if(!u||!(await verifyPassword(password,u.password_hash))){
      throw new AppError(401,'INVALID_CREDENTIALS','Invalid email or password');
    }
    const token=signJwt({
      userId:u.id,
      role:u.role,
      ...(u.rider_id?{riderId:u.rider_id}:{}),
      ...(u.restaurant_id?{restaurantId:u.restaurant_id}:{}),
    });
    return{
      token,
      user:{
        id:u.id,
        email:u.email,
        name:u.name,
        role:u.role,
        ...(u.rider_id?{rider_id:u.rider_id}:{}),
        ...(u.restaurant_id?{restaurant_id:u.restaurant_id}:{}),
      },
    };
  });

  r.get('/api/auth/me',{
    preHandler:[authenticate],
    schema:{
      tags:['auth'],
      summary:'Current authenticated user',
      security:[{bearerAuth:[]}],
      response:{200:userOut},
    },
  },async(req)=>{
    const u=req.user!;
    const res=await pool.query<{id:string;email:string;name:string;role:'CUSTOMER'|'RESTAURANT'|'RIDER'|'ADMIN'}>(
      'SELECT id,email,name,role FROM users WHERE id=$1',
      [u.userId],
    );
    const row=res.rows[0];
    if(!row)throw new AppError(404,'USER_NOT_FOUND','User not found');
    return{
      ...row,
      ...(u.riderId?{rider_id:u.riderId}:{}),
      ...(u.restaurantId?{restaurant_id:u.restaurantId}:{}),
    };
  });
}
