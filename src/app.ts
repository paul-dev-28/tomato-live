import crypto from 'node:crypto';
import Fastify from 'fastify';
import cors from '@fastify/cors';
import swagger from '@fastify/swagger';
import scalarApiReference from '@scalar/fastify-api-reference';
import {jsonSchemaTransform,serializerCompiler,validatorCompiler} from '@fastify/type-provider-zod';
import {logger} from './common/logger.js';
import {AppError,errorBody} from './common/errors.js';
import {rateLimitHook} from './common/ratelimit.js';
import {opsRoutes} from './modules/ops/ops.routes.js';
import {authRoutes} from './modules/auth/auth.routes.js';
import {evalRoutes} from './modules/eval/eval.routes.js';
import {ordersRoutes} from './modules/orders/orders.routes.js';
import {paymentsRoutes} from './modules/payments/payments.routes.js';
import {ridersRoutes} from './modules/riders/riders.routes.js';
import {dispatchRoutes} from './modules/dispatch/dispatch.routes.js';
import {trackingRoutes} from './modules/tracking/tracking.routes.js';
import {supportRoutes} from './modules/support/support.routes.js';

declare module 'fastify'{
  interface FastifyRequest{
    rawBody?:Buffer;
  }
}

type FastifyLikeError={
  code?:unknown;
  message?:unknown;
  statusCode?:unknown;
  validation?:unknown;
};

export async function buildApp(){
  const app=Fastify({
    loggerInstance:logger,
    trustProxy:true,
    genReqId:(req)=>{
      const incoming=req.headers['x-request-id'];
      if(typeof incoming==='string'&&incoming.trim().length>0&&incoming.length<=128)return incoming.trim();
      return crypto.randomUUID();
    },
  });

  app.setValidatorCompiler(validatorCompiler);
  app.setSerializerCompiler(serializerCompiler);

  app.addHook('onSend',async(req,reply,payload)=>{
    reply.header('x-request-id',req.id);
    return payload;
  });

  app.addHook('onRequest',rateLimitHook);

  app.addContentTypeParser('application/json',{parseAs:'buffer'},(req,body,done)=>{
    const buf=Buffer.isBuffer(body)?body:Buffer.from(body);
    req.rawBody=buf;
    if(buf.length===0){
      done(new AppError(400,'EMPTY_BODY','Request body is empty'));
      return;
    }
    try{
      done(null,JSON.parse(buf.toString('utf8')));
    }catch{
      done(new AppError(400,'INVALID_JSON','Invalid JSON payload'));
    }
  });

  await app.register(cors,{origin:true});

  await app.register(swagger,{
    openapi:{
      info:{
        title:'Tomato Live API',
        description:'Order dispatch and live tracking backend',
        version:'0.1.0',
      },
      components:{
        securitySchemes:{
          bearerAuth:{type:'http',scheme:'bearer',bearerFormat:'JWT'},
        },
      },
    },
    transform:jsonSchemaTransform,
  });

  await app.register(scalarApiReference,{
    routePrefix:'/docs',
  });

  app.setNotFoundHandler((req,reply)=>{
    reply.code(404).send(errorBody('NOT_FOUND',`Route ${req.method} ${req.url} not found`,req.id));
  });

  app.setErrorHandler((err,req,reply)=>{
    if(err instanceof AppError){
      reply.code(err.statusCode).send(errorBody(err.code,err.message,req.id,err.details));
      return;
    }
    const e=typeof err==='object'&&err!==null?err as FastifyLikeError:{};
    const msg=typeof e.message==='string'?e.message:'Request error';
    const code=typeof e.code==='string'?e.code:'REQUEST_ERROR';
    if(code==='FST_ERR_VALIDATION'||e.validation){
      reply.code(400).send(errorBody('VALIDATION_ERROR',msg,req.id,e.validation));
      return;
    }
    const status=typeof e.statusCode==='number'&&e.statusCode>=400&&e.statusCode<600?e.statusCode:500;
    if(status>=500){
      req.log.error({err},'unhandled error');
      reply.code(500).send(errorBody('INTERNAL_ERROR','Internal server error',req.id));
      return;
    }
    reply.code(status).send(errorBody(code,msg,req.id));
  });

  await app.register(opsRoutes);
  await app.register(authRoutes);
  await app.register(evalRoutes);
  await app.register(ordersRoutes);
  await app.register(paymentsRoutes);
  await app.register(ridersRoutes);
  await app.register(dispatchRoutes);
  await app.register(trackingRoutes);
  await app.register(supportRoutes);
  return app;
}
