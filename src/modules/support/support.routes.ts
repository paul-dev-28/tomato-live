import type {FastifyInstance} from 'fastify';
import type {ZodTypeProvider} from '@fastify/type-provider-zod';
import {z} from 'zod';
import {env} from '../../config/env.js';
import {pool} from '../../db/index.js';
import {AppError} from '../../common/errors.js';
import {authenticate} from '../../common/auth.js';
import {logger} from '../../common/logger.js';
import {runSupportTool,toolClassifyDelayReason,type DelayReason,type OpsSeverity,type ToolTrace} from './support.tools.js';

const askBody=z.object({
  order_id:z.string().uuid().optional(),
  question:z.string().min(1).max(1000).optional(),
  message:z.string().min(1).max(1000).optional(),
}).refine(b=>Boolean(b.question||b.message),{message:'Provide question or message'});

const UUID_RE=/[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}/i;

const GEMINI_TOOLS=[{
  functionDeclarations:[
    {
      name:'get_order_status',
      description:'Fetch canonical order status, payment status, ETA, surge multiplier, and timestamps.',
      parameters:{type:'OBJECT',properties:{order_id:{type:'STRING'}},required:['order_id']},
    },
    {
      name:'get_order_timeline',
      description:'Fetch chronological order events and dispatch offer counts/timeouts.',
      parameters:{type:'OBJECT',properties:{order_id:{type:'STRING'}},required:['order_id']},
    },
    {
      name:'get_rider_progress',
      description:'Fetch live assigned rider position, speed, ping age, offline status, and distance remaining.',
      parameters:{type:'OBJECT',properties:{order_id:{type:'STRING'}},required:['order_id']},
    },
    {
      name:'classify_delay_reason',
      description:'Run deterministic ops delay classification and retrieve supporting evidence.',
      parameters:{type:'OBJECT',properties:{order_id:{type:'STRING'}},required:['order_id']},
    },
  ],
}];

interface GeminiPart{
  text?:string;
  functionCall?:{name:string;args?:Record<string,unknown>};
  [k:string]:unknown;
}

interface GeminiResponse{
  candidates?:{content?:{role?:string;parts?:GeminiPart[]}}[];
}

function synthesizeFallback(
  statusData:Record<string,unknown>,
  progressData:Record<string,unknown>,
  delayData:{delay_reason:DelayReason;ops_severity:OpsSeverity;evidence:string[]},
):string{
  const oid=String(statusData['order_id']);
  const status=String(statusData['status']);
  const etaSec=typeof statusData['eta_sec']==='number'?statusData['eta_sec']:null;
  const etaPart=etaSec!==null?(etaSec===0?'Delivered.':`Estimated ETA: ${Math.max(1,Math.round(etaSec/60))} min (${etaSec}s).`):'ETA is currently unavailable.';
  const riderPart=progressData['assigned']
    ?`Rider is ${progressData['is_online']?'online':'offline'} (${progressData['distance_to_next_stop_km']??'unknown'} km to ${progressData['next_stop']}).`
    :'No rider is assigned yet.';
  const reasonPart=delayData.delay_reason==='ON_TRACK'
    ?'Order is on track.'
    :`Delay classification: ${delayData.delay_reason} (${delayData.ops_severity}). Evidence: ${delayData.evidence.join('; ')}.`;
  return `Order ${oid} is currently ${status} (payment: ${String(statusData['payment_status'])}). ${riderPart} ${etaPart} ${reasonPart}`;
}

function passesGroundingGuard(text:string,actualStatus:string):boolean{
  const upper=text.toUpperCase();
  if(!upper.includes(actualStatus))return false;
  if(actualStatus!=='DELIVERED'&&/\b(has been|is already|was)\s+delivered\b/i.test(text))return false;
  if(actualStatus!=='CANCELLED'&&/\b(has been|is)\s+cancelled\b/i.test(text))return false;
  if((actualStatus==='PLACED'||actualStatus==='ACCEPTED'||actualStatus==='READY')&&/\bhas been picked up\b/i.test(text))return false;
  return true;
}

async function runGeminiToolLoop(
  orderId:string,
  question:string,
  traces:ToolTrace[],
):Promise<string|null>{
  if(!env.GEMINI_API_KEY)return null;
  const url=`https://generativelanguage.googleapis.com/v1beta/models/${encodeURIComponent(env.GEMINI_MODEL)}:generateContent`;
  const systemText=`You are Tomato Live support assistant. Answer ONLY from tool outputs for order ${orderId}. Always call get_order_status and classify_delay_reason before answering. Mention the exact canonical order status string. Never invent a status, rider location, or ETA.`;
  const contents:Record<string,unknown>[]=[
    {role:'user',parts:[{text:`Order ID: ${orderId}\nQuestion: ${question}`}]},
  ];

  for(let step=0;step<4;step++){
    const res=await fetch(url,{
      method:'POST',
      headers:{'Content-Type':'application/json','x-goog-api-key':env.GEMINI_API_KEY},
      body:JSON.stringify({
        systemInstruction:{parts:[{text:systemText}]},
        contents,
        tools:GEMINI_TOOLS,
        generationConfig:{temperature:0},
      }),
      signal:AbortSignal.timeout(8000),
    });
    if(!res.ok){
      logger.warn({status:res.status},'gemini support request failed');
      return null;
    }
    const json=await res.json() as GeminiResponse;
    const content=json.candidates?.[0]?.content;
    const parts=content?.parts;
    if(!content||!parts||parts.length===0)return null;

    const calls=parts.filter(p=>p.functionCall?.name);
    if(calls.length===0){
      const text=parts.map(p=>typeof p.text==='string'?p.text:'').join('').trim();
      return text||null;
    }

    contents.push(content);
    const responseParts:Record<string,unknown>[]=[];
    for(const part of calls){
      const fnName=part.functionCall!.name;
      // Scope strictly to the authorized orderId regardless of model args.
      const result=await runSupportTool(fnName,orderId);
      traces.push({name:fnName,args:{order_id:orderId},result});
      responseParts.push({functionResponse:{name:fnName,response:{result}}});
    }
    contents.push({role:'user',parts:responseParts});
  }
  return null;
}

export async function supportRoutes(app:FastifyInstance){
  const r=app.withTypeProvider<ZodTypeProvider>();

  r.post('/api/support/ask',{
    preHandler:[authenticate],
    schema:{
      tags:['support'],
      summary:'Grounded AI order support with tool calls and delay classification',
      security:[{bearerAuth:[]}],
      body:askBody,
    },
  },async(req)=>{
    const user=req.user!;
    const question=(req.body.question??req.body.message??'').trim();
    const extractedId=req.body.order_id??UUID_RE.exec(question)?.[0]??null;
    let orderId=extractedId;

    if(!orderId&&user.role==='CUSTOMER'){
      const latest=await pool.query<{id:string}>(
        'SELECT id FROM orders WHERE customer_id=$1 ORDER BY created_at DESC LIMIT 1',
        [user.userId],
      );
      orderId=latest.rows[0]?.id??null;
    }

    if(!orderId){
      return{
        answer:'No order ID was provided and no recent order was found for your account.',
        order_id:null,
        status:null,
        payment_status:null,
        eta_sec:null,
        delay_reason:'ON_TRACK' as DelayReason,
        ops_severity:'INFO' as OpsSeverity,
        evidence:['No order matched query'],
        tool_calls:[] as ToolTrace[],
        grounded:true,
        provider:'deterministic_fallback',
      };
    }

    const ownRes=await pool.query<{
      id:string;customer_id:string;restaurant_id:string;rider_id:string|null;
    }>('SELECT id,customer_id,restaurant_id,rider_id FROM orders WHERE id=$1',[orderId]);
    const own=ownRes.rows[0];
    if(!own){
      const missing=await runSupportTool('get_order_status',orderId);
      return{
        answer:`I could not find any order with ID ${orderId}. Please check the order ID and try again.`,
        order_id:orderId,
        status:null,
        payment_status:null,
        eta_sec:null,
        delay_reason:'ON_TRACK' as DelayReason,
        ops_severity:'INFO' as OpsSeverity,
        evidence:['Order not found in database'],
        tool_calls:[{name:'get_order_status',args:{order_id:orderId},result:missing}],
        grounded:true,
        provider:'deterministic_fallback',
      };
    }

    let allowed=user.role==='ADMIN';
    if(user.role==='CUSTOMER'&&own.customer_id===user.userId)allowed=true;
    if(user.role==='RESTAURANT'&&own.restaurant_id===user.restaurantId)allowed=true;
    if(user.role==='RIDER'&&user.riderId&&own.rider_id===user.riderId)allowed=true;
    if(!allowed)throw new AppError(403,'FORBIDDEN','You do not have access to this order');

    const traces:ToolTrace[]=[];
    let llmAnswer:string|null=null;
    try{
      llmAnswer=await runGeminiToolLoop(orderId,question,traces);
    }catch(err){
      logger.warn({err,orderId},'gemini support error, falling back');
    }

    const called=new Set(traces.map(t=>t.name));
    let statusData:Record<string,unknown>;
    if(called.has('get_order_status')){
      statusData=traces.find(t=>t.name==='get_order_status')!.result;
    }else{
      statusData=await runSupportTool('get_order_status',orderId);
      traces.push({name:'get_order_status',args:{order_id:orderId},result:statusData});
    }

    let timelineData:Record<string,unknown>;
    if(called.has('get_order_timeline')){
      timelineData=traces.find(t=>t.name==='get_order_timeline')!.result;
    }else{
      timelineData=await runSupportTool('get_order_timeline',orderId);
      traces.push({name:'get_order_timeline',args:{order_id:orderId},result:timelineData});
    }

    let progressData:Record<string,unknown>;
    if(called.has('get_rider_progress')){
      progressData=traces.find(t=>t.name==='get_rider_progress')!.result;
    }else{
      progressData=await runSupportTool('get_rider_progress',orderId);
      traces.push({name:'get_rider_progress',args:{order_id:orderId},result:progressData});
    }

    const delayData=called.has('classify_delay_reason')
      ?(traces.find(t=>t.name==='classify_delay_reason')!.result as {delay_reason:DelayReason;ops_severity:OpsSeverity;evidence:string[]})
      :await toolClassifyDelayReason(orderId);
    if(!called.has('classify_delay_reason')){
      traces.push({name:'classify_delay_reason',args:{order_id:orderId},result:delayData as unknown as Record<string,unknown>});
    }

    const actualStatus=String(statusData['status']??'');
    const useLlm=Boolean(llmAnswer&&actualStatus&&passesGroundingGuard(llmAnswer,actualStatus));
    const answer=useLlm?llmAnswer!:synthesizeFallback(statusData,progressData,delayData);

    return{
      answer,
      order_id:orderId,
      status:actualStatus||null,
      payment_status:typeof statusData['payment_status']==='string'?statusData['payment_status']:null,
      eta_sec:typeof statusData['eta_sec']==='number'?statusData['eta_sec']:null,
      delay_reason:delayData.delay_reason,
      ops_severity:delayData.ops_severity,
      evidence:delayData.evidence,
      tool_calls:traces,
      grounded:true,
      provider:useLlm?'gemini':'deterministic_fallback',
    };
  });
}
