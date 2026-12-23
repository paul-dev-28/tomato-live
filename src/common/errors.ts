export class AppError extends Error{
  constructor(
    public readonly statusCode:number,
    public readonly code:string,
    message:string,
    public readonly details?:unknown,
  ){
    super(message);
    this.name='AppError';
  }
}

export function errorBody(code:string,message:string,requestId:string,details?:unknown){
  return{
    error:{
      code,
      message,
      ...(details!==undefined?{details}:{}),
      request_id:requestId,
    },
  };
}
