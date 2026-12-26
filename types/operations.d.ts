type OperationJob = Record<string, any>;
interface Window {
  vireoOperations: {
    previewRequest(name:string):(options:RequestInit)=>RequestInit & {signal:AbortSignal};
    runOperation(url:string, init:RequestInit, update?:(job:OperationJob)=>void): Promise<any>;
    postOperation(url:string, body:Record<string, any>, update?:(job:OperationJob)=>void): Promise<any>;
    followOperation(id:string, update?:(job:OperationJob)=>void): Promise<OperationJob>;
    failure(job:OperationJob):Error;
    reportUrl(id:string, name?:string):string;
  };
}
