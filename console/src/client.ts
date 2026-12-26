export type JSONValue = any;
export class APIError extends Error {
  constructor(public code: string, public status=0) { super(`API ${status}: ${code}`); }
}
// Preserve integer tokens beyond JS's safe range as decimal strings for display.
// A lexical pass skips quoted strings; no reviver sees an already rounded value.
export function parseJSON(text:string):JSONValue {
  let safe='',i=0;
  while(i<text.length) {
    const char=text[i]!;
    if(char==='"') {
      const start=i++;
      while(i<text.length) {if(text[i]==='\\') {i+=2;continue;} if(text[i++]==='"') break;}
      safe+=text.slice(start,i);continue;
    }
    if(char==='-' || /[0-9]/.test(char)) {
      const match=/^-?(?:0|[1-9]\d*)(?:\.\d+)?(?:[eE][+-]?\d+)?/.exec(text.slice(i));
      if(match) {
        const raw=match[0]; const n=Number(raw);
        if(!Number.isFinite(n)) throw new APIError('invalid_response');
        safe+=Number.isInteger(n)&&!Number.isSafeInteger(n)?JSON.stringify(raw):raw;
        i+=raw.length;continue;
      }
    }
    safe+=char;i++;
  }
  try { const result=JSON.parse(safe);if(!result||typeof result!=='object'||Array.isArray(result)) throw Error();return result; }
  catch {throw new APIError('invalid_response');}
}
export function identity(value:string):string {
  if(typeof value!=='string'||!value||new TextEncoder().encode(value).length>128||value.trim()!==value||/[\x00-\x1f\x7f/\\?#%]/.test(value)||value==='.'||value==='..') throw new APIError('invalid_identity');
  return encodeURIComponent(value);
}
export interface Command {readonly operation_id:string;readonly expected_revision:number;readonly body:string;}
export function makeCommand(kind:'update'|'cancel',revision:unknown,payload:JSONValue,operation=crypto.randomUUID()):Command {
  if(typeof revision!=='number'||!Number.isSafeInteger(revision)||revision<1) throw new APIError('unsafe_revision');
  identity(operation);
  return Object.freeze({operation_id:operation,expected_revision:revision,body:JSON.stringify({operation_id:operation,idempotency_key:operation,expected_revision:revision,kind,payload})});
}
export interface Receipt {operation_id:string;revision:number|string;state:'accepted'|'applied'|'completed';policy_effect:'policy/v1'|'fence'|'legacy/no-policy-effect'|'retention/closing'|'retention/closed'|'retention/pin_pending'|'retention/pinned'|'retention/pin_denied';}
function validateReceipt(value:JSONValue,operation:string,expectedRevision?:number):Receipt {
  let revision:bigint;
  if(typeof value?.revision==='number'&&Number.isSafeInteger(value.revision)&&value.revision>0) revision=BigInt(value.revision);
  else if(typeof value?.revision==='string'&&/^[1-9]\d{0,18}$/.test(value.revision)&&BigInt(value.revision)>BigInt(Number.MAX_SAFE_INTEGER)&&BigInt(value.revision)<=9223372036854775807n) revision=BigInt(value.revision);
  else throw new APIError('invalid_receipt');
  if(value.operation_id!==operation||!['accepted','applied','completed'].includes(value.state)||!['policy/v1','fence','legacy/no-policy-effect','retention/closing','retention/closed','retention/pin_pending','retention/pinned','retention/pin_denied'].includes(value.policy_effect)||(expectedRevision!==undefined&&revision!==BigInt(expectedRevision)+1n)) throw new APIError('invalid_receipt');
  return value as Receipt;
}
const knownErrors=new Set(['invalid','unauthenticated','denied','not_found','conflict','exhausted','unavailable']);
export class API {
  private token='';
  constructor(private transport:typeof fetch=globalThis.fetch.bind(globalThis)) {}
  login(token:string) {if(!token||token.length>16384||/[^\x20-\x7e]/.test(token)) throw new APIError('invalid_credential');this.token=token;}
  logout() {this.token='';}
  get(path:string,signal?:AbortSignal) {return this.request(path,'GET',undefined,signal);}
  async command(run:string,command:Command):Promise<Receipt> {
    const value=await this.request(`/v1/experiments/${identity(run)}/commands`,'POST',command.body);
    try {return validateReceipt(value,command.operation_id,command.expected_revision);}
    catch {throw new APIError('outcome_unknown');}
  }
  async receipt(run:string,operation:string,expectedRevision?:number):Promise<Receipt> {
    return validateReceipt(await this.get(`/v1/experiments/${identity(run)}/operations/${identity(operation)}`),operation,expectedRevision);
  }
  private async request(path:string,method:string,body?:string,signal?:AbortSignal):Promise<JSONValue> {
    if(!this.token) throw new APIError('unauthenticated');
    if(!path.startsWith('/v1/')||path.includes('://')||path.includes('\\')||/[\r\n#]/.test(path)) throw new APIError('invalid_path');
    let response:Response;
    try {response=await this.transport(path,{method,body,signal,redirect:'error',credentials:'omit',cache:'no-store',headers:{Authorization:`Bearer ${this.token}`,'Content-Type':'application/json',Accept:'application/json'}});}
    catch(error) {if(error instanceof DOMException&&error.name==='AbortError') throw error;throw new APIError(method==='GET'?'transport_error':'outcome_unknown');}
    if(method!=='GET'&&response.status>=500&&response.status<600) {await response.body?.cancel().catch(()=>{});throw new APIError('outcome_unknown',response.status);}
    const reader=response.body?.getReader();let length=0;const chunks:Uint8Array[]=[];
    try {
      if(reader) while(true) {const {done,value}=await reader.read();if(done) break;length+=value.length;if(length>1048576) {await reader.cancel();throw new APIError(method!=='GET'&&response.ok?'outcome_unknown':'response_too_large',response.status);}chunks.push(value);}
    } catch(error) {if(error instanceof APIError) throw error;throw new APIError(method==='GET'?'transport_error':'outcome_unknown');}
    const bytes=new Uint8Array(length);let at=0;for(const chunk of chunks) {bytes.set(chunk,at);at+=chunk.length;}
    let result:JSONValue;
    try {result=parseJSON(new TextDecoder('utf-8',{fatal:true}).decode(bytes));}catch {throw new APIError(method==='GET'?'invalid_response':'outcome_unknown',response.status);}
    if(!response.ok) throw new APIError(knownErrors.has(result.error?.code)?result.error.code:'http_error',response.status);
    return result;
  }
}
export class ViewState {
  selected='';epoch=0;data:JSONValue=null;lastSuccess:string|null=null;stale=true;error='';
  select(run:string) {this.selected=run;this.epoch++;this.data=null;this.lastSuccess=null;this.stale=true;this.error='';return this.epoch;}
  success(epoch:number,data:JSONValue) {if(epoch!==this.epoch) return false;this.data=data;this.lastSuccess=new Date().toISOString();this.stale=false;this.error='';return true;}
  fail(epoch:number,error:string) {if(epoch===this.epoch) {this.stale=true;this.error=error;}}
  clear() {this.select('');}
}
export async function artifactDownload(value:JSONValue):Promise<{blob:Blob;filename:string;preview:string}> {
  if(typeof value.content!=='string'||value.content.length>1398104||typeof value.sha256!=='string') throw new APIError('invalid_artifact');
  let bytes:Uint8Array;try {bytes=Uint8Array.from(atob(value.content),c=>c.charCodeAt(0));}catch {throw new APIError('invalid_artifact');}
  const digest=Array.from(new Uint8Array(await crypto.subtle.digest('SHA-256',bytes as BufferSource)),b=>b.toString(16).padStart(2,'0')).join('');
  if(digest!==value.sha256||bytes.length!==value.size) throw new APIError('artifact_integrity');
  return {blob:new Blob([bytes as BlobPart],{type:'application/octet-stream'}),filename:`artifact-${identity(value.artifact_id)}.bin`,preview:new TextDecoder().decode(bytes.slice(0,16384))};
}
