const $=id=>document.getElementById(id);
const el=(tag,text,props={})=>Object.assign(document.createElement(tag),{textContent:text||''},props);
let S={providers:[],mcp:[],plugins:[],chats:[],cur:0,prov:0},files=[],abort=null,db;
const store=(mode,fn)=>new Promise((ok,no)=>{const t=db.transaction('k',mode),r=fn(t.objectStore('k'));t.oncomplete=()=>ok(r.result);t.onerror=()=>no(t.error)});
const save=()=>store('readwrite',s=>s.put(S,'s')).catch(e=>alert('تعذر الحفظ: '+e.message));
const chat=()=>S.chats[S.cur];
function newChat(){S.chats.unshift({title:'محادثة جديدة',msgs:[]});S.cur=0}

function bubble(m){const d=el('div','',{className:'m '+m.role,dir:'auto'});
 (m.files||[]).forEach(f=>d.append(f.type.startsWith('image/')?el('img','',{src:f.data,alt:f.name}):el('div','📄 '+f.name)));
 (m.text||'').split('```').forEach((p,i)=>d.append(i%2?el('pre',p.replace(/^[\w+-]*\n/,'')):el('span',p)));
 (m.calls||[]).forEach(c=>{const x=el('details');x.append(el('summary','أداة: '+c.name),el('pre',JSON.stringify(c.args)+'\n'+(c.result??'')));d.append(x)});
 return d}
function render(){
 $('log').replaceChildren(...chat().msgs.map(bubble));
 if(!S.providers.length)$('log').append(el('div','ابدأ من الإعدادات وضيف مزوّد ومفتاح API.',{className:'m'}));
 $('chats').replaceChildren(...S.chats.map((c,i)=>{const row=el('div','',{style:'display:flex;gap:4px;margin-bottom:6px'});
  row.append(el('button',c.title,{style:'flex:1;overflow:hidden;white-space:nowrap',className:i==S.cur?'go':'',onclick(){if(abort)return;S.cur=i;$('side').className='';render()}}),
  el('button','✕',{onclick(){if(abort||!confirm('تمسح المحادثة؟'))return;S.chats.splice(i,1);if(!S.chats.length)newChat();S.cur=0;save();render()}}));return row}));
 $('prov').replaceChildren(...S.providers.map((p,i)=>el('option',p.name+' · '+p.model,{value:i})));$('prov').value=S.prov;
 $('log').scrollTop=1e9}

/* MCP: Streamable HTTP */
async function rpc(s,method,params,notify){
 const h={'Content-Type':'application/json',Accept:'application/json, text/event-stream'};
 if(s.token)h.Authorization='Bearer '+s.token;if(s.sid)h['Mcp-Session-Id']=s.sid;
 const id=notify?undefined:Date.now();
 const r=await fetch(s.url,{method:'POST',headers:h,signal:abort?.signal,body:JSON.stringify({jsonrpc:'2.0',id,method,params})});
 if(!r.ok)throw Error(s.name+' HTTP '+r.status);
 s.sid=r.headers.get('Mcp-Session-Id')||s.sid;if(notify)return;
 let j;
 if(r.headers.get('content-type')?.includes('event-stream')){await sse(r,d=>{if(d.id===id){j=d;return true}})}else j=await r.json();
 if(!j||j.error)throw Error(j?.error?.message||'MCP: no response');return j.result}
async function tools(){
 const list=[],add=(name,description,schema,run)=>list.push({name:(list.length+'_'+name).replace(/[^\w-]/g,'_').slice(0,64),description,schema:schema||{type:'object',properties:{}},run});
 for(const p of S.plugins)try{add(p.name,p.description,JSON.parse(p.parameters||'null'),a=>new (Object.getPrototypeOf(async()=>{}).constructor)('args',p.code)(a))}catch(e){alert('Plug-in '+p.name+': '+e.message)}
 for(const m of S.mcp)try{const s={...m};
  await rpc(s,'initialize',{protocolVersion:'2025-06-18',capabilities:{},clientInfo:{name:'marsam',version:'1'}});
  await rpc(s,'notifications/initialized',{},true);
  let cursor;do{const r=await rpc(s,'tools/list',cursor?{cursor}:{});r.tools.forEach(t=>add(t.name,t.description,t.inputSchema,a=>rpc(s,'tools/call',{name:t.name,arguments:a})));cursor=r.nextCursor}while(cursor)
 }catch(e){alert('MCP '+m.name+': '+e.message)}
 return list}

async function sse(r,on){const rd=r.body.getReader(),dec=new TextDecoder();let b='';
 for(;;){const{done,value}=await rd.read();b+=dec.decode(value,{stream:!done});const L=b.split('\n');b=done?'':L.pop();
  for(const l of L){if(!l.startsWith('data:'))continue;const t=l.slice(5).trim();if(!t||t=='[DONE]')continue;
   const d=JSON.parse(t);if(d.error&&!d.jsonrpc)throw Error(d.error.message);if(on(d)){rd.cancel();return}}
  if(done)return}}

const b64=d=>d.split(',')[1];
const fileText=f=>`<file name="${f.name}">\n${f.text}\n</file>`;
function toOpenAI(msgs){const out=[];for(const m of msgs){
 if(m.role=='user'){const c=(m.files||[]).map(f=>f.type.startsWith('image/')?{type:'image_url',image_url:{url:f.data}}:f.type=='application/pdf'?{type:'file',file:{filename:f.name,file_data:f.data}}:{type:'text',text:fileText(f)});
  out.push({role:'user',content:c.length?[...c,{type:'text',text:m.text||' '}]:m.text})}
 else{const a={role:'assistant',content:m.text||''};if(m.calls?.length)a.tool_calls=m.calls.map(c=>({id:c.id,type:'function',function:{name:c.name,arguments:JSON.stringify(c.args)},...(c.extra&&{extra_content:c.extra})}));out.push(a);
  (m.calls||[]).forEach(c=>out.push({role:'tool',tool_call_id:c.id,content:c.result||''}))}}
 return out}
function toAnthropic(msgs){const out=[];for(const m of msgs){
 if(m.role=='user'){const c=(m.files||[]).map(f=>f.type.startsWith('image/')?{type:'image',source:{type:'base64',media_type:f.type,data:b64(f.data)}}:f.type=='application/pdf'?{type:'document',source:{type:'base64',media_type:f.type,data:b64(f.data)}}:{type:'text',text:fileText(f)});
  if(m.text)c.push({type:'text',text:m.text});out.push({role:'user',content:c})}
 else{const c=m.raw||[...(m.text?[{type:'text',text:m.text}]:[]),...(m.calls||[]).map(x=>({type:'tool_use',id:x.id,name:x.name,input:x.args}))];
  if(c.length)out.push({role:'assistant',content:c});
  if(m.calls?.length)out.push({role:'user',content:m.calls.map(x=>({type:'tool_result',tool_use_id:x.id,content:x.result||''}))})}}
 return out}

async function ask(p,msgs,T,m,draw){
 const ant=p.type=='anthropic',base=p.url.replace(/\/+$/,'');
 const headers={'Content-Type':'application/json',...(ant?{'x-api-key':p.key,'anthropic-version':'2023-06-01','anthropic-dangerous-direct-browser-access':'true'}:{Authorization:'Bearer '+p.key}),...JSON.parse(p.headers||'{}')};
 const body={model:p.model,stream:true,messages:(ant?toAnthropic:toOpenAI)(msgs)};
 if(ant)body.max_tokens=8192;
 if(p.system){if(ant)body.system=p.system;else body.messages.unshift({role:'system',content:p.system})}
 if(T.length)body.tools=T.map(t=>ant?{name:t.name,description:t.description||'',input_schema:t.schema}:{type:'function',function:{name:t.name,description:t.description||'',parameters:t.schema}});
 const r=await fetch(base+(ant?'/messages':'/chat/completions'),{method:'POST',headers,body:JSON.stringify(body),signal:abort.signal});
 if(!r.ok)throw Error(r.status+' '+(await r.text()).slice(0,400));
 const blocks=[],calls=[];
 await sse(r,d=>{
  if(ant){const i=d.index;
   if(d.type=='content_block_start')blocks[i]={...d.content_block};
   if(d.type=='content_block_delta'){const x=d.delta,k=blocks[i];
    if(x.text){k.text+=x.text;m.text+=x.text}
    if(x.partial_json)k.json=(k.json||'')+x.partial_json;
    if(x.thinking)k.thinking+=x.thinking;
    if(x.signature)k.signature=x.signature}}
  else{const x=d.choices?.[0]?.delta;if(!x)return;m.text+=x.content||'';
   for(const t of x.tool_calls||[]){const c=calls[t.index??calls.length]??={id:'',name:'',json:''};
    if(t.id)c.id=t.id;if(t.function?.name)c.name=t.function.name;c.json+=t.function?.arguments||'';if(t.extra_content)c.extra=t.extra_content}}
  draw()});
 if(ant){for(const k of blocks)if(k.type=='tool_use'){k.input=JSON.parse(k.json||'{}');delete k.json;calls.push({id:k.id,name:k.name,args:k.input})}m.raw=blocks.filter(Boolean)}
 m.calls=calls.filter(Boolean).map((c,i)=>({id:c.id||'call'+Date.now()+i,name:c.name,args:c.args||JSON.parse(c.json||'{}'),extra:c.extra}))}

async function send(){
 if(abort){abort.abort();return}
 const p=S.providers[S.prov],text=$('text').value.trim();
 if(!p)return settings();if(!text&&!files.length)return;
 const c=chat();if(!c.msgs.length)c.title=(text||files[0].name).slice(0,30);
 c.msgs.push({role:'user',text,files});files=[];chips();$('text').value='';
 abort=new AbortController();$('send').textContent='إيقاف';render();
 let m;
 try{const T=await tools();
  for(let step=0;step<10;step++){
   m={role:'assistant',text:''};c.msgs.push(m);let node=bubble(m);$('log').append(node);
   await ask(p,c.msgs.slice(0,-1),T,m,()=>{const n=bubble(m);node.replaceWith(n);node=n;$('log').scrollTop=1e9});
   if(!m.calls.length)break;
   for(const call of m.calls){const t=T.find(t=>t.name==call.name);
    try{if(!t)throw Error('unknown tool');
     call.result=confirm('تشغيل الأداة '+call.name+'؟\n'+JSON.stringify(call.args).slice(0,300))?JSON.stringify(await t.run(call.args))??'done':'User declined'}
    catch(e){call.result='Error: '+e.message}}
   render()}
 }catch(e){
  if(m&&c.msgs.at(-1)===m){m.calls=[];delete m.raw;if(!m.text)c.msgs.pop()}
  if(e.name!='AbortError')alert(e.message)}
 abort=null;$('send').textContent='إرسال';save();render()}

function chips(){$('chips').replaceChildren(...files.map((f,i)=>el('button','✕ '+f.name,{onclick(){files.splice(i,1);chips()}})))}
const read=(f,how)=>new Promise((ok,no)=>{const r=new FileReader();r.onload=()=>ok(r.result);r.onerror=no;r[how](f)});
$('file').onchange=async e=>{for(const f of e.target.files){
 if(f.size>15e6){alert(f.name+': أكبر من 15MB');continue}
 if(/^image\/(png|jpeg|gif|webp)$/.test(f.type)||f.type=='application/pdf')files.push({name:f.name,type:f.type,data:await read(f,'readAsDataURL')});
 else{const text=await read(f,'readAsText');if(text.includes('\0'))alert(f.name+': النوع ده مش مدعوم');else files.push({name:f.name,type:'text/plain',text})}}
 chips();e.target.value=''};

const F={
 providers:['مزوّدين AI',[['name','الاسم'],['type','النوع',['openai','anthropic']],['url','Base URL (مثال https://openrouter.ai/api/v1)'],['key','API Key'],['model','اسم الموديل'],['system','System prompt','area'],['headers','Headers إضافية (JSON)','area']]],
 mcp:['خوادم MCP',[['name','الاسم'],['url','رابط الخادم (Streamable HTTP)'],['token','Token (اختياري)']]],
 plugins:['Plug-ins',[['name','الاسم بالإنجليزي'],['description','بتعمل إيه'],['parameters','Parameters (JSON Schema)','area'],['code','كود JavaScript: استخدم args وارجع النتيجة بـ return','area']]]};
function settings(){const d=$('dlg');
 d.replaceChildren(el('button','إغلاق',{onclick(){d.close();render()}}));
 for(const[k,[title,fields]]of Object.entries(F)){d.append(el('h3',title));
  S[k].forEach((x,i)=>d.append(el('button',x.name,{onclick:()=>edit(k,fields,i)})));
  d.append(el('button','＋ إضافة',{className:'go',onclick:()=>edit(k,fields,S[k].length)}))}
 if(!d.open)d.showModal()}
function edit(k,fields,i){const d=$('dlg'),x={...S[k][i]},inputs={};d.replaceChildren();
 for(const[key,label,kind]of fields){const n=el(Array.isArray(kind)?'select':kind?'textarea':'input');
  if(Array.isArray(kind))n.append(...kind.map(v=>el('option',v)));
  n.value=x[key]||(Array.isArray(kind)?kind[0]:'');if(key=='key'||key=='token')n.type='password';
  inputs[key]=n;d.append(el('label',label),n)}
 d.append(el('button','حفظ',{className:'go',onclick(){for(const key in inputs)x[key]=inputs[key].value.trim();
   if(!x.name)return alert('اكتب الاسم');
   try{if(x.headers)JSON.parse(x.headers);if(x.parameters)JSON.parse(x.parameters)}catch{return alert('JSON غير صحيح')}
   S[k][i]=x;save();settings()}}),
  el('button','رجوع',{onclick:settings}),
  el('button','حذف',{onclick(){if(confirm('تأكيد الحذف؟')){S[k].splice(i,1);if(k=='providers')S.prov=0;save();settings()}}}))}

$('send').onclick=send;$('cfg').onclick=settings;$('attach').onclick=()=>$('file').click();
$('menu').onclick=()=>$('side').classList.toggle('open');
$('new').onclick=()=>{if(abort)return;newChat();$('side').className='';render()};
$('prov').onchange=e=>{S.prov=+e.target.value;save()};
const open=indexedDB.open('marsam',1);
open.onupgradeneeded=()=>open.result.createObjectStore('k');
open.onsuccess=async()=>{db=open.result;S=await store('readonly',s=>s.get('s'))||S;if(!S.chats.length)newChat();render()};
navigator.serviceWorker?.register('sw.js');
