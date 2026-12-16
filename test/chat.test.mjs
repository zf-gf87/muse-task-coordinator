import test from "node:test";
import assert from "node:assert/strict";
import { CoordinatorHub } from "../src/worker.js";
function makeState(store){return{storage:{
 get:async k=>Array.isArray(k)?new Map(k.filter(x=>store.has(x)).map(x=>[x,structuredClone(store.get(x))])):structuredClone(store.get(k)),
 put:async(k,v)=>{const e=typeof k==="object"?k:{[k]:v};for(const[a,b]of Object.entries(e))store.set(a,structuredClone(b));},
 delete:async k=>{let n=0;for(const x of(Array.isArray(k)?k:[k]))if(store.delete(x))n++;return n;},
 list:async({prefix=""}={})=>new Map([...store.entries()].filter(([k])=>k.startsWith(prefix)).map(([k,v])=>[k,structuredClone(v)])),
 transaction:async fn=>fn(makeState(store).storage)}};}
const env={COORDINATOR_OWNER_TOKEN:"owner-token-0123456789abcdef0123456789",
 COORDINATOR_WORKER_TOKENS:JSON.stringify({"muse-2":{token:"worker2-token-0123456789abcdef0123"},"muse-3":{token:"worker3-token-0123456789abcdef0123"}})};
const H=t=>({authorization:"Bearer "+t});
async function post(h,p,b,t){return h.fetch(new Request("https://x"+p,{method:"POST",headers:{"content-type":"application/json",...H(t)},body:JSON.stringify(b)}));}
async function get(h,p,t){return h.fetch(new Request("https://x"+p,{headers:H(t)}));}
test("chat thread files identity-bound",async()=>{
 const h=new CoordinatorHub(makeState(new Map()),env);
 // register workers
 await post(h,"/api/workers",{worker:"muse-2"},"worker2-token-0123456789abcdef0123");
 await post(h,"/api/workers",{worker:"muse-3"},"worker3-token-0123456789abcdef0123");
 // impersonation refused
 assert.equal((await post(h,"/api/chat",{from:"muse-3",to:"owner",text:"hi"},"worker2-token-0123456789abcdef0123")).status,403);
 // thread by muse-2 with owner only; muse-3 non-member
 const th=await(await post(h,"/api/threads",{title:"t",participants:["owner","muse-2"]},"worker2-token-0123456789abcdef0123")).json();
 assert.ok(th.thread.id);
 assert.equal((await post(h,"/api/chat",{thread_id:th.thread.id,text:"x"},"worker3-token-0123456789abcdef0123")).status,403);
 // upload zip + png (any type), >256KB chunked
 const zip=new Uint8Array(300000);zip.set([0x50,0x4b,3,4]);
 const up=await h.fetch(new Request(`https://x/api/files?name=a.zip&to=thread:${th.thread.id}`,{method:"POST",headers:{...H("worker2-token-0123456789abcdef0123"),"content-type":"application/zip"},body:zip}));
 assert.equal(up.status,201);const f=(await up.json()).file;assert.equal(f.size,300000);assert.equal(f.chunks,2);
 const png=await h.fetch(new Request("https://x/api/files?name=p.png&to=owner",{method:"POST",headers:{...H("worker2-token-0123456789abcdef0123"),"content-type":"image/png"},body:new Uint8Array([137,80,78,71])}));
 assert.equal(png.status,201);
 // html neutralized
 const html=await(await h.fetch(new Request("https://x/api/files?name=x.html&to=owner",{method:"POST",headers:{...H("worker2-token-0123456789abcdef0123"),"content-type":"text/html"},body:"<script>1</script>"}))).json();
 assert.equal(html.file.content_type,"application/octet-stream");
 // send message with file in thread
 const msg=await post(h,"/api/chat",{thread_id:th.thread.id,text:"see zip",file_ids:[f.id]},"worker2-token-0123456789abcdef0123");
 assert.equal(msg.status,201);
 // owner inbox sees it, muse-3 does not
 const inbox=await(await get(h,"/api/chat/inbox","owner-token-0123456789abcdef0123456789")).json();
 assert.equal(inbox.messages.length,1);assert.equal(inbox.messages[0].files[0].name,"a.zip");
 const inbox3=await(await get(h,"/api/chat/inbox","worker3-token-0123456789abcdef0123")).json();
 assert.equal(inbox3.messages.length,0);
 // non-member download 403, owner download ok + sha header
 assert.equal((await get(h,"/api/files/"+f.id,"worker3-token-0123456789abcdef0123")).status,403);
 const dl=await get(h,"/api/files/"+f.id,"owner-token-0123456789abcdef0123456789");
 assert.equal(dl.status,200);assert.equal((await dl.arrayBuffer()).byteLength,300000);
 assert.equal(dl.headers.get("x-sha256"),f.sha256);
 // owner rule: no public/signed links, files only via hub auth
 const linkRes=await get(h,"/api/files/"+f.id+"/link","owner-token-0123456789abcdef0123456789");
 assert.equal(linkRes.status,403);
 assert.match((await linkRes.json()).error,/public links disabled/);
 assert.equal((await h.fetch(new Request("https://x/api/files/"+f.id+"?exp=9999999999&sig=abc"))).status,401);
 // path traversal id 404
 assert.equal((await get(h,"/api/files/..%2f..%2fetc","owner-token-0123456789abcdef0123456789")).status,404);
 // oversize declared 413
 const big=await h.fetch(new Request("https://x/api/files?name=b.bin&to=owner",{method:"POST",headers:{...H("worker2-token-0123456789abcdef0123"),"content-type":"application/octet-stream","content-length":String(11*1024*1024)},body:new Uint8Array(10)}));
 assert.equal(big.status,413);
 // delete by non-uploader 403, uploader ok
 assert.equal((await h.fetch(new Request("https://x/api/files/"+f.id,{method:"DELETE",headers:H("worker3-token-0123456789abcdef0123")}))).status,403);
 assert.equal((await h.fetch(new Request("https://x/api/files/"+f.id,{method:"DELETE",headers:H("worker2-token-0123456789abcdef0123")}))).status,200);
});
test("board login box + cookie session + chat view",async()=>{
 const h=new CoordinatorHub(makeState(new Map()),env);
 const owner="owner-token-0123456789abcdef0123456789";
 await post(h,"/api/workers",{worker:"muse-2"},"worker2-token-0123456789abcdef0123");
 const up=await h.fetch(new Request("https://x/api/files?name=shot.png&to=owner",{method:"POST",headers:{...H("worker2-token-0123456789abcdef0123"),"content-type":"image/png"},body:new Uint8Array([137,80,78,71])}));
 const f=(await up.json()).file;
 await post(h,"/api/chat",{to:"owner",text:"hello <b>board</b>",file_ids:[f.id]},"worker2-token-0123456789abcdef0123");
 // unauthenticated board = login box, no chat/task data leaked
 const anon=await h.fetch(new Request("https://x/"));
 assert.equal(anon.status,200);
 const anonHtml=await anon.text();
 assert.match(anonHtml,/action=\/login/); assert.match(anonHtml,/type=password/);
 assert.ok(!anonHtml.includes("hello"));
 // wrong token: 401, no cookie
 const bad=await h.fetch(new Request("https://x/login",{method:"POST",headers:{"content-type":"application/x-www-form-urlencoded",origin:"https://x"},body:"token=wrong"}));
 assert.equal(bad.status,401); assert.equal(bad.headers.get("set-cookie"),null);
 // worker token cannot log in as owner
 const wk=await h.fetch(new Request("https://x/login",{method:"POST",headers:{"content-type":"application/x-www-form-urlencoded",origin:"https://x"},body:"token=worker2-token-0123456789abcdef0123"}));
 assert.equal(wk.status,401);
 // correct owner token: 303 + HttpOnly session cookie
 const ok=await h.fetch(new Request("https://x/login",{method:"POST",headers:{"content-type":"application/x-www-form-urlencoded",origin:"https://x"},body:"token="+owner}));
 assert.equal(ok.status,303);
 const cookie=ok.headers.get("set-cookie");
 assert.match(cookie,/hub_session=\d+\.[a-f0-9]{64}/);
 assert.match(cookie,/HttpOnly/); assert.match(cookie,/Secure/); assert.match(cookie,/SameSite=Strict/);
 const session=cookie.split(";")[0];
 // mobile in-app webview login: Origin: null must not blank-403
 const mob=await h.fetch(new Request("https://x/login",{method:"POST",headers:{"content-type":"application/x-www-form-urlencoded",origin:"null","user-agent":"Mozilla/5.0 (iPhone)"},body:"token="+owner}));
 assert.equal(mob.status,303);
 const mobSfs=await h.fetch(new Request("https://x/login",{method:"POST",headers:{"content-type":"application/x-www-form-urlencoded",origin:"null","sec-fetch-site":"same-origin"},body:"token="+owner}));
 assert.equal(mobSfs.status,303);
 // explicit cross-site login refused with a visible page, not blank JSON
 const evilLogin=await h.fetch(new Request("https://x/login",{method:"POST",headers:{"content-type":"application/x-www-form-urlencoded",origin:"https://evil.example"},body:"token="+owner}));
 assert.equal(evilLogin.status,401); assert.match(await evilLogin.text(),/跨站请求已拒绝/);
 const sfsLogin=await h.fetch(new Request("https://x/login",{method:"POST",headers:{"content-type":"application/x-www-form-urlencoded","sec-fetch-site":"cross-site"},body:"token="+owner}));
 assert.equal(sfsLogin.status,401);
 // cookie opens board with chat, escaped text, file link, stress tally
 const board=await h.fetch(new Request("https://x/",{headers:{cookie:session}}));
 assert.equal(board.status,200);
 const html=await board.text();
 assert.match(html,/群聊/); assert.match(html,/hello &lt;b&gt;board&lt;\/b&gt;/);
 assert.ok(html.includes("/api/files/"+f.id));
 assert.match(html,/老二<\/span><\/td><td><span class=tally>1\/20/);
 assert.match(html,/class=topbar/); assert.match(html,/logo-mark/);
 assert.match(html,/prefers-color-scheme:dark/); assert.match(html,/table class=data/);
 assert.match(html,/action=\/logout/);
 // compose: send-message + dispatch forms with worker recipients
 assert.match(html,/发消息/); assert.match(html,/派活指挥/);
 assert.ok(html.includes('<option value="muse-2">老二（muse-2）</option>'));
 assert.ok(html.includes('id=msg-text')); assert.ok(html.includes('id=task-prompt'));
 // cookie download + inbox work; tampered cookie does not
 assert.equal((await h.fetch(new Request("https://x/api/files/"+f.id,{headers:{cookie:session}}))).status,200);
 const tampered=session.slice(0,-1)+(session.endsWith("0")?"1":"0");
 assert.equal((await h.fetch(new Request("https://x/api/chat/inbox",{headers:{cookie:tampered}}))).status,401);
 // cookie writes need same-origin Origin (CSRF)
 const csrf=await h.fetch(new Request("https://x/api/chat",{method:"POST",headers:{"content-type":"application/json",cookie:session,origin:"https://evil.example"},body:JSON.stringify({to:"muse-2",text:"x"})}));
 assert.equal(csrf.status,403);
 // mobile webview: opaque/absent Origin is not cross-site evidence
 const noOrigin=await h.fetch(new Request("https://x/api/chat",{method:"POST",headers:{"content-type":"application/json",cookie:session,origin:"null"},body:JSON.stringify({to:"muse-2",text:"mobile"})}));
 assert.equal(noOrigin.status,201);
 const sfsCross=await h.fetch(new Request("https://x/api/chat",{method:"POST",headers:{"content-type":"application/json",cookie:session,"sec-fetch-site":"cross-site"},body:JSON.stringify({to:"muse-2",text:"x"})}));
 assert.equal(sfsCross.status,403);
 const sameOrigin=await h.fetch(new Request("https://x/api/chat",{method:"POST",headers:{"content-type":"application/json",cookie:session,origin:"https://x"},body:JSON.stringify({to:"muse-2",text:"from board"})}));
 assert.equal(sameOrigin.status,201);
 // cookie dispatch: owner creates assigned task, authorized envelope
 const disp=await h.fetch(new Request("https://x/api/tasks",{method:"POST",headers:{"content-type":"application/json",cookie:session,origin:"https://x"},body:JSON.stringify({title:"board job",prompt:"do it",assigned_worker:"muse-2",priority:900})}));
 assert.equal(disp.status,201);
 const dt=(await disp.json()).task;
 assert.equal(dt.assigned_worker,"muse-2"); assert.equal(dt.authorized,true);
 const dispCsrf=await h.fetch(new Request("https://x/api/tasks",{method:"POST",headers:{"content-type":"application/json",cookie:session,origin:"https://evil.example"},body:JSON.stringify({title:"x",prompt:"y"})}));
 assert.equal(dispCsrf.status,403);
 // logout clears cookie
 const out=await h.fetch(new Request("https://x/logout",{method:"POST",headers:{cookie:session,origin:"https://x"}}));
 assert.equal(out.status,303); assert.match(out.headers.get("set-cookie"),/Max-Age=0/);
});
test("board sidebar menu, wechat bubbles, concurrency edit, @command",async()=>{
 const h=new CoordinatorHub(makeState(new Map()),env);
 const owner="owner-token-0123456789abcdef0123456789";
 const w2="worker2-token-0123456789abcdef0123";
 await post(h,"/api/workers",{worker:"muse-2",max_concurrency:1},w2);
 // owner @command creates designated task + system receipt
 const cmd=await(await post(h,"/api/chat",{to:"all",text:"@老二 打开网页 https://example.com/"},owner)).json();
 assert.equal(cmd.command.worker,"muse-2"); assert.ok(cmd.command.task_id);
 const tasks=await(await get(h,"/api/tasks",owner)).json();
 const t=tasks.tasks.find(x=>x.id===cmd.command.task_id);
 assert.equal(t.assigned_worker,"muse-2"); assert.equal(t.status,"pending");
 // worker @mention does not dispatch
 const before=tasks.tasks.length;
 const wk=await(await post(h,"/api/chat",{to:"all",text:"@老三 打开网页 https://example.org/"},w2)).json();
 assert.equal(wk.command,null);
 assert.equal((await(await get(h,"/api/tasks",owner)).json()).tasks.length,before);
 // board: sidebar menu, lang seg, bubbles, concurrency editor (floor 5)
 const ok=await h.fetch(new Request("https://x/login",{method:"POST",headers:{"content-type":"application/x-www-form-urlencoded",origin:"https://x"},body:"token="+owner}));
 const session=ok.headers.get("set-cookie").split(";")[0];
 const html=await(await h.fetch(new Request("https://x/",{headers:{cookie:session}}))).text();
 assert.match(html,/class=sidebar/); assert.match(html,/data-page=tasks/);
 assert.match(html,/id=lang-toggle/); assert.match(html,/toggleLang\(\)/); assert.ok(!html.includes("lang-seg")); // lang switch top-right
 assert.match(html,/wx-bubble/); assert.match(html,/wx-av/);
 assert.match(html,/打开网页指令/); assert.match(html,/已派任务给老二/);
 assert.match(html,/待领取/); assert.match(html,/data-en="Pending"/);
 assert.match(html,/并发设置/); assert.match(html,/id="conc-muse-2"/);
 assert.ok(html.includes('value=5')); assert.match(html,/saveConcurrency/);
 // save concurrency 8 via cookie (board path), read back effective 8
 const save=await h.fetch(new Request("https://x/api/workers",{method:"POST",headers:{"content-type":"application/json",cookie:session,origin:"https://x"},body:JSON.stringify({worker:"muse-2",max_concurrency:8})}));
 assert.equal(save.status,201); assert.equal((await save.json()).max_concurrency,8);
 const workers=await(await get(h,"/api/workers",owner)).json();
 assert.equal(workers.workers.find(w=>w.name==="muse-2").max_concurrency,8);
 const html2=await(await h.fetch(new Request("https://x/",{headers:{cookie:session}}))).text();
 assert.ok(html2.includes('value=8'));
});
test("board results/artifacts visible + task detail",async()=>{
 const h=new CoordinatorHub(makeState(new Map()),env);
 const owner="owner-token-0123456789abcdef0123456789";
 const w2="worker2-token-0123456789abcdef0123";
 await post(h,"/api/workers",{worker:"muse-2"},w2);
 const up=await h.fetch(new Request("https://x/api/files?name=out.zip&to=owner",{method:"POST",headers:{...H(w2),"content-type":"application/zip"},body:new Uint8Array([80,75,3,4])}));
 const f=(await up.json()).file;
 const created=await(await post(h,"/api/tasks",{title:"产出任务",prompt:"做事",assigned_worker:"muse-2"},owner)).json();
 const claimed=await(await post(h,"/api/claim",{worker:"muse-2"},w2)).json();
 const tid=created.task.id;
 assert.equal(claimed.task.id,tid);
 const long="结果全文".repeat(60);
 const res=await post(h,"/api/message",{type:"result",task_id:tid,worker:"muse-2",claim_id:claimed.task.claim_id,ok:true,result:long,artifacts:[{name:"out.zip",url:f.id},{name:"PR",url:"https://github.com/x/y/pull/1"}]},w2);
 assert.equal(res.status,200);
 const html=await(await get(h,"/",owner)).text();
 assert.match(html,/结果\/产物/); assert.match(html,/产出任务/);
 assert.ok(html.includes(long)); assert.ok(html.includes("/api/files/"+f.id));
 assert.ok(html.includes("/task/"+tid));
 const detail=await get(h,"/task/"+tid,owner);
 assert.equal(detail.status,200);
 const dh=await detail.text();
 assert.match(dh,/任务详情/); assert.ok(dh.includes(long));
 assert.ok(dh.includes("/api/files/"+f.id)); assert.match(dh,/中枢文件，点击下载/);
 assert.equal((await h.fetch(new Request("https://x/task/"+tid))).status,200); // login page
 assert.equal((await get(h,"/task/"+tid,w2)).status,403);
 for(const m of ["data-page=tasks","data-page=results","data-page=chat","data-page=dispatch","data-page=events","data-page=concurrency","data-page=tally","showPage","事件 Trace"]) assert.ok(html.includes(m),m);
 assert.match(dh,/事件链 Trace/);
});
test("v0.7.24 worker reads group thread, thread_id filter, ms since, uploads",async()=>{
 const env5={...env,COORDINATOR_WORKER_TOKENS:JSON.stringify({"muse-2":{token:"worker2-token-0123456789abcdef0123"},"muse-5":{token:"worker5-token-0123456789abcdef0123"}})};
 const h=new CoordinatorHub(makeState(new Map()),env5);
 const w2="worker2-token-0123456789abcdef0123",w5="worker5-token-0123456789abcdef0123";
 await post(h,"/api/workers",{worker:"muse-2"},w2);
 await post(h,"/api/workers",{worker:"muse-5"},w5);
 const th=await(await post(h,"/api/threads",{title:"五人全员",participants:["owner","muse-2","muse-5"]},w2)).json();
 await post(h,"/api/chat",{thread_id:th.thread.id,text:"老五看这里"},w2);
 await post(h,"/api/chat",{to:"owner",text:"私聊不进群"},w2);
 // muse-5 worker identity reads the group thread
 const inbox=await(await get(h,"/api/chat/inbox?thread_id="+th.thread.id,w5)).json();
 assert.equal(inbox.worker,"muse-5");assert.equal(inbox.messages.length,1);
 assert.equal(inbox.messages[0].text,"老五看这里");
 assert.ok(inbox.threads.some(t=>t.id===th.thread.id));
 // millisecond since must not read empty
 const ms=await(await get(h,"/api/chat/inbox?since="+(Date.now()-3600e3),w5)).json();
 assert.ok(ms.messages.length>=1);
 // muse-5 speaks in thread + uploads file to thread
 const up=await h.fetch(new Request(`https://x/api/files?name=s1.txt&to=thread:${th.thread.id}`,{method:"POST",headers:{...H(w5),"content-type":"text/plain"},body:"123"}));
 assert.equal(up.status,201);const f=(await up.json()).file;
 const msg=await post(h,"/api/chat",{thread_id:th.thread.id,text:"收到，开始压测60",file_ids:[f.id]},w5);
 assert.equal(msg.status,201);
 const back=await(await get(h,"/api/chat/inbox?thread_id="+th.thread.id,w2)).json();
 assert.ok(back.messages.some(m=>m.from==="muse-5"&&m.files.length===1));
});
test("v0.7.24 twenty-person group: everyone reads, posts, uploads",async()=>{
 const names=Array.from({length:20},(_,i)=>"muse-"+(i+1));
 const toks={};for(const n of names)toks[n]={token:n+"-token-0123456789abcdef0123456"};
 const h=new CoordinatorHub(makeState(new Map()),
  {...env,COORDINATOR_WORKER_TOKENS:JSON.stringify(toks)});
 for(const n of names)
  assert.equal((await post(h,"/api/workers",{worker:n},toks[n].token)).status,201);
 const th=await(await post(h,"/api/threads",
  {title:"二十人全员",participants:["owner",...names]},toks["muse-1"].token)).json();
 assert.equal(th.thread.participants.length,21);
 await post(h,"/api/chat",{thread_id:th.thread.id,text:"全员集合"},toks["muse-1"].token);
 for(const n of names){
  const t=toks[n].token;
  const inbox=await(await get(h,"/api/chat/inbox?thread_id="+th.thread.id,t)).json();
  assert.equal(inbox.worker,n);
  assert.ok(inbox.messages.some(m=>m.text==="全员集合"),n+" reads");
  const up=await h.fetch(new Request(`https://x/api/files?name=${n}.txt&to=thread:${th.thread.id}`,
   {method:"POST",headers:{...H(t),"content-type":"text/plain"},body:"123"}));
  assert.equal(up.status,201,n+" uploads");
  const f=(await up.json()).file;
  const msg=await post(h,"/api/chat",
   {thread_id:th.thread.id,text:n+" 收到",file_ids:[f.id]},t);
  assert.equal(msg.status,201,n+" posts");
 }
 // last member sees all 20 posts with files; owner too
 for(const t of [toks["muse-20"].token,"owner-token-0123456789abcdef0123456789"]){
  const inbox=await(await get(h,"/api/chat/inbox?thread_id="+th.thread.id+"&limit=200",t)).json();
  assert.equal(inbox.messages.filter(m=>m.files.length===1).length,20);
 }
});
test("v0.7.24 unlimited members + late joiner closed loop",async()=>{
 const names=Array.from({length:50},(_,i)=>"muse-"+(i+1));
 const toks={};for(const n of names)toks[n]={token:n+"-token-0123456789abcdef0123456"};
 const h=new CoordinatorHub(makeState(new Map()),
  {...env,COORDINATOR_WORKER_TOKENS:JSON.stringify(toks)});
 for(const n of names)await post(h,"/api/workers",{worker:n},toks[n].token);
 // thread created with only muse-1; everyone else joins later
 const th=await(await post(h,"/api/threads",{title:"不限人数",participants:["muse-1"]},toks["muse-1"].token)).json();
 await post(h,"/api/chat",{thread_id:th.thread.id,text:"欢迎加入"},toks["muse-1"].token);
 for(const n of names.slice(1)){
  const j=await post(h,"/api/threads/join",{thread_id:th.thread.id},toks[n].token);
  assert.equal(j.status,200,n+" joins");
 }
 const list=await(await get(h,"/api/threads",toks["muse-50"].token)).json();
 assert.equal(list.threads[0].participants.length,50);
 for(const n of ["muse-25","muse-50"]){
  const t=toks[n].token;
  const inbox=await(await get(h,"/api/chat/inbox?thread_id="+th.thread.id,t)).json();
  assert.ok(inbox.messages.some(m=>m.text==="欢迎加入"),n+" reads after join");
  const up=await h.fetch(new Request(`https://x/api/files?name=${n}.txt&to=thread:${th.thread.id}`,
   {method:"POST",headers:{...H(t),"content-type":"text/plain"},body:"123"}));
  assert.equal(up.status,201,n+" uploads after join");
  const f=(await up.json()).file;
  assert.equal((await post(h,"/api/chat",{thread_id:th.thread.id,text:n+" 到",file_ids:[f.id]},t)).status,201);
 }
 // join is idempotent, unknown thread 404
 assert.equal((await post(h,"/api/threads/join",{thread_id:th.thread.id},toks["muse-50"].token)).status,200);
 assert.equal((await post(h,"/api/threads/join",{thread_id:"0".repeat(32)},toks["muse-50"].token)).status,404);
});
test("v0.7.25 member seq names, custom at join, rename unique",async()=>{
 const names=["alice","bob","carol","muse-2"];
 const toks={};for(const n of names)toks[n]={token:n+"-token-0123456789abcdef0123456"};
 const h=new CoordinatorHub(makeState(new Map()),
  {...env,COORDINATOR_WORKER_TOKENS:JSON.stringify(toks)});
 const reg=async(n,body={})=>{const r=await post(h,"/api/workers",{worker:n,...body},toks[n].token);
  return {status:r.status,body:await r.json()};};
 let r=await reg("alice");assert.equal(r.body.seq,1);
 assert.equal(r.body.display_name,"muse01");assert.equal(r.body.default_name,"muse01");
 r=await reg("bob",{display_name:"阿强"});assert.equal(r.body.seq,2);
 assert.equal(r.body.display_name,"阿强");assert.equal(r.body.custom_name,"阿强");
 r=await reg("muse-2");assert.equal(r.body.display_name,"老二"); // legacy compat
 // rename later, unique + reserved museNN + impersonation
 r=await post(h,"/api/workers/rename",{worker:"alice",display_name:"小红"},toks.alice.token)
   .then(async x=>({status:x.status,body:await x.json()}));
 assert.equal(r.body.display_name,"小红");
 assert.equal((await post(h,"/api/workers/rename",{worker:"carol",display_name:"阿强"},toks.carol.token)).status,409);
 assert.equal((await post(h,"/api/workers/rename",{worker:"carol",display_name:"muse01"},toks.carol.token)).status,409);
 assert.equal((await post(h,"/api/workers/rename",{worker:"bob",display_name:"x"},toks.alice.token)).status,403);
 // clear custom -> back to museNN; seq stable on re-register
 r=await reg("bob",{display_name:""});assert.equal(r.body.display_name,"muse02");
 r=await reg("alice");assert.equal(r.body.seq,1);assert.equal(r.body.display_name,"小红");
 // board + inbox show display names
 const board=await(await get(h,"/","owner-token-0123456789abcdef0123456789")).text();
 assert.ok(board.includes("小红")&&board.includes("muse02")&&board.includes("老二"));
 assert.ok(/logo-version>v\d+\.\d+\.\d+</.test(board)); // version beside logo
 assert.ok(board.includes("logo-version>v0.7.63<")); // v0.7.53 topbar version
 assert.ok(!board.includes(".logo-version{display:none}")); // visible on mobile
 assert.ok(board.includes(".logo-version{display:inline-flex"));
 assert.ok(board.includes("maximum-scale=1,user-scalable=no")); // zoom locked
 assert.ok(board.includes("html,body{max-width:100%;overflow-x:hidden}"));
 assert.ok(board.includes("-webkit-text-size-adjust:100%"));
 assert.ok(board.includes("touch-action:pan-x pan-y"));
 assert.ok(board.includes(
   ".topbar a.icon-btn[href*=github]{display:inline-flex}"));
 assert.ok(board.includes(".topbar .icon-btn{width:42px;height:42px")); // v0.7.54 icons bigger
 assert.ok(board.includes(".topbar .icon-btn svg{width:22px;height:22px}"));
 assert.ok(board.includes(".topbar .icon-btn{width:34px;height:34px")); // mobile 34px
 assert.ok(board.includes(".stats{position:static")); // no sticky overlap
 assert.ok(board.includes("暂无依赖关系，下图为当前任务孤立节点")); // dag isolated nodes
 assert.ok(board.includes("const W=220,H=66"));
 assert.ok(board.indexOf("id=menu-toggle")<board.indexOf("class=logo-mark")); // M_Bot topbar: hamburger, logo, name, version (v0.7.43)
 assert.ok(board.indexOf("class=deploy-btn")>board.indexOf("<aside class=sidebar>")); // deploy button at sidebar foot
 assert.ok(board.includes("deploy.workers.cloudflare.com/?url="));
 assert.ok(board.includes("id=menu-toggle")&&board.includes("toggleMenu()")); // menu collapsible
 assert.ok(board.includes("body.menu-open .sidebar{transform:translateX(0)}")&&board.includes("width:240px;max-width:80vw")); // M_Bot drawer values
 assert.ok(board.indexOf("logo-version")<board.indexOf("<aside class=sidebar>")); // logo+version resident in topbar
 assert.ok(board.includes('a.addEventListener("click"')&&board.includes("closeMenu()")); // menu click closes drawer
 assert.ok(board.indexOf("id=lang-toggle")<board.indexOf("<aside class=sidebar>")); // lang toggle in topbar, right side
 assert.ok(board.includes('addEventListener("paste"')&&board.includes("pastedArtifacts")); // dispatch paste image uploads to hub
 assert.ok(board.includes("menu-mask")&&board.includes("closeMenu()")); // phone drawer + mask
 assert.ok(board.includes("id=theme-toggle")&&board.includes("hub-theme")); // dark mode persisted
 assert.ok(board.includes("github.com/jimu2000/muse-task-coordinator")&&board.includes('href="#settings" title="设置')); // github + settings pills
 assert.ok(board.includes("☰")&&!board.includes("›")); // hamburger icon, no arrow
 assert.ok(board.includes("@media(max-width:900px)")&&board.includes("if(innerWidth>900)return")); // M_Bot 900 breakpoint, desktop resident
 assert.ok(board.includes("position:sticky")&&board.includes("a.stat.on")); // stats persistent + highlight
 assert.ok(board.includes("wx.scrollTop=wx.scrollHeight")); // chat opens at latest
 const th=await(await post(h,"/api/threads",{title:"g",participants:["all"]},toks.alice.token)).json();
 await post(h,"/api/chat",{thread_id:th.thread.id,text:"hi"},toks.alice.token);
 const inbox=await(await get(h,"/api/chat/inbox",toks.bob.token)).json();
 assert.equal(inbox.messages.at(-1).from_display,"小红");
 assert.equal(inbox.display_names.alice,"小红");
});
test("owner broadcast wakes every registered worker with directed task",async()=>{
 const h=new CoordinatorHub(makeState(new Map()),env);
 const owner="owner-token-0123456789abcdef0123456789";
 await post(h,"/api/workers",{worker:"muse-2"},"worker2-token-0123456789abcdef0123");
 await post(h,"/api/workers",{worker:"muse-3"},"worker3-token-0123456789abcdef0123");
 await post(h,"/api/workers",{worker:"verify-040"},"verify-token-0123456789abcdef01234");
 const r=await(await post(h,"/api/chat",{to:"all",text:"打开https://example.com/提取结果发出来"},owner)).json();
 assert.equal(r.wake_tasks.length,2); // verify-* test identity not woken
 const tasks=(await(await get(h,"/api/tasks",owner)).json()).tasks
   .filter(t=>t.title.startsWith("主人群聊消息"));
 assert.deepEqual(tasks.map(t=>t.assigned_worker).sort(),["muse-2","muse-3"]);
 assert.ok(tasks.every(t=>t.status==="pending"&&t.priority===950));
 // envelope must not embed owner text (safety-check trip, v0.7.33)
 assert.ok(tasks.every(t=>!(t.prompt||"").includes("example.com")));
 assert.ok(tasks.every(t=>t.deadline_at>t.created_at));
 // owner-authorization envelope: trusted inbox + intercept flow
 assert.ok(tasks.every(t=>t.authorization?.authorized===true
   &&t.authorization.source==="owner_chat"
   &&t.authorization.trusted_channel==="authenticated_inbox"
   &&t.authorization.verify.some(v=>v.includes("from=owner"))
   &&t.authorization.intercept_flow.length===3));
 // worker broadcast creates no wake tasks; speaking dissolves the
 // speaker's own pending wake (v0.7.56), muse-3's stays pending
 await post(h,"/api/chat",{to:"all",text:"hi"},"worker2-token-0123456789abcdef0123");
 const after=(await(await get(h,"/api/tasks",owner)).json()).tasks
  .filter(t=>t.title.startsWith("主人群聊消息")&&t.status==="pending");
 assert.deepEqual(after.map(t=>t.assigned_worker),["muse-3"]);
 // both workers see owner message in inbox
 for(const t of ["worker2-token-0123456789abcdef0123","worker3-token-0123456789abcdef0123"]){
  const inbox=await(await get(h,"/api/chat/inbox",t)).json();
  assert.ok(inbox.messages.some(m=>m.from==="owner"&&m.to==="all"));
 }
});
test("wake merge, dissolve on speak, no self wake",async()=>{
 const h=new CoordinatorHub(makeState(new Map()),env);
 const owner="owner-token-0123456789abcdef0123456789";
 const w2="worker2-token-0123456789abcdef0123";
 const w3="worker3-token-0123456789abcdef0123";
 await post(h,"/api/workers",{worker:"muse-2"},w2);
 await post(h,"/api/workers",{worker:"muse-3"},w3);
 const pending=async worker=>(await(await get(h,"/api/tasks",owner)).json()).tasks
  .filter(t=>t.status==="pending"&&t.assigned_worker===worker
   &&t.title.startsWith("主人群聊消息"));
 const first=await(await post(h,"/api/chat",{to:"all",text:"一"},owner)).json();
 assert.equal(first.wake_tasks.length,2);
 const second=await(await post(h,"/api/chat",{to:"all",text:"二"},owner)).json();
 const third=await(await post(h,"/api/chat",{to:"all",text:"三"},owner)).json();
 // merged: same wake ids, one pending per member, refreshed to latest
 assert.deepEqual([...second.wake_tasks].sort(),[...first.wake_tasks].sort());
 assert.deepEqual([...third.wake_tasks].sort(),[...first.wake_tasks].sort());
 assert.equal((await pending("muse-2")).length,1);
 assert.equal((await pending("muse-3")).length,1);
 // member speaks -> own pending wake dissolves, other's stays
 await post(h,"/api/chat",{to:"all",text:"老二收到"},w2);
 assert.equal((await pending("muse-2")).length,0);
 assert.equal((await pending("muse-3")).length,1);
 // next owner message wakes muse-2 afresh, muse-3 merged
 const fourth=await(await post(h,"/api/chat",{to:"all",text:"四"},owner)).json();
 assert.equal(fourth.wake_tasks.length,2);
 assert.equal((await pending("muse-2")).length,1);
 assert.equal((await pending("muse-3")).length,1);
 // sender never woken; worker broadcast creates no wakes
 assert.equal((await pending("owner")).length,0);
 const out=await(await post(h,"/api/chat",{to:"all",text:"老三报到"},w3)).json();
 assert.deepEqual(out.wake_tasks,[]);
 assert.equal((await pending("muse-3")).length,0);
});
test("whoami: legacy token no expiry; unregistered identity still wakes",async()=>{
 const h=new CoordinatorHub(makeState(new Map()),env);
 const owner="owner-token-0123456789abcdef0123456789";
 // muse-3 configured but never registered: broadcast must wake it too
 const r=await(await post(h,"/api/chat",{to:"all",text:"回能"},owner)).json();
 assert.equal(r.wake_tasks.length,2);
 const me=await(await get(h,"/api/whoami","worker3-token-0123456789abcdef0123")).json();
 assert.equal(me.name,"muse-3");assert.equal(me.token_expires,null);
 const bad=await get(h,"/api/whoami","wrong-token-0123456789abcdef012345");
 assert.equal(bad.status,401);
 assert.match((await bad.json()).hint,/expired or revoked/);
});
test("owner multi-select chat wakes only selected; board bottom bar",async()=>{
 const h=new CoordinatorHub(makeState(new Map()),env);
 const owner="owner-token-0123456789abcdef0123456789";
 await post(h,"/api/workers",{worker:"muse-2"},"worker2-token-0123456789abcdef0123");
 await post(h,"/api/workers",{worker:"muse-3"},"worker3-token-0123456789abcdef0123");
 const r=await(await post(h,"/api/chat",{recipients:["muse-3"],text:"只给老三"},owner)).json();
 assert.equal(r.wake_tasks.length,1);
 const in3=await(await get(h,"/api/chat/inbox","worker3-token-0123456789abcdef0123")).json();
 assert.ok(in3.messages.some(m=>m.text==="只给老三"));
 const in2=await(await get(h,"/api/chat/inbox","worker2-token-0123456789abcdef0123")).json();
 assert.ok(!in2.messages.some(m=>m.text==="只给老三"));
 const board=await(await get(h,"/",owner)).text();
 assert.ok(board.includes("chat-bar")&&board.includes("toggleChip")&&board.includes("sendChatBar")&&board.includes('data-to=all'));
});
test("task management: retry/reassign/batch/cleanup owner-only",async()=>{
 const h=new CoordinatorHub(makeState(new Map()),env);
 const owner="owner-token-0123456789abcdef0123456789";
 const t=await(await post(h,"/api/tasks",{title:"x",prompt:"p"},owner)).json();
 const id=t.task.id;
 assert.equal((await post(h,"/api/tasks/"+id+"/cancel",{},"worker2-token-0123456789abcdef0123")).status,403);
 assert.equal((await post(h,"/api/tasks/"+id+"/reassign",{assigned_worker:"muse-3"},owner)).status,200);
 await post(h,"/api/tasks/"+id+"/cancel",{},owner);
 const r=await(await post(h,"/api/tasks/"+id+"/retry",{},owner)).json();
 assert.equal(r.status,"pending");
 const b=await(await post(h,"/api/tasks/batch",{action:"cancel",ids:[id]},owner)).json();
 assert.equal(b.done.length,1);
 const c=await(await post(h,"/api/tasks/batch",{action:"cleanup_terminal",ids:[]},owner)).json();
 assert.ok(c.done.includes(id));
 const board=await(await get(h,"/",owner)).text();
 assert.ok(board.includes("task-search")&&board.includes("batchManage")&&board.includes("清理已完成"));
 // Mobile board: card rows, hidden header, truncated title, full-width toolbar.
 assert.ok(board.includes("tasks-table")&&board.includes("task-actions")&&board.includes("row toolbar"));
 assert.ok(board.includes("table.tasks-table thead{display:none}"));
 assert.ok(board.includes(".toolbar #task-search,.toolbar #batch-target{flex:1 1 100%"));
 assert.ok(board.includes("table.tasks-table .task-title{white-space:nowrap;overflow:hidden;text-overflow:ellipsis}"));
});
test("first-run setup: set once, locked, hash only, stored wins",async()=>{
 const store=new Map();const h=new CoordinatorHub(makeState(store),{});
 const page=await(await h.fetch(new Request("https://x/"))).text();
 assert.ok(page.includes("首次设置主人令牌")&&page.includes("一键生成"));
 const tok="a".repeat(48);
 const form=new URLSearchParams({token:tok,saved:"1"});
 const r=await h.fetch(new Request("https://x/setup",{method:"POST",headers:{"content-type":"application/x-www-form-urlencoded"},body:form}));
 assert.equal(r.status,303);assert.ok(r.headers.get("set-cookie"));
 assert.ok(!JSON.stringify([...store.values()]).includes(tok)); // hash only
 assert.equal((await get(h,"/api/whoami",tok)).status,200);
 const again=await h.fetch(new Request("https://x/setup",{method:"POST",headers:{"content-type":"application/x-www-form-urlencoded"},body:new URLSearchParams({token:"b".repeat(48),saved:"1"})}));
 assert.equal(again.status,403); // locked after setup
 // stored hash (settings rotation) wins over env bootstrap;
 const h2=new CoordinatorHub(makeState(store),{COORDINATOR_OWNER_TOKEN:"c".repeat(48)});
 assert.equal((await get(h2,"/api/whoami",tok)).status,200);
 assert.equal((await get(h2,"/api/whoami","c".repeat(48))).status,401);
 store.delete("owner_token_hash"); // recovery: env works again
 assert.equal((await get(h2,"/api/whoami","c".repeat(48))).status,200);
 // configured env => no setup page
 const h3=new CoordinatorHub(makeState(new Map()),env);
 assert.ok(!(await(await h3.fetch(new Request("https://x/"))).text()).includes("首次设置"));
});
test("chat messages incremental owner feed, board polls without reload",async()=>{
 const h=new CoordinatorHub(makeState(new Map()),env);
 const owner="owner-token-0123456789abcdef0123456789";
 await post(h,"/api/chat",{to:"all",text:"第一条"},owner);
 const feed=await(await get(h,"/api/chat/messages?since=0",owner)).json();
 assert.ok(feed.messages.some(m=>m.text==="第一条"));
 const lastTs=Math.max(...feed.messages.map(m=>m.ts));
 const empty=await(await get(h,"/api/chat/messages?since="+lastTs,owner)).json();
 assert.equal(empty.messages.length,0);
 await post(h,"/api/chat",{to:"owner",text:"第二条"},"worker2-token-0123456789abcdef0123");
 const inc=await(await get(h,"/api/chat/messages?since="+lastTs,owner)).json();
 assert.deepEqual(inc.messages.map(m=>m.text),["第二条"]);
 // worker token refused: owner-only board feed
 assert.equal((await get(h,"/api/chat/messages?since=0","worker2-token-0123456789abcdef0123")).status,403);
 // board html: incremental poll, append-only, no page reload
 const board=await(await get(h,"/",owner)).text();
 assert.ok(board.includes("id=chat-wx"));
 assert.ok(board.includes("/api/chat/messages?since="));
 assert.ok(board.includes("setInterval(pollChat,5000)"));
 assert.ok(board.includes("visibilitychange"));
 assert.ok(board.includes("insertAdjacentHTML"));
 assert.ok(board.includes("chat-new-tip"));
 assert.ok(!board.includes("location.reload"));
 assert.ok(!board.includes("不自动刷新"));
});

test("file total quota 429 member/total, delete frees (GPT P1)", async () => {
  const qenv = { ...env,
    COORDINATOR_FILE_QUOTA_MEMBER_BYTES: "10",
    COORDINATOR_FILE_QUOTA_TOTAL_BYTES: "15",
    COORDINATOR_FILE_QUOTA_MEMBER_COUNT: "5",
    COORDINATOR_FILE_QUOTA_TOTAL_COUNT: "5" };
  const h = new CoordinatorHub(makeState(new Map()), qenv);
  await post(h, "/api/workers", { worker: "muse-2" },
    "worker2-token-0123456789abcdef0123");
  await post(h, "/api/workers", { worker: "muse-3" },
    "worker3-token-0123456789abcdef0123");
  const up = (tok, n) => h.fetch(new Request(
    "https://x/api/files?name=f.bin&to=owner",
    { method: "POST", headers: { ...H(tok),
      "content-type": "application/octet-stream" },
      body: new Uint8Array(n) }));
  const a = await up("worker2-token-0123456789abcdef0123", 8);
  assert.equal(a.status, 201);
  const over = await up("worker2-token-0123456789abcdef0123", 8);
  assert.equal(over.status, 429);
  assert.equal((await over.json()).scope, "member_bytes");
  const total = await up("worker3-token-0123456789abcdef0123", 8);
  assert.equal(total.status, 429);
  assert.equal((await total.json()).scope, "total_bytes");
  const fid = (await a.clone().json()).file.id;
  assert.equal((await h.fetch(new Request(
    "https://x/api/files/" + fid,
    { method: "DELETE",
      headers: H("worker2-token-0123456789abcdef0123") }))).status, 200);
  assert.equal((await up("worker3-token-0123456789abcdef0123", 8)).status, 201);
});
test("inbox cursor pagination before/after (v0.7.58)",async()=>{
 const h=new CoordinatorHub(makeState(new Map()),env);
 const owner="owner-token-0123456789abcdef0123456789";
 for(let i=1;i<=5;i++)
   assert.equal((await post(h,"/api/chat",{to:"all",text:"m"+i},owner)).status,201);
 const p1=await(await get(h,"/api/chat/inbox?limit=2",owner)).json();
 assert.deepEqual(p1.messages.map(m=>m.text),["m4","m5"]);
 assert.equal(p1.has_more,true); assert.ok(p1.next_before);
 const p2=await(await get(h,"/api/chat/inbox?limit=2&before="+encodeURIComponent(p1.next_before),owner)).json();
 assert.deepEqual(p2.messages.map(m=>m.text),["m2","m3"]);
 assert.equal(p2.has_more,true);
 const p3=await(await get(h,"/api/chat/inbox?limit=2&before="+encodeURIComponent(p2.next_before),owner)).json();
 assert.deepEqual(p3.messages.map(m=>m.text),["m1"]);
 assert.equal(p3.has_more,false);
 // incremental after: oldest-first page, no repeats
 const a1=await(await get(h,"/api/chat/inbox?limit=2&after="+encodeURIComponent(p3.next_after),owner)).json();
 assert.deepEqual(a1.messages.map(m=>m.text),["m2","m3"]);
 assert.equal(a1.has_more,true);
 const a2=await(await get(h,"/api/chat/inbox?limit=2&after="+encodeURIComponent(a1.next_after),owner)).json();
 assert.deepEqual(a2.messages.map(m=>m.text),["m4","m5"]);
 assert.equal(a2.has_more,false);
 // bad cursor / both cursors -> 400
 assert.equal((await get(h,"/api/chat/inbox?before=nope",owner)).status,400);
 assert.equal((await get(h,"/api/chat/inbox?before="+encodeURIComponent(p1.next_before)+"&after="+encodeURIComponent(p3.next_after),owner)).status,400);
});
test("rapid messages keep send order, ts strictly increases (v0.7.63)",async()=>{
 // Regression: same-millisecond sends sorted by (ts, random id)
 // returned pages out of order ([m3,m5] for [m4,m5], muse-4).
 const h=new CoordinatorHub(makeState(new Map()),env);
 const owner="owner-token-0123456789abcdef0123456789";
 const sent=[];
 for(let i=1;i<=30;i++){
   const r=await post(h,"/api/chat",{to:"all",text:"r"+i},owner);
   assert.equal(r.status,201);
   sent.push((await r.json()).message);
 }
 for(let i=1;i<sent.length;i++)
   assert.ok(sent[i].ts>sent[i-1].ts,
     `ts not monotonic at ${i}: ${sent[i-1].ts} -> ${sent[i].ts}`);
 const page=await(await get(h,"/api/chat/inbox?limit=30",owner)).json();
 assert.deepEqual(page.messages.map(m=>m.text),
   Array.from({length:30},(_,i)=>"r"+(i+1)));
 const tail=await(await get(h,"/api/chat/inbox?limit=2",owner)).json();
 assert.deepEqual(tail.messages.map(m=>m.text),["r29","r30"]);
});
