// RK server: Google login, cloud save, skin trades, parties. Run: GOOGLE_CLIENT_ID=... node server.js
const http=require('http'),fs=require('fs'),crypto=require('crypto');
const {WebSocketServer}=require('ws'),{OAuth2Client}=require('google-auth-library');
const GID=process.env.GOOGLE_CLIENT_ID,PORT=process.env.PORT||8080,DB=process.env.DB_FILE||'data.json',oa=new OAuth2Client(GID);
let db={};try{db=JSON.parse(fs.readFileSync(DB))}catch(e){}
const saveDb=()=>fs.writeFile(DB,JSON.stringify(db),()=>{});
const srv=http.createServer((q,r)=>r.end('RK server ok')),wss=new WebSocketServer({server:srv});
const online=new Map(),parties=new Map(),queue=[],trades=new Map();
const send=(w,o)=>w&&w.readyState==1&&w.send(JSON.stringify(o)),code=()=>crypto.randomBytes(3).toString('hex').toUpperCase();
const bc=p=>p.m.forEach(x=>send(x,{t:'party',code:p.code,host:p.host.id,mode:p.mode,members:p.m.map(y=>({id:y.id,name:y.name}))}));
function leave(w){const p=parties.get(w.party);if(p){p.m=p.m.filter(x=>x!=w);if(!p.m.length)parties.delete(p.code);else{if(p.host==w)p.host=p.m[0];bc(p)}}w.party=null;const i=queue.indexOf(w);if(i>=0)queue.splice(i,1)}
const owns=(id,k)=>!!(db[id]&&db[id].save&&db[id].save.inv&&db[id].save.inv.sk&&db[id].save.inv.sk[k]);
wss.on('connection',w=>{
 w.on('close',()=>{leave(w);if(w.id&&online.get(w.id)==w)online.delete(w.id)});
 w.on('message',async raw=>{let m;try{m=JSON.parse(raw)}catch(e){return}
  if(m.t=='login'){try{const pl=(await oa.verifyIdToken({idToken:m.idToken,audience:GID})).getPayload();w.id=crypto.createHash('sha256').update(pl.sub).digest('hex').slice(0,8).toUpperCase();w.name=pl.name||'Гравець';w.acc=1;db[w.id]=db[w.id]||{name:w.name,save:null}}catch(e){return send(w,{t:'err',m:'Google-вхід не вдався'})}}
  else if(m.t=='guest'){w.id='G'+code();w.name='Гість '+w.id.slice(1);w.acc=0}
  if(m.t=='login'||m.t=='guest'){online.set(w.id,w);return send(w,{t:'me',id:w.id,name:w.name,acc:w.acc,save:w.acc?db[w.id].save:null})}
  if(!w.id)return;
  if(m.t=='save'&&w.acc){const s=JSON.stringify(m.save||{});if(s.length<30000){db[w.id].save=JSON.parse(s);saveDb()}}
  else if(m.t=='party_create'){leave(w);const p={code:code(),host:w,m:[w],mode:'party'};parties.set(p.code,p);w.party=p.code;bc(p)}
  else if(m.t=='party_join'){const p=parties.get(String(m.code).toUpperCase());if(!p||p.m.length>=5)return send(w,{t:'err',m:'Паті не знайдено або заповнене (макс. 5)'});leave(w);p.m.push(w);w.party=p.code;bc(p)}
  else if(m.t=='party_leave')leave(w);
  else if(m.t=='duel'){leave(w);queue.push(w);if(queue.length>=2){const [a,b]=queue.splice(0,2),p={code:code(),host:a,m:[a,b],mode:'duel'};parties.set(p.code,p);a.party=b.party=p.code;bc(p);p.m.forEach(x=>send(x,{t:'start',mode:'duel',code:p.code}))}}
  else if(m.t=='rel'){const p=parties.get(w.party);if(p)p.m.forEach(x=>x!=w&&send(x,{t:'rel',from:w.id,d:m.d}))} // relay for in-match sync
  else if(m.t=='trade'){const o=online.get(String(m.to).toUpperCase());if(!w.acc||!o||!o.acc||o==w||!owns(w.id,m.give))return send(w,{t:'err',m:'Трейд неможливий (обидва мають бути в Google-акаунтах і онлайн, предмет має бути у вас)'});const id=code();trades.set(id,{a:w.id,b:o.id,give:m.give,want:m.want});send(o,{t:'trade_in',id,from:w.id,fromName:w.name,give:m.give,want:m.want});send(w,{t:'info',m:'Пропозицію надіслано'})}
  else if(m.t=='trade_ok'){const tr=trades.get(m.id);if(!tr||tr.b!=w.id)return;trades.delete(m.id);if(!owns(tr.a,tr.give)||!owns(tr.b,tr.want))return send(w,{t:'err',m:'Предмета вже немає'});
   const A=db[tr.a].save.inv.sk,B=db[tr.b].save.inv.sk;delete A[tr.give];delete B[tr.want];A[tr.want]=1;B[tr.give]=1;saveDb();for(const id of[tr.a,tr.b])send(online.get(id),{t:'save',save:db[id].save})}
  else if(m.t=='trade_no')trades.delete(m.id);
 })});
srv.listen(PORT,()=>console.log('RK server on :'+PORT));
