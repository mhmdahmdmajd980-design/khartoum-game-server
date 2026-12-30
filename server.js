const http=require('http'),fs=require('fs'),path=require('path'),ws_=require('./ws');
const page=path.join(__dirname,'index.html'),MAX=5,rooms=new Map();
const web=http.createServer((q,r)=>{r.writeHead(200,{'content-type':'text/html; charset=utf-8'});fs.createReadStream(page).pipe(r)});

const send=(ws,m)=>ws.readyState===1&&ws.send(JSON.stringify(m));
const num=(v,a,b)=>typeof v==='number'&&v>=a&&v<=b;
const clients=ws_.serve(web,ws=>{let room,p;ws.alive=true;ws.on('pong',()=>ws.alive=true);ws.on('error',()=>{});
ws.on('message',raw=>{let m;try{m=JSON.parse(raw)}catch{return}if(!m)return;
if(m.t==='join'&&!p){const token=String(m.token||'').slice(0,40);
 // إعادة الاتصال: احذف الاتصال القديم لنفس اللاعب
 for(const r of rooms.values())for(const o of r)if(token&&o.token===token){r.delete(o);r.forEach(x=>send(x.ws,{t:'leave',id:o.id}));o.ws.terminate()}
 let n=1;while(rooms.get(n)&&rooms.get(n).size>=MAX)n++;room=rooms.get(n)||new Set();rooms.set(n,room);
 p={ws,token,id:Math.random().toString(36).slice(2,9),name:String(m.name||'لاعب').slice(0,16),s:null,at:0,dirty:false};room.add(p);
 send(ws,{t:'welcome',id:p.id,room:n,players:[...room].filter(o=>o!==p&&o.s).map(o=>({id:o.id,name:o.name,s:o.s}))})}
else if(m.t==='s'&&p&&Array.isArray(m.s)){const[x,z,h,d,type,col]=m.s,now=Date.now();
 if(!num(x,-260,270)||!num(z,-240,230)||!num(h,-1e5,1e5)||!num(d,0,1)||!num(type,0,3)||!num(col,0,0xffffff))return;
 // رفض القفز المفاجئ (غش)
 if(p.s&&Math.hypot(x-p.s[0],z-p.s[1])>(d?80:25)*(now-p.at)/1000+10)return;
 p.s=[x,z,h,d,type|0,col|0];p.at=now;p.dirty=true}});
ws.on('close',()=>{if(p&&room.delete(p))room.forEach(o=>send(o.ws,{t:'leave',id:p.id}))})});
setInterval(()=>rooms.forEach(r=>{const list=[...r].filter(p=>p.dirty);if(!list.length)return;
r.forEach(o=>{const u=list.filter(p=>p!==o).map(p=>({id:p.id,name:p.name,s:p.s}));if(u.length)send(o.ws,{t:'u',players:u})});list.forEach(p=>p.dirty=false)}),100);
setInterval(()=>clients.forEach(ws=>{if(!ws.alive)return ws.terminate();ws.alive=false;ws.ping()}),10000);
web.listen(process.env.PORT||3000,()=>console.log('خادم الخرطوم شغال'));
