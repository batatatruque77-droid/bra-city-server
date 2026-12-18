const http=require('http'),fs=require('fs'),path=require('path');
const {WebSocketServer}=require('ws');
const PORT=process.env.PORT||8080,MAX=+process.env.ROOM_MAX||2;
const rooms=new Map();const ALPHA='ABCDEFGHJKMNPQRSTUVWXYZ23456789';
const code=()=>{let c;do{c='';for(let i=0;i<5;i++)c+=ALPHA[Math.random()*ALPHA.length|0]}while(rooms.has(c));return c};
const PUB=path.join(__dirname,'public','index.html');
const srv=http.createServer((req,res)=>{
  if(req.url==='/health'){res.writeHead(200,{'content-type':'text/plain'});return res.end('ok '+rooms.size)}
  if((req.url==='/'||req.url.startsWith('/?'))&&fs.existsSync(PUB)){res.writeHead(200,{'content-type':'text/html; charset=utf-8','cache-control':'no-cache'});return fs.createReadStream(PUB).pipe(res)}
  res.writeHead(200,{'content-type':'text/plain'});res.end('BRA CITY server online');
});
const wss=new WebSocketServer({server:srv,maxPayload:16*1024});
const send=(ws,o)=>{if(ws.readyState===1)ws.send(JSON.stringify(o))};
const nickOf=n=>String(n||'Jogador').replace(/[^\p{L}\p{N} _.-]/gu,'').trim().slice(0,14)||'Jogador';
function roster(r){return r.m.map(x=>({id:x.id,nick:x.nick}))}
function leave(ws){
  const r=ws.room;if(!r)return;ws.room=null;
  r.m=r.m.filter(x=>x!==ws);
  if(ws.id===0||!r.m.length){for(const x of r.m){send(x,{t:'closed'});x.room=null}rooms.delete(r.code)}
  else for(const x of r.m)send(x,{t:'left',id:ws.id,roster:roster(r)});
}
wss.on('connection',ws=>{
  ws.alive=true;ws.room=null;ws.nmsg=0;ws.nt=Date.now();
  ws.on('pong',()=>{ws.alive=true});
  ws.on('message',buf=>{
    const now=Date.now();if(now-ws.nt>1000){ws.nt=now;ws.nmsg=0}if(++ws.nmsg>120)return;
    let m;try{m=JSON.parse(buf)}catch(e){return}
    if(m.t==='ping')return send(ws,{t:'pong',c:m.c});
    if(m.t==='create'){
      if(ws.room)leave(ws);
      const r={code:code(),m:[],started:false};ws.id=0;ws.nick=nickOf(m.nick);ws.room=r;r.m.push(ws);rooms.set(r.code,r);
      return send(ws,{t:'created',code:r.code,id:0,roster:roster(r),max:MAX});
    }
    if(m.t==='join'){
      if(ws.room)leave(ws);
      const r=rooms.get(String(m.code||'').toUpperCase().trim());
      if(!r)return send(ws,{t:'err',m:'Sala não encontrada. Confira o código.'});
      if(r.started)return send(ws,{t:'err',m:'A partida dessa sala já começou.'});
      if(r.m.length>=MAX)return send(ws,{t:'err',m:'Sala cheia.'});
      let id=1;while(r.m.some(x=>x.id===id))id++;
      ws.id=id;ws.nick=nickOf(m.nick);ws.room=r;r.m.push(ws);
      send(ws,{t:'joined',code:r.code,id,roster:roster(r),max:MAX});
      for(const x of r.m)if(x!==ws)send(x,{t:'peer',id,nick:ws.nick,roster:roster(r)});
      return;
    }
    const r=ws.room;if(!r)return;
    if(m.t==='start'&&ws.id===0){r.started=true;const seed=Math.random()*1e9|0;for(const x of r.m)send(x,{t:'start',seed,roster:roster(r)});return}
    if(m.t==='end'&&ws.id===0){r.started=false;for(const x of r.m)send(x,{t:'end'});return}
    if(m.t==='rel'){
      const o=JSON.stringify({t:'rel',from:ws.id,d:m.d});
      for(const x of r.m)if(x!==ws&&(m.to===undefined||x.id===m.to)&&x.readyState===1)x.send(o);
    }
  });
  ws.on('close',()=>leave(ws));ws.on('error',()=>{});
});
setInterval(()=>{for(const ws of wss.clients){if(!ws.alive){ws.terminate();continue}ws.alive=false;try{ws.ping()}catch(e){}}},20000);
srv.listen(PORT,()=>console.log('BRA CITY server na porta '+PORT));
