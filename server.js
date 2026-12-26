'use strict';
const http=require('node:http'),fs=require('node:fs'),path=require('node:path');
const {WebSocketServer,WebSocket}=require('ws');
const html=fs.readFileSync(path.join(__dirname,'index.html'),'utf8').replace('<script src="https://cdn.jsdelivr.net/npm/peerjs@1.5.5/dist/peerjs.min.js"></script>','<script>window.GOLDEN_RELAY=true;</script>');
const server=http.createServer((req,res)=>{
 const p=new URL(req.url,'http://localhost').pathname;
 if(p==='/health'){res.writeHead(200,{'Content-Type':'text/plain'});return res.end('ok')}
 if(p==='/'||p==='/index.html'){res.writeHead(200,{'Content-Type':'text/html; charset=utf-8','Cache-Control':'no-store','X-Content-Type-Options':'nosniff'});return res.end(html)}
 res.writeHead(404);res.end('Not found')
});
const wss=new WebSocketServer({noServer:true,maxPayload:65536,perMessageDeflate:false});
const rooms=new Map(),LIMIT=100;
function send(ws,msg){if(ws?.readyState===WebSocket.OPEN&&ws.bufferedAmount<262144)ws.send(JSON.stringify(msg))}
function leave(ws){const room=ws.room;if(!room)return;ws.room=null;
 if(room.host===ws){rooms.delete(room.code);if(room.guest){room.guest.room=null;send(room.guest,{kind:'left'});room.guest.close(1000,'Host left')}}
 else if(room.guest===ws){room.guest=null;send(room.host,{kind:'left'})}
}
server.on('upgrade',(req,socket,head)=>{
 if(req.url!=='/relay'||wss.clients.size>=220){socket.destroy();return}
 const origin=req.headers.origin;try{if(origin&&new URL(origin).host!==req.headers.host){socket.destroy();return}}catch{socket.destroy();return}
 wss.handleUpgrade(req,socket,head,ws=>wss.emit('connection',ws,req));
});
wss.on('connection',ws=>{
 ws.alive=true;ws.room=null;let windowAt=Date.now(),count=0,authTimer=setTimeout(()=>{if(!ws.room)ws.close(1008,'Room required')},15000);
 ws.on('pong',()=>ws.alive=true);
 const fail=message=>{send(ws,{kind:'error',message});ws.close(1008,'Room error')};
 ws.on('message',buf=>{
  if(Date.now()-windowAt>1000){windowAt=Date.now();count=0}if(++count>40){ws.close(1008,'Rate limit');return}
  let m;try{m=JSON.parse(buf.toString())}catch{return}
  if(!m||typeof m!=='object')return;
  if(m.kind==='create'||m.kind==='join'){
   if(ws.room)return;const code=m.code;if(typeof code!=='string'||!/^[A-Z0-9]{6}$/.test(code))return fail('部屋コードが不正です。');
   if(m.kind==='create'){if(rooms.has(code))return fail('部屋コードが使用中です。');if(rooms.size>=LIMIT)return fail('部屋数の上限に達しています。');
    const room={code,host:ws,guest:null};rooms.set(code,room);ws.room=room;clearTimeout(authTimer);send(ws,{kind:'room'});}
   else{const room=rooms.get(code);if(!room)return fail('部屋が見つかりません。');if(room.guest)return fail('部屋は満員です。');
    room.guest=ws;ws.room=room;clearTimeout(authTimer);send(ws,{kind:'room'});send(room.host,{kind:'paired'});send(ws,{kind:'paired'});}
  }else if(m.kind==='relay'&&ws.room&&m.data&&typeof m.data==='object'){
   const room=ws.room,host=room.host===ws;const allowed=host?['state','ack']:['hello','team','shot'];if(!allowed.includes(m.data.kind))return;
   send(host?room.guest:room.host,{kind:'relay',data:m.data});
  }else if(m.kind==='leave'){leave(ws);ws.close(1000,'Left')}
 });
 ws.on('close',()=>{clearTimeout(authTimer);leave(ws)});ws.on('error',()=>{});
});
const heartbeat=setInterval(()=>{for(const ws of wss.clients){if(!ws.alive){ws.terminate();continue}ws.alive=false;ws.ping()}},25000);heartbeat.unref();
server.listen(Number(process.env.PORT)||8080,'0.0.0.0',()=>console.log('Golden Animal Battle relay ready'));
