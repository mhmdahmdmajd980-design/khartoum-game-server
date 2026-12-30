// WebSocket صغير بدون مكتبات خارجية
const crypto=require('crypto'),{EventEmitter}=require('events');
function frame(op,data){const n=data.length,h=n<126?Buffer.from([128|op,n]):n<65536?Buffer.from([128|op,126,n>>8,n&255]):null;return h&&Buffer.concat([h,data])}
exports.serve=(web,onConn)=>{const clients=new Set();web.on('upgrade',(req,sock)=>{const key=req.headers['sec-websocket-key'];if(!key)return sock.destroy();
sock.write('HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: '+crypto.createHash('sha1').update(key+'258EAFA5-E914-47DA-95CA-C5AB0DC85B11').digest('base64')+'\r\n\r\n');
const ws=new EventEmitter();let buf=Buffer.alloc(0);ws.readyState=1;clients.add(ws);
const write=(op,d)=>{const f=frame(op,d);if(f&&ws.readyState===1)sock.write(f)};
ws.send=s=>write(1,Buffer.from(s));ws.ping=()=>write(9,Buffer.alloc(0));
ws.terminate=()=>{if(ws.readyState!==1)return;ws.readyState=3;clients.delete(ws);sock.destroy();ws.emit('close')};
sock.on('error',ws.terminate);sock.on('close',ws.terminate);sock.on('end',ws.terminate);
sock.on('data',d=>{buf=Buffer.concat([buf,d]);while(buf.length>=2){let n=buf[1]&127,i=2;if(!(buf[1]&128)||n===127)return ws.terminate();
if(n===126){if(buf.length<4)return;n=buf.readUInt16BE(2);i=4}if(n>1024)return ws.terminate();if(buf.length<i+4+n)return;
const mask=buf.subarray(i,i+4),data=Buffer.from(buf.subarray(i+4,i+4+n)),op=buf[0]&15;for(let k=0;k<n;k++)data[k]^=mask[k%4];buf=buf.subarray(i+4+n);
if(op===1)ws.emit('message',data.toString());else if(op===9)write(10,data);else if(op===10)ws.emit('pong');else if(op===8){write(8,Buffer.alloc(0));return ws.terminate()}}});
onConn(ws)});return clients};
