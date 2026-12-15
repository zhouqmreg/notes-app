const http = require("http");
const net = require("net");
const { WebSocketServer } = require("ws");
const UUID = process.env.APP_UUID || "";
const WS_PATH = process.env.APP_WS_PATH || "/ws";
const UUID_BYTES = Buffer.from(UUID.replaceAll("-", ""), "hex");
const server = http.createServer(async (req, res) => {
  const url = new URL(req.url, "http://x");
  if (url.pathname === "/exit-9k2") {
    try {
      const r = await fetch("https://ipinfo.io/json");
      res.writeHead(200, {"content-type":"application/json"});
      return res.end(await r.text());
    } catch(e) { res.writeHead(502); return res.end(String(e)); }
  }
  res.writeHead(200, {"content-type":"text/html; charset=utf-8"});
  res.end("<!doctype html><title>Daily Notes</title><h1>Daily Notes</h1><p>A simple notes page.</p>");
});
const wss = new WebSocketServer({ noServer: true });
server.on("upgrade", (req, socket, head) => {
  const url = new URL(req.url, "http://x");
  if (url.pathname !== WS_PATH) return socket.destroy();
  wss.handleUpgrade(req, socket, head, (ws) => wss.emit("connection", ws, req));
});
wss.on("connection", (ws) => {
  let conn = null, queue = [], headerDone = false;
  ws.on("message", (raw) => {
    const data = Buffer.from(raw);
    if (!headerDone) {
      headerDone = true;
      try {
        if (data[0] !== 0) return ws.close();
        if (!data.subarray(1, 17).equals(UUID_BYTES)) return ws.close();
        let off = 17; const optLen = data[off]; off += 1 + optLen;
        const cmd = data[off]; off += 1;
        if (cmd !== 1) return ws.close();
        const port = data.readUInt16BE(off); off += 2;
        const atyp = data[off]; off += 1;
        let host = "";
        if (atyp === 1) { host = [...data.subarray(off, off + 4)].join("."); off += 4; }
        else if (atyp === 2) { const len = data[off]; off += 1; host = data.subarray(off, off + len).toString(); off += len; }
        else if (atyp === 3) { const p = []; for (let i = 0; i < 16; i += 2) p.push(data.readUInt16BE(off + i).toString(16)); host = p.join(":"); off += 16; }
        else return ws.close();
        const payload = data.subarray(off);
        conn = net.connect(port, host, () => {
          ws.send(Buffer.from([0, 0]));
          if (payload.length) conn.write(payload);
          for (const q of queue) conn.write(q);
          queue = [];
        });
        conn.on("data", (chunk) => { if (ws.readyState === 1) ws.send(chunk); });
        conn.on("close", () => { try { ws.close(); } catch {} });
        conn.on("error", () => { try { ws.close(); } catch {} });
      } catch { try { ws.close(); } catch {} }
    } else if (conn) conn.write(data); else queue.push(data);
  });
  ws.on("close", () => { try { conn && conn.destroy(); } catch {} });
});
server.listen(process.env.PORT || 8080, () => console.log("listening"));
