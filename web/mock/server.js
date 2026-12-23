// Serves web/dist under /ui/ with the engine's headers, and the sample API under /v1/.
// Run: node web/mock/server.js [port]
'use strict';
const http = require('http'), fs = require('fs'), path = require('path');
const { createMock } = require('./api.js');
const DIST = path.join(__dirname, '../dist'), TYPES = { '.html': 'text/html; charset=utf-8', '.css': 'text/css', '.js': 'text/javascript', '.svg': 'image/svg+xml' };

// `before(method, url, body)` may return { status, body } to answer in place of the sample API.
function start({ port = 0, mock = createMock(), before } = {}) {
  const server = http.createServer(async (req, res) => {
    const url = req.url;
    if (url.startsWith('/v1/')) {
      let text = ''; for await (const c of req) text += c;
      const body = text ? JSON.parse(text) : undefined, a = before?.(req.method, url.slice(4), body) || mock.handle(req.method, url.slice(4), body);
      res.writeHead(a.status, { 'Content-Type': 'application/json' }); res.end(JSON.stringify(a.body)); return;
    }
    const name = url.split('?')[0].replace(/^\/ui\/?/, '') || 'index.html', file = path.join(DIST, name);
    if (!url.startsWith('/ui/') || !fs.readdirSync(DIST).includes(name)) { res.writeHead(url === '/' ? 302 : 404, url === '/' ? { Location: '/ui/' } : {}); res.end(); return; }
    res.writeHead(200, { 'Content-Type': TYPES[path.extname(file)], 'Content-Security-Policy': "default-src 'self'" }); res.end(fs.readFileSync(file));
  });
  return new Promise(r => server.listen(port, '127.0.0.1', () => r({ server, mock, url: `http://127.0.0.1:${server.address().port}` })));
}
module.exports = { start };
if (require.main === module) start({ port: +process.argv[2] || 8080 }).then(s => console.log(s.url + '/ui/'));
