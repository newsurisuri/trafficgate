// 루프백 E2E 시험 전용. 운영 프록시나 배포 설정이 아니다.
const http = require('node:http');
const fs = require('node:fs');
const listen = Number(process.env.TEST_PROXY_PORT);
const backend = Number(process.env.TEST_GATE_PORT);
const token = process.env.TEST_INGRESS_TOKEN;
const tokenFile = process.env.TEST_INGRESS_TOKEN_FILE;

function failure(req, status) {
    if (status < 400) return;
    const endpoint = /\/(entries\/me|entries|visitor|ws)(?:\?|$)/.exec(req.url)?.[1] ?? 'other';
    process.stderr.write(`request=${req.method} endpoint=${endpoint} status=${status}\n`);
}

function headers(req) {
    let current;
    try {
        current = tokenFile ? fs.readFileSync(tokenFile, 'utf8') : token;
    } catch {
        return null;
    }
    if (typeof current !== 'string' || !/^[A-Za-z0-9._~-]{1,256}$/.test(current)) return null;
    const values = {...req.headers};
    delete values['x-trafficgate-ingress-token'];
    values['x-trafficgate-ingress-token'] = current;
    return values;
}

const server = http.createServer((req, res) => {
    const safeHeaders = headers(req);
    if (!safeHeaders) {
        failure(req, 503);
        res.writeHead(503).end();
        return;
    }
    const upstream = http.request({
        host: '127.0.0.1',
        port: backend,
        path: req.url,
        method: req.method,
        headers: safeHeaders
    }, reply => {
        failure(req, reply.statusCode);
        res.writeHead(reply.statusCode, reply.headers);
        reply.pipe(res);
    });
    upstream.on('error', () => {
        failure(req, 502);
        if (!res.headersSent) res.writeHead(502);
        res.end();
    });
    req.pipe(upstream);
});
server.on('upgrade', (req, socket, head) => {
    const safeHeaders = headers(req);
    if (!safeHeaders) {
        failure(req, 503);
        socket.end('HTTP/1.1 503 Service Unavailable\r\nConnection: close\r\n\r\n');
        return;
    }
    const upstream = http.request({
        host: '127.0.0.1',
        port: backend,
        path: req.url,
        method: req.method,
        headers: safeHeaders
    });
    upstream.on('upgrade', (reply, connection, first) => {
        const lines = [`HTTP/1.1 ${reply.statusCode} ${reply.statusMessage}`];
        for (let i = 0; i < reply.rawHeaders.length; i += 2) lines.push(`${reply.rawHeaders[i]}: ${reply.rawHeaders[i + 1]}`);
        socket.write(lines.join('\r\n') + '\r\n\r\n');
        if (first.length) socket.write(first);
        if (head.length) connection.write(head);
        connection.on('error', () => socket.destroy());
        socket.on('error', () => connection.destroy());
        connection.pipe(socket).pipe(connection);
    });
    upstream.on('response', reply => {
        failure(req, reply.statusCode);
        socket.write(`HTTP/1.1 ${reply.statusCode} ${reply.statusMessage}\r\nConnection: close\r\n\r\n`);
        socket.end();
    });
    upstream.on('error', () => {
        failure(req, 502);
        socket.destroy();
    });
    upstream.end();
});
server.listen(listen, '127.0.0.1', () => process.stdout.write(`listening ${server.address().port}\n`));
