const {test} = require('node:test');
const assert = require('node:assert/strict');
const {spawn} = require('node:child_process');
const {once} = require('node:events');
const http = require('node:http');
const net = require('node:net');
const path = require('node:path');
const fs = require('node:fs');
const os = require('node:os');

test('failure diagnostics omit route, cookies and credentials', async () => {
    const target = http.createServer((req, res) => {
        assert.equal(req.headers['x-trafficgate-ingress-token'], 'test-upstream-token');
        res.writeHead(503).end();
    });
    target.listen(0, '127.0.0.1');
    await once(target, 'listening');
    const child = spawn(process.execPath, [path.join(__dirname, 'waiting-ingress-proxy.cjs')], {
        env: {
            ...process.env,
            TEST_PROXY_PORT: '0',
            TEST_GATE_PORT: String(target.address().port),
            TEST_INGRESS_TOKEN: 'test-upstream-token',
            TEST_INGRESS_TOKEN_FILE: ''
        },
        stdio: ['ignore', 'pipe', 'pipe']
    });
    child.stderr.setEncoding('utf8');
    const diagnostic = once(child.stderr, 'data');
    try {
        const [chunk] = await Promise.race([
            once(child.stdout, 'data'),
            once(child, 'exit').then(() => {
                throw new Error('test proxy exited before listening');
            })
        ]);
        const port = Number(chunk.toString().match(/^listening (\d+)\n$/)?.[1]);
        assert.ok(port > 0);
        const status = await new Promise((resolve, reject) => {
            const request = http.get({
                host: '127.0.0.1', port, path: '/api/v1/gates/private-route/entries',
                headers: {cookie: 'visitor=private-visitor', 'x-trafficgate-ingress-token': 'private-client-token'}
            }, response => {
                response.resume();
                response.on('end', () => resolve(response.statusCode));
            });
            request.on('error', reject);
        });
        assert.equal(status, 503);
        const [errorText] = await Promise.race([diagnostic, new Promise((_, reject) => {
            const timer = setTimeout(() => reject(new Error('diagnostic not received')), 2000);
            timer.unref();
        })]);
        assert.match(errorText, /request=GET endpoint=entries status=503/);
        for (const secret of ['private-route', 'private-visitor', 'private-client-token', 'test-upstream-token'])
            assert.doesNotMatch(errorText, new RegExp(secret));
    } finally {
        if (child.exitCode === null && child.signalCode === null) {
            const stopped = once(child, 'exit');
            child.kill();
            await stopped;
        }
        await new Promise(resolve => target.close(resolve));
    }
});

test('test proxy uses the current token file and fails closed when it is unavailable', async () => {
    const directory = fs.mkdtempSync(path.join(os.tmpdir(), 'trafficgate-ingress-proxy-test-'));
    const tokenFile = path.join(directory, 'token');
    fs.writeFileSync(tokenFile, 'old-token');
    const received = [];
    const target = http.createServer((req, res) => {
        received.push(req.headers['x-trafficgate-ingress-token']);
        res.writeHead(200).end();
    });
    target.listen(0, '127.0.0.1');
    await once(target, 'listening');
    const child = spawn(process.execPath, [path.join(__dirname, 'waiting-ingress-proxy.cjs')], {
        env: {
            ...process.env,
            TEST_PROXY_PORT: '0',
            TEST_GATE_PORT: String(target.address().port),
            TEST_INGRESS_TOKEN: 'unsafe-fallback',
            TEST_INGRESS_TOKEN_FILE: tokenFile
        },
        stdio: ['ignore', 'pipe', 'pipe']
    });
    try {
        const [chunk] = await Promise.race([once(child.stdout, 'data'), once(child, 'exit').then(() => {
            throw new Error('proxy exited');
        })]);
        const port = Number(chunk.toString().match(/^listening (\d+)\n$/)?.[1]);
        assert.ok(port > 0);
        const request = () => new Promise((resolve, reject) => {
            const req = http.get({
                host: '127.0.0.1', port, path: '/api/v1/gates/synthetic/visitor',
                headers: {'x-trafficgate-ingress-token': 'untrusted-client'}
            }, res => {
                res.resume();
                res.on('end', () => resolve(res.statusCode));
            });
            req.on('error', reject);
        });
        assert.equal(await request(), 200);
        fs.writeFileSync(tokenFile, 'new-token');
        assert.equal(await request(), 200);
        fs.unlinkSync(tokenFile);
        assert.equal(await request(), 503);
        const upgrade = await new Promise((resolve, reject) => {
            const socket = net.connect(port, '127.0.0.1', () => socket.write(
                'GET /api/v1/gates/synthetic/ws HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n\r\n'));
            socket.once('data', data => {
                resolve(data.toString());
                socket.destroy();
            });
            socket.once('error', reject);
        });
        assert.match(upgrade, /^HTTP\/1\.1 503 /);
        assert.deepEqual(received, ['old-token', 'new-token']);
    } finally {
        if (child.exitCode === null && child.signalCode === null) {
            const stopped = once(child, 'exit');
            child.kill();
            await stopped;
        }
        await new Promise(resolve => target.close(resolve));
        if (fs.existsSync(tokenFile)) fs.unlinkSync(tokenFile);
        fs.rmdirSync(directory);
    }
});
