import assert from 'node:assert/strict';
import { fork } from 'node:child_process';
import { fileURLToPath } from 'node:url';

const count = Number(process.env.DNS_LOAD_WORKERS ?? 2);
assert.ok(Number.isSafeInteger(count) && count > 0, 'DNS_LOAD_WORKERS must be positive');
const waiting = new Set();
const workers = [];
let failed = false;

try {
    for (let i = 0; i < count; i++) {
        const child = fork(fileURLToPath(new URL('./load.js', import.meta.url)), [], {
            execArgv: ['--expose-gc'], stdio: ['ignore', 'pipe', 'inherit', 'ipc']
        });
        child.on('message', message => {
            if (message.phase !== 'ready' || failed) return;
            waiting.add(child);
            if (waiting.size < count) return;
            for (const ready of waiting) ready.send({ phase: 'start' });
            waiting.clear();
        });
        let stdout = '';
        child.stdout.setEncoding('utf8').on('data', chunk => { stdout += chunk; });
        const complete = new Promise((resolve, reject) => {
            child.once('error', reject);
            child.once('close', (code, signal) => {
                if (code !== 0) reject(Error(`DNS worker ${i + 1} exited with ${signal ?? code}`));
                else {
                    try { resolve(JSON.parse(stdout)); }
                    catch (error) { reject(error); }
                }
            });
        });
        complete.catch(() => {});
        workers.push({ child, complete });
    }
    const reports = await Promise.all(workers.map(worker => worker.complete));
    const phases = reports[0].results.map((phase, i) => {
        const peers = reports.map(report => report.results[i]);
        const completed = peers.reduce((total, row) => total + row.completed, 0);
        const spanMs = Math.max(...peers.map(row => row.endedAt)) - Math.min(...peers.map(row => row.startedAt));
        return {
            transport: phase.transport, concurrencyPerWorker: phase.concurrency, completed,
            queriesPerSecond: Math.round(completed * 1000 / spanMs),
            workerP95ms: peers.map(row => row.p95ms)
        };
    });
    console.log(JSON.stringify({ workers: count, phases, reports }, null, 2));
} catch (error) {
    failed = true;
    throw error;
} finally {
    if (failed) {
        for (const { child } of workers) if (child.exitCode === null) child.kill();
        await Promise.allSettled(workers.map(worker => worker.complete));
    }
}
