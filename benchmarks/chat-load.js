// Run with k6 and the xk6-sse extension. Use BENCHMARK_SMOKE=1 for one request per workload.
// GATEWAY_API_KEY and BURST_API_KEY are keys for the gateway. The bearer key for Groq stays on the server.
import { sleep } from 'k6';
import exec from 'k6/execution';
import { Counter, Rate, Trend } from 'k6/metrics';
import sse from 'k6/x/sse';

const baseUrl = (__ENV.BASE_URL || 'http://127.0.0.1:8080').replace(/\/+$/, '');
const model = __ENV.MODEL || 'openai/gpt-oss-120b';
const gatewayKey = __ENV.GATEWAY_API_KEY || '';
const burstKey = __ENV.BURST_API_KEY || '';
const smoke = __ENV.BENCHMARK_SMOKE === '1';
const burstIntervalMs = 5_000;
const streamTimeout = '30s';

const ttft = new Trend('chat_ttft_ms', true);
const completedStreams = new Counter('chat_completed_streams');
const cacheHits = new Rate('chat_cache_hit_rate');
const faqCacheHits = new Rate('chat_faq_cache_hit_rate');
const cacheCoverage = new Rate('chat_cache_status_coverage');
const burstRateLimited = new Rate('chat_burst_http_429_rate');
const gateway429s = new Counter('chat_burst_identified_gateway_429s');
const failures = new Counter('chat_unexpected_responses');

const faqPrompts = [
    'How do I reset my password?',
    'How can I reset my password?',
    'What are the steps to reset my password?',
    'How do I change my account email address?',
    'How can I change the email address on my account?',
    'Where can I change my account email address?',
];

const complexPrompts = [
    (load, units) => `An API needs to handle ${load} requests per second with ${units} workers spread across three zones.
Compare two overload policies, estimate capacity after losing a zone, and justify a rollout plan.`,
    (load, units) => `A job imports ${load} records into each of ${units} partitions. Retries may arrive in a different order.
Design idempotent writes, explain how to resolve conflicting updates, and propose a recovery test.`,
    (load, units) => `A warehouse has ${load} orders to ship across ${units} loading bays before a storm closes two bays.
Compare two scheduling methods, identify what extra information the decision needs, and justify a fallback.`,
    (load, units) => `Design a study with ${load} participants across ${units} sites to evaluate a new onboarding process.
Explain how you would randomize assignments, control for site effects, and interpret missing outcomes.`,
    (load, units) => `A data mart processes ${load} GB daily across ${units} tables, and analysts need reproducible historical snapshots.
Compare an event log with periodic snapshots, estimate storage tradeoffs, and outline a backfill strategy.`,
];

function workload(name, target) {
    if (smoke) {
        return { executor: 'shared-iterations', exec: name, vus: 1, iterations: 1, maxDuration: '35s' };
    }
    return {
        executor: 'ramping-vus',
        exec: name,
        startVUs: 0,
        stages: [
            { duration: '2m', target },
            { duration: '30s', target },
            { duration: '15s', target: 0 },
        ],
        gracefulRampDown: '35s',
        gracefulStop: '35s',
    };
}

export const options = {
    scenarios: {
        faq: workload('faq', 75),
        complex: workload('complex', 50),
        burst: workload('burst', 25),
    },
    summaryTrendStats: ['count', 'p(95)'],
};

export function setup() {
    if (!burstKey) {
        throw new Error('Set BURST_API_KEY to the gateway key assigned to the burst workload');
    }
    if (gatewayKey === burstKey) {
        throw new Error('Use a different gateway key for the burst and baseline workloads');
    }
}

export function faq() {
    const index = exec.scenario.iterationInTest % faqPrompts.length;
    streamChat(faqPrompts[index], gatewayKey, 'faq');
    if (!smoke) sleep(1);
}

export function complex() {
    const iteration = exec.scenario.iterationInTest;
    const buildPrompt = complexPrompts[iteration % complexPrompts.length];
    const prompt = buildPrompt(1_200 + 13 * iteration, 8 + iteration % 19);
    streamChat(prompt, gatewayKey, 'complex');
    if (!smoke) sleep(1);
}

export function burst() {
    if (!smoke) {
        const elapsed = Date.now() - exec.scenario.startTime;
        sleep((burstIntervalMs - elapsed % burstIntervalMs) / 1_000);
    }
    streamChat('How do I reset my password?', burstKey, 'burst');
}

function streamChat(prompt, apiKey, workloadName) {
    const tags = { workload: workloadName };
    const headers = { 'Content-Type': 'application/json', Accept: 'text/event-stream' };
    if (apiKey) headers.Authorization = `Bearer ${apiKey}`;

    const params = {
        method: 'POST',
        headers,
        tags,
        timeout: streamTimeout,
        body: JSON.stringify({ model, messages: [{ role: 'user', content: prompt }], stream: true, temperature: 0 }),
    };
    let firstTokenMs;
    let done = false;
    const startedAt = Date.now();
    const response = sse.open(`${baseUrl}/v1/chat/completions`, params, (client) => {
        let closing = false;
        function closeStream() {
            if (!closing) {
                closing = true;
                client.close();
            }
        }

        client.on('event', ({ data }) => {
            if (data === '[DONE]') {
                done = true;
                closeStream();
                return;
            }
            if (firstTokenMs !== undefined || !data) return;

            const arrivedAt = Date.now();
            try {
                const { choices } = JSON.parse(data);
                if (Array.isArray(choices) && choices.some(hasVisibleContent)) {
                    firstTokenMs = arrivedAt - startedAt;
                }
            } catch {
                closeStream();
            }
        });
        client.on('error', closeStream);
    });

    const status = response?.status || 0;
    if (workloadName === 'burst') {
        burstRateLimited.add(status === 429, tags);
        if (status === 429) {
            if (header(response, 'x-rate-limit-source') === 'gateway') gateway429s.add(1, tags);
            return;
        }
    }
    if (status !== 200 || !done || firstTokenMs === undefined) {
        failures.add(1, { ...tags, status: String(status) });
        return;
    }

    completedStreams.add(1, tags);
    ttft.add(firstTokenMs, tags);

    // Unclassified responses do not enter the hit-rate denominator.
    const cacheStatus = header(response, 'x-cache');
    const classified = cacheStatus === 'hit' || cacheStatus === 'miss';
    cacheCoverage.add(classified, tags);
    if (classified) {
        cacheHits.add(cacheStatus === 'hit', tags);
        if (workloadName === 'faq') faqCacheHits.add(cacheStatus === 'hit', tags);
    }
}

function hasVisibleContent(choice) {
    const content = choice?.delta?.content;
    return typeof content === 'string' && content.trim().length > 0;
}

function header(response, name) {
    const headers = response?.headers || {};
    const key = Object.keys(headers).find((candidate) => candidate.toLowerCase() === name);
    return key ? headers[key].trim().toLowerCase() : '';
}

export function handleSummary(data) {
    const metrics = data.metrics ?? Object.fromEntries(
        (data.results?.metrics ?? []).map((metric) => [metric.name, metric]),
    );
    const completed = metrics.chat_completed_streams?.values?.count || 0;
    const ttftStats = metrics.chat_ttft_ms?.values;
    const p95 = Number(ttftStats?.p95 ?? ttftStats?.['p(95)'] ?? NaN);
    const lines = [
        '',
        'Chat completions benchmark',
        `  P95 TTFT                  ${completed && Number.isFinite(p95) ? `${p95.toFixed(1)} ms (${completed} completed streams)` : 'N/A'}`,
        `  Cache hit rate            ${percent(metrics.chat_cache_hit_rate)}`,
        `  FAQ cache hit rate        ${percent(metrics.chat_faq_cache_hit_rate)}`,
        `  Cache status coverage     ${percent(metrics.chat_cache_status_coverage)}`,
        `  Burst HTTP 429 rate       ${percent(metrics.chat_burst_http_429_rate)}`,
        `  Identified gateway 429s   ${metrics.chat_burst_identified_gateway_429s?.values?.count || 0}`,
        `  Unexpected responses      ${metrics.chat_unexpected_responses?.values?.count || 0}`,
        '',
    ];
    return { stdout: lines.join('\n') + '\n' };
}

function percent(metric) {
    const values = metric?.values;
    if (!values) return 'N/A';
    const matches = values.matches ?? values.passes;
    const total = values.total ?? (values.passes + values.fails);
    return total > 0 ? `${(100 * values.rate).toFixed(2)}% (${matches}/${total})` : 'N/A';
}
