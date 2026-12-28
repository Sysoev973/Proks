// Local Windows experiment. Run from repo root after building the proxy (see A3.md).
import { createServer, get } from 'node:http';
import { execFile, execFileSync, spawn } from 'node:child_process';
import { once } from 'node:events';
import { mkdtempSync, writeFileSync } from 'node:fs';
import { resolve, join } from 'node:path';
import { setTimeout as wait } from 'node:timers/promises';
import { promisify } from 'node:util';
import { inputPair } from '../k6/prefetch-input.mjs';

const dir = mkdtempSync('bench/results/adaptive-');
const extra = process.argv.includes('--extra');
const profiles = extra ? ['predictable','random'] : ['predictable','random','switch'];
const sha = execFileSync('git', ['rev-parse', 'HEAD'], {encoding:'utf8'}).trim();
const rate = 200, seed = 42, modes = ['off', 'on', 'adaptive'];
const save = (file, data) => writeFileSync(join(dir, file), JSON.stringify(data, null, 2));
console.log(dir);
save('plan.json', {sha, rate, seed, modes, profiles, repeats:5, delay_ms:50, think_ms:90, ttl_ms:500,
  predictable: 'authors p95 <= -15%, load <= +5% vs off',
  random: 'expired+evicted per 1000 <= -25%, authors p95 <= +5% vs on',
  switch: 'detect suppression and recovery vs on'});

function request(url, headers = {}) {
  const start = performance.now();
  return new Promise((ok, fail) => {
    get(url, {headers, timeout:5000}, res => {
      let text = '';
      res.on('data', data => text += data);
      res.on('end', () => ok({ms:performance.now()-start, code:res.statusCode, text,
        status:res.headers['x-cache-status']}));
      res.on('error', fail);
    }).on('timeout', function(){this.destroy(new Error('timeout'));}).on('error', fail);
  });
}

async function snapshot(url) {
  const {text, code} = await request(url+'/metrics');
  if (code !== 200) throw Error('metrics failed');
  const sum = (name, label='') => text.split('\n').filter(l => l.startsWith('proxy_'+name+'{') &&
    l.includes(label)).reduce((n,l) => n + Number(l.split(' ').at(-1)), 0);
  return {
    api:sum('upstream_requests_total'), prefetch:sum('upstream_requests_total','kind="prefetch"'),
    wasted:sum('prefetch_outcomes_total','outcome="expired"')+sum('prefetch_outcomes_total','outcome="evicted"'),
    pending:sum('prefetch_pending'), reduced:sum('prefetch_adaptive_total','"reduce"'),
    restored:sum('prefetch_adaptive_total','"restore"'), probes:sum('prefetch_adaptive_total','"probe"'),
    suppressed:sum('prefetch_refused_total','"low_use"'), drops:sum('prefetch_shadow_dropped_total'),
  };
}

async function load(url, profile, n, warmup) {
  const times = {card:[], authors:[]};
  let errors=0, wrong=0, stale=0;
  const start = performance.now();
  async function step(path, kind, headers) {
    const res = await request(url+path, headers);
    times[kind].push(res.ms);
    if (res.code !== 200) errors++;
    else if (res.text !== path) wrong++;
    if (res.status==='STALE') stale++;
  }
  async function chain(i) {
    const pair = inputPair(profile, seed, i, n, 100000, 1, 1, warmup);
    const card = '/books/'+pair.card;
    await step(card,'card');
    await wait(90);
    await step('/books/'+pair.authors+'/authors','authors',{Referer:card});
  }
  const jobs = [];
  for (let i=0;i<n;i++) {
    const delay = start+i*1000/rate-performance.now();
    if (delay>0) await wait(delay);
    jobs.push(chain(i));
  }
  await Promise.all(jobs);
  const latency = {};
  for (const [kind, data] of Object.entries(times)) {
    data.sort((a,b)=>a-b);
    for (const p of [50,95,99]) latency[kind+p]=data[Math.ceil(n*p/100)-1];
  }
  return {requests:2*n, errors, wrong, stale, latency, elapsed_ms:performance.now()-start};
}

async function measure(url, profile) {
  await load(url,'predictable',60,true);
  await wait(650);
  const base = await snapshot(url);
  const start = performance.now(), series = [];
  const traffic = load(url,profile,profile==='switch'?4500:600,false);
  let done = false;
  traffic.then(()=>done=true,()=>done=true);
  do {
    await wait(250);
    const point = await snapshot(url);
    const row = {t:(performance.now()-start)/1000};
    for (const k of Object.keys(point)) row[k]=point[k]-base[k];
    series.push(row);
  } while (!done);
  const result = await traffic;
  await wait(650);
  const end = await snapshot(url);
  for (const k of Object.keys(end)) result[k]=end[k]-base[k];
  result.load=result.api/result.requests;
  result.loss=result.wasted*1000/result.requests;
  return {...result,series};
}

async function trial(profile, index, names) {
  const children=[], urls=[], server=createServer((req,res)=>{
    res.setHeader('Cache-Control','public, max-age=300, must-revalidate');
    setTimeout(()=>res.end(req.url),50);
  });
  server.listen(0,'127.0.0.1');
  await once(server,'listening');
  try {
    for (const [i,mode] of names.entries()) {
      const addr='127.0.0.1:'+(19881+i);
      urls.push('http://'+addr);
      children.push(spawn(resolve('bench/results/a3-proxy.exe'),[],{
        windowsHide:true,stdio:['ignore','ignore','inherit'],env:{...process.env,
          LISTEN_ADDR:addr, UPSTREAM_URL:'http://127.0.0.1:'+server.address().port, LOG_LEVEL:'error',
          ROUTES_CONFIG:'routes.example.yaml', RABBITMQ_URL:'', CACHE_MAX_TTL:'500ms',
          PREFETCH_WORKERS:'16', PREFETCH_RPS:'220', PREFETCH_MODE:mode==='rollback'?'':mode,
          PREFETCH_ENABLED:'true', PREFETCH_METRICS:'true', PREFETCH_SHADOW:'false'}
      }));
    }
    await wait(400);
    if (children.some(p=>p.exitCode!==null)) throw Error('proxy startup failed');
    const results=await Promise.all(urls.map(url=>measure(url,profile)));
    const ids=children.map(p=>p.pid).join(',');
    const {stdout}=await promisify(execFile)('pwsh',['-NoProfile','-Command',
      'Get-Process -Id '+ids+' | Select-Object Id,CPU,PeakWorkingSet64 | ConvertTo-Json -AsArray'],{windowsHide:true});
    const usage=JSON.parse(stdout);
    results.forEach((r,i)=>{
      const proc=usage.find(x=>x.Id===children[i].pid);
      r.cpu_s=proc.CPU;
      r.peak_mib=proc.PeakWorkingSet64/1048576;
      save(profile+'-'+index+'-'+names[i]+'.json',r);
      console.log(profile,index,names[i],r.prefetch,r.loss,r.reduced,r.restored,r.errors,r.wrong);
    });
  } finally {
    for (const p of children) if (p.exitCode===null) {p.kill(); await once(p,'exit');}
    server.close();
  }
}

for (let i=0;i<5;i++) {
  for (const profile of profiles) {
    await trial(profile,i+1,[...modes.slice(i%3),...modes.slice(0,i%3)]);
  }
}
if (!extra) await trial('random',6,['on','rollback']);
