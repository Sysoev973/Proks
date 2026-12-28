// Summarize complete triplets only. Keep the paired deltas and time samples.
import { readFileSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';

const dir = process.argv[2];
const read = name => JSON.parse(readFileSync(join(dir,name+'.json'), 'utf8'));
const plan = read('plan');
function median(values) {
  if (!values.every(Number.isFinite)) throw Error('missing measurement');
  const sorted = [...values].sort((a,b)=>a-b);
  return (sorted[Math.floor((values.length-1)/2)]+sorted[Math.floor(values.length/2)])/2;
}
const summary = {};
for (const profile of plan.profiles ?? ['predictable','random','switch']) {
  const runs = Array.from({length:plan.repeats}, (_,i)=>Object.fromEntries(
    plan.modes.map(m=>[m,read(profile+'-'+(i+1)+'-'+m)])));
  const stats = {};
  for (const mode of plan.modes) {
    const samples = runs.map(r=>r[mode]);
    const fields = ['requests','load','loss','prefetch','cpu_s','peak_mib','elapsed_ms'];
    const latency = ['card95','card99','authors95','authors99'];
    stats[mode] = Object.fromEntries([...fields,...latency].map(k=>
      [k,median(samples.map(r=>r[k]??r.latency[k]))]));
    for (const k of ['errors','wrong','stale','pending','drops']) {
      stats[mode][k]=samples.reduce((n,r)=>n+r[k],0);
    }
  }
  const changes = {};
  for (const base of ['on','off']) {
    changes[base]={};
    for (const k of ['load','loss','authors95','authors99','cpu_s','peak_mib']) {
      const pairs = runs.map(r=>{
        const before=r[base][k]??r[base].latency[k];
        const after=r.adaptive[k]??r.adaptive.latency[k];
        return before===0 ? null : 100*(after-before)/before;
      });
      changes[base][k]={pairs,median:pairs.includes(null)?null:median(pairs)};
    }
  }
  summary[profile]={stats,changes};
  if (profile==='switch') {
    const timings=runs.map(({adaptive:r})=>({
      reduce:r.series.find(x=>x.reduced>0)?.t??null,
      restore:r.series.find(x=>x.restored>0)?.t??null,
    }));
    summary.switch.timings=timings;
    // Average rate between consecutive scrapes, nearest sample to each second.
    const series=[];
    for (let t=1;t<=22;t++) {
      const row={t};
      for (const mode of plan.modes) {
        row[mode]=median(runs.map(r=>{
          const points=[{t:0,prefetch:0},...r[mode].series];
          const near=at=>points.reduce((a,b)=>Math.abs(a.t-at)<Math.abs(b.t-at)?a:b);
          const a=near(t-1),b=near(t);
          return (b.prefetch-a.prefetch)/(b.t-a.t);
        }));
      }
      series.push(row);
    }
    summary.switch.series=series;
  }
}
if (summary.switch) summary.rollback=Object.fromEntries(['on','rollback'].map(mode=>[mode,read('random-6-'+mode).prefetch]));
writeFileSync(join(dir,'summary.json'),JSON.stringify(summary,null,2)+'\n');
console.log(JSON.stringify(summary,(_,v)=>typeof v==='number'?Number(v.toFixed(3)):v));
