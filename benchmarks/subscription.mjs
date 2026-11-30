import { performance } from 'node:perf_hooks';
import { pathToFileURL } from 'node:url';
import { createRequire } from 'node:module';
import assert from 'node:assert/strict';
import * as fp from '../dist/index.js';

const require = createRequire(import.meta.url);
assert.equal(require('rxjs/package.json').version, '7.8.2');
const rx = require('rxjs');
const adaptFP = library => ({
  subscription: library.createSubscription,
  subscribe: library.subscribe,
  of: library.of, map: library.map, take: library.take, pipe: library.pipe
});
const adaptRx = library => ({
  subscription: initial => new library.Subscription(initial),
  subscribe: (source, observer) => source.subscribe(observer),
  of: library.of, map: library.map, take: library.take, pipe: library.pipe
});
const engines = [
  { name: 'current', api: adaptFP(fp) },
  ...(process.env.BENCH_BASELINE ? [{ name: 'base', api: adaptFP(await import(pathToFileURL(process.env.BENCH_BASELINE).href)) }] : []),
  { name: 'rxjs-7.8.2', api: adaptRx(rx) }
];

const isClosed = s => typeof s.closed === 'function' ? s.closed() : s.closed;
const noop = () => {};
const cases = [
  { name: 'allocate-empty', count: 100000, expected: 1,
    prepare: a => n => { let sum=0; for(let i=0;i<n;i++) sum += !isClosed(a.subscription()); return sum; } },
  { name: 'allocate-dispose', count: 100000, expected: 1,
    prepare: a => n => { let sum=0; for(let i=0;i<n;i++){const s=a.subscription();s.unsubscribe();sum+=isClosed(s);}return sum; } },
  { name: 'single-child', count: 50000, expected: 1,
    prepare: a => n => { let sum=0; for(let i=0;i<n;i++){const p=a.subscription(),c=a.subscription(noop);p.add(c);p.unsubscribe();sum+=isClosed(c);}return sum; } },
  { name: 'eight-children', count: 12000, expected: 8,
    prepare: a => n => { let sum=0; for(let i=0;i<n;i++){const p=a.subscription();for(let j=0;j<8;j++)p.add(a.subscription(()=>{sum++;}));p.unsubscribe();}return sum; } },
  { name: 'of-subscribe', count: 50000, expected: 6,
    prepare: a => { const source=a.of(1,2,3);return n=>{let sum=0;const observer={next:v=>{sum+=v;}};for(let i=0;i<n;i++)a.subscribe(source,observer);return sum;}; } },
  { name: 'map-take', count: 30000, expected: 6,
    prepare: a => { const source=a.pipe(a.map(v=>v*2),a.take(2))(a.of(1,2,3,4));return n=>{let sum=0;const observer={next:v=>{sum+=v;}};for(let i=0;i<n;i++)a.subscribe(source,observer);return sum;}; } },
  { name: 'eight-operators', count: 10000, expected: 30,
    prepare: a => { const source=a.pipe(...Array.from({length:8},()=>a.map(v=>v+1)))(a.of(1,2,3));return n=>{let sum=0;const observer={next:v=>{sum+=v;}};for(let i=0;i<n;i++)a.subscribe(source,observer);return sum;}; } },
  { name: 'dense-map-take', count: 4000, expected: 128,
    prepare: a => { const source=a.pipe(a.map(v=>v*2),a.take(64))(a.of(...Array(128).fill(1)));return n=>{let sum=0;const observer={next:v=>{sum+=v;}};for(let i=0;i<n;i++)a.subscribe(source,observer);return sum;}; } }
];

const median = xs => [...xs].sort((a,b)=>a-b)[Math.floor(xs.length/2)];
const rounds = 7;
const measure = (run, count, expected) => {
  global.gc?.();
  const start=performance.now();
  const checksum=run(count);
  const duration=performance.now()-start;
  assert.equal(checksum, count*expected, 'benchmark workload changed behavior');
  return duration*1e6/count; // ns per workload iteration, not per emitted value
};
const results=[];
for(const item of cases){
  const samples = engines.map(e=>({name:e.name,run:item.prepare(e.api),times:[]}));
  for(const s of samples)for(let warm=0;warm<3;warm++)measure(s.run,item.count,item.expected);
  // Rotate measurement order within one process and runner, rather than comparing machines.
  for(let round=0;round<rounds;round++){
    for(let j=0;j<samples.length;j++){
      const s=samples[(j+round)%samples.length];
      s.times.push(measure(s.run,item.count,item.expected));
    }
  }
  const medians=Object.fromEntries(samples.map(s=>[s.name,Math.round(median(s.times))]));
  const ratio=medians.base ? medians.current/medians.base : null;
  results.push({case:item.name,iterations:item.count,ns:medians,ratio:ratio===null?null:Number(ratio.toFixed(3))});
}
console.log(JSON.stringify({node:process.version,base:process.env.BENCH_BASE_SHA??null,rounds,results},null,2));
if(process.env.BENCH_BASELINE){
  // Intentionally conservative initial gate: relative and absolute thresholds, not wall-clock SLAs.
  // Calibrate using repeated CI runs; keep all measurements visible even when the gate passes.
  const regressions=results.filter(r=>r.ratio>1.75 && r.ns.current-r.ns.base>150);
  if(regressions.length){console.error('Subscription-cost regression (>75% and >150 ns/iteration):',regressions);process.exitCode=1;}
}
