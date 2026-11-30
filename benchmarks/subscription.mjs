import { performance } from 'node:perf_hooks';
import { pathToFileURL, fileURLToPath } from 'node:url';
import { spawnSync } from 'node:child_process';
import { createRequire } from 'node:module';
import assert from 'node:assert/strict';

const require = createRequire(import.meta.url);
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
const measure = (run, count, expected) => {
  global.gc?.();
  const start=performance.now();
  const checksum=run(count);
  const duration=performance.now()-start;
  assert.equal(checksum, count*expected, 'benchmark workload changed behavior');
  return duration*1e6/count; // ns per workload iteration, not per emitted value
};
const worker = async engine => {
  let api;
  if(engine==='rxjs-7.8.2'){
    assert.equal(require('rxjs/package.json').version, '7.8.2');
    api=adaptRx(require('rxjs'));
  } else {
    api=adaptFP(engine==='base'
      ? await import(pathToFileURL(process.env.BENCH_BASELINE).href)
      : await import('../dist/index.js'));
  }
  const results={};
  for(const item of cases){
    const run=item.prepare(api);
    for(let warm=0;warm<4;warm++)measure(run,item.count,item.expected);
    results[item.name]=Array.from({length:3},()=>measure(run,item.count,item.expected));
  }
  console.log(JSON.stringify(results));
};

if(process.argv[2]==='--worker'){
  await worker(process.argv[3]);
} else {
  const engines=['current',...(process.env.BENCH_BASELINE?['base']:[]),'rxjs-7.8.2'];
  const samples=Object.fromEntries(engines.map(e=>[e,Object.fromEntries(cases.map(c=>[c.name,[]]))]));
  const rounds=3;
  // Isolate JIT feedback, caches and heap per implementation. Rotate process order per round.
  for(let round=0;round<rounds;round++){
    for(let j=0;j<engines.length;j++){
      const engine=engines[(j+round)%engines.length];
      const result=spawnSync(process.execPath,['--expose-gc',fileURLToPath(import.meta.url),'--worker',engine],{encoding:'utf8',timeout:90000});
      if(result.error||result.status!==0)throw new Error(`Benchmark worker ${engine} failed: ${result.error??result.stderr}`);
      const measured=JSON.parse(result.stdout);
      for(const item of cases)samples[engine][item.name].push(...measured[item.name]);
    }
  }
  const results=cases.map(item=>{
    const medians=Object.fromEntries(engines.map(e=>[e,Math.round(median(samples[e][item.name]))]));
    const ratio=medians.base?medians.current/medians.base:null;
    return {case:item.name,iterations:item.count,ns:medians,ratio:ratio===null?null:Number(ratio.toFixed(3))};
  });
  console.log(JSON.stringify({node:process.version,base:process.env.BENCH_BASE_SHA??null,processRounds:rounds,samplesPerEngine:rounds*3,results},null,2));
  if(process.env.BENCH_BASELINE){
    const regressions=results.filter(r=>r.ratio>1.75 && r.ns.current-r.ns.base>150);
    if(regressions.length){console.error('Subscription-cost regression (>75% and >150 ns/iteration):',regressions);process.exitCode=1;}
  }
}
