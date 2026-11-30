import { test } from 'node:test';
import assert from 'node:assert/strict';
import * as compat from 'rxjs-fp/compat-7.8.2';
import * as fp from '../dist/index.js';
import { compatibilityCases } from './compatibility-cases.mjs';

for(const item of compatibilityCases)test('compat baseline: '+item.name,async()=>{
  assert.deepEqual(await item.run(compat),item.expected);
});

test('FP conversions are lazy, preserve producer identity and use the same execution core',()=>{
  let starts=0;
  const producer=fp.createObservable(s=>{starts++;s.next(42);s.complete();});
  const wrapped=compat.fromFP(producer);
  assert.equal(compat.toFP(wrapped),producer);assert.equal(starts,0);
  const trace=[];fp.subscribe(compat.toFP(wrapped.pipe(compat.map(n=>n+1))),n=>trace.push(n));
  wrapped.subscribe(n=>trace.push(n));
  assert.deepEqual(trace,[43,42]);assert.equal(starts,2);
  assert.equal(compat.fromFP(fp.EMPTY),compat.EMPTY);
  assert.equal(compat.toFP(compat.EMPTY),fp.EMPTY);
});

test('primary API remains callable and does not expose compatibility constructors',()=>{
  assert.equal(typeof fp.of(1),'function');
  assert.equal('Observable' in fp,false);
  assert.equal('Subscription' in fp,false);
  assert.equal(typeof compat.of(1).subscribe,'function');
  assert.equal(compat.config,fp.config);
});

test('compatibility producer identity is private and copied facade objects are not registered',()=>{
  const wrapped=compat.of(1);
  assert.deepEqual(Object.getOwnPropertySymbols(wrapped),[]);
  assert.throws(()=>compat.toFP({...wrapped}),TypeError);
  assert.throws(()=>compat.toFP(Object.create(wrapped)),TypeError);
  assert.equal(typeof compat.toFP(wrapped),'function');
});
