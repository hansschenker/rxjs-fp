import { test } from 'node:test';
import assert from 'node:assert/strict';
import { mapStep, takeStep, createInterpreter, nextNotification, errorNotification, COMPLETE_NOTIFICATION } from '../dist/index.js';

const next = value => ({kind:'N',value});
const after = {kind:'afterNext'};
test('notification factories share discriminants and retain reference runtime shape',()=>{
  assert.deepEqual(nextNotification(1),{kind:'N',value:1,error:undefined});
  assert.deepEqual(errorNotification('failure'),{kind:'E',value:undefined,error:'failure'});
  assert.deepEqual(COMPLETE_NOTIFICATION,{kind:'C',value:undefined,error:undefined});
});
test('map step is a pure index transition and projection request',()=>{
  const event=Object.freeze(next(42));
  const result=mapStep(3,event);
  assert.deepEqual(result,[4,[{kind:'project',value:42,index:3}]]);
  assert.deepEqual(mapStep(3,event),result);
  assert.deepEqual(event,next(42));
});
test('map terminal events preserve index and forward terminal command',()=>{
  const error=errorNotification('failure');
  assert.deepEqual(mapStep(3,error),[3,[error]]);
  assert.equal(mapStep(3,COMPLETE_NOTIFICATION)[1][0].kind,'C');
});
test('take requests continuation after accepted value and rechecks current state',()=>{
  const step=takeStep(2);
  const [state,commands]=step(1,next('b'));
  assert.equal(state,2);
  assert.deepEqual(commands,[next('b'),{kind:'continue',event:after}]);
  assert.deepEqual(step(2,next('c')),[3,[]]);
  assert.equal(step(3,after)[1][0].kind,'C');
});
test('take count comparisons preserve fractional, NaN and Infinity behavior',()=>{
  assert.deepEqual(takeStep(NaN)(0,next(1)),[1,[]]);
  assert.deepEqual(takeStep(.5)(0,next(1)),[1,[]]);
  assert.deepEqual(takeStep(1.5)(1,after),[1,[]]);
  assert.equal(takeStep(1.5)(2,after)[1][0].kind,'C');
  assert.deepEqual(takeStep(Infinity)(100,after),[100,[]]);
});
test('interpreter commits map index before invoking a reentrant projection',()=>{
  const trace=[];
  const interpreter=createInterpreter(0,mapStep,{
    project:(n,i)=>{trace.push(['project',n,i]);if(n===1)interpreter.dispatch(next(2));return n+':'+i;},
    next:v=>trace.push(v),error:e=>trace.push(e),complete:()=>trace.push('complete')
  });
  interpreter.dispatch(next(1));interpreter.dispatch(COMPLETE_NOTIFICATION);
  assert.deepEqual(trace,[['project',1,0],['project',2,1],'2:1','1:0','complete']);
  assert.equal(interpreter.readState(),2);
});
test('interpreter continuations see state changed during delivery',()=>{
  const trace=[];
  const interpreter=createInterpreter(0,takeStep(1.5),{
    next:n=>{trace.push(n);interpreter.dispatch(next(2));},
    error:e=>trace.push(e),complete:()=>trace.push('complete')
  });
  interpreter.dispatch(next(1));
  assert.deepEqual(trace,[1,'complete']);
  assert.equal(interpreter.readState(),2);
});
test('interpreter state is independent and exceptions are left to protocol boundary',()=>{
  const failure=new Error('projection');
  const effects={project:()=>{throw failure;},next:()=>assert.fail('unexpected next'),error:()=>assert.fail('handled internally'),complete:()=>{}};
  const a=createInterpreter(0,mapStep,effects),b=createInterpreter(0,mapStep,effects);
  assert.throws(()=>a.dispatch(next(1)),e=>e===failure);
  assert.equal(a.readState(),1);assert.equal(b.readState(),0);
});
test('bounded exhaustive take traces match prefix policy for normal integer counts',()=>{
  for(let count=1;count<=8;count++)for(let length=0;length<=12;length++){
    const values=Array.from({length},(_,i)=>i);
    const trace=[];let stopped=false;
    const machine=createInterpreter(0,takeStep(count),{
      next:n=>trace.push(n),error:e=>{throw e;},complete:()=>{stopped=true;trace.push('complete');}
    });
    for(const n of values){if(stopped)break;machine.dispatch(next(n));}
    if(!stopped)machine.dispatch(COMPLETE_NOTIFICATION);
    assert.deepEqual(trace,[...values.slice(0,count),'complete']);
  }
});
