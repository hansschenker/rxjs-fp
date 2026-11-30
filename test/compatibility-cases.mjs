import assert from 'node:assert/strict';

export const compatibilityCases = [
  {
    name:'Observable constructor, zero-operator pipe and instance subscription',
    expected:[true,true,0,1,2,'complete','cleanup',true],
    run:a=>{
      const trace=[];let starts=0;
      const source=new a.Observable(s=>{starts++;s.next(1);s.next(2);s.complete();return()=>trace.push('cleanup');});
      const result=source.pipe();
      trace.push(source instanceof a.Observable,result===source,starts);
      const sub=result.subscribe(n=>trace.push(n),undefined,()=>trace.push('complete'));
      trace.push(sub instanceof a.Subscription && sub.closed);
      assert.equal(starts,1);
      return trace;
    }
  },
  {
    name:'instance pipe uses operators, static create and shared EMPTY',
    expected:[true,true,'2','4','complete'],
    run:a=>{
      const trace=[];
      const empty=a.of(1).pipe(a.take(0));
      const source=a.Observable.create(s=>{for(let i=1;!s.closed&&i<=4;i++)s.next(i);s.complete();});
      const result=source.pipe(a.map(n=>n*2),a.take(2),a.map(String));
      trace.push(empty===a.EMPTY,result instanceof a.Observable);
      result.subscribe({next:n=>trace.push(n),complete:()=>trace.push('complete')});
      return trace;
    }
  },
  {
    name:'Subscription constructor ownership and EMPTY',
    expected:[true,true,false,'child',true,true,'late'],
    run:a=>{
      const trace=[];
      const p=new a.Subscription(),c=new a.Subscription(()=>trace.push('child'));
      trace.push(p instanceof a.Subscription,c instanceof a.Subscription,p.closed);
      p.add(c);p.unsubscribe();trace.push(c.closed,a.Subscription.EMPTY.closed);
      a.Subscription.EMPTY.add(()=>trace.push('late'));
      return trace;
    }
  },
  {
    name:'Subscriber raw and deprecated create factories',
    expected:[true,true,1,'complete',true,true,2,'safe complete',true],
    run:a=>{
      const trace=[];
      const raw=new a.Subscriber({next:n=>trace.push(n),error:e=>trace.push(e),complete:()=>trace.push('complete')});
      trace.push(raw instanceof a.Subscriber,raw instanceof a.Subscription);
      a.of(1).subscribe(raw);trace.push(raw.isStopped,raw.closed);
      const safe=a.Subscriber.create(n=>trace.push(n),undefined,()=>trace.push('safe complete'));
      a.of(2).subscribe(safe);trace.push(safe.closed);
      return trace;
    }
  },
  {
    name:'method forEach and toPromise honor configured constructor',
    expected:['configured',2,'explicit',3,4,undefined],
    run:async a=>{
      const trace=[];const previous=a.config.Promise;
      try{
        a.config.Promise=function Configured(executor){trace.push('configured');return new Promise(executor);};
        function Explicit(executor){trace.push('explicit');return new Promise(executor);}
        trace.push(await a.of(1,2).toPromise());await a.of(3,4).forEach(n=>trace.push(n),Explicit);
        a.config.Promise=undefined;trace.push(await a.EMPTY.toPromise());return trace;
      }finally{a.config.Promise=previous;}
    }
  }
];
