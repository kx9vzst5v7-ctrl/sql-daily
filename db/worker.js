// 브라우저 안에서 PostgreSQL(PGlite)을 돌리는 작업자. 오래 걸리는 쿼리는 화면 쪽에서 이 작업자를 끝낸다
import {PGlite} from "./index.js";
const gz=async(f,type)=>new Response((await fetch(new URL(f,import.meta.url)).then(r=>{if(!r.ok)throw Error(f+" "+r.status);return r.body})).pipeThrough(new DecompressionStream("gzip")),{headers:{"content-type":type}});
// Oracle에 있고 PostgreSQL에 없는 함수
const ORA=`CREATE SCHEMA ora;
CREATE TABLE ora.dual(dummy VARCHAR(1));INSERT INTO ora.dual VALUES('X');
CREATE FUNCTION ora.nvl(anycompatible,anycompatible) RETURNS anycompatible LANGUAGE sql IMMUTABLE AS 'SELECT COALESCE($1,$2)';
CREATE FUNCTION ora.nvl2(anyelement,anycompatible,anycompatible) RETURNS anycompatible LANGUAGE sql IMMUTABLE AS 'SELECT CASE WHEN $1 IS NOT NULL THEN $2 ELSE $3 END';
CREATE FUNCTION ora.instr(text,text) RETURNS numeric LANGUAGE sql IMMUTABLE AS 'SELECT strpos($1,$2)::numeric';
CREATE FUNCTION ora.add_months(date,numeric) RETURNS date LANGUAGE sql IMMUTABLE AS 'SELECT ($1+make_interval(months=>$2::int))::date';
CREATE FUNCTION ora.last_day(date) RETURNS date LANGUAGE sql IMMUTABLE AS $$SELECT (date_trunc('month',$1::timestamp)+interval '1 month -1 day')::date$$;
CREATE FUNCTION ora.trunc(date) RETURNS date LANGUAGE sql IMMUTABLE AS 'SELECT $1';
CREATE FUNCTION ora.to_char(numeric) RETURNS text LANGUAGE sql IMMUTABLE AS 'SELECT $1::text';
CREATE FUNCTION ora.to_number(text) RETURNS numeric LANGUAGE sql IMMUTABLE AS 'SELECT $1::numeric';`;
const oracle=q=>q.replace(/('(?:[^']|'')*'|"[^"]*"|--[^\n]*|\/\*[\s\S]*?\*\/)|\b(MINUS|SYSDATE|VARCHAR2|NUMBER)\b/gi,(m,keep,w)=>keep?m:{MINUS:"EXCEPT",SYSDATE:"CURRENT_DATE",VARCHAR2:"VARCHAR",NUMBER:"NUMERIC"}[w.toUpperCase()]);
const raw=x=>x,num=x=>String(+(+x).toFixed(6)),OPT={rowMode:"array",parsers:{1082:raw,1114:x=>x.replace(/ 00:00:00$/,""),1184:raw,1700:num,20:num,21:num,23:num,700:num,701:num}};
let db,seed;
const reset=()=>db.exec("ROLLBACK;DROP SCHEMA IF EXISTS public CASCADE;CREATE SCHEMA public;SET search_path=public,ora;"+seed);
const run=async q=>{
  const r=await db.exec(oracle(q),OPT);
  if(!r.length)throw Error("EMPTY");
  const x=r[r.length-1];
  return x.fields.length?{cols:x.fields.map(f=>f.name.toUpperCase()),rows:x.rows.slice(0,200),n:x.rows.length}:{cols:[],rows:[],n:x.affectedRows||0};
};
const key=(r,ord)=>{const k=r.rows.map(x=>JSON.stringify(x));return JSON.stringify([r.n,ord?k:k.sort()])};
const todo={
  async init(m){
    const [w,i,d]=await Promise.all([gz("pglite.wasm.gz","application/wasm"),gz("initdb.wasm.gz","application/wasm"),gz("pglite.data.gz","application/octet-stream")]);
    const [pgliteWasmModule,initdbWasmModule,fsBundle]=await Promise.all([w.arrayBuffer().then(b=>WebAssembly.compile(b)),i.arrayBuffer().then(b=>WebAssembly.compile(b)),d.blob()]);
    db=await PGlite.create({pgliteWasmModule,initdbWasmModule,fsBundle});seed=m.seed;
    await db.exec(ORA);await reset();
  },
  reset,
  free:m=>run(m.sql),
  // 매번 처음 데이터로 되돌린 뒤 내 쿼리와 정답 쿼리의 결과를 비교한다
  async check(m){
    try{
      await reset();let mine=await run(m.sql);
      if(m.chk){const n=mine.n,dml=!mine.cols.length;mine=await run(m.chk);if(dml)mine.changed=n}
      await reset();let ans=await run(m.ans);if(m.chk)ans=await run(m.chk);
      return {...mine,ok:mine.cols.length===ans.cols.length&&key(mine,m.ord)===key(ans,m.ord),want:{n:ans.n,cols:ans.cols.length},same:key(mine,0)===key(ans,0)};
    }finally{await reset()}
  }
};
onmessage=async({data:m})=>{try{postMessage({id:m.id,r:await todo[m.do](m)||{}})}catch(e){postMessage({id:m.id,e:e.message||String(e)})}};
