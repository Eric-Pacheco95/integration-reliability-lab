import {decide, maxAttempts} from './policy.js';
const $ = id => document.getElementById(id);
const sequences = {rate:[429,503,201], timeout:[0,200], failure:[503,503,503,503], invalid:[400], ok:[201]};
let event, elapsed, count, state, delay;
function log(title, detail) {
  const row=document.createElement('li'), t=document.createElement('time');
  const desc=document.createElement('div'), b=document.createElement('b');
  t.textContent='+'+elapsed+'s';
  b.textContent=title;
  desc.append(b);
  const note=document.createElement('span');
  note.textContent=detail;
  desc.append(note);
  row.append(t,desc);
  if (state !== 'empty') $('timeline').prepend(row);
  $('message').textContent=detail;
  $('state').textContent=state;
  $('time').textContent=elapsed+'s';
  $('attempt').textContent=count+' / '+maxAttempts;
  $('next').hidden=state!=='pending';
  $('replay').hidden=state!=='dead';
  $('next').textContent=delay?'Retry at +'+(elapsed+delay)+'s':'Deliver event';
}
function reset() {
  event=null; elapsed=0; count=0; state='empty'; delay=0;
  $('timeline').replaceChildren();
  $('scenario').disabled=false;
  $('send').textContent='Submit test event';
  log('Ready for input','Choose a response sequence and submit a test event.');
}
function submit() {
  const id=$('event-id').value, raw=$('payload').value;
  try {
    const data=JSON.parse(raw);
    if (!data || typeof data!=='object' || Array.isArray(data) || new TextEncoder().encode(raw).length>262144)
      throw new Error();
  } catch {return log('Invalid event','Enter a JSON object up to 256 KiB.');}
  if (!/^[A-Za-z0-9._:-]{1,120}$/.test(id)) return log('Invalid key','Use letters, digits, periods, colons, hyphens or underscores.');
  if (event) {
    if (event.id!==id) return log('Single-event simulation','Reset to try a different key.');
    if (event.raw!==raw) return log('409 · Conflict','This key already belongs to a different payload. The first event stays intact.');
    return log('200 · Duplicate','Same key and bytes. No additional event entered the queue.');
  }
  event={id,raw,sequence:sequences[$('scenario').value]};
  $('scenario').disabled=true;
  $('send').textContent='Resubmit event';
  state='pending';
  log('202 · Accepted',id+' is queued.');
}
function next() {
  if (state!=='pending') return;
  elapsed+=delay;
  const code=event.sequence[count++];
  const decision=decide(code,count,code===429?'5':'');
  state=decision.state;
  delay=decision.delayMs/1000;
  const message=state==='delivered'?'Receiver confirmed delivery. Further submissions of these bytes are duplicates.'
    :state==='dead'?'Automatic delivery stopped. Replay simulates a repaired receiver with the original payload and key.'
    :(code===429?'Receiver requested a five-second wait. ':'')+'Retry in '+delay+'s using the same key.';
  log((code?'HTTP '+code:'Timeout')+' · Attempt '+count,message);
}
$('send').onclick=submit;
$('next').onclick=next;
$('reset').onclick=reset;
$('replay').onclick=()=>{
  if (state!=='dead') return;
  event.sequence=[201];state='pending';count=0;delay=0;
  log('Requeued after repair','Original event restored. Deliver it to a healthy receiver.');
};
reset();
submit();
next();
