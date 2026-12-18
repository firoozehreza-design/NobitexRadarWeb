const $=id=>document.getElementById(id);
let allSignals=[], countdown=600;
const fmt=(n,d=2)=>Number(n||0).toLocaleString('en-US',{maximumFractionDigits:d});
const money=n=>fmt(n, n<1?8:2);
function time(ts){return ts?new Date(ts*1000).toLocaleString('fa-IR',{dateStyle:'short',timeStyle:'short'}):'—'}
function render(){
 const q=$('search').value.trim().toLowerCase(), quote=$('quote').value, min=Number($('minScore').value);
 const list=allSignals.filter(x=>(!q||x.symbol.toLowerCase().includes(q))&&(!quote||x.quote.toUpperCase()===quote)&&x.score>=min);
 $('rowCount').textContent=list.length.toLocaleString('fa-IR')+' مورد';
 $('strongCount').textContent=allSignals.filter(x=>x.score>=70).length.toLocaleString('fa-IR');
 $('rows').innerHTML=list.length?list.map((x,i)=>`<tr>
 <td><span class="coin">${x.base.toUpperCase()}</span><span class="sub">${x.quote.toUpperCase()} · ${x.symbol.toUpperCase()}</span></td>
 <td><span class="score ${x.score>=75?'good':x.score>=60?'warn':'bad'}">${fmt(x.score,0)}<span class="scorebar"><i style="width:${Math.min(100,x.score)}%"></i></span></span></td>
 <td>${money(x.price)}</td><td>${money(x.entry_low)} – ${money(x.entry_high)}</td><td class="bad">${money(x.stop)}</td><td class="good">${money(x.target1)}</td>
 <td class="good">+${fmt(x.expected_pct)}٪</td><td class="warn">${fmt(x.risk_pct)}٪</td>
 <td><button class="detail-btn" onclick="showDetail(${i},'${x.symbol}')">تحلیل</button></td></tr>`).join(''):'<tr><td colspan="9" class="empty">در این فیلتر سیگنالی وجود ندارد. ممکن است هنوز اولین اسکن کامل نشده باشد.</td></tr>';
 window.visible=list;
}
window.showDetail=(i,sym)=>{
 const x=window.visible[i];if(!x)return;
 $('detail').classList.remove('hidden');
 $('detail').innerHTML=`<h3>تحلیل ${x.symbol.toUpperCase()} <span class="sub">امتیاز ${fmt(x.score,0)} از ۱۰۰ · اطمینان ${x.confidence}</span></h3>
 <div class="detail-grid">
 <div class="metric"><small>امتیاز تکنیکال</small><b>${fmt(x.technical,1)}</b></div>
 <div class="metric"><small>امتیاز بنیادی</small><b>${fmt(x.fundamental,1)}</b></div>
 <div class="metric"><small>نقدشوندگی</small><b>${fmt(x.liquidity,1)}</b></div>
 <div class="metric"><small>بازده بالقوه تا هدف ۱</small><b class="good">+${fmt(x.expected_pct)}٪</b></div>
 <div class="metric"><small>ورود پایین</small><b>${money(x.entry_low)}</b></div><div class="metric"><small>ورود بالا</small><b>${money(x.entry_high)}</b></div>
 <div class="metric"><small>حد ضرر</small><b class="bad">${money(x.stop)}</b></div><div class="metric"><small>هدف دوم</small><b class="good">${money(x.target2)}</b></div></div>
 <h4>دلایل و ملاحظات</h4><div class="reasons">${(x.reasons||[]).map(t=>'• '+t).join('<br>')}</div>
 <p class="sub">این سطوح بر مبنای ATR و داده کندل ۵ دقیقه محاسبه شده‌اند؛ قبل از ورود، قیمت لحظه‌ای و اسپرد را بررسی کن. سیگنال منقضی یا بازار کم‌عمق را نادیده بگیر.</p>`;
 $('detail').scrollIntoView({behavior:'smooth',block:'start'});
};
async function load(){
 try{
  const [s,st]=await Promise.all([fetch('/api/signals?min_score=0&limit=300').then(r=>r.json()),fetch('/api/status').then(r=>r.json())]);
  allSignals=s.signals||[];$('marketCount').textContent=(st.markets_seen||0).toLocaleString('fa-IR');$('analysedCount').textContent=(st.analysed||0).toLocaleString('fa-IR');
  $('lastScan').textContent=time(st.last_scan||s.timestamp);$('live').textContent=st.last_error?'خطا در دریافت داده':'متصل به سرور';
  $('live').style.color=st.last_error?'#ff667a':'#29c58a';$('live').style.borderColor=st.last_error?'#743443':'#27634f';
  $('live').title=st.last_error||((st.failed||0)>0?`خطای ${st.failed} بازار؛ نمونه: ${(st.failure_samples||[]).map(x=>x.market+': '+x.error).join(' | ')}`:'');
  if((st.failed||0)>0) $('live').textContent=`متصل · ${st.failed} بازار ناموفق`;
  render();
 }catch(e){$('live').textContent='عدم اتصال به سرور';}
}
$('scanBtn').onclick=async()=>{ $('scanBtn').disabled=true;$('scanBtn').textContent='در حال اسکن…';try{let r=await fetch('/api/scan',{method:'POST'});if(!r.ok)throw Error(await r.text());await load()}catch(e){alert('اسکن انجام نشد: '+e.message)}finally{$('scanBtn').disabled=false;$('scanBtn').textContent='اسکن همین الان'}};
['search','quote','minScore'].forEach(id=>$(id).addEventListener(id==='search'?'input':'change',render));
setInterval(()=>{if($('autoRefresh').checked)load();},30000);
setInterval(()=>{countdown--;if(countdown<=0)countdown=600;$('nextScan').textContent=Math.floor(countdown/60).toLocaleString('fa-IR')+':'+String(countdown%60).padStart(2,'0').replace(/\d/g,d=>'۰۱۲۳۴۵۶۷۸۹'[d]);},1000);
load();
