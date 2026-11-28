import itertools,json
from .store import one,rows
SCHEMA='''
CREATE TABLE IF NOT EXISTS restart_policies(service TEXT PRIMARY KEY,min_available INTEGER,capacity INTEGER,cooldown INTEGER);
CREATE TABLE IF NOT EXISTS restart_credits(service TEXT PRIMARY KEY,used INTEGER,revision INTEGER);
CREATE TABLE IF NOT EXISTS restart_decisions(id TEXT PRIMARY KEY,service TEXT,pod TEXT,uid TEXT,window_revision INTEGER,at INTEGER,status TEXT,receipt TEXT);
CREATE TABLE IF NOT EXISTS service_members(service TEXT,pod TEXT,uid TEXT,state TEXT,PRIMARY KEY(service,pod));
CREATE TABLE IF NOT EXISTS domain_change_permits(event_id TEXT PRIMARY KEY,service TEXT,decision TEXT,detail TEXT);
'''
# domain-change-permit: 离线归属变更许可。工单状态机:pending(未发起,计原地域)->in_flight(已发起未回执;
# 须停流工单在途不计入任一地域,可不停流工单回执前仍计原地域)->completed(回执后计目标地域)。
# 同波工单发起与回执可任意交错,故一波的可达状态为每张工单三态的笛卡尔积;任一状态下任一地域
# 失效后的幸存数都不得低于 restart_policies.min_available。波数不超过请求上限,签出的方案在
# (波数更少,全程最坏幸存数更高)两个维度上非支配。
PERMIT_ORDER_STATES=(0,1,2)  # 0=pending 1=in_flight 2=completed

def _permit_deny(service,reason,**extra):
    r={'decision':'permit_denied','service':service,'reason':reason}
    r.update(extra)
    return r

def _set_partitions(items):
    if not items:
        yield []
        return
    first,rest=items[0],items[1:]
    for part in _set_partitions(rest):
        for i in range(len(part)):
            yield part[:i]+[[first]+part[i]]+part[i+1:]
        yield [[first]]+part

def _plan_key(plan):
    return json.dumps([[o['id'] for o in wave] for wave in plan],sort_keys=True)

def _wave_worst(base,wave,domains):
    # base: 波次开始时 active 实例的地域放置(前序波次工单均已交割)。
    # 返回 (最坏幸存数, 见证);见证在同一幸存数下优先取在途最多、已完成最多、组合与地域字典序最小者,保证确定性。
    best=None
    for combo in itertools.product(PERMIT_ORDER_STATES,repeat=len(wave)):
        placed=dict(base)
        for o,st in zip(wave,combo):
            if st==2:placed[o['pod']]=o['to']
            elif st==1 and o['drain']:placed.pop(o['pod'],None)
        counts={}
        for dom in placed.values():counts[dom]=counts.get(dom,0)+1
        total=sum(counts.values())
        inflight=sum(1 for s in combo if s==1)
        done=sum(1 for s in combo if s==2)
        for d in domains:
            surv=total-counts.get(d,0)
            key=(surv,-inflight,-done,combo,d)
            if best is None or key<best[0]:
                witness={'domain':d,'survivors':surv,
                         'pending':[o['id'] for o,s in zip(wave,combo) if s==0],
                         'in_flight':[o['id'] for o,s in zip(wave,combo) if s==1],
                         'completed':[o['id'] for o,s in zip(wave,combo) if s==2]}
                best=(key,surv,witness)
    return best[1],best[2]

def _evaluate_plan(placement,plan,domains,floor):
    base=dict(placement)
    worst=None;feasible=True;first_fail=None;details=[]
    for idx,wave in enumerate(plan):
        w,witness=_wave_worst(base,wave,domains)
        details.append({'wave':idx+1,'orders':[o['id'] for o in wave],'worst':witness})
        if worst is None or w<worst:worst=w
        if feasible and w<floor:
            feasible=False
            first_fail={'wave':idx+1,'orders':[o['id'] for o in wave],'worst':witness}
        for o in wave:base[o['pod']]=o['to']
    return worst,feasible,details,first_fail

def _domain_change_permit(db,x):
    svc=x.get('service')
    p=one(db,'SELECT * FROM restart_policies WHERE service=?',(svc,)) if svc else None
    if not p:return _permit_deny(svc,'no_policy')
    floor=p['min_available']
    max_waves=x.get('max_waves')
    if not isinstance(max_waves,int) or isinstance(max_waves,bool) or max_waves<1:
        return _permit_deny(svc,'invalid_waves')
    members=x.get('members');orders=x.get('orders')
    if not isinstance(members,list) or not isinstance(orders,list) or not all(isinstance(m,dict) for m in members) or not all(isinstance(o,dict) for o in orders):
        return _permit_deny(svc,'invalid_request')
    if not orders:return _permit_deny(svc,'empty_orders')
    if len(orders)>4:return _permit_deny(svc,'too_many_orders',count=len(orders))
    current={m['pod']:m for m in rows(db,'SELECT * FROM service_members WHERE service=?',(svc,))}
    placement={};listed=set()
    for m in members:
        pod=m.get('pod');cur=current.get(pod)
        if not pod or pod in listed or not cur or cur['uid']!=m.get('uid') or not m.get('domain'):
            return _permit_deny(svc,'member_mismatch',pod=pod)
        listed.add(pod)
        if cur['state']=='active':placement[pod]=m['domain']
    missing=sorted(pod for pod,m in current.items() if m['state']=='active' and pod not in listed)
    if missing:return _permit_deny(svc,'member_domain_missing',missing=missing)
    norm=[];used_pods=set();used_ids=set()
    for o in orders:
        oid=o.get('id');pod=o.get('pod');cur=current.get(pod)
        if not oid or oid in used_ids:return _permit_deny(svc,'invalid_order',pod=pod)
        used_ids.add(oid)
        if not cur or cur['uid']!=o.get('uid'):return _permit_deny(svc,'member_mismatch',pod=pod)
        if cur['state']!='active':return _permit_deny(svc,'order_target_not_active',pod=pod)
        if pod in used_pods:return _permit_deny(svc,'duplicate_order_instance',pod=pod)
        used_pods.add(pod)
        src=o.get('from');dst=o.get('to')
        if not src or not dst or src==dst or src!=placement[pod]:
            return _permit_deny(svc,'order_source_mismatch',pod=pod)
        norm.append({'id':oid,'pod':pod,'from':src,'to':dst,'drain':bool(o.get('drain'))})
    norm.sort(key=lambda o:o['id'])
    domains=sorted(set(placement.values())|{o['from'] for o in norm}|{o['to'] for o in norm})
    evaluated=[]
    for blocks in _set_partitions(norm):
        if not blocks or len(blocks)>max_waves:continue
        for perm in itertools.permutations(blocks):
            plan=[sorted(w,key=lambda o:o['id']) for w in perm]
            worst,feasible,details,first_fail=_evaluate_plan(placement,plan,domains,floor)
            evaluated.append({'plan':plan,'waves':len(plan),'worst':worst,'feasible':feasible,'details':details,'first_fail':first_fail})
    frontier=[c for c in evaluated if c['feasible'] and not any(
        o is not c and o['feasible'] and o['waves']<=c['waves'] and o['worst']>=c['worst'] and (o['waves']<c['waves'] or o['worst']>c['worst'])
        for o in evaluated)]
    if frontier:
        frontier.sort(key=lambda e:(e['waves'],-e['worst'],_plan_key(e['plan'])))
        return {'decision':'permit_issued','service':svc,'min_available':floor,'max_waves':max_waves,
                'plans':[{'waves':e['waves'],'worst_survivors':e['worst'],'wave_details':e['details']} for e in frontier]}
    evidence=[]
    for k in sorted({e['waves'] for e in evaluated}):
        group=[e for e in evaluated if e['waves']==k]
        best=max(group,key=lambda e:e['worst'])
        best=min((e for e in group if e['worst']==best['worst']),key=lambda e:_plan_key(e['plan']))
        evidence.append({'waves':k,'achievable_worst':best['worst'],'shortfall':floor-best['worst'],'witness':best['first_fail']})
    return _permit_deny(svc,'infeasible',min_available=floor,max_waves=max_waves,evidence=evidence)
def handle(db,x):
    op=x['op']
    if op=='policy':
        if x['capacity']<1 or x['min_available']<1:return {'decision':'invalid_policy'}
        db.execute('INSERT INTO restart_policies VALUES(?,?,?,?) ON CONFLICT(service) DO UPDATE SET min_available=excluded.min_available,capacity=excluded.capacity,cooldown=excluded.cooldown',(x['service'],x['min_available'],x['capacity'],x['cooldown']))
        db.execute('INSERT OR IGNORE INTO restart_credits VALUES(?,0,1)',(x['service'],))
        return {'decision':'policy_active'}
    if op=='member':
        old=one(db,'SELECT * FROM service_members WHERE service=? AND pod=?',(x['service'],x['pod']))
        if old and old['uid']==x['uid'] and old['state']==x['state']:return {'decision':'reused'}
        db.execute('INSERT INTO service_members VALUES(?,?,?,?) ON CONFLICT(service,pod) DO UPDATE SET uid=excluded.uid,state=excluded.state',(x['service'],x['pod'],x['uid'],x['state']))
        return {'decision':'member_recorded'}
    if op=='credit-reserve':
        p=one(db,'SELECT * FROM restart_policies WHERE service=?',(x['service'],))
        w=one(db,'SELECT * FROM health_windows WHERE pod=?',(x['pod'],))
        source=one(db,'SELECT * FROM probe_sources WHERE id=?',(w['source'],)) if w else None
        if not p or not w or not source or source['epoch']!=w['source_epoch'] or source['uid']!=w['uid'] or w['uid']!=x['uid'] or w['status']!='failed':return {'decision':'health_not_confirmed'}
        used=one(db,"SELECT COUNT(*) n FROM restart_decisions WHERE service=? AND status IN ('reserved','settled')",(x['service'],))['n']
        existing=one(db,"SELECT 1 FROM restart_decisions WHERE pod=? AND uid=? AND window_revision=? AND status IN ('reserved','settled')",(x['pod'],x['uid'],w['revision']))
        member=one(db,'SELECT * FROM service_members WHERE service=? AND pod=?',(x['service'],x['pod']))
        available=one(db,"SELECT COUNT(*) n FROM service_members WHERE service=? AND state='active'",(x['service'],))['n']
        if existing or not member or member['uid']!=x['uid'] or member['state']!='active' or used>=p['capacity'] or available-used-1<p['min_available']:
            return {'decision':'availability_budget_denied'}
        db.execute('INSERT INTO restart_decisions VALUES(?,?,?,?,?,?,?,?)',(x['id'],x['service'],x['pod'],x['uid'],w['revision'],x['at'],'reserved',None))
        db.execute('UPDATE restart_credits SET used=used+1,revision=revision+1 WHERE service=?',(x['service'],))
        return {'decision':'reserved','window_revision':w['revision']}
    if op=='restart-settle':
        d=one(db,'SELECT * FROM restart_decisions WHERE id=?',(x['id'],))
        w=one(db,'SELECT * FROM health_windows WHERE pod=?',(d['pod'],)) if d else None
        source=one(db,'SELECT * FROM probe_sources WHERE id=?',(w['source'],)) if w else None
        drained=one(db,"SELECT * FROM drain_cases WHERE restart_id=? AND uid=? AND status='drained'",(x['id'],x['old_uid'])) if d else None
        if not d or d['status']!='reserved' or not drained or not w or not source or source['epoch']!=w['source_epoch'] or source['uid']!=w['uid'] or w['uid']!=x['old_uid'] or w['revision']!=d['window_revision'] or not x.get('new_uid') or x['new_uid']==x['old_uid']:
            return {'decision':'stale_restart_receipt'}
        db.execute("UPDATE restart_decisions SET status='settled',receipt=? WHERE id=?",(x['receipt'],x['id']))
        db.execute("UPDATE health_windows SET uid=?,status='suspect',revision=revision+1 WHERE pod=?",(x['new_uid'],d['pod']))
        db.execute("UPDATE service_members SET uid=?,state='recovering' WHERE service=? AND pod=? AND uid=?",(x['new_uid'],d['service'],d['pod'],x['old_uid']))
        return {'decision':'restart_settled'}
    if op=='cooldown-release':
        d=one(db,'SELECT * FROM restart_decisions WHERE id=?',(x['id'],))
        p=one(db,'SELECT * FROM restart_policies WHERE service=?',(d['service'],)) if d else None
        w=one(db,'SELECT * FROM health_windows WHERE pod=?',(d['pod'],)) if d else None
        completed=one(db,"SELECT 1 FROM drain_cases WHERE restart_id=? AND status='complete'",(x['id'],)) if d else None
        member=one(db,'SELECT * FROM service_members WHERE service=? AND pod=?',(d['service'],d['pod'])) if d else None
        if not d or d['status']!='settled' or not p or not w or w['status']!='healthy' or not completed or not member or member['uid']!=w['uid'] or member['state']!='active' or x['at']<d['at']+p['cooldown']:
            return {'decision':'cooldown_blocked'}
        db.execute("UPDATE restart_decisions SET status='released' WHERE id=?",(x['id'],))
        db.execute('UPDATE restart_credits SET used=used-1,revision=revision+1 WHERE service=?',(d['service'],))
        return {'decision':'credit_restored'}
    if op=='domain-change-permit':
        result=_domain_change_permit(db,x)
        db.execute('INSERT INTO domain_change_permits VALUES(?,?,?,?)',(x['event_id'],x.get('service'),result['decision'],json.dumps(result,sort_keys=True,ensure_ascii=False)))
        return result
    return {'decision':'unknown_operation'}
