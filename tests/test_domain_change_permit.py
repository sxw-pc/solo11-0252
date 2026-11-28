import json,tempfile,unittest
from pathlib import Path
from probecourt.store import connect,run,replay,one,rows
ROOT=Path(__file__).resolve().parents[1]
FIXTURE=ROOT/'fixtures'/'domain_change_permit.json'
FOUR=['w-ab','w-ba','w-bc','w-cb']

class DomainChangePermit(unittest.TestCase):
 def setUp(self):
  self.tmp=tempfile.TemporaryDirectory();self.path=Path(self.tmp.name)/'state.sqlite';self.db=connect(str(self.path))
 def tearDown(self):self.db.close();self.tmp.cleanup()
 def commands(self):return json.loads(FIXTURE.read_text(encoding='utf-8'))
 def run_fixture(self,until=None):
  cmds=self.commands()
  results={}
  for x in cmds:
   results[x['input']['event_id']]=run(self.db,x['command'],x['input'])
   if until and x['input']['event_id']==until:break
  return results
 def step(self,c,op,tag,**kw):return run(self.db,c,{'op':op,'event_id':tag,**kw})
 def setup_small(self):
  self.step('budget','policy','v-policy',service='svc-v',min_available=1,capacity=2,cooldown=5)
  self.step('budget','member','v-m1',service='svc-v',pod='pod-v1',uid='uid-v1',state='active')
  self.step('budget','member','v-m2',service='svc-v',pod='pod-v2',uid='uid-v2',state='active')
  self.step('budget','member','v-m3',service='svc-v',pod='pod-v3',uid='uid-v3',state='recovering')
 def small_members(self):
  return [{'pod':'pod-v1','uid':'uid-v1','domain':'A'},{'pod':'pod-v2','uid':'uid-v2','domain':'B'}]
 def small_order(self,oid='w-v1',pod='pod-v1',uid='uid-v1',src='A',dst='B',drain=True):
  return {'id':oid,'pod':pod,'uid':uid,'from':src,'to':dst,'drain':drain}

 def test_concurrent_and_batched_routes_are_both_authorized(self):
  r=self.run_fixture()['dc-10']
  self.assertEqual(r['decision'],'permit_issued')
  self.assertEqual(r['min_available'],1)
  plans=r['plans']
  # 立即并发: 首波可发起全部四张, 最坏幸存数为 1
  concurrent=[p for p in plans if p['waves']==1]
  self.assertEqual(len(concurrent),1)
  wave=concurrent[0]['wave_details'][0]
  self.assertEqual(concurrent[0]['worst_survivors'],1)
  self.assertEqual(wave['orders'],FOUR)
  self.assertEqual(wave['worst']['survivors'],1)
  self.assertEqual(wave['worst']['in_flight'],FOUR)
  self.assertEqual(wave['worst']['pending'],[])
  self.assertEqual(wave['worst']['completed'],[])
  self.assertIn(wave['worst']['domain'],('A','C'))
  # 分批发起: 首波 A->B、B->A, C->B、B->C 须等首波交割后才有发起权, 全程最坏为 2
  batched=[p for p in plans if [w['orders'] for w in p['wave_details']]==[['w-ab','w-ba'],['w-bc','w-cb']]]
  self.assertEqual(len(batched),1)
  self.assertEqual(batched[0]['worst_survivors'],2)
  self.assertEqual([w['worst']['survivors'] for w in batched[0]['wave_details']],[2,2])
  # 首波的可执行权随签法变化
  first_waves={tuple(p['wave_details'][0]['orders']) for p in plans if p['waves']==2}
  self.assertIn(('w-ab','w-ba'),first_waves)
  self.assertIn(('w-bc','w-cb'),first_waves)
  self.assertGreater(len(first_waves),2)
  # 所有签出方案在 (波数更少, 全程最坏更高) 两维上互不支配
  for p in plans:
   for q in plans:
    if p is q:continue
    self.assertFalse(q['waves']<=p['waves'] and q['worst_survivors']>=p['worst_survivors'] and (q['waves']<p['waves'] or q['worst_survivors']>p['worst_survivors']))
  # 每张工单在每个方案中恰好出现一次
  for p in plans:
   self.assertEqual(sorted(o for w in p['wave_details'] for o in w['orders']),FOUR)

 def test_higher_floor_rejects_single_wave_and_admits_two(self):
  r=self.run_fixture()
  denied=r['dc-12']
  self.assertEqual(denied['decision'],'permit_denied')
  self.assertEqual(denied['reason'],'infeasible')
  self.assertEqual(denied['min_available'],2)
  ev=denied['evidence'][0]
  self.assertEqual(ev['waves'],1)
  self.assertEqual(ev['achievable_worst'],1)
  self.assertEqual(ev['shortfall'],1)
  # 可核对的不可行依据: 四张工单同时发起并推迟回执, 任一单地域失效后只剩一名
  self.assertEqual(ev['witness']['orders'],FOUR)
  self.assertEqual(ev['witness']['worst']['in_flight'],FOUR)
  self.assertEqual(ev['witness']['worst']['survivors'],1)
  issued=r['dc-13']
  self.assertEqual(issued['decision'],'permit_issued')
  self.assertTrue(issued['plans'])
  for p in issued['plans']:
   self.assertEqual(p['waves'],2)
   self.assertEqual(p['worst_survivors'],2)
  self.assertIn([['w-ab','w-ba'],['w-bc','w-cb']],[[w['orders'] for w in p['wave_details']] for p in issued['plans']])

 def test_recovering_member_counts_zero_until_traffic_restore(self):
  r=self.run_fixture(until='dc-33')
  # 健康窗口已成功, 但流量未恢复: 成员仍是 recovering, 许可中计为零
  self.assertEqual(r['dc-31']['decision'],'healthy')
  self.assertEqual(one(self.db,'SELECT status FROM health_windows WHERE pod=?',('pod-a2',))['status'],'healthy')
  self.assertEqual(one(self.db,'SELECT state FROM service_members WHERE service=? AND pod=?',('svc-q','pod-a2'))['state'],'recovering')
  denied=r['dc-33']
  self.assertEqual(denied['decision'],'permit_denied')
  self.assertEqual(denied['reason'],'infeasible')
  ev=denied['evidence'][0]
  self.assertEqual(ev['achievable_worst'],0)
  # 在途阶段只剩 C 的非迁移成员, C 失效后幸存为零
  self.assertEqual(ev['witness']['worst']['domain'],'C')
  self.assertEqual(ev['witness']['worst']['survivors'],0)
  self.assertEqual(ev['witness']['worst']['in_flight'],FOUR)
  # 流量恢复事件把新代际改为 active 后重新裁决, 一波即可签发
  rest=self.run_fixture()
  self.assertEqual(rest['dc-34']['decision'],'traffic_restored')
  self.assertEqual(one(self.db,'SELECT state FROM service_members WHERE service=? AND pod=?',('svc-q','pod-a2'))['state'],'active')
  issued=rest['dc-35']
  self.assertEqual(issued['decision'],'permit_issued')
  self.assertEqual([(p['waves'],p['worst_survivors']) for p in issued['plans']],[(1,1)])

 def test_same_direction_no_drain_completion_can_break_floor(self):
  r=self.run_fixture()
  issued=r['dc-46']
  self.assertEqual(issued['decision'],'permit_issued')
  self.assertEqual([(p['waves'],p['worst_survivors']) for p in issued['plans']],[(1,1)])
  denied=r['dc-48']
  self.assertEqual(denied['decision'],'permit_denied')
  self.assertEqual(denied['reason'],'infeasible')
  ev={e['waves']:e for e in denied['evidence']}
  # 先完成的一组同向可不停流工单本身把 B 的失效暴露挤到底线之下
  self.assertEqual(ev[1]['achievable_worst'],1)
  self.assertEqual(ev[1]['witness']['worst']['completed'],['w-r1','w-r2'])
  self.assertEqual(ev[1]['witness']['worst']['domain'],'B')
  self.assertEqual(ev[1]['witness']['worst']['survivors'],1)
  # 分两波也不能规避: 第二波交割后同样跌破底线
  self.assertEqual(ev[2]['achievable_worst'],1)
  self.assertEqual(ev[2]['witness']['wave'],2)
  self.assertEqual(ev[2]['witness']['worst']['completed'],['w-r2'])
  self.assertEqual(ev[2]['witness']['worst']['domain'],'B')

 def test_active_member_without_domain_blocks_issuance(self):
  self.setup_small()
  r=self.step('budget','domain-change-permit','v-missing',service='svc-v',max_waves=1,
              members=[{'pod':'pod-v1','uid':'uid-v1','domain':'A'}],orders=[self.small_order()])
  self.assertEqual(r['decision'],'permit_denied')
  self.assertEqual(r['reason'],'member_domain_missing')
  self.assertEqual(r['missing'],['pod-v2'])

 def test_member_and_order_must_match_current_generation(self):
  self.setup_small()
  r=self.step('budget','domain-change-permit','v-stale-uid',service='svc-v',max_waves=1,
              members=[{'pod':'pod-v1','uid':'uid-old','domain':'A'},{'pod':'pod-v2','uid':'uid-v2','domain':'B'}],
              orders=[self.small_order()])
  self.assertEqual(r['reason'],'member_mismatch')
  r=self.step('budget','domain-change-permit','v-unknown-pod',service='svc-v',max_waves=1,
              members=self.small_members()+[{'pod':'pod-v9','uid':'uid-v9','domain':'C'}],
              orders=[self.small_order()])
  self.assertEqual(r['reason'],'member_mismatch')
  r=self.step('budget','domain-change-permit','v-stale-order',service='svc-v',max_waves=1,
              members=self.small_members(),orders=[self.small_order(uid='uid-old')])
  self.assertEqual(r['reason'],'member_mismatch')

 def test_order_target_must_be_active_and_unique(self):
  self.setup_small()
  r=self.step('budget','domain-change-permit','v-recovering',service='svc-v',max_waves=1,
              members=self.small_members()+[{'pod':'pod-v3','uid':'uid-v3','domain':'C'}],
              orders=[self.small_order(pod='pod-v3',uid='uid-v3',src='C')])
  self.assertEqual(r['reason'],'order_target_not_active')
  r=self.step('budget','domain-change-permit','v-dup',service='svc-v',max_waves=2,
              members=self.small_members(),
              orders=[self.small_order('w-v1'),self.small_order('w-v1b')])
  self.assertEqual(r['reason'],'duplicate_order_instance')
  r=self.step('budget','domain-change-permit','v-src',service='svc-v',max_waves=1,
              members=self.small_members(),orders=[self.small_order(src='B',dst='A')])
  self.assertEqual(r['reason'],'order_source_mismatch')
  r=self.step('budget','domain-change-permit','v-many',service='svc-v',max_waves=5,
              members=self.small_members(),
              orders=[self.small_order('w-%d'%i,pod='pod-v%d'%((i%2)+1),uid='uid-v%d'%((i%2)+1)) for i in range(5)])
  self.assertEqual(r['reason'],'too_many_orders')
  r=self.step('budget','domain-change-permit','v-waves',service='svc-v',max_waves=0,
              members=self.small_members(),orders=[self.small_order()])
  self.assertEqual(r['reason'],'invalid_waves')
  r=self.step('budget','domain-change-permit','v-nosvc',service='svc-none',max_waves=1,
              members=[],orders=[self.small_order()])
  self.assertEqual(r['reason'],'no_policy')

 def test_permit_facts_persist_and_replay_reproduces_waves(self):
  results=self.run_fixture()
  permits=rows(self.db,'SELECT * FROM domain_change_permits ORDER BY event_id')
  self.assertEqual([p['event_id'] for p in permits],['dc-10','dc-12','dc-13','dc-33','dc-35','dc-46','dc-48'])
  for p in permits:
   self.assertEqual(json.loads(p['detail']),results[p['event_id']])
  # 同一事件流重放得到同一组波次和最坏情形
  verdict=replay(str(self.path))
  self.assertTrue(verdict['verified'],verdict['divergences'])
  # 相同输入在新事件标识下重新裁决, 结果一致(dc-35 的请求在夹具末尾状态下仍然有效)
  cmds={x['input']['event_id']:x for x in self.commands()}
  again=dict(cmds['dc-35']['input'],event_id='dc-35b')
  self.assertEqual(run(self.db,'budget',again),results['dc-35'])
  # 原事件标识重复提交幂等返回同一授权
  self.assertEqual(run(self.db,'budget',cmds['dc-10']['input']),results['dc-10'])

print('module_file',Path(__file__).resolve())
