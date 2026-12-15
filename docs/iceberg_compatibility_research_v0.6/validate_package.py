from pathlib import Path
import json,csv
P=Path(__file__).resolve().parent
def load(p): return json.loads((P/p).read_text())
def idx(rows,key):
 d={x[key]:x for x in rows}; assert len(d)==len(rows),key; return d
scope=load('scope.json'); o=idx(load('phase1/operations.json'),'operation_id'); f=load('phase1/fixtures.json'); t=idx(load('phase2/scenario_templates.json'),'template_id'); i=idx(load('phase2/interactions.json'),'interaction_id'); s=idx(load('phase2/scenario_catalog.json'),'scenario_id'); e=idx(load('phase2/example_scenarios.json'),'id')
assert set(scope['missions'])=={'cross_version','server_upgrade'}
assert set(scope['core_templates'])=={'TPL.STATIC','TPL.SERVER'} and 'TPL.INTEROP' not in t
assert all(x['source_urls'] and x['actors']==['spark'] and x['preconditions']['fixture_id'] in f and set(x['interaction_ids'])<=i.keys() for x in o.values())
assert all(x['fixture_id'] in f and set(x['history']+[x['target_operation_id']])<=o.keys() and x['transition_family']!='interoperability' for x in i.values())
assert all(x['operation_id'] in o and x['template_id'] in t and x['fixture_id'] in f and x['test_id']==o[x['operation_id']]['test_id'] and x['mission'] in scope['missions'] and x['execution_status']=='not_run' and ('interaction_id' not in x or x['interaction_id'] in i) for x in s.values())
for tid in ['TPL.STATIC','TPL.SERVER','TPL.CLIENT','TPL.COEXIST']:
 assert {x['operation_id'] for x in s.values() if x['template_id']==tid}==set(o),tid
assert all(x['template'] in t and x['fixture'] in f and x['status']=='proposed_not_run' and set(x['test_ids'])<={a['test_id'] for a in o.values()} for x in e.values())
for x in e.values():
 for step in x['steps']:
  if 'operation_id' in step: assert step['operation_id'] in o
  for sub in step.get('operations',[]): assert sub['operation_id'] in o
with (P/'phase2/traceability.csv').open() as z: assert set(idx(list(csv.DictReader(z)),'scenario_id'))==set(s)
with (P/'phase1/operations.csv').open() as z: assert set(idx(list(csv.DictReader(z)),'operation_id'))==set(o)
assert not (set(s)&{x['scenario_id'] for x in load('deferred/retired_scenario_ids.json')})
assert (len(o),len(f),len(t),len(i),len(s),len(e))==(342,37,17,44,1412,11)
print('PASS: structural scope, counts, IDs, references, traceability, example plans and retired-ID separation.')
print('342 active Spark operations; 37 fixtures; 17 templates; 44 interactions; 1,412 candidates; 11 examples.')
print('No runtime execution or semantic/feature-support validation performed.')

# User-approved scenario classification is identical across human-facing specifications.
expected_classification = {'old_client_new_server': 'cross_version', 'new_client_old_server': 'cross_version', 'server_only_upgrade': 'server_upgrade', 'client_only_upgrade': 'upgrade_extension', 'server_first_vs_client_first': 'upgrade_extension', 'multiple_spark_versions_same_table': 'cross_version_interaction', 'server_rollback': 'upgrade_extension'}
assert scope["classification"] == expected_classification
classification_table = '**User-approved scenario classification**\n\n| Scenario | Classification |\n|---|---|\n| Old client + new server | Cross-version |\n| New client + old server | Cross-version |\n| Server-only upgrade | Upgrade |\n| Client-only upgrade / rollback | Upgrade extension |\n| Mixed client/server transitions | Upgrade extension |\n| Multiple Spark client versions operating on the same table | Cross-version interaction |\n| Server rollback | Upgrade extension |\n\n'
for name in ['README.md', 'phase1/RESEARCH.md', 'phase2/SCENARIO_SPECIFICATION.md', 'handover/IMPLEMENTATION_HANDOVER.md', 'handover/AGENT_START_PROMPT.md']:
 assert classification_table in (P/name).read_text(), name
print("PASS: exact seven-row classification table matches scope.json and all five research/handover documents.")

# Approved system-under-test boundary.
assert scope['independent_version_axes']==['iceberg_client_release','iceberg_catalog_server_release']
assert scope['system_under_test']['independent_version_axes']==scope['independent_version_axes']
assert scope['system_under_test']==load('phase1/version_manifest.json')['system_under_test']
assert 'FileIO and its SDK/dependencies' in scope['system_under_test']['controlled_supporting_infrastructure']
for name in ['README.md','phase1/RESEARCH.md','phase2/SCENARIO_SPECIFICATION.md','handover/IMPLEMENTATION_HANDOVER.md','handover/AGENT_START_PROMPT.md']:
 assert 'Do not generate independent infrastructure-version matrices.' in (P/name).read_text(),name
print('PASS: two independent release axes; controlled supporting infrastructure policy consistent across research and handover.')

# Format-oriented scope and scenario type traceability.
policy=scope['format_coverage_policy']; manifest=load('phase1/version_manifest.json')
assert policy==manifest['format_coverage_policy'] and policy['required_adopted_formats']==[1,2,3] and policy['future_format_tracking']==[4]
assert 'representative_releases' not in manifest
assert all(x['format_binding_policy']=='scope.json#/format_coverage_policy' for x in list(t.values())+list(s.values()))
for ex in load('phase1/operation_decomposition_example.json')['examples']: assert ex['operation_id'] in o
mapping=load('phase2/scenario_type_mapping.json')
assert len(mapping)==7 and all(set(x['templates'])<=t.keys() for x in mapping)
for name in ['README.md','phase1/RESEARCH.md','phase2/SCENARIO_SPECIFICATION.md','handover/IMPLEMENTATION_HANDOVER.md','handover/AGENT_START_PROMPT.md']:
 text=(P/name).read_text(); assert 'Enforce release floor 1.10.1' in text and 'V4 | Required experimental coverage' in text and 'Operation discovery and decomposition' in text,name
print('PASS: V1–V3 required, V4 experimental required, complete release census policy and seven scenario mappings consistent; MERGE example IDs valid.')

# Future format extension contract is present; no framework execution claimed.
registry=load('phase1/format_registry.json')
assert [r['format_id'] for r in registry['entries'] if r['coverage']=='required']==policy['required_adopted_formats']
assert [r['format_id'] for r in registry['entries'] if r['status']=='draft']==policy['future_format_tracking']
assert policy['extensibility_contract']['required_now'] is True
for name in ['README.md','phase1/RESEARCH.md','phase2/SCENARIO_SPECIFICATION.md','handover/IMPLEMENTATION_HANDOVER.md','handover/AGENT_START_PROMPT.md']:
 assert 'Future-format extensibility — implementation requirement' in (P/name).read_text(),name
print('PASS: future-format registry and explicit extensibility acceptance requirement present; implementation remains untested.')

# Slide 19 correctness presentation agrees with canonical status taxonomy.
v=load('phase2/correctness_verdicts.json')
assert scope['correctness_verdict_policy']=='phase2/correctness_verdicts.json'
assert set(v['assertion_categories'])=={'data','metadata','transactions','durability'}
groups=v['executed_verdict_groups']; assert set(groups)=={'PASS','FAIL','INCONCLUSIVE'}
assert groups['PASS']==['PASS_SUPPORTED','PASS_EXPECTED_REJECTION']
flat=[x for g in groups.values() for x in g]+v['separate_ledger_statuses']
assert len(flat)==len(set(flat))==12
spec=(P/'phase2/SCENARIO_SPECIFICATION.md').read_text()
assert all('| '+x+' |' in spec for x in flat)
for name in ['README.md','phase2/SCENARIO_SPECIFICATION.md','handover/IMPLEMENTATION_HANDOVER.md','handover/AGENT_START_PROMPT.md']:
 assert 'Operation-to-verdict workflow (Slide 19)' in (P/name).read_text(),name
print('PASS: operation-to-verdict workflow, canonical detailed statuses, separate coverage ledger and support distinction synchronized.')

# Mandatory V4 experimental coverage is independent of adopted-format and synthetic gates.
assert policy['required_experimental_formats']==manifest['required_experimental_formats']==[4]
assert manifest['excluded_from_adopted_acceptance']==[4] and 'experimental_excluded' not in manifest
v4=load(policy['experimental_requirements']); assert v4['required'] and v4['priority']=='P0' and v4['format_id']==4 and v4['stable_acceptance_isolation']
assert {r['format_id'] for r in registry['entries'] if r['coverage']=='required_experimental'}=={4}
assert len(v4['required_work'])==6 and len({x['id'] for x in v4['required_work']})==6
assert all(x['implementation_status']=='unknown' and not x['operation_ids'] for x in v4['initial_audit_leads'])
for name in ['README.md','phase1/RESEARCH.md','phase2/SCENARIO_SPECIFICATION.md','handover/IMPLEMENTATION_HANDOVER.md','handover/AGENT_START_PROMPT.md']:
 text=(P/name).read_text(); assert '**V4 draft testing is mandatory (P0).**' in text and 'A synthetic future-format test does not satisfy real V4 acceptance.' in text and 'phase2/v4_experimental_requirements.json' in text,name
 assert 'only after reviewing the final specification' not in text and 'explicitly approved, commit-pinned experimental runs' not in text,name
print('PASS: mandatory experimental V4 lane, separate acceptance, work ownership, unverified audit leads and synchronized handover. No V4 capability or runtime verification performed.')

# Generation trace references and candidate-state checks.
g=load(scope['generation_trace']); refs=load(scope['design_provenance'])['references']
assert g['example_id'] in e and g['scenario_id'] in s and g['template_id'] in t and g['operation_id'] in o and g['fixture_id'] in f
assert s[g['scenario_id']]['test_id']==g['test_id']==o[g['operation_id']]['test_id']
assert g['execution_status']=='not_run' and g['bound_case_id'] is None and len(g['illustrative_pool']['static_pairs'])==4 and len(g['illustrative_pool']['fixed_client_forward_edges'])==2
assert len(g['conditional_plan'][0]['expected_rows'])==4 and len(g['conditional_plan'][-1]['expected_rows'])==5
assert set(g['reference_ids'])<={r['reference_id'] for r in refs} and len({r['reference_id'] for r in refs})==8
assert all(r['url'].startswith('https://') and r['url'] in (P/'phase1/DESIGN_REFERENCES.md').read_text() for r in refs)
assert (P/scope['generation_algorithm']).is_file()
print('PASS: generation trace linked to existing operation/template/scenario/test/fixture IDs; example remains unbound; provenance crosswalk complete. Planner not implemented or executed.')

# v0.6 approved floor, full raw matrix and generalized transitions.
import itertools
w=load(scope['workload_transition_contract']); assert scope['revision']=='0.6' and scope['release_floor']==w['release_floor']=='1.10.1'
r=w['stable_release_candidates']; assert len(r)==4 and all(tuple(map(int,x.split('.'))) >= (1,10,1) for x in r)
assert all({x['iceberg_release'] for x in manifest[k]}==set(r) for k in ['client_candidates','catalog_candidates'])
assert set(w['transition_types'])=={'client_upgrade','client_rollback','server_upgrade','server_rollback'}
assert set(w['modes'])=={'atomic','stateful','dynamic'} and {'TPL.CLIENT-ROLLBACK','TPL.MIXED-TRANSITIONS'}<=t.keys()
with (P/'phase2/release_format_matrix.csv').open() as z: grid=list(csv.DictReader(z))
assert len(grid)==64 and {(x['client_release'],x['server_release'],int(x['initial_format'])) for x in grid}==set(itertools.product(r,r,[1,2,3,4]))
assert all(x['execution_status']=='not_run' for x in grid)
for ex in e.values(): assert all(v in r for v in ex['versions'].values()), ex['id']
d=load('phase2/generation_trace_EX012_dynamic.json'); assert d['initial_format_obligations']==[1,2,3,4] and d['bound_case_id'] is None and set(d['operation_ids'])<=o.keys()
assert {(x['component']+'_'+x['direction']) for x in d['steps'] if x['kind']=='replace'}==set(w['transition_types'])
assert all(x['delivery_required'] for x in mapping) and v4['mandatory_matrix_and_workloads']['all_release_pairs_initial_format_4']
print('PASS: 1.10.1 floor, 64 raw stable release-format obligations, all four transitions, three execution modes, 11 examples and mandatory V4 contract. No runtime evidence.')

from collections import Counter
with (P/'phase2/transition_format_matrix.csv').open() as z: edges=list(csv.DictReader(z))
assert len(edges)==384 and Counter(x['transition_type'] for x in edges)=={k:96 for k in w['transition_types']}
assert len({(x['client_from'],x['server_from'],x['client_to'],x['server_to'],x['initial_format']) for x in edges})==384
assert all((x['client_from']!=x['client_to']) != (x['server_from']!=x['server_to']) for x in edges)
assert all(x['execution_status']=='not_run' for x in edges)
print('PASS: 384 raw single-edge initial-format obligations, 96 per direction, no results fabricated.')

# Deck reconciliation and handover snapshot validation (stdlib; deck XML directly).
import hashlib, zipfile, xml.etree.ElementTree as ET
from pathlib import PurePosixPath
sha=lambda f:hashlib.sha256(f.read_bytes()).hexdigest()
assert sha(P/scope['authority']['source'])==scope['authority']['deck_sha256']
ns={'a':'http://schemas.openxmlformats.org/drawingml/2006/main'}
with zipfile.ZipFile(P/scope['authority']['source']) as z:
 slide_xml={int(PurePosixPath(n).stem[5:]):ET.fromstring(z.read(n)) for n in z.namelist() if n.startswith('ppt/slides/slide') and n.endswith('.xml') and PurePosixPath(n).stem[5:].isdigit()}
 # PPTX slide filenames need not equal presentation order; use text anchors and classification table.
 texts=['\n'.join(x.text or '' for x in root.findall('.//a:t',ns)) for root in slide_xml.values()]
 assert len(texts)==22
 deck_classes=[root for root in slide_xml.values() if 'Two core missions. Seven scenario types.' in '\n'.join(x.text or '' for x in root.findall('.//a:t',ns))][0]
 deck_rows=[[''.join(t.text or '' for t in c.findall('.//a:t',ns)) for c in row.findall('a:tc',ns)] for row in deck_classes.findall('.//a:tr',ns)]
 assert [row[0] for row in deck_rows[1:]]==list(scope['scenario_display_names'].values())
 assert all(any(anchor in text for text in texts) for anchor in ['64 stable configuration obligations','Both components can upgrade or roll back','Three ways to exercise the same operation inventory','One workload, four binary transitions','A client rejection is not a server result','Four mandatory derived scenarios','Delivery: Docker Compose','Official Spark quickstart Docker Compose'])
assert set(scope['classification'])=={x['type'] for x in mapping}==set(scope['delivery_required_classifications'])
assert all(x['classification']==scope['classification'][x['type']] and x['display_name']==scope['scenario_display_names'][x['type']] and x['delivery_required'] for x in mapping)
assert all(x['required_initial_table_formats']==[1,2,3,4] for x in mapping)
assert all(x['workload_modes']==['atomic','stateful'] for x in mapping[:2])
assert all(t[k]['delivery_required'] for k in scope['core_templates']+scope['upgrade_extension_templates']+scope['cross_version_interaction_templates'])
assert set(w['transition_types'])<=set(o[next(iter(o))]['applicable_upgrade_transitions'])
assert all(set(w['transition_types'])<=set(x['applicable_upgrade_transitions']) for x in o.values())
assert set(w['modes'])==set(scope['mandatory_execution_modes'])
assert w['raw_stable_counts']['edge_format_per_direction']==96 and w['raw_stable_counts']['binary_edge_format']==384
expected=set()
for c,s in itertools.product(r,r):
 for dst in r:
  if dst!=c:
   for fmt in [1,2,3,4]:expected.add((c,s,dst,s,str(fmt),'client_'+('upgrade' if tuple(map(int,dst.split('.')))>tuple(map(int,c.split('.'))) else 'rollback')))
  if dst!=s:
   for fmt in [1,2,3,4]:expected.add((c,s,c,dst,str(fmt),'server_'+('upgrade' if tuple(map(int,dst.split('.')))>tuple(map(int,s.split('.'))) else 'rollback')))
assert {(x['client_from'],x['server_from'],x['client_to'],x['server_to'],x['initial_format'],x['transition_type']) for x in edges}==expected
for n in ['README.md','phase1/RESEARCH.md','phase2/SCENARIO_SPECIFICATION.md','phase2/GENERATION_ALGORITHM.md','handover/IMPLEMENTATION_HANDOVER.md','handover/AGENT_START_PROMPT.md']:
 txt=(P/n).read_text(); assert 'Scope authority:' in txt and 'separate opt-in lanes' not in txt and 'separately selectable upgrade extensions' not in txt and 'Exact capability-selected release pins' not in txt,n
assert v['request_observation_policy']==w['request_evidence']
mi=load('handover/MACHINE_READABLE_INDEX.json')
canonical={'scope.json'}|{str(f.relative_to(P)) for dname in ['phase1','phase2'] for f in (P/dname).rglob('*') if f.suffix in ['.json','.csv']}
assert canonical=={x['source'] for x in mi['files']} and mi['file_count']==len(canonical)
assert all(sha(P/x['source'])==sha(P/x['handover_copy'])==x['sha256'] and (P/x['source']).stat().st_size==x['bytes'] for x in mi['files'])
print('PASS: 22-slide deck scope authority, exact classification mapping, all mandatory delivery lanes, full directed edge-set equality, request evidence and operation metadata aligned.')
print(f'PASS: {mi["file_count"]} active JSON/CSV handover mirrors, SHA-256 byte equality and canonical inventory completeness.')
print('No empirical artifact, capability, source-completeness, or runtime compatibility results claimed.')
