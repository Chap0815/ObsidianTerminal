"""Lossless shared replay DATA. SQL owns actual membership/CAS; no authority grant.

Original r1 is the single algorithm owner. Nodes are integrity addresses, never
source/ACK permissions. New heads need schema20; legacy full Plan3 is untouched.
"""
from copy import deepcopy
from hashlib import sha256
import math

ORIGINAL_BYTES=8388608
ORIGINAL_NODES=100000
MAX_DAG_NODES=2*ORIGINAL_NODES+1
MAX_DAG_BYTES=ORIGINAL_BYTES+1024*ORIGINAL_NODES
MAX_NODE_BYTES=16*1024*1024
PAGE_BYTES=16*1024*1024
ARITY=16


def _codec():
    from trading import futrend_cash_batch_plan
    return futrend_cash_batch_plan


def _flags():
    from trading.funding_allocation_v3_r1 import authority_flags
    return authority_flags()


def _no_authority(flags):
    if type(flags) is not dict or set(flags)!=set(_flags()) or any(v is not False for v in flags.values()):
        raise ValueError('all replay DATA authority fields must be false')


def node_bytes(body):
    return _codec().canonical(body,MAX_NODE_BYTES)


def node_key(body):
    return sha256(node_bytes(body)).hexdigest()


def _handle(value):
    p=_codec()
    if type(value) is not dict or len(value)!=1:raise ValueError('one closed node handle required')
    if 'ref' in value:return ('ref',p.hash_text(value['ref']))
    if 'scalar' not in value:raise ValueError('unknown node handle')
    scalar=value['scalar']
    if scalar is not None and type(scalar) not in (bool,int,float,str):raise ValueError('plain original scalar required')
    if type(scalar) in (int,float) and not math.isfinite(scalar):raise ValueError('finite original scalar required')
    return ('scalar',scalar)


def node_child_keys(body):
    """Exact ordered child slots for real SQL parent-child FKs, including repeats."""
    p=_codec();p.shape(body,('schema','kind','tag','height','count','items'))
    if type(body['schema']) is not int or body['schema']!=1 or body['kind']!='replay_json_node_v1':
        raise ValueError('closed immutable DAG node version required')
    tag=body['tag'];height=body['height'];count=body['count'];items=body['items']
    if type(height) is not int or not 0<=height<=16 or type(count) is not int or not 0<=count<=ORIGINAL_NODES or type(items) is not list:
        raise ValueError('bounded original node metadata required')
    if tag=='object':
        if height!=0 or count!=len(items) or len(items)>128:raise ValueError('original object node bound differs')
        names=[];handles=[]
        for pair in items:
            if type(pair) is not list or len(pair)!=2 or type(pair[0]) is not str:raise ValueError('ordered object field required')
            names.append(pair[0]);handles.append(pair[1])
        if names!=sorted(set(names)):raise ValueError('unique canonical object keys required')
    elif tag=='array_leaf':
        if height!=0 or count!=len(items) or len(items)>ARITY:raise ValueError('closed array leaf bound differs')
        handles=items
    elif tag=='array_branch':
        if not 1<=height<=16 or not 1<=len(items)<=ARITY or count<1:raise ValueError('closed array branch bound differs')
        handles=items
        if any(type(x) is not dict or set(x)!= {'ref'} for x in items):raise ValueError('branch children must be actual nodes')
    else:raise ValueError('unknown shared JSON node tag')
    return tuple((slot,payload) for slot,handle in enumerate(handles) for kind,payload in (_handle(handle),) if kind=='ref')


class NodeWriter:
    """Deterministic children-before-parents source encoding, no SQL or mutation."""
    def __init__(self):self.nodes={};self.total_bytes=0

    def put_node(self,tag,items,count,height=0):
        body=dict(schema=1,kind='replay_json_node_v1',tag=tag,height=height,count=count,items=items)
        node_child_keys(body);raw=node_bytes(body);key=sha256(raw).hexdigest()
        if key not in self.nodes:
            if len(self.nodes)>=MAX_DAG_NODES or self.total_bytes+len(raw)>MAX_DAG_BYTES:
                raise ValueError('derived original JSON DAG finite bound exceeded')
            self.nodes[key]=body;self.total_bytes+=len(raw)
        return dict(ref=key)

    def encode(self,value,depth=0):
        if depth>16:raise ValueError('original JSON depth bound exceeded')
        if type(value) is dict:
            if len(value)>128 or any(type(k)is not str for k in value):raise ValueError('bounded plain original object required')
            return self.put_node('object',[[k,self.encode(value[k],depth+1)] for k in sorted(value)],len(value))
        if type(value) is list:
            if len(value)>500:raise ValueError('original complete array bound exceeded')
            handles=[self.encode(v,depth+1) for v in value]
            layer=[self.put_node('array_leaf',handles[i:i+ARITY],len(handles[i:i+ARITY])) for i in range(0,len(handles),ARITY)]
            if not layer:layer=[self.put_node('array_leaf',[],0)]
            height=0
            while len(layer)>1:
                height+=1
                layer=[self.put_node('array_branch',layer[i:i+ARITY],sum(self.nodes[x['ref']]['count'] for x in layer[i:i+ARITY]),height)
                    for i in range(0,len(layer),ARITY)]
            return layer[0]
        handle=dict(scalar=value);_handle(handle);return handle


class NodeReader:
    """Fresh hash/type checked DATA accessor. A callable may page sealed SQL nodes.

    SQL snapshot/final root-CAS, FK seals and actual provenance remain external.
    This accessor never grants those facts to a supplied dictionary/callback.
    """
    def __init__(self,lookup):self.lookup=lookup;self.nodes={};self.decoded={};self.visiting=set();self.bytes=0

    def node(self,key):
        _codec().hash_text(key)
        if key in self.nodes:return self.nodes[key]
        body=self.lookup(key) if callable(self.lookup) else self.lookup[key]
        raw=node_bytes(body)
        if sha256(raw).hexdigest()!=key:raise ValueError('actual immutable node bytes/hash differ')
        node_child_keys(body)
        if len(self.nodes)>=MAX_DAG_NODES or self.bytes+len(raw)>MAX_DAG_BYTES:raise ValueError('bounded original DAG closure exceeded')
        self.bytes+=len(raw);self.nodes[key]=deepcopy(body);return self.nodes[key]

    def value(self,handle,depth=0):
        kind,value=_handle(handle)
        if kind=='scalar':return value
        if depth>64 or value in self.visiting:raise ValueError('acyclic bounded source DAG required')
        if value in self.decoded:return self.decoded[value]
        body=self.node(value);self.visiting.add(value)
        try:
            if body['tag']=='object':answer={k:self.value(v,depth+1) for k,v in body['items']}
            elif body['tag']=='array_leaf':answer=[self.value(v,depth+1) for v in body['items']]
            else:
                answer=[]
                for ref in body['items']:
                    child=self.node(ref['ref'])
                    if child['tag'] not in ('array_leaf','array_branch') or child['height']!=body['height']-1:
                        raise ValueError('original array Merkle height differs')
                    answer.extend(self.value(ref,depth+1))
                if len(answer)!=body['count']:raise ValueError('complete original array count differs')
            self.decoded[value]=answer;return answer
        finally:self.visiting.remove(value)

    def object_field(self,root,name):
        body=self.node(root)
        if body['tag']!='object':raise ValueError('original object root required')
        matches=[v for k,v in body['items'] if k==name]
        if len(matches)!=1:raise ValueError('original object field absent')
        return matches[0]

    def array_item(self,root,index):
        if type(index) is not int or index<0:raise ValueError('exact original array index required')
        node=self.node(root)
        if index>=node['count']:raise ValueError('original membership index outside complete array')
        if node['tag']=='array_leaf':return node['items'][index]
        if node['tag']!='array_branch':raise ValueError('original array node required')
        children=[self.node(handle['ref']) for handle in node['items']]
        if (any(child['height']!=node['height']-1 or child['tag'] not in ('array_leaf','array_branch') for child in children)
                or sum(child['count'] for child in children)!=node['count']):raise ValueError('complete array membership height/count differs')
        for handle,child in zip(node['items'],children):
            if index<child['count']:return self.array_item(handle['ref'],index)
            index-=child['count']
        raise ValueError('incomplete actual array membership')


def prefix_sequence_child_keys(body):
    """Closed Prefix-v2 sequence node edges; DATA and integrity only."""
    _codec().shape(body,('schema','kind','tag','height','count','items'))
    tag,height,count,items=body['tag'],body['height'],body['count'],body['items']
    if (type(body['schema']) is not int or body['schema']!=2 or body['kind']!='actual_prefix_sequence_node_v2'
            or tag not in ('array_leaf','array_branch') or type(height) is not int or not 0<=height<=16
            or type(count) is not int or not 0<=count<=9223372036854775807
            or type(items) is not list or len(items)>ARITY):
        raise ValueError('closed original prefix sequence node required')
    if tag=='array_leaf':
        if (height!=0 or count!=len(items)
                or any(type(x) is not dict or set(x)!={'ref'} for x in items)):
            raise ValueError('actual prefix leaf differs')
    elif height==0 or not items or count==0 or any(type(x) is not dict or set(x)!={'ref'} for x in items):
        raise ValueError('actual prefix branch differs')
    return tuple((slot,value) for slot,handle in enumerate(items) for kind,value in (_handle(handle),) if kind=='ref')


class PrefixSequenceWriter:
    """One closed prefix node for the existing paged SQL node sink."""
    def __init__(self):self.nodes={}

    def put_node(self,tag,items,count,height=0):
        body=dict(schema=2,kind='actual_prefix_sequence_node_v2',tag=tag,height=height,count=count,items=items)
        prefix_sequence_child_keys(body);key=sha256(node_bytes(body)).hexdigest()
        if self.nodes:raise ValueError('one actual prefix sequence node per writer required')
        self.nodes[key]=body
        return dict(ref=key)


def iter_prefix_sequence_handles_data(root_sha256, count, lookup):
    """Yield every ordered handle from the sealed Prefix-v2 sequence DATA."""
    from collections import OrderedDict
    p=_codec()
    p.hash_text(root_sha256)
    if type(count) is not int or count<0:raise ValueError('actual prefix count required')
    cache=OrderedDict()
    def node(key):
        p.hash_text(key)
        if key in cache:
            cache.move_to_end(key);return cache[key]
        body=lookup(key) if callable(lookup) else lookup[key]
        if sha256(node_bytes(body)).hexdigest()!=key:raise ValueError('actual prefix node hash differs')
        prefix_sequence_child_keys(body)
        body=deepcopy(body);cache[key]=body
        if len(cache)>64:cache.popitem(last=False)
        return body
    def walk(key,expected_height):
        body=node(key)
        if body['height']!=expected_height:raise ValueError('actual prefix sequence height differs')
        if body['tag']=='array_leaf':
            yield from body['items']
            return
        children=[node(handle['ref']) for handle in body['items']]
        if (any(child['height']!=expected_height-1 for child in children)
                or sum(child['count'] for child in children)!=body['count']):
            raise ValueError('actual prefix sequence child closure differs')
        for handle in body['items']:yield from walk(handle['ref'],expected_height-1)
    root=node(root_sha256)
    if root['count']!=count:raise ValueError('actual prefix sequence count differs')
    yield from walk(root_sha256,root['height'])


def prefix_sequence_item_handle_data(root_sha256, count, index, lookup):
    """Return one actual ordered sequence handle with bounded Merkle reads."""
    p=_codec();p.hash_text(root_sha256)
    if type(count) is not int or count<0 or type(index) is not int or not 0<=index<count:
        raise ValueError('actual prefix sequence ordinal required')
    def read(key):
        body=lookup(key) if callable(lookup) else lookup[key]
        if sha256(node_bytes(body)).hexdigest()!=key:raise ValueError('actual prefix node hash differs')
        prefix_sequence_child_keys(body)
        return deepcopy(body)
    body=read(root_sha256)
    if body['count']!=count:raise ValueError('actual prefix sequence count differs')
    while body['tag']=='array_branch':
        children=[read(handle['ref']) for handle in body['items']]
        if (any(child['height']!=body['height']-1 for child in children)
                or sum(child['count'] for child in children)!=body['count']):
            raise ValueError('actual prefix sequence child closure differs')
        for child in children:
            if index<child['count']:
                body=child;break
            index-=child['count']
        else:raise ValueError('actual prefix sequence ordinal absent')
    return deepcopy(body['items'][index])


def iter_legacy_prefix_events_data(prefix, lookup):
    """Iterate the actual original event sequence; this grants no authority."""
    p=_codec()
    if type(prefix) is not dict:raise ValueError('closed original prefix required')
    if set(prefix)=={'bookings','events'}:
        if type(prefix['events']) is not list:raise ValueError('original prefix events required')
        yield from prefix['events']
        return
    p.shape(prefix,('schema','bookings','events_count','events_root'))
    if type(prefix['schema']) is not int or prefix['schema']!=2 or type(prefix['bookings']) is not list:
        raise ValueError('closed original prefix sequence required')
    for handle in iter_prefix_sequence_handles_data(prefix['events_root'],prefix['events_count'],lookup):
        value=NodeReader(lookup).value(handle)
        if type(value) is not dict:raise ValueError('actual prefix event record required')
        yield value


def _actual_prefix_sequence_lookup(lookup):
    """Use the actual SQL owner, with its own bounded prefix cache."""
    from core.futrend_allocation_dag_sql_v1 import _ActualReplayNodeLookup,_ActualPrefixSequenceNodeLookup
    if type(lookup) is _ActualPrefixSequenceNodeLookup:return lookup
    if type(lookup) is _ActualReplayNodeLookup:return _ActualPrefixSequenceNodeLookup(lookup.conn)
    raise ValueError('actual SQL prefix sequence lookup required')


def native_funding_count_data(funding):
    if type(funding) is not dict:raise ValueError('actual funding DATA required')
    if type(funding.get('schema_version')) is not int:raise ValueError('exact funding version required')
    if funding.get('schema_version') in (1,2):
        if type(funding.get('payments')) is not list:raise ValueError('actual native payments required')
        return len(funding['payments'])
    if funding.get('schema_version')!=3:raise ValueError('actual funding version differs')
    seq=funding['native_sequence'];_codec().shape(seq,('schema','kind','sequence_root','event_count','events_sha256','index_seal_root'))
    if (type(seq['schema']) is not int or seq['schema']!=2 or seq['kind']!='native_funding_payment_sequence_v2'
            or type(seq['event_count']) is not int or not 0<=seq['event_count']<=9223372036854775807
            or seq['index_seal_root']!=seq['sequence_root']):
        raise ValueError('actual native sequence metadata differs')
    _codec().hash_text(seq['sequence_root']);_codec().hash_text(seq['events_sha256'])
    return seq['event_count']


def iter_native_funding_payments_data(funding,lookup):
    """Yield the entire real native sequence, including exact index closure."""
    from core.futrend_allocation_dag_sql_v1 import read_prefix_sequence_event_handle_db
    p=_codec();count=native_funding_count_data(funding)
    if funding['schema_version'] in (1,2):
        yield from funding['payments'];return
    actual=_actual_prefix_sequence_lookup(lookup);seq=funding['native_sequence']
    if actual.conn.in_transaction:raise ValueError('isolated actual native sequence lookup required')
    seal=actual.conn.execute('SELECT event_count FROM futrend_prefix_sequence_event_index_seals_v2 '
        'WHERE sequence_root=?',(seq['sequence_root'],)).fetchone()
    if seal is None or tuple(seal)!=(count,):raise ValueError('actual complete native index seal absent')
    digest=sha256();digest.update(b'[');seen=0
    for handle in iter_prefix_sequence_handles_data(seq['sequence_root'],count,actual):
        payment=NodeReader(actual).value(handle)
        if type(payment) is not dict or type(payment.get('event_id')) is not str:
            raise ValueError('actual native payment record differs')
        if read_prefix_sequence_event_handle_db(actual.conn,seq['sequence_root'],count,payment['event_id'])!=handle:
            raise ValueError('actual native index/sequence membership differs')
        if seen:digest.update(b',')
        digest.update(p.canonical(payment,32768));seen+=1
        yield payment
    digest.update(b']')
    if seen!=count or digest.hexdigest()!=seq['events_sha256']:
        raise ValueError('actual complete native sequence digest differs')


def _validate_sealed_prefix_header_data(prefix,header,lookup):
    """Compare the complete canonical prefix DATA to its original header."""
    p=_codec()
    if type(prefix) is dict and prefix.get('schema')==2:
        from trading.futrend_cash_event_schema import validate_event_record
        p.shape(prefix,('schema','bookings','events_count','events_root'))
        lookup=_actual_prefix_sequence_lookup(lookup);h=sha256();h.update(b'[');count=0;last=0
        if lookup.conn.in_transaction:raise ValueError('isolated actual prefix index read required')
        seal=lookup.conn.execute('SELECT event_count FROM futrend_prefix_sequence_event_index_seals_v2 '
            'WHERE sequence_root=?',(prefix['events_root'],)).fetchone()
        if seal is None or tuple(seal)!=(prefix['events_count'],):
            raise ValueError('actual complete original prefix index seal absent')
        scope_sha=p.digest(header['scope'])
        for event in iter_legacy_prefix_events_data(prefix,lookup):
            validate_event_record(event)
            record=event['committed_record_id']
            if (type(record) is not int or record<=last or event['scope_sha256']!=scope_sha
                    or event['venue']!=header['scope']['venue'] or event['entry_id']!=header['entry_id']
                    or event['position_id']!=header['position_id'] or event['symbol']!=header['symbol']
                    or event['position_type']!='LONG'):
                raise ValueError('actual prefix ordered subject differs')
            if count:h.update(b',')
            h.update(p.canonical(event,4096));count+=1;last=record
        h.update(b']');event_sha=h.hexdigest();has_events=bool(count)
    else:
        p.shape(prefix,('bookings','events'));event_sha=p.digest(prefix['events']);has_events=bool(prefix['events'])
    if (p.digest(prefix['bookings'])!=header['initial_bookings_sha256'] or event_sha!=header['initial_events_sha256']
            or header['legacy_cohort'] is not bool(prefix['bookings'] or has_events)):
        raise ValueError('actual complete original legacy/header binding differs')
    return True


def _selected_prefix_event_data(prefix,event_id,lookup):
    """Retrieve one event through the actual sealed original SQL index."""
    if type(prefix) is dict and prefix.get('schema')==2:
        from core.futrend_allocation_dag_sql_v1 import read_prefix_sequence_event_handle_db
        actual=_actual_prefix_sequence_lookup(lookup)
        handle=read_prefix_sequence_event_handle_db(actual.conn,prefix['events_root'],prefix['events_count'],event_id)
        if handle is None:return None
        value=NodeReader(actual).value(handle)
        if type(value) is not dict or value.get('event_id')!=event_id:
            raise ValueError('actual indexed original prefix event differs')
        return value
    found=[event for event in prefix['events'] if event['event_id']==event_id]
    if len(found)>1:raise ValueError('duplicate original prefix event')
    return found[0] if found else None


def iter_node_pages(nodes,max_bytes=PAGE_BYTES):
    """No aggregate16MiB rejection; pages preserve topological child order."""
    if type(max_bytes)is not int or not MAX_NODE_BYTES<=max_bytes<=PAGE_BYTES:raise ValueError('exact16MiB page budget required')
    page=[];size=0;seen=set()
    items=nodes.items() if type(nodes)is dict else nodes
    for key,body in items:
        raw=node_bytes(body)
        if sha256(raw).hexdigest()!=key:raise ValueError('node integrity differs')
        edges=prefix_sequence_child_keys(body) if body.get('kind')=='actual_prefix_sequence_node_v2' else node_child_keys(body)
        for _,child in edges:
            if child not in seen:raise ValueError('children-before-parent staging order required')
        if page and (size+len(raw)>max_bytes or len(page)>=128):yield page;page=[];size=0
        if len(raw)>max_bytes:raise ValueError('single node exceeds derived original page bound')
        page.append(dict(sha256=key,body=body));size+=len(raw);seen.add(key)
    if page:yield page


def _inventory_template(inventory,activity_sha,restore=False):
    result=deepcopy(inventory)
    for row in [result['identity'],*result['deals'],*result['consumers']]:
        refs=row['source_refs']
        if type(refs)is not list:raise ValueError('closed original inventory source references required')
        row['source_refs']=[activity_sha if restore and ref is None else None if not restore and ref==activity_sha else ref for ref in refs]
        if restore and any(type(x)is not str for x in row['source_refs']):raise ValueError('unresolved original source reference slot')
    return result


class OriginalPlanEventBasisData:
    """One actual same-source selected derivation, not Source/ACK authority."""
    __slots__=('original','plan','results','writer','basis_root','funding_root','native_index_root','manifest','inputs','payments','source_plan_sha256','legacy_original_plan_sha256','context')

    def __init__(self,plan,event_ids,*,prefix_lookup=None):
        from trading import futrend_cash_allocation_plan_v3 as owner
        from trading.funding_allocation_v3_r1 import native_id
        if type(event_ids)is not tuple or not 1<=len(event_ids)<=500 or len(set(event_ids))!=len(event_ids):raise ValueError('closed selected actual event keys required')
        for key in event_ids:native_id(key)
        p=_codec();self.original=plan
        if type(plan)is not dict:raise ValueError('actual complete source DATA required')
        if plan.get('kind')=='native_cash_shared_source_plan_v20':
            self.plan=owner.validate_shared_source_plan_v20(plan,prefix_lookup=prefix_lookup);plan=self.plan
            self.legacy_original_plan_sha256=None
            retained={}
            if plan['legacy_prefix'].get('schema')==2:
                prefix_lookup=_actual_prefix_sequence_lookup(prefix_lookup)
            for item in iter_legacy_prefix_events_data(plan['legacy_prefix'],prefix_lookup):
                if item['event_id'] in event_ids:
                    if item['event_id'] in retained:raise ValueError('duplicate original prefix event')
                    retained[item['event_id']]=item
            funding=plan['source_facts']['funding']
            if funding['schema_version']==3:
                native_lookup=_actual_prefix_sequence_lookup(prefix_lookup)
                natives=iter_native_funding_payments_data(funding,native_lookup)
            else:natives=iter(funding['payments'])
            function,binding,version=owner._resolver_snapshot(plan['replay_policy']['resolver_profile'])
            self.context=owner._replay_context(plan['inventory'],plan['source_facts'],version)
            self.inputs={};self.payments={};self.results={}
            budget=deepcopy(plan['replay_policy']['budget'])
            for index,native in enumerate(natives):
                key=native['event_id']
                if key not in event_ids:continue
                locked=retained.get(key)
                if locked is not None:
                    if (locked['settle_time_ms']!=native['settle_time_ms'] or locked['signed_cost_decimal']!=native['cost_usdt']
                            or locked['native_payment_sha256']!=native['native_row_sha256']):raise ValueError('actual retained native event changed')
                    compact=None;result=None
                else:
                    request=owner._request(plan['header']['scope'],plan['inventory'],native,
                        plan['source_facts']['funding']['facts_sha256'],plan['source_facts']['entry_identity']['identity_sha256'],budget)
                    compact,result=owner._resolve_ref(request,self.context,function,binding)
                    self.inputs[key]=dict(event_id=key,request_sha256=p.digest(request),budget=deepcopy(budget))
                payment=_source20_payment_data(native,locked,compact)
                self.payments[key]=(index,payment);self.results[key]=result
            if set(self.payments)!=set(event_ids):raise ValueError('selected source event absent')
            owner._resolver_postimage(function,binding,version)
        else:
            # Explicit retained V19 fullrow adapter; only selected results qualified.
            validated=owner.validate_allocation_plan_events_data(plan,event_ids)
            self.plan=validated['plan'];plan=self.plan;self.results=validated['results']
            self.legacy_original_plan_sha256=p.digest(plan)
            self.context=plan['resolution_context'];self.inputs={x['event_id']:x for x in plan['resolution_inputs']}
            self.payments={x['native']['event_id']:(i,x) for i,x in enumerate(plan['payments']) if x['native']['event_id'] in event_ids}
        (self.writer,self.basis_root,self.funding_root,self.native_index_root,self.manifest,self.source_plan_sha256)=_encode_original_source_basis_data(plan,self.legacy_original_plan_sha256)


def _encode_original_source_basis_data(plan,legacy_original_plan_sha256):
    """One encoding owner for selected and genuine zero-work Source20."""
    p=_codec()
    source_plan_sha256=p.digest(plan)
    h=plan['header'];source=plan['source_facts'];activity=source['activity'];funding=source['funding'];writer=NodeWriter()
    basis=dict(schema=1,kind='original_episode_replay_basis_v1',scope=deepcopy(h['scope']),entry_identity=source['entry_identity'],
        inventory_template=_inventory_template(plan['inventory'],activity['facts_sha256']),activity=activity,
        source_policy=source['source_policy'],fragments=plan['fragments'],allocation_contract=plan['allocation_contract'])
    basis_root=writer.encode(basis)['ref'];funding_root=writer.encode(funding)['ref']
    native_index_root=(funding['native_sequence']['sequence_root'] if funding['schema_version']==3
        else writer.encode(funding['payments'])['ref'])
    manifest=dict(schema=2,kind='original_episode_source_manifest_v2',header_root=writer.encode(h)['ref'],basis_root=basis_root,
        funding_root=funding_root,native_index_root=native_index_root,legacy_prefix_root=writer.encode(plan['legacy_prefix'])['ref'],
        source_facts_root=writer.encode(source)['ref'],source_context_sha256=p.digest(source),publication_root=writer.encode(plan['publication'])['ref'],replay_policy_root=None if legacy_original_plan_sha256 is not None else writer.encode(plan['replay_policy'])['ref'],
        source_plan_sha256=source_plan_sha256,source_plan_version=h['schema'],legacy_original_plan_sha256=legacy_original_plan_sha256,
        source_form='complete shared source DATA; only selected event records exist',authority_flags=_flags())
    return writer,basis_root,funding_root,native_index_root,manifest,source_plan_sha256


def prepare_source_plan20_basis_data(plan, *, prefix_lookup=None):
    """Full original Source20 validation/encoding; ZERO solver/result calls.

    The genuine SQL controller must bind this actual source producer and its
    full source/claim/head CAS. These hashes and false flags grant no authority.
    """
    import sys
    from trading import allocation_domain_equivalence_v1 as domain
    from trading import futrend_cash_allocation_plan_v3 as owner
    witnesses=tuple(domain._direct_owner_witness(module)for module in (domain,owner,sys.modules[__name__],_codec()))
    if plan['source_facts']['funding'].get('schema_version')==3 or plan['legacy_prefix'].get('schema')==2:
        from core import futrend_allocation_dag_sql_v1
        witnesses+=(domain._direct_owner_witness(futrend_allocation_dag_sql_v1),)
    if plan['source_facts']['funding'].get('schema_version')==3:
        from core import futrend_funding_source_stage_v1
        witnesses+=(domain._direct_owner_witness(futrend_funding_source_stage_v1),)
    validated=owner.validate_shared_source_plan_v20(plan,prefix_lookup=prefix_lookup)
    writer,_,_,_,manifest,_=_encode_original_source_basis_data(validated,None)
    domain._check_direct_owners(witnesses,fresh=True)
    return dict(schema=1,kind="full_source20_basis_package_v1",manifest=manifest,nodes=writer.nodes,authority_flags=_flags())


def prepare_original_event_basis_data(plan,event_ids,*,prefix_lookup=None):
    return OriginalPlanEventBasisData(plan,event_ids,prefix_lookup=prefix_lookup)


def derive_event_replay_package(plan,event_id,*,_context=None):
    """Closed selected original validation; actual SQL Claim/Head/CAS is separate.

    Batch callers prepare once for actual selected keys. No N-times wholeplan
    digest/common-source validation is required for N mapped events of one plan.
    """
    p=_codec();shared=prepare_original_event_basis_data(plan,(event_id,)) if _context is None else _context
    if type(shared) is not OriginalPlanEventBasisData or shared.original is not plan or event_id not in shared.results:
        raise ValueError('actual same-plan selected event DATA context required')
    plan=shared.plan;writer=shared.writer;h=plan['header'];source=plan['source_facts'];activity=source['activity'];funding=source['funding']
    index,payment=shared.payments[event_id];legacy=payment['legacy_locked_event'] is not None
    provenance=dict(schema=2,kind='original_source_selected_event_derivation_v2',source_plan_sha256=shared.source_plan_sha256,legacy_original_plan_sha256=shared.legacy_original_plan_sha256,
        original_context_sha256=p.digest(shared.context),original_request_sha256=None if legacy else shared.inputs[event_id]['request_sha256'],
        original_result_sha256=None if legacy else payment['resolution']['result_sha256'],
        selected_event_id=event_id,other_events_replayed=False,authority_flags=_flags())
    descriptor=None if legacy else dict(schema=1,kind='original_r1_request_descriptor_v1',budget=shared.inputs[event_id]['budget'],
        activity_facts_sha256=activity['facts_sha256'],funding_facts_sha256=funding['facts_sha256'],
        identity_sha256=source['entry_identity']['identity_sha256'])
    def optional_root(value):return None if value is None else writer.encode(value)['ref']
    record=dict(schema=2,kind='original_allocation_event_replay_v2',event_id=event_id,scope_sha256=p.digest(h['scope']),entry_id=h['entry_id'],
        position_id=h['position_id'],basis_root=shared.basis_root,native_root=writer.encode(payment['native'])['ref'],
        request_root=optional_root(descriptor),resolution_root=optional_root(payment['resolution']),
        context_root=writer.encode(shared.context)['ref'],legacy_root=optional_root(payment['legacy_locked_event']),payment_root=writer.encode(payment)['ref'],
        native_index=index,source_funding_root=shared.funding_root,native_index_root=shared.native_index_root,
        provenance=provenance,authority_flags=_flags())
    return dict(schema=1,kind='selected_original_event_package_v1',manifest=deepcopy(shared.manifest),event_record=record,
        nodes=writer.nodes,selected_result=deepcopy(shared.results[event_id]),authority_flags=_flags())


def expand_event_replay_record_data(manifest,record,lookup):
    """One genuine r1 replay. Never validates/replays all historical plan payments."""
    from trading import futrend_cash_allocation_plan_v3 as owner
    p=_codec();p.shape(manifest,('schema','kind','header_root','basis_root','funding_root','native_index_root','legacy_prefix_root','source_facts_root','source_context_sha256','publication_root','replay_policy_root','source_plan_sha256','source_plan_version','legacy_original_plan_sha256','source_form','authority_flags'))
    p.shape(record,('schema','kind','event_id','scope_sha256','entry_id','position_id','basis_root','native_root','request_root','resolution_root','context_root','legacy_root','payment_root','native_index','source_funding_root','native_index_root','provenance','authority_flags'))
    if type(manifest['schema'])is not int or manifest['schema']!=2 or manifest['kind']!='original_episode_source_manifest_v2':raise ValueError('known shared source plan required')
    if type(record['schema'])is not int or record['schema']!=2 or record['kind']!='original_allocation_event_replay_v2':raise ValueError('known original event record required')
    _no_authority(manifest['authority_flags']);_no_authority(record['authority_flags'])
    if any(record[a]!=manifest[b] for a,b in (('basis_root','basis_root'),('source_funding_root','funding_root'),('native_index_root','native_index_root'))):
        raise ValueError('actual shared source roots differ')
    if manifest['source_form']!='complete shared source DATA; only selected event records exist':raise ValueError('known shared source DATA meaning required')
    reader=NodeReader(lookup);header=reader.value(dict(ref=manifest['header_root']));basis=reader.value(dict(ref=record['basis_root']))
    p.shape(basis,('schema','kind','scope','entry_identity','inventory_template','activity','source_policy','fragments','allocation_contract'))
    if type(basis['schema'])is not int or basis['schema']!=1 or basis['kind']!='original_episode_replay_basis_v1':raise ValueError('known complete episode basis required')
    if (p.digest(basis['scope'])!=record['scope_sha256'] or header['scope']!=basis['scope'] or header['entry_id']!=record['entry_id']
            or header['position_id']!=record['position_id'] or basis['entry_identity']['entry_id']!=record['entry_id']
            or basis['entry_identity']['position_id']!=record['position_id']):raise ValueError('original episode subject differs')
    if (type(manifest['source_plan_version'])is not int or manifest['source_plan_version']not in (3,20)
            or header['schema']!=manifest['source_plan_version']):raise ValueError('closed source plan version differs')
    if manifest['source_plan_version']==3:
        if manifest['legacy_original_plan_sha256']!=manifest['source_plan_sha256']:raise ValueError('retained original Plan3 identity differs')
    elif manifest['legacy_original_plan_sha256']is not None:raise ValueError('new source20 cannot claim a retained Plan3 identity')
    p.hash_text(manifest['source_plan_sha256']);p.hash_text(manifest['source_context_sha256'])
    publication=reader.value(dict(ref=manifest['publication_root']))
    if manifest['source_plan_version']==20:
        p.shape(publication,('status','writable','cash_effect_applied'))
        if publication!={'status':'unprojected_source_replay_data_only','writable':False,'cash_effect_applied':False}:
            raise ValueError('new source20 must remain unprojected DATA')
    # Native-index membership is proved through real ordered Merkle nodes, not a
    # caller-provided event key or independently selected endpoint/bounds.
    if header.get('header_abi_version')==2:
        funding=reader.value(dict(ref=manifest['funding_root']));sequence=funding['native_sequence']
        if (native_funding_count_data(funding)!=header['payment_count']
                or sequence['sequence_root']!=record['native_index_root']):
            raise ValueError('actual complete native sequence root differs')
        native_lookup=_actual_prefix_sequence_lookup(lookup)
        native_handle=prefix_sequence_item_handle_data(record['native_index_root'],header['payment_count'],record['native_index'],native_lookup)
    else:
        index_ref=reader.object_field(manifest['funding_root'],'payments')
        if reader.node(record['native_index_root'])['count']!=header['payment_count']:raise ValueError('complete header native count differs')
        if index_ref!=dict(ref=record['native_index_root']):raise ValueError('complete original funding inventory root differs')
        native_handle=reader.array_item(record['native_index_root'],record['native_index'])
    if native_handle!=dict(ref=record['native_root']):raise ValueError('actual native event membership differs')
    native=(NodeReader(native_lookup).value(native_handle) if header.get('header_abi_version')==2
        else reader.value(native_handle))
    if native['event_id']!=record['event_id']:raise ValueError('native event key differs')
    if header.get('header_abi_version')==2:
        from core.futrend_allocation_dag_sql_v1 import read_prefix_sequence_event_handle_db
        if read_prefix_sequence_event_handle_db(native_lookup.conn,record['native_index_root'],header['payment_count'],native['event_id'])!=native_handle:
            raise ValueError('actual selected native sealed index differs')
    provenance=record['provenance'];p.shape(provenance,('schema','kind','source_plan_sha256','legacy_original_plan_sha256','original_context_sha256','original_request_sha256','original_result_sha256','selected_event_id','other_events_replayed','authority_flags'))
    _no_authority(provenance['authority_flags'])
    if (provenance['schema']!=2 or type(provenance['schema'])is not int or provenance['kind']!='original_source_selected_event_derivation_v2'
            or provenance['source_plan_sha256']!=manifest['source_plan_sha256'] or provenance['legacy_original_plan_sha256']!=manifest['legacy_original_plan_sha256'] or provenance['selected_event_id']!=record['event_id']
            or provenance['other_events_replayed']is not False):raise ValueError('closed actual derivation DATA differs')
    context=reader.value(dict(ref=record['context_root']))
    if manifest['source_plan_version']==3:
        if manifest['replay_policy_root']is not None:raise ValueError('retained Plan3 cannot acquire a new policy')
    else:
        policy=reader.value(dict(ref=manifest['replay_policy_root']))
        p.shape(policy,('schema','kind','resolver_profile','resolver_closure_sha256','budget'))
        if type(policy['schema'])is not int or policy['schema']!=1 or policy['kind']!='original_r1_selected_replay_policy_v1':raise ValueError('explicit closed source20 policy required')
        if any(policy[k]!=context[k] for k in ('resolver_profile','resolver_closure_sha256')):raise ValueError('actual recorded algorithm profile differs')
    if p.digest(context)!=provenance['original_context_sha256']:raise ValueError('original context projection differs')
    def optional_value(root):return None if root is None else reader.value(dict(ref=root))
    locked=optional_value(record['legacy_root']);descriptor=optional_value(record['request_root']);resolution=optional_value(record['resolution_root'])
    payment=reader.value(dict(ref=record['payment_root']))
    p.shape(payment,('native','legacy_locked_event','resolution','native_cash_effect','constraints_status','charged_quantity_field_semantics'))
    if (p.canonical(payment['native'])!=p.canonical(native) or p.canonical(payment['legacy_locked_event'])!=p.canonical(locked)
            or p.canonical(payment['resolution'])!=p.canonical(resolution)):
        raise ValueError('complete selected original payment fields differ')
    prefix=reader.value(dict(ref=manifest['legacy_prefix_root']))
    _validate_sealed_prefix_header_data(prefix,header,lookup)
    retained=_selected_prefix_event_data(prefix,record['event_id'],lookup)
    if p.canonical(locked)!=p.canonical(retained):
        raise ValueError('selected original prefix event lock/presence differs')
    if locked is not None:
        if (locked['settle_time_ms']!=native['settle_time_ms'] or locked['signed_cost_decimal']!=native['cost_usdt']
                or locked['native_payment_sha256']!=native['native_row_sha256'] or payment['native_cash_effect']!='legacy_unchanged'):
            raise ValueError('selected original prefix/native payload differs')
        if descriptor is not None or resolution is not None or provenance['original_request_sha256']is not None or provenance['original_result_sha256']is not None:
            raise ValueError('legacy BOOKED/event cannot be reallocated')
        return dict(result=None,legacy_unchanged=True,other_events_replayed=False,authority_flags=_flags())
    if payment['native_cash_effect']!='unpublished_native_settlement':raise ValueError('new source event has no unprojected input state')
    p.shape(descriptor,('schema','kind','budget','activity_facts_sha256','funding_facts_sha256','identity_sha256'))
    if manifest['source_plan_version']==20 and p.canonical(descriptor['budget'])!=p.canonical(policy['budget']):raise ValueError('actual selected source20 budget differs')
    activity=basis['activity'];identity=basis['entry_identity']
    funding_hash=reader.value(reader.object_field(manifest['funding_root'],'facts_sha256'))
    if (type(descriptor['schema'])is not int or descriptor['schema']!=1 or descriptor['kind']!='original_r1_request_descriptor_v1'
            or descriptor['activity_facts_sha256']!=activity['facts_sha256'] or descriptor['funding_facts_sha256']!=funding_hash
            or descriptor['identity_sha256']!=identity['identity_sha256']):raise ValueError('actual complete original request source bindings differ')
    inventory=_inventory_template(basis['inventory_template'],activity['facts_sha256'],restore=True)
    request=owner._request(basis['scope'],inventory,native,funding_hash,identity['identity_sha256'],descriptor['budget'])
    if p.digest(request)!=provenance['original_request_sha256']:raise ValueError('full original reconstructed request differs')
    function,binding,version=owner._resolver_snapshot(owner._context_profile(context))
    # The immutable Source-FK seal binds the genuine derivation; these DATA
    # hashes never manufacture Source authority from a caller dictionary.
    source_pairs=(('activity',reader.object_field(record['basis_root'],'activity')),
        ('entry_identity',reader.object_field(record['basis_root'],'entry_identity')),
        ('source_policy',reader.object_field(record['basis_root'],'source_policy')),
        ('funding',dict(ref=manifest['funding_root'])))
    if any(reader.object_field(manifest['source_facts_root'],key)!=handle for key,handle in source_pairs):
        raise ValueError('complete actual source-tree membership differs')
    owner._validate_replay_context(context,p.digest(inventory),manifest['source_context_sha256'],version)
    compact,result=owner._resolve_ref(request,context,function,binding)
    if p.canonical(compact)!=p.canonical(resolution) or compact['result_sha256']!=provenance['original_result_sha256']:
        raise ValueError('original coupled result/status/budget/remainder differs')
    owner._resolver_postimage(function,binding,version)
    return dict(result=result,legacy_unchanged=False,other_events_replayed=False,authority_flags=_flags())


def validate_event_replay_package_data(package):
    """Closed selected-result comparison DATA; actual SQL provenance is separate."""
    p=_codec();p.shape(package,('schema','kind','manifest','event_record','nodes','selected_result','authority_flags'))
    if type(package['schema'])is not int or package['schema']!=1 or package['kind']!='selected_original_event_package_v1':
        raise ValueError('known selected-event package required')
    _no_authority(package['authority_flags'])
    # Enforces real child-first records and every body/hash without materializing
    # the whole historical fullplan or replaying unrelated event results.
    for page in iter_node_pages(package['nodes']):
        for item in page:node_child_keys(item['body'])
    replay=expand_event_replay_record_data(package['manifest'],package['event_record'],package['nodes'])
    if p.canonical(replay['result'])!=p.canonical(package['selected_result']):raise ValueError('complete original selected result differs')
    return replay


def reconstruct_source_plan_v20_data(manifest,lookup):
    """Lossless NEW source20 only; historical Plan3 needs its actual V19 fullrow."""
    from trading import futrend_cash_allocation_plan_v3 as owner
    if manifest.get('source_plan_version')!=20 or manifest.get('legacy_original_plan_sha256')is not None:
        raise ValueError('retained full Plan3 must be read from its actual immutable V19 row')
    _no_authority(manifest['authority_flags']);reader=NodeReader(lookup)
    basis=reader.value(dict(ref=manifest['basis_root']));source=reader.value(dict(ref=manifest['source_facts_root']))
    value=dict(header=reader.value(dict(ref=manifest['header_root'])),kind='native_cash_shared_source_plan_v20',
        source_facts=source,inventory=_inventory_template(basis['inventory_template'],basis['activity']['facts_sha256'],restore=True),
        fragments=basis['fragments'],legacy_prefix=reader.value(dict(ref=manifest['legacy_prefix_root'])),
        allocation_contract=basis['allocation_contract'],replay_policy=reader.value(dict(ref=manifest['replay_policy_root'])),
        publication=reader.value(dict(ref=manifest['publication_root'])),authority_flags=_flags())
    value=owner.validate_shared_source_plan_v20(value,prefix_lookup=lookup)
    if _codec().digest(value)!=manifest['source_plan_sha256']:raise ValueError('lossless actual source20 identity differs')
    return value


def _source20_payment_data(native,locked,resolution):
    """Single original selected-payment constructor, no economic allocation."""
    return dict(native=deepcopy(native),legacy_locked_event=deepcopy(locked),resolution=resolution,
        native_cash_effect='legacy_unchanged'if locked is not None else'unpublished_native_settlement',
        constraints_status='no_native_exposure_time_or_fair_price_bounds',
        charged_quantity_field_semantics='unqualified; no quantity inferred from spelling')


class SealedSource20BasisData(tuple):
    """Immutable conditional DATA from an ACTUAL SQL-sealed original source.

    No type/hash/flag here proves that SQL fact. The genuine controller itself
    creates and holds this identity, verifies original source validation/FK
    seals and performs actual fresh Claim/Source/Head CAS before any write.
    """
    __slots__=()
    def __new__(cls,manifest,lookup):
        import sys
        from trading import allocation_domain_equivalence_v1 as domain
        from trading import futrend_cash_allocation_plan_v3 as owner
        p=_codec()
        witnesses=tuple(domain._direct_owner_witness(module)for module in
            (domain,owner,sys.modules[__name__],p))
        p.shape(manifest,('schema','kind','header_root','basis_root','funding_root','native_index_root',
            'legacy_prefix_root','source_facts_root','source_context_sha256','publication_root','replay_policy_root',
            'source_plan_sha256','source_plan_version','legacy_original_plan_sha256','source_form','authority_flags'))
        if (type(manifest['schema'])is not int or manifest['schema']!=2
                or manifest['kind']!='original_episode_source_manifest_v2'
                or type(manifest['source_plan_version'])is not int or manifest['source_plan_version']!=20
                or manifest['legacy_original_plan_sha256']is not None
                or manifest['source_form']!='complete shared source DATA; only selected event records exist'):
            raise ValueError('actual new sealed Source20 manifest required; V19 uses retained adapter')
        _no_authority(manifest['authority_flags'])
        for name in ('header_root','basis_root','funding_root','native_index_root','legacy_prefix_root',
                'source_facts_root','source_context_sha256','publication_root','replay_policy_root','source_plan_sha256'):p.hash_text(manifest[name])
        reader=NodeReader(lookup);header=reader.value(dict(ref=manifest['header_root']))
        if header.get('header_abi_version')==2:
            from core import futrend_allocation_dag_sql_v1,futrend_funding_source_stage_v1
            witnesses+=tuple(domain._direct_owner_witness(module) for module in
                (futrend_allocation_dag_sql_v1,futrend_funding_source_stage_v1))
        basis=reader.value(dict(ref=manifest['basis_root']))
        p.shape(basis,('schema','kind','scope','entry_identity','inventory_template','activity','source_policy','fragments','allocation_contract'))
        if (type(basis['schema'])is not int or basis['schema']!=1 or basis['kind']!='original_episode_replay_basis_v1'
                or type(header['schema'])is not int or header['schema']!=20
                or header['scope']!=basis['scope'] or header['entry_id']!=basis['entry_identity']['entry_id']
                or header['position_id']!=basis['entry_identity']['position_id']):raise ValueError('actual common source subject differs')
        prefix=reader.value(dict(ref=manifest['legacy_prefix_root']))
        if prefix.get('schema')==2 and header.get('header_abi_version')!=2:
            from core import futrend_allocation_dag_sql_v1
            witnesses+=(domain._direct_owner_witness(futrend_allocation_dag_sql_v1),)
        _validate_sealed_prefix_header_data(prefix,header,lookup)
        retained=None
        if not (type(prefix) is dict and prefix.get('schema')==2):
            retained={row['event_id']:row for row in prefix['events']}
            if len(retained)!=len(prefix['events']):raise ValueError('duplicate actual original prefix event')
        publication=reader.value(dict(ref=manifest['publication_root']))
        if publication!={'status':'unprojected_source_replay_data_only','writable':False,'cash_effect_applied':False}:
            raise ValueError('sealed source remains unprojected DATA only')
        if header.get('header_abi_version')==2:
            funding=reader.value(dict(ref=manifest['funding_root']));count=native_funding_count_data(funding)
            if funding['native_sequence']['sequence_root']!=manifest['native_index_root']:
                raise ValueError('actual full native sequence membership differs')
        else:
            if reader.object_field(manifest['funding_root'],'payments')!=dict(ref=manifest['native_index_root']):
                raise ValueError('actual full funding/native inventory membership differs')
            count=reader.node(manifest['native_index_root'])['count']
            if type(count)is not int or not 0<=count<=500:raise ValueError('actual complete native count differs')
        if count!=header['payment_count']:raise ValueError('actual complete native header count differs')
        pairs=(('activity',reader.object_field(manifest['basis_root'],'activity')),
            ('entry_identity',reader.object_field(manifest['basis_root'],'entry_identity')),
            ('source_policy',reader.object_field(manifest['basis_root'],'source_policy')),
            ('funding',dict(ref=manifest['funding_root'])))
        if any(reader.object_field(manifest['source_facts_root'],key)!=handle for key,handle in pairs):
            raise ValueError('actual source tree/common membership differs')
        policy=reader.value(dict(ref=manifest['replay_policy_root']))
        function,binding,version=owner._resolver_snapshot(policy['resolver_profile'])
        expected=dict(schema=1,kind='original_r1_selected_replay_policy_v1',**version,
            budget=dict(max_states=max(1,100000//max(1,count)),max_paths=10000,max_vectors=1024))
        if p.canonical(policy)!=p.canonical(expected):raise ValueError('actual original sealed policy/budget differs')
        inventory=_inventory_template(basis['inventory_template'],basis['activity']['facts_sha256'],restore=True)
        context=dict(schema=2,kind='coupled_resolution_replay_context_v2',inventory_sha256=p.digest(inventory),
            source_context_sha256=manifest['source_context_sha256'],**version)
        funding_sha=reader.value(reader.object_field(manifest['funding_root'],'facts_sha256'));p.hash_text(funding_sha)
        payload=domain._immutable(dict(manifest=deepcopy(manifest),header=header,basis=basis,inventory=inventory,
            context=context,policy=policy,version=version,retained=retained,prefix=prefix,funding_sha256=funding_sha,count=count))
        result=tuple.__new__(cls,(payload,domain._hold_r1(binding),witnesses))
        result.check();domain._check_direct_owners(witnesses,fresh=True)
        return result

    def check(self):
        from trading import allocation_domain_equivalence_v1 as domain
        domain._check_direct_owners(self[2])
        binding=domain._binding_from_hold(self[1])
        if not binding.matches(self[1][0].resolve_allocation_v3):raise ValueError('actual original sealed R1 owner changed')


def prepare_selected_source20_basis_from_sealed_data(manifest,lookup):
    """Common inventory/context once per genuine controller phase, ZERO solver."""
    return SealedSource20BasisData(manifest,lookup)


def _derive_selected_event_data(basis,event_index,lookup,*,_phase_common=None,_phase_domain_basis=None):
    """One selected event. Private shared operands require the original phase frame."""
    if _phase_common is not None:
        import sys
        caller=sys._getframe(1)
        try:
            if (caller.f_code is not selected_source20_request_phase_data.__code__
                    or caller.f_globals is not globals() or caller.f_locals.get('basis')is not basis
                    or caller.f_locals.get('common')is not _phase_common
                    or caller.f_locals.get('domain_basis')is not _phase_domain_basis):
                raise ValueError('actual original private request phase frame required')
        finally:
            del caller
    if _phase_domain_basis is not None and _phase_common is None:
        raise ValueError('private common phase required for original domain operands')
    from trading import allocation_domain_equivalence_v1 as domain
    from trading import futrend_cash_allocation_plan_v3 as owner
    if type(basis)is not SealedSource20BasisData:raise ValueError('actual original controller basis identity required')
    basis.check();data=basis[0];p=_codec();manifest=domain._mutable(data['manifest'])
    reader=NodeReader(lookup)
    if data['header'].get('header_abi_version')==2:
        native_lookup=_actual_prefix_sequence_lookup(lookup)
        native_handle=prefix_sequence_item_handle_data(manifest['native_index_root'],data['count'],event_index,native_lookup)
        native=NodeReader(native_lookup).value(native_handle)
        from core.futrend_allocation_dag_sql_v1 import read_prefix_sequence_event_handle_db
        if read_prefix_sequence_event_handle_db(native_lookup.conn,manifest['native_index_root'],data['count'],native['event_id'])!=native_handle:
            raise ValueError('actual selected native sealed index differs')
    else:
        native_handle=reader.array_item(manifest['native_index_root'],event_index)
        native=reader.value(native_handle)
    key=native['event_id']
    if (type(event_index)is not int or not 0<=event_index<data['count']
            or native_handle.get('ref')is None):raise ValueError('actual selected native object membership required')
    header=domain._mutable(data['header']);identity=domain._mutable(data['basis']['entry_identity'])
    if data['retained'] is None:
        locked=_selected_prefix_event_data(domain._mutable(data['prefix']),key,lookup)
    else:locked=domain._mutable(data['retained'].get(key))
    context=domain._mutable(data['context'])
    policy=domain._mutable(data['policy'])
    if locked is not None and (locked['settle_time_ms']!=native['settle_time_ms']
            or locked['signed_cost_decimal']!=native['cost_usdt']
            or locked['native_payment_sha256']!=native['native_row_sha256']):raise ValueError('actual original locked native differs')
    request=None;compact=None;result=None
    if locked is None:
        if _phase_common is None:
            inventory=domain._mutable(data['inventory'])
            request=owner._request(header['scope'],inventory,native,data['funding_sha256'],identity['identity_sha256'],policy['budget'])
        else:
            # Only the top-level request/payment/budget are event-local. R1 reads
            # the same original common containers, never a cached result.
            request=dict(_phase_common,payment=owner._payment_request(_phase_common['identity'],native,data['funding_sha256']),
                budget=deepcopy(policy['budget']))
        function=basis[1][0].resolve_allocation_v3;binding=domain._binding_from_hold(basis[1])
        owner._validate_replay_context(context,context['inventory_sha256'],manifest['source_context_sha256'],domain._mutable(data['version']))
        compact,result=owner._resolve_ref(request,context,function,binding)
    payment=_source20_payment_data(native,locked,compact);writer=NodeWriter()
    provenance=dict(schema=2,kind='original_source_selected_event_derivation_v2',source_plan_sha256=manifest['source_plan_sha256'],
        legacy_original_plan_sha256=None,original_context_sha256=p.digest(context),
        original_request_sha256=None if request is None else p.digest(request),
        original_result_sha256=None if compact is None else compact['result_sha256'],
        selected_event_id=key,other_events_replayed=False,authority_flags=_flags())
    descriptor=None if locked is not None else dict(schema=1,kind='original_r1_request_descriptor_v1',budget=policy['budget'],
        activity_facts_sha256=data['basis']['activity']['facts_sha256'],funding_facts_sha256=data['funding_sha256'],identity_sha256=identity['identity_sha256'])
    def optional_root(value):return None if value is None else writer.encode(value)['ref']
    record=dict(schema=2,kind='original_allocation_event_replay_v2',event_id=key,scope_sha256=p.digest(header['scope']),
        entry_id=header['entry_id'],position_id=header['position_id'],basis_root=manifest['basis_root'],native_root=native_handle['ref'],
        request_root=optional_root(descriptor),resolution_root=optional_root(compact),context_root=writer.encode(context)['ref'],
        legacy_root=optional_root(locked),payment_root=writer.encode(payment)['ref'],native_index=event_index,
        source_funding_root=manifest['funding_root'],native_index_root=manifest['native_index_root'],provenance=provenance,authority_flags=_flags())
    basis.check()
    if _phase_domain_basis is not None:
        domain_package=None if request is None else domain._original_phase_domain_template_data(
            _phase_domain_basis,request,context,compact,native)
        return dict(schema=3,kind='selected_source20_private_phase_domain_event_package_v3',manifest=manifest,event_record=record,
            new_nodes=writer.nodes,selected_request_sha256=provenance['original_request_sha256'],
            selected_result=deepcopy(result),context=deepcopy(context),domain_package=domain_package,
            existing_source_roots_required=True,other_events_replayed=False,authority_flags=_flags())
    if _phase_common is not None:
        # Never leak an input container held by the suspended generator. Result
        # and context are detached even if a future original result aliases input.
        return dict(schema=2,kind='selected_source20_private_phase_event_package_v2',manifest=manifest,event_record=record,
            new_nodes=writer.nodes,selected_request_sha256=provenance['original_request_sha256'],
            selected_result=deepcopy(result),context=deepcopy(context),
            existing_source_roots_required=True,other_events_replayed=False,authority_flags=_flags())
    return dict(schema=1,kind='selected_sealed_source20_event_package_v1',manifest=manifest,event_record=record,
        new_nodes=writer.nodes,selected_request=request,selected_result=result,context=context,
        existing_source_roots_required=True,other_events_replayed=False,authority_flags=_flags())


def derive_selected_event_from_sealed_source(basis,event_index,lookup):
    """Retained copying V1 DATA API; no shared-container liveness claim."""
    return _derive_selected_event_data(basis,event_index,lookup)


def selected_source20_request_phase_data(basis,*,domain_basis=None):
    """Original generator, private common operands once; conditional DATA only.

    Genuine controller creates/holds this generator and exact basis/worker/thread
    identity, checks gi_code/gi_frame globals, actual immutable SQL source seals,
    and fresh Claim/Epoch/Head CAS. No token/hash/caller boolean grants authority.
    next() yields a small ready packet; send((token,'derive',index,lookup)) yields
    one detached V2 event packet. send((token,'finish')) closes and returns the
    fresh owner POST in StopIteration.value. close()/any failure clears Common.
    All preparation/replay/POST remains outside explicit SQL/State locks.
    """
    import threading
    from trading import allocation_domain_equivalence_v1 as domain
    from trading import futrend_cash_allocation_plan_v3 as owner
    if type(basis)is not SealedSource20BasisData:raise ValueError('actual original controller basis identity required')
    basis.check();data=basis[0];token=object();thread=threading.current_thread();common=None
    domain_root=None
    try:
        if domain_basis is not None:domain_root=domain._bind_domain_basis_to_original_phase_data(domain_basis,basis)
        inventory=domain._mutable(data['inventory'])
        common=owner._request_common(domain._mutable(data['header']['scope']),inventory,data['basis']['entry_identity']['identity_sha256'])
        inventory=None
        command=yield dict(schema=1,kind='selected_source20_private_request_phase_v1',phase_identity=token,
            source_plan_sha256=data['manifest']['source_plan_sha256'],
            **({}if domain_basis is None else{'domain_common_root':domain_root}),authority_flags=_flags())
        while True:
            if threading.current_thread()is not thread:raise ValueError('original request phase thread changed')
            basis.check()
            if (type(command)is not tuple or len(command)not in (2,4) or command[0]is not token
                    or type(command[1])is not str):raise ValueError('actual original private request phase command required')
            if len(command)==2 and command[1]=='finish':
                if domain_basis is not None:domain.finish_current_domain_basis_data(domain_basis)
                return finish_selected_source20_basis_data(basis)
            if len(command)!=4 or command[1]!='derive':raise ValueError('closed original request phase operation required')
            packet=_derive_selected_event_data(basis,command[2],command[3],_phase_common=common,_phase_domain_basis=domain_basis)
            command=yield packet
            packet=None
    finally:
        if common is not None:common.clear()
        common=None;inventory=None;packet=None;command=None;basis=None;data=None;domain_basis=None


def finish_selected_source20_basis_data(basis):
    """Fresh source/loaded owner POST outside locks before actual controller CAS."""
    from trading import allocation_domain_equivalence_v1 as domain
    from trading import futrend_cash_allocation_plan_v3 as owner
    if type(basis)is not SealedSource20BasisData:raise ValueError('actual original controller basis required')
    basis.check();owner._resolver_postimage(basis[1][0].resolve_allocation_v3,domain._binding_from_hold(basis[1]),
        domain._mutable(basis[0]['version']));domain._check_direct_owners(basis[2],fresh=True)
    return dict(schema=1,kind='selected_source20_phase_postimage_data_v1',source_plan_sha256=basis[0]['manifest']['source_plan_sha256'],authority_flags=_flags())
