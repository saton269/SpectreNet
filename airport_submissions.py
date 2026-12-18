"""Public add-only airport requests, with a private SQLite review queue."""
import hmac
import logging
from threading import Thread, BoundedSemaphore
import json
import os
import re
import sqlite3
import time
import uuid
from collections import deque
from datetime import datetime, timezone
from flask import request, jsonify
from urllib.parse import urlsplit, unquote, quote, urlencode
from urllib.request import Request, urlopen

TURNSTILE_URL='https://challenges.cloudflare.com/turnstile/v0/siteverify'
TURNSTILE_ACTION='airport_submission'
TURNSTILE_HOSTS={'spectreindustries.pages.dev','development.spectreindustries.pages.dev'}

_notification_slots = BoundedSemaphore(4)
_notification_log = logging.getLogger(__name__)


def send_discord_notification(payload, created, sid, *, test=False):
    """Send one notification; never log the webhook URL or contact data."""
    webhook = os.environ.get('SPECTRE_DISCORD_WEBHOOK', '').strip()
    if not webhook:
        return False
    try:
        parsed = urlsplit(webhook)
        if (parsed.scheme != 'https' or parsed.netloc != 'discord.com'
                or not re.fullmatch(r'/api/webhooks/[0-9]+/[A-Za-z0-9_-]+', parsed.path)
                or parsed.query or parsed.fragment):
            _notification_log.warning('Invalid Discord webhook configuration')
            return False
        environment = os.environ.get('SPECTRE_ENVIRONMENT', 'DEV').strip().upper()
        if environment not in ('DEV', 'PROD'):
            environment = 'UNKNOWN'
        embed = {
            'title': 'Notification test' if test else 'New airport submission',
            'color': 0x389FD5,
            'description': f"{payload['code']} — {payload['name']}",
            'fields': [
                {'name': 'Submitted by', 'value': payload['contact'], 'inline': True},
                {'name': 'Environment', 'value': environment, 'inline': True},
                {'name': 'Continent', 'value': payload['area'], 'inline': True},
                {'name': 'Status', 'value': 'Test only' if test else 'Awaiting review', 'inline': True},
            ],
            'timestamp': datetime.fromtimestamp(created, timezone.utc).isoformat(),
            'footer': {'text': 'Spectre Industries | Technology Behind Every Operation.'},
        }
        req = Request(webhook, data=json.dumps({'embeds': [embed],
                      'allowed_mentions': {'parse': []}}).encode('utf-8'),
                      headers={'Content-Type': 'application/json', 'User-Agent': 'SpectreNet/1.0'}, method='POST')
        with urlopen(req, timeout=5) as response:
            return 200 <= response.status < 300
    except Exception as exc:
        _notification_log.warning('Discord notification failed for %s (%s)', sid, type(exc).__name__)
        return False


def queue_discord_notification(payload, created, sid):
    if not os.environ.get('SPECTRE_DISCORD_WEBHOOK', '').strip():
        return
    if not _notification_slots.acquire(blocking=False):
        _notification_log.warning('Discord notification capacity reached for %s', sid)
        return
    def deliver():
        try:
            send_discord_notification(payload, created, sid)
        finally:
            _notification_slots.release()
    try:
        Thread(target=deliver, name='spectre-discord', daemon=True).start()
    except Exception:
        _notification_slots.release()
        _notification_log.warning('Could not start Discord notification for %s', sid)


class VerificationUnavailable(Exception):
    pass

def verify_turnstile(token, origin=None):
    """Return only after Cloudflare confirms a genuine challenge for our form."""
    secret=os.environ.get('SPECTRE_TURNSTILE_SECRET','').strip()
    # Never enable a hosted API with Cloudflare's public dummy secret keys.
    if not secret or re.fullmatch(r'[123]x0+[A-Z]{2}',secret):
        raise VerificationUnavailable()
    if not isinstance(token,str) or not token or len(token)>2048 or not token.strip():
        raise ValueError('Complete the security verification before submitting.')
    if 'DUMMY.TOKEN' in token:
        raise ValueError('Use the hosted website to complete real security verification.')
    req=Request(TURNSTILE_URL,data=urlencode({'secret':secret,'response':token}).encode('ascii'),
                headers={'Content-Type':'application/x-www-form-urlencoded','Accept':'application/json'},
                method='POST')
    try:
        with urlopen(req,timeout=5) as response:
            result=json.loads(response.read(16384))
    except (OSError,ValueError):
        raise VerificationUnavailable() from None
    if not isinstance(result,dict):
        raise VerificationUnavailable()
    if result.get('success') is not True:
        errors=result.get('error-codes',[])
        if not isinstance(errors,list) or any(e in errors for e in ('missing-input-secret','invalid-input-secret','internal-error','bad-request')):
            raise VerificationUnavailable()
        raise ValueError('Security verification failed or expired. Please try again.')
    hostname=result.get('hostname')
    if not isinstance(hostname,str) or hostname not in TURNSTILE_HOSTS or result.get('action')!=TURNSTILE_ACTION:
        raise ValueError('Security verification is not valid for this website.')
    if origin and urlsplit(origin).hostname!=hostname:
        raise ValueError('Security verification is not valid for this website.')

CODE=re.compile(r'[A-Za-z]{4}')
RUNWAY=re.compile(r'RWY_[A-Z0-9]{1,16}')
END=re.compile(r'(0[1-9]|[12][0-9]|3[0-6])[LRC]?')
PAD=re.compile(r'H[1-9][0-9]{0,3}')
AREAS=('Sansara','Heterocera','Bellisseria','Satori','Jeogeot','Corsica','Nautilus','Gaeta I','Gaeta V','Blake Sea','Second Norway','Zindra','Sharp','Northern Ocean','Western Ocean','Central Ocean','Little Pacific Ocean','South-East Ocean','South-West Ocean','Private Estate','Other / Unknown')
TYPES=('Airport','Airstrip','Heliport','Seaplane base','Mixed','Other')

def require(ok,message):
    if not ok: raise ValueError(message)

def text(value,label,limit,required=True):
    require(isinstance(value,str),f'Invalid {label}')
    value=value.strip()
    require(len(value)<=limit and (value or not required),f'Invalid {label}')
    require(not any(ord(c)<32 and c not in '\n\t' for c in value),f'Invalid {label}')
    return value

def normalize_code(value):
    require(isinstance(value,str),'Airport code must contain exactly four letters (A–Z)')
    value=value.strip()
    require(CODE.fullmatch(value),'Airport code must contain exactly four letters (A–Z)')
    return value.upper()

def normalize_name(v):
    return ' '.join(v.casefold().split())

def parse_slurl(value):
    value=text(value,'airport SLURL',500)
    try:
        u=urlsplit(value)
        require(u.scheme in ('http','https') and u.netloc.lower()=='maps.secondlife.com' and not u.query and not u.fragment,'Use a Second Life Maps SLURL')
        parts=u.path.strip('/').split('/')
        require(len(parts)==5 and parts[0]=='secondlife','SLURL must include region, X, Y and Z')
        region=text(unquote(parts[1],errors='strict'),'SL region name',100)
        require(not any(c in region for c in '/\\') and not any(ord(c)<32 for c in region),'Invalid region name')
        require(all(re.fullmatch(r'[0-9]{1,5}',p) for p in parts[2:]),'Invalid SLURL coordinates')
        x,y,z=map(int,parts[2:])
        require(0<=x<=255 and 0<=y<=255 and 0<=z<=4096,'SLURL coordinates out of range')
        return region,x,y,z,f'https://maps.secondlife.com/secondlife/{quote(region,safe="")}/{x}/{y}/{z}'
    except (ValueError,UnicodeError) as e:
        raise ValueError(str(e)) from e

def normalize_submission(body):
    require(isinstance(body,dict),'Expected a JSON object')
    code=normalize_code(body.get('code'))
    name=text(body.get('name'),'airport name',120)
    contact=text(body.get('contact'),'Second Life username or legacy name',80)
    sim,x,y,z,slurl=parse_slurl(body.get('slurl'))
    area=body.get('area'); require(area in AREAS,'Select geographical area')
    typ=body.get('type'); require(typ in TYPES,'Select facility type')
    size=body.get('size'); require(size in ('Small','Medium','Large','Unsure'),'Select facility size')
    mode=body.get('mode');require(mode in ('Shared','Separate'),'Select ground mode')
    def freq(value,label,optional=False):
        if optional and value in (None,''):return None
        require(type(value) is int and 118000<=value<=136975,f'Invalid {label} frequency')
        return value
    tower=freq(body.get('tower_frequency'),'tower')
    ground=tower if mode=='Shared' else freq(body.get('ground_frequency'),'ground')
    atis=freq(body.get('atis_frequency'),'ATIS',True)
    taxi=text(body.get('taxi',''),'taxiways',500,False) or 'Main'
    require(all(len(v.strip())<=100 for v in taxi.split(',')),'Taxiway name too long')
    runs=body.get('runways');pads=body.get('pads')
    require(isinstance(runs,list) and len(runs)<=20 and isinstance(pads,list) and len(pads)<=50,'Too many or invalid runway/helipad records')
    require(runs or pads,'Add at least one runway or helipad')
    out_runs=[];out_pads=[];ids=set();seen_l=set();seen_d=set()
    for r in runs:
        require(isinstance(r,dict),'Invalid runway')
        rid=text(r.get('id'),'runway ID',20).upper()
        require(RUNWAY.fullmatch(rid) and rid not in ids,'Invalid or duplicate runway ID')
        ids.add(rid)
        def ends(k,seen):
            vals=r.get(k)
            require(isinstance(vals,list) and len(vals)<=12,'Invalid runway ends')
            result=[]
            for v in vals:
                v=text(v,'runway end',3).upper()
                require(END.fullmatch(v) and v not in seen,'Invalid or duplicate runway end; use 01–36, optional L/R/C')
                seen.add(v);result.append(v)
            return result
        l=ends('landing',seen_l);d=ends('departure',seen_d)
        require(l or d,'Each runway needs a landing or departure end')
        out_runs.append(dict(id=rid,physical_id=rid,landing=', '.join(l),departure=', '.join(d),notes=''))
    ids=set()
    for p in pads:
        require(isinstance(p,dict),'Invalid helipad')
        pid=text(p.get('id'),'helipad ID',8).upper()
        require(PAD.fullmatch(pid) and pid not in ids,'Invalid or duplicate helipad ID')
        ids.add(pid)
        capacity=p.get('capacity')
        require(type(capacity) is int and 1<=capacity<=100,'Helipad capacity must be 1–100')
        out_pads.append(dict(id=pid,name=text(p.get('name'),'helipad name',120),capacity=capacity,notes=''))
    require(body.get('confirm_owner') is True,'Confirm you are authorized to submit this airport')
    require(not body.get('website'),'Submission could not be accepted')
    return dict(code=code,name=name,contact=contact,sim_name=sim,x=x,y=y,z=z,slurl=slurl,
                area=area,type=typ,size=size,mode=mode,tower=tower/1000,ground=ground/1000,
                atis=atis/1000 if atis is not None else None,taxi=taxi,
                runways=out_runs,pads=out_pads,notes=text(body.get('notes',''),'notes',1000,False))

def register_submission_api(app,airport_path):
    # A separate DB holds owner/contact data. The active airport JSON only stores
    # approval IDs, committed atomically with the published airport.
    db_path=airport_path.parent/'airport_submissions.sqlite3'
    attempts=deque()
    origins={'https://'+host for host in TURNSTILE_HOSTS}
    origins.update(f'http://{host}:{port}' for host in ('localhost','127.0.0.1') for port in (8000,8080,5500))
    origins.update(v.strip() for v in os.environ.get('SPECTRE_SUBMISSION_ORIGINS','').split(',') if v.strip())
    def enabled():
        return airport_path.is_absolute() and bool(os.environ.get('SPECTRE_AIRPORT_FILE')) and bool(os.environ.get('SPECTRE_AIRPORT_TOKEN')) and os.environ.get('SPECTRE_SUBMISSIONS_ENABLED','1')!='0'
    def authorized():
        token=os.environ.get('SPECTRE_AIRPORT_TOKEN','')
        return bool(token) and hmac.compare_digest(request.headers.get('Authorization','').encode(),('Bearer '+token).encode())
    def db():
        conn=sqlite3.connect(db_path,timeout=5)
        # Do not rely on the deployment user's umask for contact details.
        os.chmod(db_path,0o600)
        conn.row_factory=sqlite3.Row
        conn.execute('CREATE TABLE IF NOT EXISTS submissions (id TEXT PRIMARY KEY, code TEXT NOT NULL, name_key TEXT NOT NULL, payload TEXT NOT NULL, created REAL NOT NULL, rejected INTEGER NOT NULL DEFAULT 0)')
        return conn
    def doc():
        return json.loads(airport_path.read_text(encoding='utf-8'))
    def pending_rows(conn,data):
        approved=data.get('approved_airport_submissions',{})
        return [r for r in conn.execute('SELECT * FROM submissions WHERE rejected=0 ORDER BY created,id') if r['id'] not in approved]
    def duplicate(conn,data,code,name):
        existing=data['airports']
        if code in existing or code in data.get('removed_airports',{}):
            return 'This airport code is already registered or reserved.'
        if name and any(normalize_name(a.get('name',''))==name for a in existing.values()):
            return 'An airport with this name already exists.'
        if any(r['code']==code or (name and r['name_key']==name) for r in pending_rows(conn,data)):
            return 'An application for this airport is awaiting review.'
        return None
    def public_response(payload,status=200):
        r=jsonify(payload);r.status_code=status
        r.headers['Cache-Control']='no-store'
        origin=request.headers.get('Origin')
        if origin in origins:
            r.headers['Access-Control-Allow-Origin']=origin
            r.headers['Vary']='Origin'
            r.headers['Access-Control-Allow-Methods']='GET, POST, OPTIONS'
            r.headers['Access-Control-Allow-Headers']='Content-Type'
        return r
    def public_guard():
        if request.headers.get('Origin') and request.headers['Origin'] not in origins:
            return public_response({'error':'Origin not allowed'},403)
        if not enabled():return public_response({'error':'Airport submissions are not available right now'},503)
    @app.route('/api/airport-submissions/check',methods=['GET','OPTIONS'])
    def check_submission():
        deny=public_guard()
        if deny is not None:return deny
        if request.method=='OPTIONS':return public_response({})
        try:
            code=normalize_code(request.args.get('code',''))
            name=normalize_name(text(request.args.get('name',''),'airport name',120,False))
            with db() as conn:message=duplicate(conn,doc(),code,name)
            return public_response({'available':not message,'message':message or 'Airport code is available!'})
        except ValueError as e:return public_response({'error':str(e)},400)
    @app.route('/api/airport-submissions',methods=['POST','OPTIONS'])
    def submit_airport():
        deny=public_guard()
        if deny is not None:return deny
        if request.method=='OPTIONS':return public_response({})
        now=time.time()
        while attempts and attempts[0]<now-60:attempts.popleft()
        if len(attempts)>=60:return public_response({'error':'Too many requests; try again shortly'},429)
        attempts.append(now)
        if not request.is_json or request.content_length is None or request.content_length>24576:
            return public_response({'error':'Invalid submission size or format'},400)
        try:
            body=request.get_json(silent=True)
            payload=normalize_submission(body)
            # Verify before taking a DB write lock. Never persist the token or secret.
            verify_turnstile(body.get('turnstile_token'),request.headers.get('Origin'))
            data=doc()
            with db() as conn:
                conn.execute('BEGIN IMMEDIATE')
                message=duplicate(conn,data,payload['code'],normalize_name(payload['name']))
                if message:return public_response({'error':message},409)
                if len(pending_rows(conn,data))>=100:return public_response({'error':'Review queue is temporarily full'},503)
                if conn.execute('SELECT COUNT(*) FROM submissions WHERE created>?',(now-3600,)).fetchone()[0]>=30:
                    return public_response({'error':'Submission limit reached; try again later'},429)
                # Bound retained history so public requests cannot grow disk use without limit.
                if conn.execute('SELECT COUNT(*) FROM submissions').fetchone()[0]>=2000:
                    return public_response({'error':'Review queue storage limit reached; contact Spectre Industries'},503)
                sid=uuid.uuid4().hex
                conn.execute('INSERT INTO submissions(id,code,name_key,payload,created) VALUES(?,?,?,?,?)',
                    (sid,payload['code'],normalize_name(payload['name']),json.dumps(payload,ensure_ascii=False),now))
            queue_discord_notification(payload, now, sid)
            return public_response({'ok':True,'submission_id':sid,'status':'pending'},201)
        except VerificationUnavailable:return public_response({'error':'Security verification is temporarily unavailable. Please try again later.'},503)
        except ValueError as e:return public_response({'error':str(e)},400)
    def serialize(row):
        return dict(id=row['id'],created_at=datetime.fromtimestamp(row['created'],timezone.utc).isoformat(),survey=json.loads(row['payload']))
    @app.get('/api/admin/airport-submissions')
    def review_queue():
        if not authorized():return jsonify(error='Unauthorized'),401
        if not enabled():return jsonify(error='Submissions are disabled'),503
        with db() as conn:items=[serialize(r) for r in pending_rows(conn,doc())]
        result=jsonify(submissions=items);result.headers['Cache-Control']='no-store';return result
    @app.post('/api/admin/airport-submissions/<sid>/reject')
    def reject_submission(sid):
        if not authorized():return jsonify(error='Unauthorized'),401
        if not enabled():return jsonify(error='Submissions are disabled'),503
        if not re.fullmatch(r'[0-9a-f]{32}',sid):return jsonify(error='Invalid submission'),400
        if sid in doc().get('approved_airport_submissions',{}):return jsonify(error='Already approved'),409
        with db() as conn:
            changed=conn.execute('UPDATE submissions SET rejected=1 WHERE id=? AND rejected=0',(sid,)).rowcount
        if not changed:return jsonify(error='Submission no longer pending'),409
        return jsonify(ok=True)
    def verify_approval(sid,code,data,entry):
        if not enabled() or not isinstance(sid,str) or not re.fullmatch(r'[0-9a-f]{32}',sid):
            raise ValueError('Invalid submission ID')
        if sid in data.get('approved_airport_submissions',{}):raise ValueError('Submission already approved')
        with db() as conn:
            row=conn.execute('SELECT * FROM submissions WHERE id=? AND rejected=0',(sid,)).fetchone()
            if not row or row['code']!=code:raise ValueError('Submission is no longer pending for this airport')
            if code in data['airports'] or code in data.get('removed_airports',{}):
                raise ValueError('Airport already exists; submission cannot overwrite it')
            if any(normalize_name(a.get('name',''))==normalize_name(entry['name']) for a in data['airports'].values()):
                raise ValueError('Airport name already exists')
    return verify_approval


if __name__ == '__main__':
    import sys
    if sys.argv[1:] != ['--test-discord']:
        raise SystemExit('Usage: python airport_submissions.py --test-discord')
    ok = send_discord_notification({'code': 'TEST', 'name': 'SpectreNet notification check',
        'contact': 'System administrator', 'area': 'Not applicable'}, time.time(), 'test', test=True)
    print('Discord test delivered.' if ok else 'Discord test failed or webhook not configured.')
    raise SystemExit(0 if ok else 1)
