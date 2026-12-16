"""Airport publishing for a single synchronous SpectreNet worker."""
import hashlib
import hmac
import json
import os
import re
import tempfile
from pathlib import Path
from datetime import datetime, timezone
from flask import request, jsonify


def revision(entry):
    return hashlib.sha256(json.dumps(entry, sort_keys=True, separators=(',', ':')).encode()).hexdigest()


def validate(code, a, zones):
    def require(ok, message):
        if not ok:
            raise ValueError(message)
    require(re.fullmatch(r'[A-Z0-9]{2,12}', code), 'Invalid airport code')
    require(isinstance(a, dict), 'Airport must be an object')
    for key in ('name', 'sender', 'weather_zone'):
        require(isinstance(a.get(key), str) and 0 < len(a[key].strip()) <= 200, f'Invalid {key}')
    require(a['weather_zone'] in zones, 'Unknown weather zone')
    for key in ('frequency', 'tower_frequency', 'ground_frequency', 'atis_frequency'):
        if key == 'atis_frequency' and key not in a:
            continue
        require(type(a.get(key)) is int and 118000 <= a[key] <= 136975, f'Invalid {key}')
    for key in ('landings', 'departures', 'taxiways', 'runways', 'helipads'):
        require(isinstance(a.get(key), list) and len(a[key]) <= 100, f'Invalid {key}')
    require(all(isinstance(x,str) and 0<len(x)<=100 for x in a['taxiways']), 'Invalid taxiways')
    ends = {'landing_ends': set(), 'takeoff_ends': set()}
    ids = set()
    for r in a['runways']:
        require(isinstance(r,dict), 'Invalid runway')
        rid=r.get('id'); phys=r.get('physical_id')
        require(isinstance(rid,str) and re.fullmatch(r'RWY_[A-Z0-9]+',rid) and rid not in ids, 'Invalid or duplicate runway ID')
        require(isinstance(phys,str) and re.fullmatch(r'RWY_[A-Z0-9]+',phys), 'Invalid physical runway ID')
        ids.add(rid)
        for k in ends:
            require(isinstance(r.get(k),list), 'Invalid runway ends')
            for end in r[k]:
                require(isinstance(end,str) and re.fullmatch(r'(0[1-9]|[12][0-9]|3[0-6])[LRC]?',end), 'Invalid runway end')
                require(end not in ends[k], 'Duplicate runway end')
                ends[k].add(end)
    for key,k in [('landings','landing_ends'),('departures','takeoff_ends')]:
        require(all(isinstance(x,str) for x in a[key]) and set(a[key])==ends[k], f'{key} do not match runways')
    ids=set()
    for p in a['helipads']:
        require(isinstance(p,dict), 'Invalid helipad')
        pid=p.get('id')
        require(isinstance(pid,str) and re.fullmatch(r'H[1-9][0-9]*',pid) and pid not in ids, 'Invalid or duplicate helipad ID')
        ids.add(pid)
        require(isinstance(p.get('name'),str) and p['name'].strip() and len(p['name'])<=200, 'Invalid helipad name')
        require(type(p.get('max_simultaneous')) is int and 1<=p['max_simultaneous']<=100, 'Invalid helipad capacity')
    require(bool(a['runways'] or a['helipads']), 'Airport needs a runway or helipad')


def atomic_write(path, data):
    fd, tmp = tempfile.mkstemp(dir=path.parent, prefix='.airports-')
    try:
        with os.fdopen(fd,'w',encoding='utf-8') as f:
            json.dump(data,f,indent=2,ensure_ascii=False,allow_nan=False)
            f.write('\n'); f.flush(); os.fsync(f.fileno())
        os.replace(tmp,path)
    finally:
        if os.path.exists(tmp): os.unlink(tmp)


def register_airport_api(app, path, zones, apply, busy, verify_submission=None):
    def read():
        return json.loads(path.read_text(encoding='utf-8'))
    def authorized():
        token=os.environ.get('SPECTRE_AIRPORT_TOKEN','')
        return bool(token) and hmac.compare_digest(request.headers.get('Authorization','').encode(), ('Bearer '+token).encode())
    @app.get('/api/airports')
    def public_airports():
        keys=('name','tower_frequency','ground_frequency','atis_frequency','landings','departures','helipads')
        result=jsonify(airports={k:{f:v[f] for f in keys if f in v} for k,v in read()['airports'].items()})
        result.headers['Access-Control-Allow-Origin']='*'
        result.headers['Cache-Control']='no-store'
        return result
    @app.get('/api/admin/airports')
    def admin_airports():
        if not authorized(): return jsonify(error='Unauthorized'),401
        result=jsonify(read()); result.headers['Cache-Control']='no-store'; return result
    def commit(data, code, entry, action):
        # Keep the old entire document before creating a new atomic version.
        backup_dir=path.parent/'backups'; backup_dir.mkdir(mode=0o700,exist_ok=True)
        backup=backup_dir/('airports-'+datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S%fZ')+'.json')
        atomic_write(backup,read())
        atomic_write(path,data)
        try: apply(code,entry)
        except Exception:
            # Restore disk and terminate worker so Gunicorn reloads consistent state.
            atomic_write(path,json.loads(backup.read_text(encoding='utf-8')))
            app.logger.exception('Airport reload failed; restoring previous file and recycling worker')
            os._exit(1)
        app.logger.info('Airport %s: %s',action,code)

    def write_body():
        if not os.environ.get('SPECTRE_AIRPORT_FILE') or not path.is_absolute():
            return None,(jsonify(error='Persistent airport file not configured'),503)
        if request.content_length is None or request.content_length>65536:
            return None,(jsonify(error='Invalid request size'),413)
        body=request.get_json(silent=True)
        if not isinstance(body,dict): return None,(jsonify(error='Expected JSON object'),400)
        return body,None

    @app.route('/api/admin/airports/<code>',methods=['GET','PUT','DELETE'])
    def admin_airport(code):
        if not authorized(): return jsonify(error='Unauthorized'),401
        if not re.fullmatch(r'[A-Z0-9]{2,12}',code): return jsonify(error='Invalid airport code'),400
        data=read(); old=data['airports'].get(code); removed=data.get('removed_airports',{}).get(code)
        if request.method=='GET':
            result=jsonify(airport=old,revision=revision(old),removed=removed,removed_revision=revision(removed),approved_submission_ids=[sid for sid,v in data.get('approved_airport_submissions',{}).items() if v.get('code')==code])
            result.headers['Cache-Control']='no-store'; return result
        body,error=write_body()
        if error is not None: return error
        if body.get('revision')!=revision(old): return jsonify(error='Airport changed; review live version again'),409
        if request.method=='DELETE':
            if body.get('confirm')!=code: return jsonify(error='Airport code confirmation required'),400
            if old is None: return jsonify(error='Airport is not published'),404
            if removed is not None: return jsonify(error='Conflicting removal record; contact administrator'),409
            if busy(code): return jsonify(error='Airport has active traffic; try again later'),409
            # Store the exact removed entry in the same atomic persistent document.
            # The public directory and the radio only read the active airports key.
            data.setdefault('removed_airports',{})[code]={
                'airport':old,'removed_at':datetime.now(timezone.utc).isoformat()}
            del data['airports'][code]
            commit(data,code,None,'removed')
            return jsonify(ok=True,revision=revision(None))
        if removed is not None:
            return jsonify(error='Airport was removed; restore it explicitly before publishing edits'),409
        entry=body.get('airport')
        try: validate(code,entry,zones)
        except (ValueError,TypeError,KeyError) as e: return jsonify(error=str(e)),400
        sid=body.get('submission_id')
        if sid is not None:
            if verify_submission is None:return jsonify(error='Submission approval is not available'),503
            try: verify_submission(sid,code,data,entry)
            except ValueError as e:return jsonify(error=str(e)),409
        if old==entry: return jsonify(ok=True,revision=revision(old),unchanged=True)
        if busy(code): return jsonify(error='Airport has active traffic; try again later'),409
        data['airports'][code]=entry
        if sid is not None:
            # Atomically record approval in the same persistent file as the airport.
            data.setdefault('approved_airport_submissions',{})[sid]={'code':code,'approved_at':datetime.now(timezone.utc).isoformat()}
        commit(data,code,entry,'published')
        return jsonify(ok=True,revision=revision(entry))

    @app.post('/api/admin/airports/<code>/restore')
    def restore_airport(code):
        if not authorized(): return jsonify(error='Unauthorized'),401
        if not re.fullmatch(r'[A-Z0-9]{2,12}',code): return jsonify(error='Invalid airport code'),400
        body,error=write_body()
        if error is not None: return error
        if body.get('confirm')!=code: return jsonify(error='Airport code confirmation required'),400
        data=read(); removed=data.get('removed_airports',{}).get(code)
        if code in data['airports']: return jsonify(error='Airport already published; review live version'),409
        if removed is None: return jsonify(error='No removed airport to restore'),404
        if body.get('removed_revision')!=revision(removed):
            return jsonify(error='Removal record changed; preview again'),409
        if busy(code): return jsonify(error='Airport has active traffic; try again later'),409
        # Restore the server's saved entry, not the caller's draft. Legacy airports
        # may predate the current strict publish validator; their exact original
        # configuration was already active and must be restored unchanged.
        entry=removed['airport']
        data['airports'][code]=entry
        del data['removed_airports'][code]
        commit(data,code,entry,'restored')
        return jsonify(ok=True,revision=revision(entry))
