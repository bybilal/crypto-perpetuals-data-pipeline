"""Conservative identity adapter; installed launchd does not provide fire timestamp.

RunAtLoad and sleep coalescing mean wall time alone cannot prove a calendar fire.
An explicitly supplied scheduled fire must come from trusted invocation evidence.
"""
import hashlib
import plistlib
from datetime import datetime,timezone

def adapt(plist_path,invocation_id,started_ms,trigger='unknown',scheduled_fire_ms=None):
    if trigger not in ('manual','launchd','unknown'):raise ValueError('Invalid trigger')
    if not invocation_id:raise ValueError('Explicit invocation identity required')
    config=plistlib.loads(plist_path.read_bytes())
    schedule=config.get('StartCalendarInterval')
    expected=[{'Minute':m} for m in range(1,60,5)]
    if config.get('Label')!='com.crypto-pipeline.collector' or schedule!=expected:
        raise ValueError('Schedule differs from reviewed collector configuration')
    boundary=None;delay=None
    if scheduled_fire_ms is not None:
        fire=datetime.fromtimestamp(scheduled_fire_ms/1000,timezone.utc)
        if trigger!='launchd' or scheduled_fire_ms%60000 or fire.minute not in range(1,60,5) or started_ms<scheduled_fire_ms:
            raise ValueError('Invalid explicit fire evidence')
        # Calendar minute1 fires correspond to the preceding five-minute END.
        boundary=scheduled_fire_ms-60000;delay=started_ms-scheduled_fire_ms
        identity='launchd:'+config['Label']+':'+str(scheduled_fire_ms)
    else:identity=trigger+':'+invocation_id
    return dict(execution_id=identity,scheduled_ms=boundary,trigger=trigger,
                scheduler_delay_ms=delay,schedule_sha256=hashlib.sha256(plist_path.read_bytes()).hexdigest(),
                evidence='explicit_fire' if boundary is not None else 'unverified_fire_time')
