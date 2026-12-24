import json, subprocess, sys
from datetime import datetime, timezone
from pathlib import Path

start=datetime.now(timezone.utc)
p=subprocess.run([sys.executable,'-m','pytest','-q','tests'],capture_output=True,text=True)
end=datetime.now(timezone.utc)
out_text=(p.stdout+'\n'+p.stderr).strip()
summary=next((line.strip() for line in reversed(out_text.splitlines()) if ' passed' in line or ' failed' in line or ' error' in line),'summary line not found')
result={'status':'passed' if p.returncode==0 else 'failed','command':[sys.executable,'-m','pytest','-q','tests'],
 'environment':'Windows host','python_version':sys.version.split()[0],'summary_line':summary,'exit_code':p.returncode,
 'started_at_utc':start.isoformat(),'finished_at_utc':end.isoformat(),'duration_seconds':round((end-start).total_seconds(),3),
 'stdout':p.stdout,'stderr':p.stderr}
Path('results/phase4_pytest.json').write_text(json.dumps(result,indent=2)+'\n',encoding='utf-8')
print(summary,flush=True)
if p.returncode: print(out_text[-5000:],file=sys.stderr)
raise SystemExit(p.returncode)
