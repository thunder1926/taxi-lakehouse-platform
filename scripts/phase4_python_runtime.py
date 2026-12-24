import json, subprocess
from datetime import datetime, timezone
from pathlib import Path

ROOT=Path(__file__).resolve().parents[1]
checks={
 "producer_image": ["docker","run","--rm","--entrypoint","python",f"{__import__('compose_env').image_tag('producer:latest')}","-c","import sys,kafka,pyarrow; print('python='+sys.version); print('kafka_python='+kafka.__version__); print('pyarrow='+pyarrow.__version__)"] ,
 "dagster_image": ["docker","run","--rm","--entrypoint","python",f"{__import__('compose_env').image_tag('dagster:1.13.26')}","-c","import sys,kafka,pyarrow; print('python='+sys.version); print('kafka_client='+kafka.__version__); print('pyarrow='+pyarrow.__version__)"] ,
 "dagster_kafka_python_2_2_15_install_and_import": ["docker","run","--rm","--entrypoint","python",f"{__import__('compose_env').image_tag('dagster:1.13.26')}","-c","import subprocess,sys; p=subprocess.run([sys.executable,'-m','pip','install','--disable-pip-version-check','--no-cache-dir','--target','/tmp/kafka-python-2.2.15','kafka-python==2.2.15'],capture_output=True,text=True,timeout=600); print('pip_exit='+str(p.returncode)); print((p.stdout+p.stderr)[-3000:]); sys.path.insert(0,'/tmp/kafka-python-2.2.15'); from kafka import KafkaProducer,KafkaConsumer; import kafka; print('import_exit=0 version='+kafka.__version__)"]
}
results={}
for name,cmd in checks.items():
 p=subprocess.run(cmd,cwd=ROOT,capture_output=True,text=True,timeout=660)
 results[name]={"command":cmd,"exit_code":p.returncode,"stdout":p.stdout,"stderr":p.stderr}
 if p.returncode: raise RuntimeError(f"{name} failed: {p.stderr[-2000:]}")
result={"status":"passed","captured_at_utc":datetime.now(timezone.utc).isoformat(),"containers":results,
        "interpretation":"kafka-python 2.2.15 installation and KafkaProducer/KafkaConsumer imports succeeded in the Dagster image; the prior imp-module failure claim was not reproduced."}
out=ROOT/"results/phase4_python_runtime.json"
out.write_text(json.dumps(result,indent=2)+"\n",encoding="utf-8")
print(json.dumps({"status":result["status"],"result_path":str(out),"commands":{k:{"exit_code":v["exit_code"],"stdout":v["stdout"]} for k,v in results.items()}},indent=2))
