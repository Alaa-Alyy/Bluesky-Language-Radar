import json, os, shutil, signal, socket, subprocess, tempfile, time, uuid
from pathlib import Path
from urllib.request import Request, urlopen
from urllib.error import HTTPError, URLError

TOOLS=Path("/home/aya/bluesky-tools")
NIFI=TOOLS/"nifi-1.28.1"
KAFKA=TOOLS/"kafka_2.13-3.9.2"
JAVA21="/usr/lib/jvm/java-21-openjdk-amd64"
JAVA17="/home/aya/orbitpulse-runtime/jdk-17.0.21.1+2-jre"
PROJECT=Path("/mnt/d/collage/Level_4/first_term/Spark/final pro/Bluesky-Language-Radar")
BASE="http://127.0.0.1:28089/nifi-api"
procs=[]

def api(path, method="GET", data=None, content_type="application/json"):
    body=json.dumps(data).encode() if data is not None and content_type=="application/json" else data
    req=Request(BASE+path, body, {"Content-Type":content_type} if body is not None else {}, method=method)
    try:
        with urlopen(req,timeout=30) as r:
            return json.loads(r.read())
    except HTTPError as e:
        raise RuntimeError(f"{method} {path}: {e.code}: {e.read().decode()[:1200]}") from e

def wait(fn, seconds=60):
    end=time.monotonic()+seconds
    last=None
    while time.monotonic()<end:
        try:
            val=fn()
            if val:return val
        except (URLError,ConnectionError,TimeoutError) as e:last=e
        time.sleep(.25)
    raise RuntimeError(f"Timed out: {last}")

def launch(cmd, cwd, env, log):
    f=open(log,"wb")
    p=subprocess.Popen(cmd,cwd=cwd,env=env,stdout=f,stderr=subprocess.STDOUT,start_new_session=True)
    procs.append((p,f))
    return p

def env(java):
    return dict(os.environ,JAVA_HOME=java,PATH=java+"/bin:"+os.environ["PATH"],PYTHONDONTWRITEBYTECODE="1")

def run(root):
    for port in (28089,19092,19093):
        with socket.socket() as s:
            s.setsockopt(socket.SOL_SOCKET,socket.SO_REUSEADDR,1)
            s.bind(("127.0.0.1",port))
    nr=root/"nifi"; nr.mkdir()
    shutil.copytree(NIFI/"bin",nr/"bin")
    (nr/"lib").symlink_to(NIFI/"lib",target_is_directory=True)
    (nr/"conf").mkdir()
    for name in ("bootstrap.conf","nifi.properties","logback.xml","state-management.xml","authorizers.xml","login-identity-providers.xml"):
        shutil.copy2(NIFI/"conf"/name,nr/"conf"/name)
    props=nr/"conf/nifi.properties"
    lines=props.read_text().splitlines()
    overrides={"nifi.web.http.host":"127.0.0.1","nifi.web.http.port":"28089",
        "nifi.web.https.host":"","nifi.web.https.port":"","nifi.security.user.authorizer":"",
        "nifi.security.user.login.identity.provider":"","nifi.remote.input.secure":"false",
        "nifi.remote.input.http.enabled":"false","nifi.flow.configuration.archive.enabled":"false",
        "nifi.web.jetty.threads":"40"}
    for key in ("nifi.security.keystore","nifi.security.keystoreType","nifi.security.keystorePasswd",
                "nifi.security.keyPasswd","nifi.security.truststore","nifi.security.truststoreType","nifi.security.truststorePasswd"):
        overrides[key]=""
    output=[]
    for line in lines:
        key=line.split("=",1)[0]
        output.append(key+"="+overrides.pop(key) if key in overrides else line)
    output.extend(k+"="+v for k,v in overrides.items())
    props.write_text("\n".join(output)+"\n")
    launch([str(nr/"bin/nifi.sh"),"run"],nr,env(JAVA21),root/"nifi.log")
    kr=root/"kafka";kr.mkdir()
    cfg=kr/"server.properties"
    cfg.write_text(f"""process.roles=broker,controller
node.id=1
controller.quorum.voters=1@127.0.0.1:19093
listeners=PLAINTEXT://127.0.0.1:19092,CONTROLLER://127.0.0.1:19093
advertised.listeners=PLAINTEXT://127.0.0.1:19092
controller.listener.names=CONTROLLER
listener.security.protocol.map=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT
log.dirs={kr}/data
offsets.topic.replication.factor=1
transaction.state.log.replication.factor=1
transaction.state.log.min.isr=1
group.initial.rebalance.delay.ms=0
""")
    ke=env(JAVA17);ke["KAFKA_HEAP_OPTS"]="-Xms192m -Xmx384m"
    def cli(name,*args):
        return subprocess.check_output([str(KAFKA/"bin"/("kafka-"+name+".sh")),*args],env=ke,stderr=subprocess.STDOUT,text=True,timeout=35)
    cluster=cli("storage","random-uuid").strip().splitlines()[-1]
    cli("storage","format","-t",cluster,"-c",str(cfg))
    broker=launch([str(KAFKA/"bin/kafka-server-start.sh"),str(cfg)],kr,ke,root/"kafka.log")
    def port_ready(port):
        with socket.socket() as s:return s.connect_ex(("127.0.0.1",port))==0
    wait(lambda:port_ready(19092),60)
    wait(lambda:api("/flow/process-groups/root"),120)
    print("READY isolated NiFi and Kafka",flush=True)
    cli("topics","--bootstrap-server","127.0.0.1:19092","--create","--topic","bluesky-languages","--partitions","1","--replication-factor","1")
    definition=json.loads((PROJECT/"person3_kafka/Bluesky-Language-Radar-P3.flow.json").read_text())
    definition["flowContents"]["name"]="Person5 isolated audit"
    context=next(iter(definition["parameterContexts"].values()))
    context["name"]="Person5 audit context"
    definition["flowContents"]["parameterContextName"]=context["name"]
    definition["parameterContexts"]={context["name"]:context}
    boundary=uuid.uuid4().hex
    body=b""
    for key,value in {"groupName":"Person5 isolated audit","positionX":"100","positionY":"100","clientId":str(uuid.uuid4()),"disconnectedNodeAcknowledged":"false"}.items():
        body+=f'--{boundary}\r\nContent-Disposition: form-data; name="{key}"\r\n\r\n{value}\r\n'.encode()
    body+=f'--{boundary}\r\nContent-Disposition: form-data; name="file"; filename="flow.json"\r\nContent-Type: application/json\r\n\r\n'.encode()+json.dumps(definition).encode()+f"\r\n--{boundary}--\r\n".encode()
    group=api("/process-groups/root/process-groups/upload","POST",body,"multipart/form-data; boundary="+boundary)["id"]
    path="/process-groups/"+group
    def processors():
        return {x["component"]["name"]:x for x in api(path+"/processors")["processors"]}
    def proc(prefix):
        return next(x for n,x in processors().items() if n.startswith(prefix))
    def status(x,state):
        pid=x["id"] if isinstance(x,dict) else x
        ent=api("/processors/"+pid)
        api("/processors/"+pid+"/run-status","PUT",{"revision":ent["revision"],"state":state})
    def config(x,props):
        pid=x["id"]
        ent=api("/processors/"+pid)
        api("/processors/"+pid,"PUT",{"revision":ent["revision"],"component":{"id":pid,"config":{"properties":props}}})
    publisher=proc("PublishKafka")
    config(publisher,{"bootstrap.servers":"127.0.0.1:19092"})
    dlq=root/"dlq";dlq.mkdir()
    config(proc("Quarantine to DLQ"),{"Directory":str(dlq)})
    replay=proc("DLQ replay")
    config(replay,{"Input Directory":str(dlq)})
    fixtures_dir=root/"fixtures";fixtures_dir.mkdir()
    gen=api(path+"/processors","POST",{"revision":{"version":0},"component":{
        "type":"org.apache.nifi.processors.standard.GetFile","name":"Audit fixture",
        "position":{"x":0,"y":0},"config":{"properties":{"Input Directory":str(fixtures_dir),
        "File Filter":".*\\.json","Batch Size":"1","Keep Source File":"false"}}}})
    dest=proc("3 Extract")
    conn=api(path+"/connections","POST",{"revision":{"version":0},"component":{
        "source":{"id":gen["id"],"groupId":group,"type":"PROCESSOR"},
        "destination":{"id":dest["id"],"groupId":group,"type":"PROCESSOR"},"selectedRelationships":["success"],"name":"audit-input"}})
    def queued():
        st=api("/flow/process-groups/"+group+"/status?recursive=true")["processGroupStatus"]["aggregateSnapshot"]
        return next((int(x["connectionStatusSnapshot"]["flowFilesQueued"]) for x in st["connectionStatusSnapshots"] if x["connectionStatusSnapshot"]["id"]==conn["id"]),0)
    def send(event,expected=1):
        config(gen,{"Custom Text":json.dumps(event,separators=(",",":"))})
        status(gen,"RUNNING")
        try:wait(lambda:queued()>=expected,20)
        finally:status(gen,"STOPPED")
    def event(lang,stamp):
        return {"kind":"commit","time_us":stamp,"commit":{"operation":"create","record":{"langs":[lang]}}}
    fixtures=[event("en",1796333401000000),event("ar-EG",1796333402000000),event("und",1796333403000000),
              event("en",0),event("en",9223372036854775808),event("en",None),event("en","123")]
    for i,e in enumerate(fixtures):
        (fixtures_dir/f"{i}.json").write_text(json.dumps(e))
    status(gen,"RUNNING")
    try:wait(lambda:queued()>=len(fixtures),30)
    finally:status(gen,"STOPPED")
    starts=["3 Extract","4 has_lang","5 Normalize","6 Team rule","6a Validate","6b Validate","7 Counter",
        "8 Build","Counter lang.dropped","Counter lang.malformed","Counter lang.extract","Counter lang.build",
        "PublishKafka","Counter kafka_publish","Track retry","Retry or quarantine","Counter kafka_retry",
        "Counter kafka_quarantine","Quarantine to DLQ"]
    selected=[x for n,x in processors().items() if any(n.startswith(s) for s in starts)]
    for x in selected:status(x,"RUNNING")
    def count(name):
        rows=api("/counters")["counters"]["aggregateSnapshot"]["counters"]
        return sum(int(x["valueCount"]) for x in rows if x["name"]==name and not x["context"].startswith("All "))
    try:
        wait(lambda:count("lang.kept")>=2 and count("lang.malformed_timestamp")>=4 and count("lang.dropped_rule")>=1,45)
        wait(lambda:count("kafka_publish_success")>=2,45)
    except Exception:
        st=api("/flow/process-groups/"+group+"/status?recursive=true")["processGroupStatus"]["aggregateSnapshot"]
        print("COUNTERS",[(x["name"],x["valueCount"]) for x in api("/counters")["counters"]["aggregateSnapshot"]["counters"]],flush=True)
        print("QUEUES",[(x["connectionStatusSnapshot"].get("name"),x["connectionStatusSnapshot"]["flowFilesQueued"]) for x in st["connectionStatusSnapshots"] if x["connectionStatusSnapshot"]["flowFilesQueued"]],flush=True)
        print("PROCESSORS",[(x["processorStatusSnapshot"].get("name"),x["processorStatusSnapshot"].get("runStatus"),x["processorStatusSnapshot"].get("flowFilesIn")) for x in st["processorStatusSnapshots"] if x["processorStatusSnapshot"].get("flowFilesIn")],flush=True)
        print("INVALID",[(n,x["component"].get("validationErrors")) for n,x in processors().items() if x["component"].get("validationErrors")],flush=True)
        raise
    print("PASS NiFi filter: kept",count("lang.kept"),"rule rejected",count("lang.dropped_rule"),
          "bad timestamps",count("lang.malformed_timestamp"),"published",count("kafka_publish_success"),flush=True)
    offsets=cli("get-offsets","--bootstrap-server","127.0.0.1:19092","--topic","bluesky-languages","--time","-1")
    print("Kafka end offset:",offsets.strip().splitlines()[-1],flush=True)
    assert offsets.strip().splitlines()[-1].endswith(":2"),offsets
    status(publisher,"STOPPED")
    config(publisher,{"bootstrap.servers":"127.0.0.1:19999"})
    status(publisher,"RUNNING")
    (fixtures_dir/"retry.json").write_text(json.dumps(event("en",1796333404000000)))
    status(gen,"RUNNING")
    wait(lambda:len(list(dlq.iterdir()))==1,90)
    status(gen,"STOPPED")
    print("PASS retry quarantine: failed",count("kafka_publish_failed"),"retries",count("kafka_retry_count"),
          "quarantine",count("kafka_quarantine_count"),flush=True)
    assert count("kafka_publish_failed")==6
    assert count("kafka_retry_count")==5
    assert count("kafka_quarantine_count")==1
    status(publisher,"STOPPED")
    config(publisher,{"bootstrap.servers":"127.0.0.1:19092"})
    status(publisher,"RUNNING")
    status(replay,"RUNNING")
    wait(lambda:count("kafka_publish_success")==3,60)
    status(replay,"STOPPED")
    offsets=cli("get-offsets","--bootstrap-server","127.0.0.1:19092","--topic","bluesky-languages","--time","-1")
    assert offsets.strip().splitlines()[-1].endswith(":3"),offsets
    print("PASS DLQ replay; Kafka end offset:",offsets.strip().splitlines()[-1],flush=True)
    spark=TOOLS/"spark-3.5.1-bin-hadoop3-scala2.13/bin/spark-submit"
    jars=Path("/home/aya/.ivy2/jars")
    names=["org.apache.spark_spark-sql-kafka-0-10_2.13-3.5.1.jar",
           "org.apache.spark_spark-token-provider-kafka-0-10_2.13-3.5.1.jar",
           "org.apache.kafka_kafka-clients-3.4.1.jar","org.apache.commons_commons-pool2-2.11.1.jar"]
    se=env(JAVA17);se["SPARK_LOCAL_IP"]="127.0.0.1"
    result=subprocess.run([str(spark),"--master","local[2]","--jars",",".join(str(jars/n) for n in names),
        str(Path(__file__).with_name("audit_spark_kafka.py")),str(root)],cwd=root,env=se,
        stdout=subprocess.PIPE,stderr=subprocess.STDOUT,text=True,timeout=150)
    print("\n".join(x for x in result.stdout.splitlines() if "PASS Spark" in x),flush=True)
    if result.returncode:raise RuntimeError(result.stdout[-3000:])
    os.killpg(broker.pid,signal.SIGTERM)
    broker.wait(timeout=30)
    wait(lambda:not port_ready(19092),20)
    (fixtures_dir/"outage.json").write_text(json.dumps(event("ar",1796333406000000)))
    status(gen,"RUNNING")
    time.sleep(8)
    status(gen,"STOPPED")
    assert count("kafka_publish_success")==3
    st=api("/flow/process-groups/"+group+"/status?recursive=true")["processGroupStatus"]["aggregateSnapshot"]
    queued_during=sum(int(x["connectionStatusSnapshot"]["flowFilesQueued"]) for x in st["connectionStatusSnapshots"])
    print("Kafka stopped; queued",queued_during,"published unchanged",flush=True)
    assert queued_during>=1
    restored=launch([str(KAFKA/"bin/kafka-server-start.sh"),str(cfg)],kr,ke,root/"kafka-restart.log")
    wait(lambda:port_ready(19092),60)
    wait(lambda:count("kafka_publish_success")==4,90)
    offsets=cli("get-offsets","--bootstrap-server","127.0.0.1:19092","--topic","bluesky-languages","--time","-1")
    assert offsets.strip().splitlines()[-1].endswith(":5"),offsets
    print("PASS full Kafka outage and restart; queued record published, end offset:",offsets.strip().splitlines()[-1],flush=True)
    spool=root/"integrated-spool";spool.mkdir(mode=0o700)
    base=Path(__file__).parent
    server=launch(["/home/aya/bluesky-ingress/venv/bin/python","-B",str(base/"audit_replay_source.py")],
                  root,env(JAVA21),root/"source.log")
    wait(lambda:port_ready(19101),20)
    config(gen,{"Input Directory":str(spool)})
    status(gen,"RUNNING")
    receiver=launch([JAVA21+"/bin/java","-cp",str(TOOLS/"spark-3.5.1-bin-hadoop3-scala2.13/jars/*"),
                     str(base/"IntegratedJetstream.java"),str(spool),"ws://127.0.0.1:19101/subscribe"],
                    root,env(JAVA21),root/"receiver.log")
    def recovered():
        f=spool/".state"
        try:return len(json.loads(f.read_text())["seen"])==9
        except (FileNotFoundError,json.JSONDecodeError):return False
    wait(recovered,90)
    wait(lambda:count("kafka_publish_success")==13,90)
    os.killpg(receiver.pid,signal.SIGTERM);receiver.wait(timeout=10)
    status(gen,"STOPPED")
    offsets=cli("get-offsets","--bootstrap-server","127.0.0.1:19092","--topic","bluesky-languages","--time","-1")
    assert offsets.strip().splitlines()[-1].endswith(":14"),offsets
    print("PASS integrated Java recovery -> NiFi -> Kafka: 9 unique events, end offset 5 -> 14",flush=True)
    result=subprocess.run([str(spark),"--master","local[2]","--jars",",".join(str(jars/n) for n in names),
        str(base/"audit_spark_kafka.py"),str(root),"14"],cwd=root,env=se,stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,text=True,timeout=150)
    print("\n".join(x for x in result.stdout.splitlines() if "PASS integrated Spark" in x),flush=True)
    if result.returncode:raise RuntimeError(result.stdout[-3000:])

try:
    with tempfile.TemporaryDirectory(prefix="bsky-p5-audit-") as tmp:
        root=Path(tmp)
        try:run(root)
        except Exception:
            for name in ("nifi.log","kafka.log"):
                f=root/name
                if f.exists():print(name,"TAIL",f.read_text(errors="replace")[-3000:],flush=True)
            raise
        finally:
            for p,f in reversed(procs):
                if p.poll() is None:
                    os.killpg(p.pid,signal.SIGTERM)
                    try:p.wait(timeout=12)
                    except subprocess.TimeoutExpired:
                        os.killpg(p.pid,signal.SIGKILL);p.wait()
                f.close()
except Exception as e:
    print("AUDIT FAILED",repr(e),flush=True)
    raise
