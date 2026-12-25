# ways.py SHELL THREADS ROUNDS SUITE.. : first and best run and peak private memory of every query for the ways in WAYS, against the first of them
import json,math,os,re,statistics,subprocess,sys,time
H=os.path.dirname(os.path.dirname(os.path.abspath(__file__))); sys.path.insert(0,H)
import engines
sh,th,R=sys.argv[1],sys.argv[2],int(sys.argv[3]); here=os.path.dirname(os.path.abspath(__file__)); P={'LD_PRELOAD':here+'/pages.so'}
ways={'as is':{},'tunables':{'GLIBC_TUNABLES':'glibc.malloc.top_pad=67108864:glibc.malloc.hugetlb=1'},'small':dict(P,HUGE='0'),'k16':P,'keep4':dict(P,KEEP='4000'),'keep8':dict(P,KEEP='16000'),'k16s0':dict(P,START='0'),'s32':dict(P,START='32'),'f0':dict(P,FROM='0'),'f4':dict(P,FROM='4'),'f16':dict(P,FROM='16'),'s128':dict(P,START='128'),'s2':dict(P,START='2'),'s8':dict(P,START='8'),'s16':dict(P,START='16'),'k16s16':dict(P,START='16'),'k16s64':dict(P,START='64'),'k8':dict(P,LO='8'),'k32':dict(P,LO='32'),'k64':dict(P,LO='64')}
use=os.environ.get('WAYS','as is,tunables,small,k16,k16s0,k8,k32').split(','); only=os.environ.get('ONLY','').split()
def start(way,sql,k):
    return subprocess.Popen(['taskset','-c','8-%d'%(7+int(th)),sh,'--format','none','--timing','--repeat',str(k),sql],stdout=subprocess.DEVNULL,stderr=subprocess.PIPE,env=dict(os.environ,BLOOD_THREADS=th,**ways[way]))
def run(way,sql,k):
    p=start(way,sql,k); t=[float(x.split()[0]) for x in p.stderr.read().decode().split('\n') if re.match(r'[0-9.]+ ',x)][-k:]; _,s,u=os.wait4(p.pid,0); assert s==0,(way,sql)
    return t[0],min(t)
def memory(way,sql):
    p=start(way,sql,3); most=0
    while p.poll() is None:
        try: most=max(most,int(re.search(r'RssAnon:\s+(\d+)',open('/proc/%d/status'%p.pid).read()).group(1)))
        except (AttributeError,OSError,ProcessLookupError): pass
        time.sleep(0.0005)
    p.stderr.close(); return most/1024
for suite in sys.argv[4:]:
    logs={w:[[],[],[]] for w in use}; out=[]
    for n in sorted(f[:-4] for f in os.listdir(H+'/queries/'+engines.LARGER.get(suite,(suite,))[0]) if f.endswith('.sql') and f[0]!='_'):
        if only and not any(n.startswith(x) for x in only): continue
        setup,sql=engines.load(suite,n); text='; '.join(list(setup)+[sql]); g={w:[] for w in use}
        for r in range(R):
            for w in use if r%2 else use[::-1]: g[w].append(run(w,text,5))
        m={w:[statistics.median(x[0] for x in g[w]),min(x[1] for x in g[w]),max(memory(w,text) for _ in range(2))] for w in use}; b=m[use[0]]
        for w in use:
            for i in range(3): logs[w][i].append(m[w][i]/b[i])
        out.append('%-22s'%(suite+'/'+n)+' | '.join('%7.1f %7.1f %5.0f'%tuple(m[w]) for w in use))
    print('\n%s, %s threads'%(suite,th))
    for w in use:
        a=logs[w]; print('  %-9s first %.3f  best %.3f (worst %.2f)  memory %.3f (worst %.2f)'%(w,*(f(a[i]) for i,f in ((0,lambda x:math.exp(statistics.mean(map(math.log,x)))),(1,lambda x:math.exp(statistics.mean(map(math.log,x)))),(1,max),(2,lambda x:math.exp(statistics.mean(map(math.log,x)))),(2,max)))))
    print('%-22s'%'first, best, MB'+' | '.join('%-21s'%w for w in use)); print('\n'.join(out),flush=True)
