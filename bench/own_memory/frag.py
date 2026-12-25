import os,re,statistics,subprocess,sys
sh=os.path.abspath(sys.argv[1]); P=os.getcwd()+'/pages.so'; N=int(sys.argv[2]); D=os.path.expanduser('~/blood_sql_ref/bench_data')
ways={'as is':{},'tunables':{'GLIBC_TUNABLES':'glibc.malloc.top_pad=67108864:glibc.malloc.hugetlb=1'},'small':{'LD_PRELOAD':P,'HUGE':'0'},'unguarded':{'LD_PRELOAD':P,'SLOW':'100000000'},'guard 1 ms':{'LD_PRELOAD':P},'guard 0.5 ms':{'LD_PRELOAD':P,'SLOW':'500'}}
qs={'distinct':"SELECT count(DISTINCT v % 1000003) FROM generate_series(1, 3000000) t(v)",'group':"SELECT max(c) FROM (SELECT \"UserID\", \"SearchPhrase\", count(*) c FROM '%s/hits.parquet' GROUP BY 1, 2)"%D}
for q,s in qs.items():
    g={w:[] for w in ways}
    for r in range(N):
        for w in list(ways)[::1 if r%2 else -1]:
            p=subprocess.run([sh,'--format','none','--timing','--repeat','3',s],env=dict(os.environ,BLOOD_THREADS='8',**ways[w]),capture_output=True,text=True); assert p.returncode==0,p.stderr
            t=[float(x.split()[0]) for x in p.stderr.split('\n') if ' ms, ' in x]; g[w].append((t[0],min(t)))
    for w in ways: f=sorted(x[0] for x in g[w]); print('%-9s %-13s first: median %7.1f  upper quarter %7.1f  worst %7.1f | best %7.1f'%(q,w,statistics.median(f),f[-1-len(f)//4],f[-1],statistics.median(x[1] for x in g[w])),flush=True)
