package main

import (
 "context"
 "fmt"
 "os"
 "strconv"
 "sync"
 "time"
 "math/rand"
 clientv3 "go.etcd.io/etcd/client/v3"
)

func setting(name string, fallback int) int {
 s:=os.Getenv(name); if s=="" {return fallback}; v,e:=strconv.Atoi(s); if e!=nil || v<=0 {panic("invalid "+name)}; return v
}
var n=setting("BENCH_KEYS",8192)
var updates=setting("BENCH_UPDATES",4)
var deletePercent=setting("BENCH_DELETE_PERCENT",25)
var deletes=n*deletePercent/100
var resources=[]string{"pods","configmaps","deployments","leases","events","widgets.example.io"}
func prefix(i int) string { return fmt.Sprintf("/registry/bench/%s/namespace-%02d/",resources[i%len(resources)],(i/len(resources))%16) }
func expectedInPrefix(i int) int { bucket:=i%(len(resources)*16); return (n-1-bucket)/(len(resources)*16)+1 }
func must(err error) { if err!=nil {panic(err)} }
func check(b bool) { if !b {panic("unexpected response")} }
func key(i int) string {return prefix(i)+fmt.Sprintf("object-%06d",i)}
func phase(label string, count int, workers int, f func(int)) {
 fmt.Printf("PHASE %s count=%d workers=%d\n",label,count,workers)
 t:=time.Now(); var wg sync.WaitGroup
 for w:=0;w<workers;w++ {wg.Add(1);go func(w int){defer wg.Done();for i:=w;i<count;i+=workers{func(){defer func(){if err:=recover();err!=nil{panic(fmt.Sprintf("phase=%s object=%d: %v",label,i,err))}}();f(i)}()}}(w)}
 wg.Wait()
 fmt.Printf("METRIC %s %.3f\n",label,float64(count)/time.Since(t).Seconds()*map[bool]float64{true:float64(updates),false:1}[label=="cas_ops_s"])
}
func main(){
 check(n>=8192 && deletePercent<=50 && deletes>0)
 c,e:=clientv3.New(clientv3.Config{Endpoints:[]string{"127.0.0.1:2379"},DialTimeout:5*time.Second,MaxCallRecvMsgSize:256*1024*1024});must(e);defer c.Close()
 ctx,cancel:=context.WithTimeout(context.Background(),15*time.Minute);defer cancel()
 for i:=0;;i++ {_,e=c.Get(ctx,"/ready");if e==nil{break};if i>30{panic(e)};time.Sleep(time.Second)}
 if len(os.Args)>1 && os.Args[1]=="ready" {return}
 vals:=make([][]byte,n); rev:=make([]int64,n)
 rng:=rand.New(rand.NewSource(7));for i:=range vals{size:=1024;if i%len(resources)==5 {size=4096};vals[i]=make([]byte,size);_,e=rng.Read(vals[i]);must(e)}
 before,e:=c.Get(ctx,"/registry/bench/",clientv3.WithPrefix(),clientv3.WithCountOnly());must(e);if before.Count!=0 {panic(fmt.Sprintf("benchmark prefix not empty: count=%d revision=%d",before.Count,before.Header.Revision))}
 phase("create_ops_s",n,16,func(i int){r,e:=c.Txn(ctx).If(clientv3.Compare(clientv3.ModRevision(key(i)),"=",0)).Then(clientv3.OpPut(key(i),string(vals[i]))).Commit();must(e);check(r.Succeeded);rev[i]=r.Header.Revision})
 phase("cas_ops_s",n,16,func(i int){for u:=0;u<updates;u++{r,e:=c.Txn(ctx).If(clientv3.Compare(clientv3.ModRevision(key(i)),"=",rev[i])).Then(clientv3.OpPut(key(i),string(vals[i])+fmt.Sprint(u))).Else(clientv3.OpGet(key(i))).Commit();must(e);check(r.Succeeded);rev[i]=r.Responses[0].GetResponsePut().Header.Revision}})
 phase("get_ops_s",n,16,func(i int){r,e:=c.Get(ctx,key(i));must(e);check(len(r.Kvs)==1 && string(r.Kvs[0].Value)==string(vals[i])+fmt.Sprint(updates-1));rev[i]=r.Kvs[0].ModRevision})
 phase("range_ops_s",256,4,func(i int){r,e:=c.Get(ctx,prefix(i),clientv3.WithPrefix());must(e);check(len(r.Kvs)==expectedInPrefix(i))})
 phase("count_ops_s",256,4,func(i int){r,e:=c.Get(ctx,prefix(i),clientv3.WithPrefix(),clientv3.WithCountOnly());must(e);check(r.Count==int64(expectedInPrefix(i)))})
 t:=time.Now(); seen:=0; var watchedRev int64
 // Bound individual gRPC replay responses for the larger workload. Every
 // resource/namespace range is disjoint and the exact event count is checked.
 replay:=func(start,end string,expected int){
  wctx,wcancel:=context.WithTimeout(ctx,180*time.Second);defer wcancel()
  count:=0
  for r:=range c.Watch(wctx,start,clientv3.WithRange(end),clientv3.WithRev(before.Header.Revision+1),clientv3.WithPrevKV()){
   must(r.Err());count+=len(r.Events)
   for _,event:=range r.Events {k:=string(event.Kv.Key);check(k>=start && k<end);if event.Kv.ModRevision>watchedRev {watchedRev=event.Kv.ModRevision}}
   if count>=expected {break}
  }
  if count!=expected {panic(fmt.Sprintf("watch range %s to %s: got %d events, expected %d",start,end,count,expected))}
  seen+=count
 }
 if n<=8192 {
  start:="/registry/bench/";replay(start,clientv3.GetPrefixRangeEnd(start),(1+updates)*n)
 } else {
  // Eight namespaces per replay keeps even 4 KiB CRD history well below
  // the 256 MiB receive limit at 32,768 keys and eight updates.
  for ri,resource:=range resources {
   for ns:=0;ns<16;ns+=8 {
    start:=fmt.Sprintf("/registry/bench/%s/namespace-%02d/",resource,ns)
    end:=fmt.Sprintf("/registry/bench/%s/namespace-%02d/",resource,ns+8)
    expected:=0
    for j:=ns;j<ns+8;j++ {expected+=expectedInPrefix(ri+j*len(resources))*(1+updates)}
    replay(start,end,expected)
   }
  }
 }
 check(seen==(1+updates)*n);fmt.Printf("METRIC watch_events_s %.3f\n",float64(seen)/time.Since(t).Seconds())
 phase("paged_list_ops_s",192,4,func(i int){start:=prefix(i); end:=clientv3.GetPrefixRangeEnd(start); total:=0; for {r,e:=c.Get(ctx,start,clientv3.WithRange(end),clientv3.WithLimit(32),clientv3.WithRev(watchedRev));must(e);total+=len(r.Kvs);if !r.More{break};check(len(r.Kvs)>0);start=string(r.Kvs[len(r.Kvs)-1].Key)+"\x00"};check(total==expectedInPrefix(i))})
 phase("historical_get_ops_s",n,16,func(i int){r,e:=c.Get(ctx,key(i),clientv3.WithRev(watchedRev));must(e);check(len(r.Kvs)==1&&string(r.Kvs[0].Value)==string(vals[i])+fmt.Sprint(updates-1))})
 phase("delete_ops_s",deletes,8,func(i int){r,e:=c.Txn(ctx).If(clientv3.Compare(clientv3.ModRevision(key(i)),"=",rev[i])).Then(clientv3.OpDelete(key(i))).Else(clientv3.OpGet(key(i))).Commit();must(e);if !r.Succeeded || len(r.Responses)!=1 || r.Responses[0].GetResponseDeleteRange()==nil || r.Responses[0].GetResponseDeleteRange().Deleted!=1 {panic(fmt.Sprintf("delete key %s rev %d: %+v",key(i),rev[i],r))}})
 r,e:=c.Get(ctx,"/registry/bench/",clientv3.WithPrefix(),clientv3.WithCountOnly());must(e);check(r.Count==int64(n-deletes))
 // Use a revision already observed by the watch and leave headroom for Kine's retention window.
 target:=watchedRev-int64(n/4);check(target>before.Header.Revision && target<r.Header.Revision);t=time.Now();_,e=c.Compact(ctx,target);must(e);fmt.Printf("METRIC compact_request_ms %.3f\n",float64(time.Since(t).Microseconds())/1000);fmt.Printf("COMPACT_TARGET %d\n",target)
}
