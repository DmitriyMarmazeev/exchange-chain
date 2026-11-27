package exchange;
import java.time.*;
import java.util.*;
import org.springframework.context.annotation.Profile;
import org.springframework.http.*;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;
import reactor.core.publisher.Flux;
import reactor.core.scheduler.Schedulers;

@Service @Profile("deals")
class DealStore {
    private final Bus bus;
    DealStore(Bus bus){this.bus=bus;}

    @KafkaListener(topics="exchange.events") @Transactional
    public void receive(String raw){
        Event e=bus.decode(raw,Event.class);
        if(!List.of("proposal","listing").contains(e.type()) || !bus.first(e))return;
        if(e.type().equals("listing")){
            var lot=bus.json.convertValue(e.data(),Lot.class);
            bus.db.update("insert into seen values (?,?) on conflict(id) do update set version=greatest(seen.version,excluded.version)",lot.id(),lot.version());
            var affected=bus.db.queryForList("select d.id from deal d join member m on m.deal=d.id where m.lot=? and m.version<? and d.status='OPEN' order by d.id for update of d",UUID.class,lot.id(),lot.version());
            for(UUID id:affected) finish(id,"CONFLICT",e.traceId());
            return;
        }
        var p=bus.json.convertValue(e.data(),Proposal.class);
        UUID id=e.id();
        if(bus.db.update("insert into deal(id,ring,signature,status,expires,request_id) values (?,?,?,'OPEN',now()+interval '24 hours',?) on conflict do nothing",id,bus.encode(p.ring()),p.signature(),e.traceId())==0)return;
        boolean stale=false;
        for(Lot l:p.ring()){
            bus.db.update("insert into member values (?,?,?,?)",id,l.id(),l.version(),l.owner());
            stale |= Boolean.TRUE.equals(bus.db.queryForObject("select exists(select 1 from seen where id=? and version>?)",Boolean.class,l.id(),l.version()));
        }
        history(id,"OPEN");
        if(stale)finish(id,"CONFLICT",e.traceId());
    }
    void history(UUID id,String status){bus.db.update("insert into history(deal,status) values (?,?)",id,status);}
    void finish(UUID id,String status,String trace){
        bus.db.update("update deal set status=? where id=?",status,id);
        history(id,status);
        String signature=bus.db.queryForObject("select signature from deal where id=?",String.class,id);
        bus.emit(status.toLowerCase(Locale.ROOT),trace,Map.of("deal",id,"signature",signature));
    }
    void requireMember(UUID id,String user){
        if(!Boolean.TRUE.equals(bus.db.queryForObject("select exists(select 1 from member where deal=? and owner_name=?)",Boolean.class,id,user)))
            throw new ResponseStatusException(HttpStatus.NOT_FOUND);
    }
    @Transactional
    public String decide(UUID id,String user,boolean accept,String trace){
        requireMember(id,user);
        var row=bus.db.queryForMap("select status,expires<=now() expired from deal where id=? for update",id);
        String status=(String)row.get("status");
        if(!status.equals("OPEN"))return status;
        if(Boolean.TRUE.equals(row.get("expired"))){finish(id,"EXPIRED",trace);return "EXPIRED";}
        if(!accept){finish(id,"DECLINED",trace);return "DECLINED";}
        if(bus.db.update("insert into vote values (?,?) on conflict do nothing",id,user)==1)history(id,"ACCEPTED_BY_"+user);
        boolean complete=Boolean.TRUE.equals(bus.db.queryForObject("select not exists(select owner_name from member where deal=? except select participant from vote where deal=?)",Boolean.class,id,id));
        if(complete){
            bus.db.update("update deal set status='RESERVING',request_id=?,trace_parent=? where id=?",trace,Trace.parent(),id);history(id,"RESERVING");return "RESERVING";
        }
        return "OPEN";
    }
    @Scheduled(fixedDelay=10000) @Transactional
    public void expire(){
        var ids=bus.db.queryForList("select id from deal where status='OPEN' and expires<=now() limit 100 for update skip locked",UUID.class);
        for(UUID id:ids)finish(id,"EXPIRED",id.toString());
    }
}

@RestController @Profile("deals")
class Deals {
    private final DealStore store;
    private final Bus bus;

    Deals(DealStore store, Bus bus) {
        this.store = store;
        this.bus = bus;
    }
    @GetMapping("/deals")
    public List<Map<String,Object>> list(@RequestAttribute String user){
        return bus.db.queryForList("select d.id,d.status,d.expires from deal d join member m on m.deal=d.id where m.owner_name=? order by expires desc",user);
    }
    @GetMapping("/deals/{id}")
    public Map<String,Object> detail(@PathVariable UUID id,@RequestAttribute String user){
        store.requireMember(id,user);
        var d=bus.db.queryForMap("select status,ring from deal where id=?",id);
        var ring=bus.decode((String)d.get("ring"),Lot[].class);
        var transfers=new ArrayList<Map<String,Object>>();
        for(int i=0;i<ring.length;i++){
            Lot giver=ring[i],receiver=ring[(i+ring.length-1)%ring.length];
            transfers.add(Map.of("lot",giver.id(),"item",giver.item(),"from",giver.owner(),"to",receiver.owner()));
        }
        return Map.of("id",id,"status",d.get("status"),"transfers",transfers,"accepted",bus.db.queryForList("select participant from vote where deal=?",String.class,id));
    }
    @PostMapping("/deals/{id}/decision")
    public Map<String,String> decision(@PathVariable UUID id,@RequestBody Decision decision,@RequestAttribute String user,@RequestAttribute String trace){
        if(decision.accept()==null)throw new ResponseStatusException(HttpStatus.BAD_REQUEST,"Missing accept");
        return Map.of("status",store.decide(id,user,decision.accept(),trace));
    }
    @GetMapping(value="/deals/{id}/events",produces=MediaType.TEXT_EVENT_STREAM_VALUE)
    public Flux<Map<String,Object>> events(@PathVariable UUID id,@RequestAttribute String user,@RequestParam(defaultValue="0") long after){
        return Flux.defer(()->{
            store.requireMember(id,user);
            var cursor=new java.util.concurrent.atomic.AtomicLong(after);
            return Flux.interval(Duration.ZERO,Duration.ofSeconds(1)).onBackpressureDrop().concatMap(t->
                Flux.defer(()->Flux.fromIterable(bus.db.queryForList("select seq,status from history where deal=? and seq>? order by seq limit 100",id,cursor.get())))
                    .subscribeOn(Schedulers.boundedElastic()))
                .doOnNext(row->cursor.set(((Number)row.get("seq")).longValue()))
                .take(Duration.ofSeconds(3))
                .takeUntil(row->Set.of("CONFIRMED","DECLINED","EXPIRED","CONFLICT").contains(row.get("status")));
        }).subscribeOn(Schedulers.boundedElastic());
    }
}
