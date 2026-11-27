package exchange;
import java.util.*;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Profile;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
@Service @Profile("matching")
class Matching {
    private final Bus bus;
    @Value("${MATCH_MAX_LENGTH:12}") int depth;
    @Value("${MATCH_BUDGET:20000}") int budget;
    Matching(Bus bus){this.bus=bus;}
    @KafkaListener(topics="exchange.events") @Transactional
    public void event(String raw){
        var e=bus.decode(raw,Event.class);
        if(!List.of("listing","declined","expired","conflict","confirmed").contains(e.type()) || !bus.first(e))return;
        // Serialize projection changes across replicas. Version checks cover out-of-order events.
        bus.db.execute("select pg_advisory_xact_lock(9711)");
        Lot start=null;
        var released=new HashSet<UUID>();
        if(e.type().equals("listing")){
            start=bus.json.convertValue(e.data(),Lot.class);
            int changed=bus.db.update("insert into projection values (?,?,?) on conflict(id) do update set data=excluded.data,version=excluded.version where projection.version<excluded.version",start.id(),start.version(),bus.encode(start));
            if(changed==0 || !start.available())return;
        }else{
            String key=e.data().path("signature").asText();
            released.addAll(bus.db.queryForList("delete from offered where signature=? returning lot",UUID.class,key));
            if(released.isEmpty())return;
        }
        var lots=bus.db.query("select data from projection where (data::jsonb->>'available')::boolean and not exists(select 1 from offered o where o.lot=projection.id) order by id",(rs,i)->bus.decode(rs.getString(1),Lot.class));
        List<Lot> seeds=start==null?lots.stream().filter(l->released.contains(l.id())).toList():
            (lots.contains(start)?List.of(start):List.of());
        var claimed=new HashSet<UUID>();
        for(Lot seed:seeds)for(var p:Cycles.through(seed,lots,depth,budget,50)){
            if(p.ring().stream().anyMatch(l->claimed.contains(l.id())))continue;
            if(bus.db.update("insert into proposed values (?) on conflict do nothing",p.signature())==0)continue;
            for(Lot l:p.ring()){
                bus.db.update("insert into offered values (?,?)",l.id(),p.signature());claimed.add(l.id());
            }
            bus.emit("proposal",e.traceId(),p);
            break;
        }
    }
}
