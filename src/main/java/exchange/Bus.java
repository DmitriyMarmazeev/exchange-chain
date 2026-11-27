package exchange;
import java.util.*;
import java.util.concurrent.TimeUnit;
import com.fasterxml.jackson.databind.*;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;
@Component
public class Bus {
    final JdbcTemplate db;
    final ObjectMapper json;
    Bus(JdbcTemplate db,ObjectMapper json){this.db=db;this.json=json;}
    String encode(Object o){try{return json.writeValueAsString(o);}catch(Exception e){throw new IllegalArgumentException(e);}}
    <T> T decode(String s,Class<T> type){try{return json.readValue(s,type);}catch(Exception e){throw new IllegalArgumentException(e);}}
    void emit(String type,String trace,Object data){
        var event=new Event(UUID.randomUUID(),type,trace,Trace.parent(),json.valueToTree(data));
        db.update("insert into outbox(id,payload) values (?,?)",event.id(),encode(event));
    }
    boolean first(Event e){return db.update("insert into inbox values (?) on conflict do nothing",e.id())==1;}
}

@Component
class OutboxPublisher {
    private final Bus bus;
    private final KafkaTemplate<String,String> kafka;

    OutboxPublisher(Bus bus, KafkaTemplate<String,String> kafka) {
        this.bus = bus;
        this.kafka = kafka;
    }

    @Scheduled(fixedDelay=500) @Transactional
    public void publish() throws Exception {
        var batch=bus.db.queryForList("select id,payload from outbox order by seq limit 20 for update skip locked");
        for(var row:batch){
            String payload=(String)row.get("payload");
            try(var scope=Trace.restore(bus.decode(payload,Event.class).parent())){
                kafka.send("exchange.events","exchange",payload).get(5,TimeUnit.SECONDS);
            }
            bus.db.update("delete from outbox where id=?",row.get("id"));
        }
    }
}
