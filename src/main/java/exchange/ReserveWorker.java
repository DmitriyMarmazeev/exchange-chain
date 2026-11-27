package exchange;
import java.time.Duration;
import java.util.*;
import io.github.resilience4j.circuitbreaker.*;
import org.slf4j.*;
import org.springframework.context.annotation.Profile;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.reactive.function.client.*;
@Component @Profile("deals")
class ReserveWorker {
    private final DealStore deals;
    private final Bus bus;
    private final WebClient client;
    private final CircuitBreaker breaker=CircuitBreaker.of("listings",CircuitBreakerConfig.custom().minimumNumberOfCalls(3)
        .slidingWindowSize(6).waitDurationInOpenState(Duration.ofSeconds(10)).ignoreExceptions(WebClientResponseException.Conflict.class).build());
    ReserveWorker(DealStore deals, Bus bus, WebClient.Builder builder){
        this.bus = bus;
        this.deals=deals;client=builder.baseUrl("http://listings:8080").build();
    }
    @Scheduled(fixedDelay=500) @Transactional
    public void process(){
        var pending=bus.db.queryForList("select id,ring,request_id,trace_parent from deal where status='RESERVING' and next_try<=now() order by next_try limit 1 for update skip locked");
        if(pending.isEmpty())return;
        var row=pending.getFirst();UUID id=(UUID)row.get("id");String trace=(String)row.get("request_id");
        var request=new Reservation(id,List.of(bus.decode((String)row.get("ring"),Lot[].class)));
        try(var scope=Trace.restore((String)row.get("trace_parent"))){
            breaker.executeSupplier(()->client.post().uri("/internal/reserve").header("X-Internal-Key",System.getenv("INTERNAL_KEY"))
                .header("X-Request-ID",trace).bodyValue(request).retrieve().bodyToMono(String.class).timeout(Duration.ofSeconds(2)).block());
        }catch(WebClientResponseException.Conflict conflict){deals.finish(id,"CONFLICT",trace);return;}
        catch(RuntimeException unavailable){
            LoggerFactory.getLogger(getClass()).warn("requestId={} reservation deferred: {}",trace,unavailable.getClass().getSimpleName());
            bus.db.update("update deal set next_try=now()+interval '5 seconds' where id=?",id);return;
        }
        deals.finish(id,"CONFIRMED",trace);
    }
}
