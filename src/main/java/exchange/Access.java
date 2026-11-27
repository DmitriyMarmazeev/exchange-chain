package exchange;
import java.util.*;
import org.slf4j.*;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.http.*;
import org.springframework.stereotype.Component;
import org.springframework.web.server.*;
import reactor.core.publisher.Mono;
@Component
class Access implements WebFilter {
    private static final Logger log=LoggerFactory.getLogger(Access.class);
    private final ReactiveStringRedisTemplate tokens;
    Access(ReactiveStringRedisTemplate tokens){this.tokens=tokens;}
    public Mono<Void> filter(ServerWebExchange ex,WebFilterChain chain){
        var req=ex.getRequest();
        String path=req.getPath().value();
        String incoming=req.getHeaders().getFirst("X-Request-ID");
        String trace=incoming!=null && incoming.matches("[A-Za-z0-9-]{1,64}")?incoming:UUID.randomUUID().toString();
        ex.getAttributes().put("trace",trace);
        ex.getResponse().getHeaders().set("X-Request-ID",trace);
        log.info("requestId={} method={} url={} peer={} forwarded={}",trace,req.getMethod(),path,req.getRemoteAddress(),req.getHeaders().getFirst("X-Forwarded-For"));
        if(path.startsWith("/actuator/") || path.equals("/auth/login") || path.equals("/auth/register")) return chain.filter(ex);
        if(path.startsWith("/internal/")){
            if(Objects.equals(System.getenv("INTERNAL_KEY"),req.getHeaders().getFirst("X-Internal-Key")) && System.getenv("INTERNAL_KEY")!=null) return chain.filter(ex);
            return Mono.error(new ResponseStatusException(HttpStatus.FORBIDDEN));
        }
        String header=req.getHeaders().getFirst("Authorization");
        if(header==null || !header.startsWith("Bearer ")) return Mono.error(new ResponseStatusException(HttpStatus.UNAUTHORIZED));
        return tokens.opsForValue().get("token:"+header.substring(7)).switchIfEmpty(Mono.error(new ResponseStatusException(HttpStatus.UNAUTHORIZED)))
            .flatMap(user->{ex.getAttributes().put("user",user); return chain.filter(ex);});
    }
}
