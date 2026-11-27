package exchange;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.*;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.FixedBackOff;
@Configuration
class KafkaConfig {
    @Bean NewTopic exchangeTopic(){return new NewTopic("exchange.events",1,(short)1);}
    @Bean DefaultErrorHandler eventErrorHandler(){
        return new DefaultErrorHandler(new FixedBackOff(3000,FixedBackOff.UNLIMITED_ATTEMPTS));
    }
}
