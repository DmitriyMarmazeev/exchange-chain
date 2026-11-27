package exchange;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.AppenderBase;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.net.*;
import java.util.*;
/** Best effort UDP delivery; stdout remains available during collector outages. */
public class GelfAppender extends AppenderBase<ILoggingEvent> {
    private final ObjectMapper mapper=new ObjectMapper();
    private DatagramSocket socket;
    @Override public void start(){try{socket=new DatagramSocket();super.start();}catch(Exception e){addWarn("GELF unavailable",e);}}
    @Override protected void append(ILoggingEvent event){
        try{
            var fields=new HashMap<String,Object>();
            fields.put("version","1.1");fields.put("host",System.getenv().getOrDefault("HOSTNAME","local"));
            fields.put("short_message",event.getFormattedMessage());fields.put("_service",System.getenv("SPRING_PROFILES_ACTIVE"));
            fields.put("_traceId",event.getMDCPropertyMap().get("trace_id"));
            byte[] data=mapper.writeValueAsBytes(fields);if(data.length>60000)return;
            socket.send(new DatagramPacket(data,data.length,InetAddress.getByName("graylog"),12201));
        }catch(Exception ignored){/* Logging must not break a request. */}
    }
    @Override public void stop(){if(socket!=null)socket.close();super.stop();}
}
