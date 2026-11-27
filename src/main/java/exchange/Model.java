package exchange;
import java.util.*;
import com.fasterxml.jackson.databind.*;
record Event(UUID id,String type,String traceId,String parent,JsonNode data) {}
record Credentials(String name,String password) {}
record Offer(String item,List<String> wants) {}
record Reservation(UUID deal,List<Lot> ring) {}
record Decision(Boolean accept) {}

