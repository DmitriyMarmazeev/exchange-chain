package exchange;
import java.util.List;
import java.util.UUID;
record Lot(UUID id,String owner,String item,List<String> wants,long version,boolean available) {}
