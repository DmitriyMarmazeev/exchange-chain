package exchange;
import java.util.*;
import org.springframework.context.annotation.Profile;
import org.springframework.http.HttpStatus;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;
@RestController @Profile("listings")
class Listings {
    final Bus bus;
    Listings(Bus bus){this.bus=bus;}
    static String item(String s){
        if(s==null || s.isBlank() || s.length()>120) throw new ResponseStatusException(HttpStatus.BAD_REQUEST,"Invalid item");
        return s.strip().toLowerCase(Locale.ROOT);
    }
    @PostMapping("/listings") @Transactional
    public Lot create(@RequestBody Offer o,@RequestAttribute String user,@RequestAttribute String trace){
        return save(UUID.randomUUID(),user,trace,o,true);
    }
    @PutMapping("/listings/{id}") @Transactional
    public Lot edit(@PathVariable UUID id,@RequestBody Offer o,@RequestAttribute String user,@RequestAttribute String trace){
        return save(id,user,trace,o,false);
    }
    Lot save(UUID id,String user,String trace,Offer input,boolean fresh){
        if(input.wants()==null || input.wants().isEmpty() || input.wants().size()>30) throw new ResponseStatusException(HttpStatus.BAD_REQUEST,"Provide 1–30 wishes");
        String item=item(input.item());var wants=input.wants().stream().map(Listings::item).distinct().toList();
        var versions=fresh?bus.db.queryForList("insert into listing(id,owner_name,item,wants,version,reserved) values (?,?,?,?::jsonb,1,null) returning version",Long.class,id,user,item,bus.encode(wants)):
            bus.db.queryForList("update listing set item=?,wants=?::jsonb,version=version+1 where id=? and owner_name=? and reserved is null and not withdrawn returning version",Long.class,item,bus.encode(wants),id,user);
        if(versions.isEmpty())throw new ResponseStatusException(HttpStatus.CONFLICT,"Listing unavailable");
        var lot=new Lot(id,user,item,wants,versions.getFirst(),true);bus.emit("listing",trace,lot);return lot;
    }
    @GetMapping("/listings")
    public List<Lot> available(){
        return bus.db.query("select id,owner_name,item,wants::text,version from listing where reserved is null and not withdrawn order by id",
            (rs,row)->new Lot(rs.getObject(1,UUID.class),rs.getString(2),rs.getString(3),
                List.of(bus.decode(rs.getString(4),String[].class)),rs.getLong(5),true));
    }
    @DeleteMapping("/listings/{id}") @Transactional @ResponseStatus(HttpStatus.NO_CONTENT)
    public void withdraw(@PathVariable UUID id,@RequestAttribute String user,@RequestAttribute String trace){
        var versions=bus.db.queryForList("update listing set withdrawn=true,version=version+1 where id=? and owner_name=? and reserved is null and not withdrawn returning version",Long.class,id,user);
        if(versions.isEmpty())throw new ResponseStatusException(HttpStatus.CONFLICT,"Listing unavailable");
        bus.emit("listing",trace,new Lot(id,user,"",List.of(),versions.getFirst(),false));
    }
    @PostMapping("/internal/reserve") @Transactional
    public Map<String,String> reserve(@RequestBody Reservation r,@RequestAttribute String trace){
        if(bus.db.update("insert into reservation values (?) on conflict do nothing",r.deal())==1){
            for(Lot lot:r.ring().stream().sorted(Comparator.comparing(Lot::id)).toList()){
                if(bus.db.update("update listing set reserved=?,version=version+1 where id=? and version=? and reserved is null and not withdrawn",r.deal(),lot.id(),lot.version())!=1)
                    throw new ResponseStatusException(HttpStatus.CONFLICT,"Offer changed or reserved");
                bus.emit("listing",trace,new Lot(lot.id(),lot.owner(),lot.item(),lot.wants(),lot.version()+1,false));
            }
        }
        return Map.of("status","reserved");
    }
}
