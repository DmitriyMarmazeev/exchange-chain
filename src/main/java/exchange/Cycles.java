package exchange;
import java.util.*;
/** An edge goes from the requester to the owner of an acceptable item. */
final class Cycles {
    private Cycles(){}
    static List<Proposal> through(Lot start,List<Lot> lots,int depth,int budget,int limit){
        Map<String,List<Lot>> byItem=new HashMap<>();
        for(Lot lot:lots) if(lot.available()) byItem.computeIfAbsent(lot.item(),k->new ArrayList<>()).add(lot);
        var results=new ArrayList<Proposal>();
        var queue=new ArrayDeque<List<Lot>>();
        queue.add(List.of(start));
        while(!queue.isEmpty() && results.size()<limit){
            var path=queue.remove();
            var tail=path.getLast();
            if(path.size()>1 && tail.wants().contains(start.item())){
                results.add(new Proposal(signature(path),path));
            }
            if(path.size()>=depth || budget<=0) continue;
            for(String wanted:tail.wants()){
                for(var next:byItem.getOrDefault(wanted,List.of())){
                    if(budget<=0) break;
                    budget--;
                    if(path.stream().anyMatch(l->l.owner().equals(next.owner()))) continue;
                    var extended=new ArrayList<>(path);
                    extended.add(next);
                    queue.add(extended);
                }
                if(budget<=0) break;
            }
        }
        return results;
    }
    static String signature(List<Lot> path){
        List<String> tokens=path.stream().map(l->l.id()+"@"+l.version()).toList();
        int pivot=tokens.indexOf(Collections.min(tokens));
        var ordered=new ArrayList<>(tokens);
        Collections.rotate(ordered,-pivot);
        return String.join("/",ordered);
    }
}
