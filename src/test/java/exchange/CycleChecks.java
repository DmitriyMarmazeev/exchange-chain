package exchange;
import java.util.*;
public final class CycleChecks {
    static void check(boolean value,String message){if(!value)throw new AssertionError(message);}
    static Lot lot(int i,String owner,String item,String want){
        return new Lot(new UUID(0,i),owner,item,List.of(want),1,true);
    }
    public static void main(String[] args){
        for(int size:List.of(2,3,5,9,16)){
            var lots=new ArrayList<Lot>();
            for(int i=0;i<size;i++)lots.add(lot(i,"owner"+i,"item"+i,"item"+((i+1)%size)));
            var cycles=Cycles.through(lots.getFirst(),lots,size,100000,20);
            check(cycles.size()==1 && cycles.getFirst().ring().size()==size,"length "+size);
            var rotated=new ArrayList<>(lots);Collections.rotate(rotated,2);
            check(Cycles.signature(lots).equals(Cycles.signature(rotated)),"rotated key");
            check(Cycles.through(lots.getFirst(),lots,size-1,100000,20).isEmpty(),"depth cap");
            lots.removeLast();
            check(Cycles.through(lots.getFirst(),lots,size,100000,20).isEmpty(),"open path");
        }
        var a=lot(1,"a","book","game");var b=lot(2,"a","game","book");
        check(Cycles.through(a,List.of(a,b),8,100,8).isEmpty(),"duplicate owner");
        var unavailable=new Lot(b.id(),"b",b.item(),b.wants(),1,false);
        check(Cycles.through(a,List.of(a,unavailable),8,100,8).isEmpty(),"unavailable");
        var alt=lot(3,"c","game","book");
        check(Cycles.through(a,List.of(a,b,alt),8,100,8).size()==1,"alternative");
        System.out.println("Cycle checks passed: lengths 2/3/5/9/16, rotation, bounds, availability, owners and alternative.");
    }
}
