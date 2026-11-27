package exchange;
import io.opentelemetry.api.trace.*;
import io.opentelemetry.context.*;
final class Trace {
    private Trace(){}
    static String parent(){
        var span=Span.current().getSpanContext();
        if(!span.isValid())return "";
        return span.getTraceId()+"-"+span.getSpanId()+"-"+span.getTraceFlags().asHex();
    }
    static Scope restore(String parent){
        if(parent==null || parent.isEmpty())return Context.current().makeCurrent();
        String[] parts=parent.split("-");
        var remote=SpanContext.createFromRemoteParent(parts[0],parts[1],TraceFlags.fromHex(parts[2],0),TraceState.getDefault());
        return Span.wrap(remote).makeCurrent();
    }
}
