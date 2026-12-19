import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.WebSocket;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.*;
import java.security.MessageDigest;
import java.util.HexFormat;
import java.util.concurrent.*;
import static java.nio.file.StandardOpenOption.*;

class JetstreamSpool implements WebSocket.Listener {
    static final ObjectMapper JSON = new ObjectMapper();
    final Path dir, stateFile;
    final ObjectNode state;
    final String base;
    final CompletableFuture<Void> closed = new CompletableFuture<>();
    final StringBuilder message = new StringBuilder();
    JetstreamSpool(Path dir, String base) throws Exception {
        this.dir=dir; this.base=base; stateFile=dir.resolve(".state");
        state=Files.exists(stateFile)?(ObjectNode)JSON.readTree(stateFile.toFile()):JSON.createObjectNode();
        if (!state.has("seen")) state.set("seen",JSON.createObjectNode());
        try(var files=Files.newDirectoryStream(dir,".*.pending")) {
            for(Path pending:files) {
                String name=pending.getFileName().toString();
                String key=name.substring(1,name.length()-".pending".length());
                if(state.path("seen").has(key)) publish(pending,dir.resolve(key+".json"));
                else Files.deleteIfExists(pending);
            }
        }
    }
    static void publish(Path staged,Path target)throws Exception{
        Files.move(staged,target,StandardCopyOption.ATOMIC_MOVE,StandardCopyOption.REPLACE_EXISTING);
        try(FileChannel d=FileChannel.open(target.getParent(),READ)){d.force(true);}
    }
    static void atomic(Path target, byte[] data) throws Exception {
        Path tmp=target.resolveSibling("."+target.getFileName()+".tmp");
        try (FileChannel f=FileChannel.open(tmp,CREATE,TRUNCATE_EXISTING,WRITE)) {
            ByteBuffer b=ByteBuffer.wrap(data); while(b.hasRemaining())f.write(b); f.force(true);
        }
        Files.move(tmp,target,StandardCopyOption.ATOMIC_MOVE,StandardCopyOption.REPLACE_EXISTING);
        try(FileChannel d=FileChannel.open(target.getParent(),READ)){d.force(true);}
    }
    void accept(String text) throws Exception {
        JsonNode e;
        try { e=JSON.readTree(text); }
        catch (com.fasterxml.jackson.core.JsonProcessingException invalid) { return; }
        if(e==null || !e.isObject())return;
        JsonNode c=e.path("commit");
        if (!e.path("time_us").isIntegralNumber() || !e.path("time_us").canConvertToLong() ||
            e.path("time_us").asLong()<=0 || !e.path("did").isTextual() ||
            !c.path("rkey").isTextual() || !c.path("rev").isTextual()) return;
        long stamp=e.path("time_us").asLong();
        String identity=JSON.writeValueAsString(java.util.List.of(e.path("did").asText(),
            c.path("rkey").asText(),c.path("rev").asText(),stamp));
        String key=HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(identity.getBytes(java.nio.charset.StandardCharsets.UTF_8)));
        ObjectNode seen=(ObjectNode)state.get("seen");
        if(seen.has(key))return;
        ObjectNode clean=JSON.createObjectNode();
        clean.put("kind",e.path("kind").asText());clean.put("time_us",stamp);
        ObjectNode commit=clean.putObject("commit");commit.put("operation",c.path("operation").asText());
        JsonNode langs=c.path("record").path("langs");
        if(langs.isArray())commit.putObject("record").set("langs",langs);
        Path pending=dir.resolve("."+key+".pending");
        atomic(pending,JSON.writeValueAsBytes(clean));
        seen.put(key,stamp);
        long cursor=Math.max(stamp,state.path("cursor").asLong(0));
        state.put("cursor",cursor);
        var it=seen.fields();
        while(it.hasNext())if(it.next().getValue().asLong()<cursor-86400000000L)it.remove();
        atomic(stateFile,JSON.writeValueAsBytes(state));
        publish(pending,dir.resolve(key+".json"));
    }
    void requestSpace(WebSocket ws)throws Exception{
        while(true){
            long count;
            try(var files=Files.list(dir)){count=files.filter(p->p.getFileName().toString().endsWith(".json")).count();}
            if(count<32){ws.request(1);return;}
            Thread.sleep(50);
        }
    }
    public void onOpen(WebSocket ws){try{requestSpace(ws);}catch(Exception e){ws.abort();closed.completeExceptionally(e);}}
    public CompletionStage<?> onText(WebSocket ws,CharSequence part,boolean last){
        try {
            if(message.length()+part.length()>1048576)throw new IllegalArgumentException("oversized");
            message.append(part);
            if(last){accept(message.toString());message.setLength(0);}
            if(last)requestSpace(ws);else ws.request(1);
        }catch(Exception e){ws.abort();closed.completeExceptionally(e);}
        return null;
    }
    public CompletionStage<?> onClose(WebSocket ws,int status,String reason){closed.complete(null);return null;}
    public void onError(WebSocket ws,Throwable error){closed.completeExceptionally(error);}
    public static void main(String[] args)throws Exception{
        Path dir=Path.of(args[0]);Files.createDirectories(dir);
        if(!Files.getPosixFilePermissions(dir).equals(
            java.nio.file.attribute.PosixFilePermissions.fromString("rwx------")))
            throw new IllegalArgumentException("Spool directory must have mode 0700");
        try(FileChannel channel=FileChannel.open(dir.resolve(".lock"),CREATE,WRITE);
            var lock=channel.tryLock()){
            if(lock==null)throw new IllegalStateException("already running");
            var client=HttpClient.newHttpClient();
            while(true){
                var listener=new JetstreamSpool(dir,args.length>1?args[1]:"wss://jetstream2.us-east.bsky.network/subscribe?wantedCollections=app.bsky.feed.post");
                String url=listener.base;
                if(listener.state.has("cursor"))url+=(url.contains("?")?"&":"?")+"cursor="+
                    Math.max(0,listener.state.path("cursor").asLong()-5000000L);
                try{
                    client.newWebSocketBuilder().buildAsync(URI.create(url),listener).join();
                    System.out.println("CONNECTED");System.out.flush();
                    listener.closed.join();
                }catch(Exception e){System.out.println("RECONNECT");}
                Thread.sleep(2000);
            }
        }
    }
}
