import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.WebSocket;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

import static java.nio.file.StandardCopyOption.ATOMIC_MOVE;
import static java.nio.file.StandardOpenOption.CREATE;
import static java.nio.file.StandardOpenOption.WRITE;

class JetstreamSpool implements WebSocket.Listener {
    private static final int CAPACITY = 32;
    private static final int MAX_SIZE = 1024 * 1024;
    private final Path directory;
    private final CompletableFuture<Void> disconnected = new CompletableFuture<>();
    private final StringBuilder message = new StringBuilder();
    private long accepted;
    private boolean oversized;

    JetstreamSpool(Path directory) {
        this.directory = directory;
    }

    private void requestWhenSpaceAvailable(WebSocket socket) {
        try {
            boolean paused = false;
            while (!disconnected.isDone() && !socket.isInputClosed()) {
                long pending;
                try (var files = Files.list(directory)) {
                    pending = files.filter(path -> path.getFileName().toString().endsWith(".json")).count();
                }
                if (pending < CAPACITY) {
                    if (paused) System.out.printf("RESUMED pending=%d accepted=%d%n", pending, accepted);
                    socket.request(1);
                    return;
                }
                if (!paused) System.out.printf("PAUSED pending=%d accepted=%d%n", pending, accepted);
                paused = true;
                Thread.sleep(50);
            }
        } catch (Exception error) {
            socket.abort();
            onError(socket, error);
        }
    }

    @Override
    public void onOpen(WebSocket socket) {
        System.out.println("CONNECTED");
        requestWhenSpaceAvailable(socket);
    }

    @Override
    public CompletionStage<?> onText(WebSocket socket, CharSequence fragment, boolean last) {
        oversized |= fragment.length() > MAX_SIZE - message.length();
        if (!oversized) message.append(fragment);
        try {
            if (last) {
                var bytes = message.toString().getBytes(java.nio.charset.StandardCharsets.UTF_8);
                if (!oversized && bytes.length <= MAX_SIZE) {
                    Path staged = directory.resolve(".incoming");
                    Files.write(staged, bytes);
                    Files.move(staged, directory.resolve(UUID.randomUUID() + ".json"), ATOMIC_MOVE);
                    accepted++;
                } else {
                    System.out.println("DROPPED oversized message");
                }
                oversized = false;
                message.setLength(0);
                requestWhenSpaceAvailable(socket);
            } else {
                socket.request(1);
            }
        } catch (Exception error) {
            socket.abort();
            onError(socket, error);
        }
        return null;
    }

    @Override
    public CompletionStage<?> onClose(WebSocket socket, int status, String reason) {
        System.out.printf("DISCONNECTED status=%d accepted=%d%n", status, accepted);
        disconnected.complete(null);
        return null;
    }

    @Override
    public void onError(WebSocket socket, Throwable error) {
        System.out.printf("DISCONNECTED error=%s accepted=%d%n", error.getClass().getSimpleName(), accepted);
        disconnected.complete(null);
    }

    public static void main(String[] arguments) throws Exception {
        Path directory = Path.of(arguments[0]);
        if (!Files.getPosixFilePermissions(directory).equals(PosixFilePermissions.fromString("rwx------"))) {
            throw new IllegalArgumentException("Spool directory must have mode 0700");
        }
        URI endpoint = URI.create("wss://jetstream2.us-east.bsky.network/subscribe?wantedCollections=app.bsky.feed.post");
        HttpClient client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(10)).build();
        try (var lockFile = FileChannel.open(directory.resolve(".producer.lock"), CREATE, WRITE);
             var lock = lockFile.tryLock()) {
            if (lock == null) throw new IllegalStateException("A spool producer is already running");
            while (true) {
                var listener = new JetstreamSpool(directory);
                try {
                    client.newWebSocketBuilder().buildAsync(endpoint, listener).join();
                    listener.disconnected.join();
                } catch (java.util.concurrent.CompletionException error) {
                    System.out.println("CONNECT_FAILED " + error.getCause().getClass().getSimpleName());
                }
                Thread.sleep(2000);
            }
        }
    }
}
