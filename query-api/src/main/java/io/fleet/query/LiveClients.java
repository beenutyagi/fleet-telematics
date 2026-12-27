package io.fleet.query;

import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Tags;
import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.event.ContextClosedEvent;
import org.springframework.context.event.EventListener;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ResponseStatusException;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

/**
 * The browsers connected to the live stream. Each has its own queue and thread, so one slow connection
 * cannot delay the others.
 */
@Component
class LiveClients {

    /** A client this many messages behind is disconnected. Browsers reconnect and reload by themselves. */
    private static final int QUEUE_SIZE = 100;

    private final Set<Client> clients = ConcurrentHashMap.newKeySet();
    private final int maxClients;

    LiveClients(@Value("${query.max-live-clients}") int maxClients, MeterRegistry metrics) {
        this.maxClients = maxClients;
        metrics.gaugeCollectionSize("live.clients", Tags.empty(), clients);
    }

    private class Client {
        private final SseEmitter emitter = new SseEmitter(-1L);
        private final BlockingQueue<SseEmitter.SseEventBuilder> queue = new ArrayBlockingQueue<>(QUEUE_SIZE);
        private final Thread sender = Thread.ofVirtual().name("live-client").unstarted(this::send);

        private void send() {
            try {
                while (true) {
                    emitter.send(queue.take());
                }
            } catch (InterruptedException e) {
                emitter.complete();
            } catch (Exception e) {
                // The browser went away.
                emitter.completeWithError(e);
            } finally {
                clients.remove(this);
            }
        }

        void disconnect() {
            clients.remove(this);
            sender.interrupt();
        }
    }

    synchronized SseEmitter connect() {
        if (clients.size() >= maxClients) {
            throw new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE, "Too many live connections");
        }
        var client = new Client();
        client.emitter.onCompletion(client::disconnect);
        // Sent at once, so the browser knows that it is connected and can load the current data.
        client.queue.add(SseEmitter.event().name("ready").data("{}"));
        clients.add(client);
        client.sender.start();
        return client.emitter;
    }

    void send(String name, String json) {
        for (Client client : clients) {
            if (!client.queue.offer(SseEmitter.event().name(name).data(json))) {
                client.disconnect();
            }
        }
    }

    /** Keeps idle connections open and reveals closed ones. */
    void heartbeat() {
        for (Client client : clients) {
            client.queue.offer(SseEmitter.event().comment("heartbeat"));
        }
    }

    /** Open streams would otherwise hold up a graceful shutdown. */
    @EventListener(ContextClosedEvent.class)
    void disconnectAll() {
        clients.forEach(Client::disconnect);
    }
}
