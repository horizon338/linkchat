package com.linkchat.ws;

import com.linkchat.config.LinkChatProperties;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * Single writer loop: scans connections for batch-ready queues, retries
 * unacknowledged pushes, and closes idle connections.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class WsFlushLoop {

    private final WsConnectionRegistry registry;
    private final LinkChatProperties properties;

    private ScheduledExecutorService executor;
    private volatile long lastHousekeeping = 0L;

    @PostConstruct
    void start() {
        executor = Executors.newSingleThreadScheduledExecutor(runnable -> {
            Thread thread = new Thread(runnable, "ws-flush-loop");
            thread.setDaemon(true);
            return thread;
        });
        long tick = Math.max(10, properties.getWs().getFlushTickMs());
        executor.scheduleAtFixedRate(this::tick, tick, tick, TimeUnit.MILLISECONDS);
    }

    private void tick() {
        try {
            long now = System.currentTimeMillis();
            for (WsConnection connection : registry.all()) {
                if (connection.needsFlush(now)) {
                    connection.flush();
                }
            }
            if (now - lastHousekeeping >= 1000L) {
                lastHousekeeping = now;
                for (WsConnection connection : registry.all()) {
                    if (connection.isIdle(now, properties.getWs().getHeartbeatTimeoutSeconds())) {
                        connection.close();
                        registry.remove(connection);
                        continue;
                    }
                    connection.retryExpired(now);
                }
            }
        } catch (Throwable t) {
            log.warn("ws flush loop error", t);
        }
    }

    @PreDestroy
    void stop() {
        if (executor != null) {
            executor.shutdownNow();
        }
    }
}
