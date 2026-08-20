package com.orchestrator.testsupport;

import java.io.IOException;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.Assumptions;

/**
 * A throwaway {@code redis-server} process on a random free port, for integration tests.
 * No Docker required — uses the locally installed binary ({@code brew install redis}); tests
 * are skipped with a clear message if it's missing.
 */
public final class TestRedis {

    private final Process process;
    private final int port;

    private TestRedis(Process process, int port) {
        this.process = process;
        this.port = port;
    }

    /** Starts a fresh Redis, or aborts the calling test class with an install hint. */
    public static TestRedis startOrSkip() {
        String binary = findBinary();
        Assumptions.assumeTrue(binary != null,
                "redis-server not found on this machine (install with `brew install redis`); skipping");
        try {
            int port = freePort();
            Path dir = Files.createTempDirectory("redis-it");
            Process process = new ProcessBuilder(
                    binary,
                    "--port", String.valueOf(port),
                    "--save", "",            // no persistence
                    "--appendonly", "no",
                    "--dir", dir.toString())
                    .redirectErrorStream(true)
                    .redirectOutput(dir.resolve("redis.log").toFile())
                    .start();
            awaitPortOpen(port);
            return new TestRedis(process, port);
        } catch (IOException e) {
            throw new IllegalStateException("Failed to start throwaway redis-server", e);
        }
    }

    public int port() {
        return port;
    }

    public void stop() {
        process.destroy();
    }

    private static String findBinary() {
        for (String candidate : List.of("/opt/homebrew/bin/redis-server",
                "/usr/local/bin/redis-server", "/usr/bin/redis-server")) {
            if (Files.isExecutable(Path.of(candidate))) {
                return candidate;
            }
        }
        return null;
    }

    private static int freePort() throws IOException {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }

    private static void awaitPortOpen(int port) {
        Awaitility.await().atMost(Duration.ofSeconds(10)).ignoreExceptions().until(() -> {
            try (Socket s = new Socket("127.0.0.1", port)) {
                return true;
            }
        });
    }
}
