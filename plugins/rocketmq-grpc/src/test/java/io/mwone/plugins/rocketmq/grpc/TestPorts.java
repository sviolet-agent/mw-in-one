package io.mwone.plugins.rocketmq.grpc;

import java.io.IOException;
import java.net.ServerSocket;
import java.util.ArrayList;
import java.util.List;

/**
 * Allocates a distinct ephemeral port that is free at allocation time.
 */
final class TestPorts {

    private TestPorts() {
    }

    static int allocate() {
        List<ServerSocket> sockets = new ArrayList<>();
        ServerSocket socket = null;
        try {
            socket = new ServerSocket(0);
            sockets.add(socket);
            return socket.getLocalPort();
        } catch (IOException e) {
            throw new IllegalStateException("Cannot allocate test port", e);
        } finally {
            for (ServerSocket s : sockets) {
                try {
                    s.close();
                } catch (IOException ignored) {
                    // best effort
                }
            }
        }
    }
}