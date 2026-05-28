package es.us.dad.vertx.network;

import io.vertx.core.net.NetSocket;

import java.util.Objects;

public class PeerConnection {
    private NetSocket socket;
    private Boolean pingAnswered = true;

    public PeerConnection(NetSocket socket) {
        this.socket = socket;
    }

    public NetSocket getSocket() {
        return socket;
    }

    public Boolean getPingAnswered() {
        return pingAnswered;
    }

    public void setPingAnswered(Boolean pingAnswered) {
        this.pingAnswered = pingAnswered;
    }

    @Override
    public boolean equals(Object o) {
        if (o == null || getClass() != o.getClass()) return false;
        PeerConnection that = (PeerConnection) o;
        return Objects.equals(socket, that.socket);
    }

    @Override
    public int hashCode() {
        return Objects.hashCode(socket);
    }
}
