package es.us.dad.vertx.network;

public class BusAddresses {
    // --- COMUNICACIÓN INTERNA (Lo que ocurre dentro del nodo) ---

    // El Minero publica aquí cuando encuentra un bloque
    public static final String MINED_BLOCK = "internal.mined.block";

    // La Wallet publica aquí cuando crea una transacción
    public static final String NEW_TRANSACTION = "internal.new.transaction";

    // --- COMUNICACIÓN ENTRANTE (Lo que viene de internet) ---

    // P2PConnectionManager publica aquí cuando recibe un BLOQUE de otro nodo
    public static final String INCOMING_BLOCK = "p2p.incoming.block";

    // P2PConnectionManager publica aquí cuando recibe una TX de otro nodo
    public static final String INCOMING_TRANSACTION = "p2p.incoming.transaction";

    // --- COMUNICACIÓN SALIENTE (Para pedirle al P2PManager que difunda) ---

    // Publicar aquí para que P2PConnectionManager haga broadcast a todos los vecinos
    public static final String BROADCAST_REQUEST = "p2p.action.broadcast";

    // -- Peer Manager --

    // Publicar aquí para obtener la lista de pares
    public static final String PEER_LIST_REQUEST = "network.peer.list";

    // Publicar aquí para que PeerManager establezca una conexión
    public static final String CONNECT_PEER_REQUEST = "network.peer.action.connect";

    // Publicar aquí para que PeerManager cierre una conexión
    public static final String DISCONNECT_PEER_REQUEST = "network.peer.action.disconnect";

    // Notificación de conexión con un peer
    public static final String CONNECT_PEER = "network.peer.connected";

    // Notificación de desconexión con un peer
    public static final String DISCONNECT_PEER= "network.peer.disconnect";

    // Notificación de PONG recibido desde un peer
    public static final String RECEIVE_PONG = "network.peer.pong";

    // Recibido un mensaje desde un par de la red
    public static final String RECEIVE_MSG = "network.peer.received";

    // Publicar aquí para enviar un mensaje a uno o todos los pares
    public static final String SEND_MSG = "network.peer.action.send";
}