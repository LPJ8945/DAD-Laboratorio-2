package es.us.dad.vertx.network;

import io.vertx.core.AbstractVerticle;
import io.vertx.core.json.JsonObject;

import java.util.*;

import io.vertx.core.Promise;

public class P2PConnectionManager extends AbstractVerticle {

    public final static int PROTO_VERSION = 1;

    private int listenPort;

    // --- GOSSIP SEEN CACHE ---
    // Usamos un Set respaldado por un Mapa LRU (Least Recently Used)
    // Guardará los últimos 1000 mensajes. Si llega el 1001, borra el más viejo.
    private final int CACHE_SIZE = 1000;
    private final Set<String> seenMessagesCache = Collections.newSetFromMap(
            new LinkedHashMap<String, Boolean>(CACHE_SIZE, 0.75f, true) {
                @Override
                protected boolean removeEldestEntry(Map.Entry<String, Boolean> eldest) {
                    return size() > CACHE_SIZE;
                }
            }
    );

    @Override
    public void start(Promise<Void> startPromise) {
        // 1. Configuración: Leer puerto y semilla
        this.listenPort = config().getInteger("p2p.port", 6000);
        String seed = config().getString("p2p.seed.ip", ""); // Ej: "localhost:6000"

        // 3. Conectar a Semilla (Si existe en config)
        if (!seed.isEmpty()) {
            //Esperar 1 segundo a la inicialización completa de los verticles (Para asegurar que PeerManager está a la escucha)
            vertx.setTimer(1000, id -> {
                vertx.eventBus().publish(BusAddresses.CONNECT_PEER_REQUEST, seed);
            });
        }

        // 4. CONSUMIDORES DEL EVENTBUS (Comunicación Interna -> Externa)

        // A. Peticiones genéricas de difusión (ej: Wallet manda TX ya formateada)
        vertx.eventBus().consumer(BusAddresses.BROADCAST_REQUEST, msg -> {
            JsonObject msgReq = new JsonObject()
                    .put("msg", (JsonObject) msg.body());
            vertx.eventBus().publish(BusAddresses.SEND_MSG, msgReq);
        });

        // B. Bloque minado localmente (Minero -> Red)
        // El P2PManager actúa como adaptador: recibe el bloque crudo y lo empaqueta
        vertx.eventBus().consumer(BusAddresses.MINED_BLOCK, msg -> {
            JsonObject blockJson = (JsonObject) msg.body();

            // Construimos el mensaje de protocolo P2P
            JsonObject p2pMsg = new JsonObject()
                    .put("type", "BLOCK")
                    // Asumimos que el bloque tiene un hash calculado
                    .put("hash", blockJson.getString("hash"))
                    .put("data", blockJson);

            System.out.println("📢 Minero local encontró bloque " + p2pMsg.getString("hash").substring(0, 6) + "... Difundiendo.");

            // Lo marcamos como visto para no re-procesarlo si nos vuelve
            seenMessagesCache.add(p2pMsg.getString("hash"));

            JsonObject msgReq = new JsonObject()
                    .put("msg", (JsonObject) p2pMsg);
            vertx.eventBus().publish(BusAddresses.SEND_MSG, msgReq);
        });

        // C. Handshake en conexión
        vertx.eventBus().consumer(BusAddresses.CONNECT_PEER, peer -> {
            sendHandshake((String) peer.body());
        });

        // D. Recordar los mensajes salientes de broadcast en la caché
        vertx.eventBus().consumer(BusAddresses.SEND_MSG, req -> {
            JsonObject msgReq = (JsonObject) req.body();
            // Aseguramos que el mensaje tiene hash para la caché
            String msgId = msgReq.getJsonObject("msg").getString("hash");
            if (msgId != null) {
                seenMessagesCache.add(msgId);
            }
        } );

        // E. Procesar los mensajes entrantes de los pares
        vertx.eventBus().consumer(BusAddresses.RECEIVE_MSG, req -> {
            JsonObject msg = ((JsonObject) req.body()).getJsonObject("msg");
            String source = ((JsonObject) req.body()).getString("source");
            handleMessagePayload(msg, source);
        } );

        startPromise.complete();
    }
    //___________________________________________________________________________________________________________________________________
    //____________________________________________________________________________________________________________________________________
    // --- PROCESADO DE MENSAJES (GOSSIP LOGIC) ---
    private void handleMessagePayload(JsonObject msg, String sourcePeer) {
        try {
            String type = msg.getString("type");
            String msgId = msg.getString("hash");

            // 1. HANDSHAKE Y DESCUBRIMIENTO DE RED      _________________________
            if ("HANDSHAKE".equals(type)) {
                int remotePort = msg.getJsonObject("data").getInteger("listenPort");
                int version = msg.getJsonObject("data").getInteger("version");

                System.out.println("  Handshake recibido de " + sourcePeer);

                if (version != PROTO_VERSION) {
                    System.out.println("  versión " + version + " incompatible, rechazando conexión");
                    getVertx().eventBus().publish(BusAddresses.DISCONNECT_PEER_REQUEST, sourcePeer);
                    return;
                }

                // SOLUCIÓN TODO 7: Solicitar lista de pares al nodo recién conectado_________________________________________________
                JsonObject getPeersMsg = new JsonObject().put("type", "GET_PEERS");
                JsonObject msgReq = new JsonObject()
                        .put("destination", sourcePeer)
                        .put("msg", getPeersMsg);
                getVertx().eventBus().publish(BusAddresses.SEND_MSG, msgReq);
                return;
            }

            //  Responder a la solicitud de pares_________________________________________________  TOODO 7 -----------

            if ("GET_PEERS".equals(type)) {
                System.out.println("  Petición de vecinos recibida de " + sourcePeer);

                getVertx().eventBus().request("network.peer.list", "")
                        .onSuccess(reply -> {
                            JsonObject peerListMsg = new JsonObject()
                                    .put("type", "PEER_LIST")
                                    .put("data", reply.body()); // 'reply' ya es el Message, extraemos el body directamente

                            JsonObject msgReq = new JsonObject()
                                    .put("destination", sourcePeer)
                                    .put("msg", peerListMsg);

                            getVertx().eventBus().publish(BusAddresses.SEND_MSG, msgReq);
                        })
                        .onFailure(err -> {
                            System.err.println("  Error obteniendo pers: " + err.getMessage());
                        });
                return;
            }

            //  TODO 8 Procesar lista de pares recibida e iniciar conexiones --------------------------------
            if ("PEER_LIST".equals(type)) {
                System.out.println("  Lista de vecinos recibida de " + sourcePeer);
                io.vertx.core.json.JsonArray peers = msg.getJsonArray("data");
                for (int i = 0; i < peers.size(); i++) {
                    String newPeer = peers.getString(i);
                    // Publicamos petición de conexión. PeerManager debe gestionar duplicados
                    getVertx().eventBus().publish(BusAddresses.CONNECT_PEER_REQUEST, newPeer);
                }
                return;
            }


//___________________________________________________    FIN DE CAMBIOS 7 Y 8  ----------------------- -------
            //Se recibe un PING, responder con PONG
            if ("PING".equals(type)) {
                System.out.println("🤝 PING recibido de " + sourcePeer + ", respondiendo PONG");
                sendPong(sourcePeer);
                return;
            }

            //Se recibe un PONG, informar a PeerManager
            if ("PONG".equals(type)) {
                System.out.println("🤝 PONG recibido de " + sourcePeer);
                getVertx().eventBus().publish(BusAddresses.RECEIVE_PONG, sourcePeer);
                return;
            }

            // 2. GOSSIP CHECK: Evitar bucles
            if (msgId != null) {
                if (seenMessagesCache.contains(msgId)) {
                    // Ya lo he visto, lo ignoro
                    return;
                }
                seenMessagesCache.add(msgId);
            }

            System.out.println("📩 P2P Recibido: " + type);

            // 3. ENRUTAR AL INTERIOR (EventBus)
            if ("BLOCK".equals(type)) {
                vertx.eventBus().publish(BusAddresses.INCOMING_BLOCK, msg.getJsonObject("data"));
            } else if ("TRANSACTION".equals(type)) {
                vertx.eventBus().publish(BusAddresses.INCOMING_TRANSACTION, msg.getJsonObject("data"));
            }

            // 4. REENVIAR A VECINOS (Flood)
            // Reenviamos a todos menos al que me lo envió (mejora de eficiencia)
            JsonObject msgReq = new JsonObject()
                    .put("exclude", sourcePeer)
                    .put("msg", msg);
            getVertx().eventBus().publish(BusAddresses.SEND_MSG, msgReq);

        } catch (Exception e) {
            System.err.println("⚠️ Payload corrupto: " + e.getMessage());
        }
    }

    // --- UTILS ---
    private void sendHandshake(String peer) {
        JsonObject handshake = new JsonObject()
                .put("type", "HANDSHAKE")
                .put("data", new JsonObject()
                        .put("listenPort", this.listenPort)
                        .put("version", PROTO_VERSION));

        JsonObject msgReq = new JsonObject()
                .put("destination", peer)
                .put("msg", handshake);
        getVertx().eventBus().publish(BusAddresses.SEND_MSG, msgReq);
    }

    private void sendPong(String peer) {
        JsonObject pong = new JsonObject().put("type", "PONG");

        JsonObject msgReq = new JsonObject()
                .put("destination", peer)
                .put("msg", pong);
        getVertx().eventBus().publish(BusAddresses.SEND_MSG, msgReq);
    }
}