package es.us.dad.vertx.network;

import io.vertx.core.AbstractVerticle;
import io.vertx.core.Promise;
import io.vertx.core.buffer.Buffer;
import io.vertx.core.json.JsonObject;
import io.vertx.core.net.*;
import io.vertx.core.parsetools.RecordParser;

import java.util.concurrent.ConcurrentHashMap;
/*

Anter, El timer estaba dentro de `handleSocketConnection`, que es el método que se ejecuta cada vez que un peer se conecta.
Con 10 peers tendrías 10 timers independientes, cada uno enviando pings por separado.
Además había un error usaba activeSockets.cotains(socket) para comprobar si el socket sigue vivo, pero 'contains' en un 'ConcurrentHashMap' que
comprueba claves no valores, así que no funcionaría .

- Ahora el timer esta en el start() que se ejeucuta una vez al arrancar el verticle
- cada 5 secs el timer recorre el activesockets y hace ping a todos a la vez
 */
public class PeerManager extends AbstractVerticle {
    // Lista de sockets activos (nuestros "vecinos")
    private final ConcurrentHashMap<String, PeerConnection> activePeers = new ConcurrentHashMap<>();


    private int listenPort;

    public void start(Promise<Void> startPromise) {
        // 1. Configuración: Leer puerto
        this.listenPort = config().getInteger("p2p.port", 6000);

        // 2. Levantar Servidor (Escucha conexiones entrantes)
        startServer();

        // Consumers event bus
        vertx.eventBus().consumer(BusAddresses.CONNECT_PEER_REQUEST, msg -> {
            connectToPeer((String) msg.body());
        });

        vertx.eventBus().consumer(BusAddresses.DISCONNECT_PEER_REQUEST, msg -> {
            activePeers.get(((String) msg.body())).getSocket().close();
        });

        vertx.eventBus().consumer(BusAddresses.RECEIVE_PONG, msg -> {
            activePeers.get(((String) msg.body())).setPingAnswered(true);
        });

        vertx.eventBus().consumer(BusAddresses.SEND_MSG, msg -> {
            sendMessage((JsonObject) msg.body());
        });
        // _________________________________________________________________________  CAMBIO TODO 7 & 8
        // consumer en para proveer la lista de nodos activos bajo demanda.
        vertx.eventBus().consumer(BusAddresses.PEER_LIST_REQUEST, msg -> {
            io.vertx.core.json.JsonArray peerArray = new io.vertx.core.json.JsonArray();
            activePeers.keySet().forEach(peerArray::add);
            msg.reply(peerArray);
        });

//-----------       CAMBIOS ---------------------------------------------------------------------------- TODO   7  && 8
             vertx.setPeriodic(30000, id -> {
            JsonObject ping = new JsonObject().put("type", "PING");
            Buffer frame = frameMsg(ping);

            for (PeerConnection peer : activePeers.values()) {
                NetSocket socket = peer.getSocket();
                if (peer.getPingAnswered()) {
                    //Si el peer respondió a nuestro anterior PING, enviamos otro
                    if (!socket.writeQueueFull()) {
                        socket.write(frame).onFailure(err ->
                                System.err.println("🔥 Error enviando ping a "
                                        + socket.remoteAddress() + ": " + err.getMessage())
                        );
                    }
                    peer.setPingAnswered(false);
                } else {
                    //Si el peer no respondió a nuestro anterior PING, lo expulsamos
                    System.err.println("🔥 No se recibió PONG de " + socket.remoteAddress());
                    socket.close();
                }
            }
            System.out.println("📡 PING enviado a " + activePeers.size() + " peers");
        });

        startPromise.complete();
    }

    // --- LÓGICA DE SERVIDOR ---
    private void startServer() {
        NetServerOptions options = new NetServerOptions()
                .setTcpKeepAlive(true);
        NetServer server = vertx.createNetServer(options);

        server.connectHandler(socket -> {
            System.out.println("👋 Nueva conexión entrante desde: " + socket.remoteAddress());
            handleSocketConnection(socket);
        });

        server.listen(listenPort).onComplete(res -> {
            if (res.succeeded()) {
                System.out.println("✅ Servidor P2P escuchando en puerto " + listenPort);
            } else {
                System.err.println("❌ Error al iniciar servidor P2P: " + res.cause().getMessage());
            }
        });
    }

    // --- LÓGICA DE CLIENTE (BOOTSTRAPPING) ---
    private void connectToPeer(String address) {
        String[] parts = address.split(":");
        String host = parts[0];
        int port = Integer.parseInt(parts[1]);

        NetClientOptions options = new NetClientOptions().setTcpKeepAlive(true);
        NetClient client = vertx.createNetClient(options);


        System.out.println("🔌 Intentando conectar a semilla: " + address);

        client.connect(port, host).onComplete(res -> {
            if (res.succeeded()) {
                System.out.println("✅ Conectado exitosamente a " + address);
                NetSocket socket = res.result();
                handleSocketConnection(socket);
            } else {
                System.err.println("❌ No se pudo conectar a " + address);
            }
        });
    }

    // --- GESTIÓN DE SOCKETS Y FRAMING ---
    private void handleSocketConnection(NetSocket socket) {
        // Añadir a lista de activos
        activePeers.put(socket.remoteAddress().toString(), new PeerConnection(socket));

        // Gestionar desconexión
        socket.closeHandler(v -> {
            activePeers.remove(socket.remoteAddress().toString());
            vertx.eventBus().publish(BusAddresses.DISCONNECT_PEER, socket.remoteAddress().toString());
            System.out.println("❌ Conexión cerrada con " + socket.remoteAddress());
            // Reconexión solo si somos el cliente (tenemos semilla configurada)
            String seed = config().getString("p2p.seed.ip", "");
            if (!seed.isEmpty()) {
                System.out.println("🔄 Reconectando en 3 segundos...");
                vertx.setTimer(3000, id -> connectToPeer(seed));
            }
        });

        socket.exceptionHandler(t -> {
            System.err.println("🔥 ERROR EN SOCKET " + socket.remoteAddress() + ": " + t.getMessage());
            t.printStackTrace();
        });

        // --- MÁQUINA DE ESTADOS PARA FRAMING (Length-Prefix) ---
        // Estado inicial: Esperar 4 bytes (Entero = Longitud)
        RecordParser parser = RecordParser.newFixed(4);

        // Usamos un array de 1 posición como "wrapper" mutable para la lambda
        // true = Estamos esperando CABECERA (longitud)
        // false = Estamos esperando CUERPO (json)
        boolean[] readingHeader = {true};

        parser.handler(buffer -> {
            if (readingHeader[0]) {
                // FASE A: LEER LONGITUD
                try {
                    int length = buffer.getInt(0);
                    // Cambiamos el modo del parser para leer 'length' bytes
                    parser.fixedSizeMode(length);
                    readingHeader[0] = false;
                } catch (Exception e) {
                    System.err.println("⚠️ Error leyendo cabecera: " + e.getMessage());
                    socket.close();
                }
            } else {
                // FASE B: LEER CUERPO (PAYLOAD)
                JsonObject msg = new JsonObject(buffer.toString());
                JsonObject msgInc = new JsonObject()
                        .put("source", socket.remoteAddress().toString())
                        .put("msg", msg);
                vertx.eventBus().publish(BusAddresses.RECEIVE_MSG, msgInc);

                // Resetear para el siguiente mensaje
                parser.fixedSizeMode(4);
                readingHeader[0] = true;
            }
        });



        socket.handler(parser);

        vertx.eventBus().publish(BusAddresses.CONNECT_PEER, socket.remoteAddress().toString());
    }


    // --- DIFUSIÓN (WRITE WITH FRAMING) ---

    private void sendMessage(JsonObject msgReq) {
        String destinationPeer = msgReq.getString("destination");
        String excludePeer = msgReq.getString("exclude");
        JsonObject msg = msgReq.getJsonObject("msg");

        if (destinationPeer != null) {
            unicastMessage(msg, activePeers.get(destinationPeer).getSocket());
        } else if (excludePeer != null) {
            broadcastMessageExcept(msg, activePeers.get(excludePeer).getSocket());
        } else {
            broadcastMessage(msg);
        }
    }

    /**
     * Envía mensaje a TODOS los sockets (Broadcast puro).
     */
    private void broadcastMessage(JsonObject msg) {
        broadcastMessageExcept(msg, null);
    }

    /**
     * Envía mensaje a todos MENOS a uno (para evitar rebote inmediato).
     */
    private void broadcastMessageExcept(JsonObject msg, NetSocket excludeSocket) {
        Buffer frame = frameMsg(msg);

        for (PeerConnection peer : activePeers.values()) {
            NetSocket socket = peer.getSocket();
            if (socket.equals(excludeSocket)) continue;

            if (!socket.writeQueueFull()) {
                socket.write(frame).onFailure(err -> {
                    System.err.println("🔥 Write falló para " + socket.remoteAddress() + ": " + err.getMessage());
                    err.printStackTrace();
                });
            }
        }
    }

    private void unicastMessage(JsonObject msg, NetSocket socket) {
        Buffer frame = frameMsg(msg);

        if (!socket.writeQueueFull()) {
            socket.write(frame).onFailure(err -> {
                System.err.println("🔥 Write falló para " + socket.remoteAddress() + ": " + err.getMessage());
                err.printStackTrace();
            });
        }
    }

    private Buffer frameMsg(JsonObject msg) {
        // PREPARAR BUFFER BINARIO
        Buffer payload = Buffer.buffer(msg.encode());
        Buffer frame = Buffer.buffer();
        frame.appendInt(payload.length()); // Cabecera
        frame.appendBuffer(payload);       // Cuerpo
        return frame;
    }
}
