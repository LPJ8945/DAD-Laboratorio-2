package es.us.dad.vertx.network;

import io.vertx.core.AbstractVerticle;
import io.vertx.core.buffer.Buffer;
import io.vertx.core.json.JsonObject;
import io.vertx.core.net.*;
import io.vertx.core.parsetools.RecordParser;
import java.util.*;
import io.vertx.core.Promise;

public class P2PConnectionManager extends AbstractVerticle {

    private int listenPort;
    // Lista de sockets activos (nuestros "vecinos")
    private final List<NetSocket> activeSockets = new ArrayList<>();
    // Check 4: Límite máximo de mensaje: 5 MB (5 * 1024 * 1024 bytes)
    private static final int MAX_PAYLOAD_SIZE = 5242880;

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

        // 2. Levantar Servidor (Escucha conexiones entrantes)
        // CHECK 1: nuevo méthod pasándole el puerto
        initServer(this.listenPort);

        // 3. Conectar a Semilla (Si existe en config)
        if (!seed.isEmpty()) {
            // Check 2: Dividimos el string antes de llamar al méthod
            String[] parts = seed.split(":");
            String host = parts[0];
            int port = Integer.parseInt(parts[1]);

            connectToPeer(host, port);
        }

        // 4. CONSUMIDORES DEL EVENTBUS (Comunicación Interna -> Externa)

        // A. Peticiones genéricas de difusión (ej: Wallet manda TX ya formateada)
        vertx.eventBus().consumer(BusAddresses.BROADCAST_REQUEST, msg -> {
            broadcastMessage((JsonObject) msg.body());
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
                    // Check 3: estandarizando JSON. Cambiamos "data" por "payload"
                    .put("payload", blockJson);

            System.out.println("📢 Minero local encontró bloque " + p2pMsg.getString("hash").substring(0, 6) + "... Difundiendo.");

            // Lo marcamos como visto para no re-procesarlo si nos vuelve
            seenMessagesCache.add(p2pMsg.getString("hash"));

            broadcastMessage(p2pMsg);
        });

        System.out.println("📡 P2P Manager iniciado en puerto " + listenPort);
        startPromise.complete();
    }

    // Check 8: Implementación del método stop
    @Override
    public void stop(Promise<Void> stopPromise) {
        System.out.println("🛑 Iniciando apagado seguro del servidor P2P...");

        // Iteramos sobre todos los sockets que tenemos guardados y los cerramos
        for (NetSocket socket : activeSockets) {
            try {
                System.out.println("Cerrando conexión con: " + socket.remoteAddress());
                socket.close();
            } catch (Exception e) {
                System.err.println("⚠️ Error al cerrar socket durante el apagado: " + e.getMessage());
            }
        }

        // Vaciamos la lista por limpieza
        activeSockets.clear();

        System.out.println("✅ Todos los sockets cerrados. Nodo desconectado.");
        stopPromise.complete(); // Le avisamos a Vert.x de que ya hemos terminado de recoger todo
    }

    // --- LÓGICA DE SERVIDOR ---
    // CHECK 1: renombramos y ahora acepta el puerto como parámetro
    private void initServer(int port) {
        NetServerOptions options = new NetServerOptions()
                .setTcpKeepAlive(true);
        NetServer server = vertx.createNetServer(options);

        server.connectHandler(socket -> {
            System.out.println("👋 Nueva conexión entrante desde: " + socket.remoteAddress());
            handleSocketConnection(socket);
        });

        server.listen(port).onComplete(res -> {
            if (res.succeeded()) {
                System.out.println("✅ Servidor P2P escuchando en puerto " + listenPort);
            } else {
                System.err.println("❌ Error al iniciar servidor P2P: " + res.cause().getMessage());
            }
        });
    }

    // --- LÓGICA DE CLIENTE (BOOTSTRAPPING) ---
    // CHECK 2: recibe host y port por separado
    private void connectToPeer(String host, int port) {
        NetClientOptions options = new NetClientOptions()
                .setTcpKeepAlive(true)
                .setConnectTimeout(5000); // Check 7: añadimos timeout al NetClient. 5 segundos es suficiente?
        NetClient client = vertx.createNetClient(options);

        System.out.println("🔌 Intentando conectar a peer: " + host + ":" + port);

        client.connect(port, host).onComplete(res -> {
            if (res.succeeded()) {
                System.out.println("✅ Conectado exitosamente a " + host + ":" + port);
                NetSocket socket = res.result();
                handleSocketConnection(socket);

                // Enviar Handshake inicial al conectar
                sendHandshake(socket);
            } else {
                System.err.println("❌ No se pudo conectar a " + host + ":" + port);
            }
        });
    }
    // --- GESTIÓN DE SOCKETS Y FRAMING ---
    private void handleSocketConnection(NetSocket socket) {
        // Añadir a lista de activos
        activeSockets.add(socket);

        // Gestionar desconexión
        socket.closeHandler(v -> {
            activeSockets.remove(socket);
            System.out.println("❌ Conexión cerrada con " + socket.remoteAddress());

            // Reconexión solo si somos el cliente (tenemos semilla configurada)
            String seed = config().getString("p2p.seed.ip", "");
            if (!seed.isEmpty()) {
                // Check 2: Separamos host y port para la reconexión dinámica
                String[] parts = seed.split(":");
                String host = parts[0];
                int port = Integer.parseInt(parts[1]);

                System.out.println("🔄 Reconectando en 3 segundos...");
                vertx.setTimer(3000, id -> connectToPeer(host, port));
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
                    // Check 4: Validamos que el tamaño sea lógico y seguro
                    if (length <= 0 || length > MAX_PAYLOAD_SIZE) {
                        throw new RuntimeException("Tamaño de mensaje inválido o excesivo: " + length + " bytes. Posible ataque OOM.");
                    }

                    // Cambiamos el modo del parser para leer 'length' bytes
                    parser.fixedSizeMode(length);
                    readingHeader[0] = false;
                } catch (Exception e) {
                    System.err.println("⚠️ Error leyendo cabecera: " + e.getMessage());
                    socket.close(); // Cerramos la conexión para protegernos
                }
            } else {
                // FASE B: LEER CUERPO (PAYLOAD)
                handleMessagePayload(buffer, socket);

                // Resetear para el siguiente mensaje
                parser.fixedSizeMode(4);
                readingHeader[0] = true;
            }
        });

        long timerId = vertx.setPeriodic(5000, id -> {
            if (!activeSockets.contains(socket)) {
                vertx.cancelTimer(id);
                return;
            }
            JsonObject ping = new JsonObject().put("type", "PING");

            // CAMBIO AQUÍ: Usamos sendBytes
            sendBytes(socket, ping);
        });

        socket.handler(parser);
    }

    // --- PROCESADO DE MENSAJES (GOSSIP LOGIC) ---
    private void handleMessagePayload(Buffer buffer, NetSocket originSocket) {
        try {
            JsonObject msg = new JsonObject(buffer.toString());
            String type = msg.getString("type");
            String msgId = msg.getString("hash");

            // 1. HANDSHAKE (Caso especial, no se difunde)
            if ("HANDSHAKE".equals(type)) {
                // Check 3: "data" -> "payload"
                int remotePort = msg.getJsonObject("payload").getInteger("listenPort");
                System.out.println("🤝 Handshake recibido de " + originSocket.remoteAddress().host() + ":" + remotePort);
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
            // Check 9: Ya no miramos si es bloque o transacción
            // Soltamos el JSON entero en la dirección raw y que otro módulo se encargue.
            vertx.eventBus().publish(BusAddresses.RAW_INCOMING, msg);

            // 4. REENVIAR A VECINOS (Flood)
            // Reenviamos a todos menos al que me lo envió (mejora de eficiencia)
            broadcastMessageExcept(msg, originSocket);

        } catch (Exception e) {
            // Check 5: Try-catch estricto que castiga cerrando el socket
            System.err.println("🛑 JSON malformado o payload corrupto recibido: " + e.getMessage());
            System.err.println("Expulsando inmediatamente al nodo: " + originSocket.remoteAddress());

            // Cerramos la conexión para protegernos
            originSocket.close();        }
    }

    // --- DIFUSIÓN (WRITE WITH FRAMING) ---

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
        // Aseguramos que el mensaje tiene hash para la caché
        String msgId = msg.getString("hash");
        if (msgId != null && !seenMessagesCache.contains(msgId)) {
            seenMessagesCache.add(msgId);
        }

        // Iteramos y usamos nuestro nuevo método centralizado
        for (NetSocket socket : activeSockets) {
            if (socket.equals(excludeSocket)) continue;

            // Check 6: Usamos sendBytes en lugar de repetir la lógica del Buffer
            sendBytes(socket, msg);
        }
    }
    // --- UTILS ---
    private void sendHandshake(NetSocket socket) {
        JsonObject handshake = new JsonObject()
                .put("type", "HANDSHAKE")
                .put("payload", new JsonObject()
                        .put("listenPort", this.listenPort)
                        .put("version", 1));

        // Check 6: Código mucho más limpio
        sendBytes(socket, handshake);
    }
    /**
     * Check 6: Centraliza la creación del Framing (Longitud + Payload) y el envío seguro.
     * Con este nuevo método refactorizamos 3 métodos: broadcastMessageExcept, sendHandshake y handleSocketConnection
     */
    private void sendBytes(NetSocket socket, JsonObject data) {
        // Prevenimos saturación de red
        if (socket.writeQueueFull()) {
            System.err.println("⚠️ Buffer lleno para " + socket.remoteAddress() + ", descartando mensaje.");
            return;
        }

        Buffer payload = Buffer.buffer(data.encode());
        Buffer frame = Buffer.buffer().appendInt(payload.length()).appendBuffer(payload);

        socket.write(frame).onFailure(err -> {
            System.err.println("🔥 Error enviando bytes a " + socket.remoteAddress() + ": " + err.getMessage());
        });
    }
}