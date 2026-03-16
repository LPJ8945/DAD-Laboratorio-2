package es.us.dad.vertx.entities;

import java.util.ArrayList;
import java.util.List;
import io.vertx.core.Vertx;
import io.vertx.core.buffer.Buffer;
import java.util.HashMap;
import java.util.Map;


public class BlockChain {

    //OBJETIVO 1 REALIZADO:
    /*quitamos la validación proof of work y la verificación de hashes al añadir
     * un bloque. Esto lo hemos hecho en el addBlock y en el createGenesisBlock*/

    //OBJETIVO 2 REALIZADO:
    /*2. Integrar el FileSystem de Vert.x para guardar el estado. Definir una ruta
    estática (ej. data/blockchain.json). Es imperativo utilizar la API asíncrona
    proporcionada por el framework (vertx.fileSystem().writeFile(...)) en lugar
    de las clases síncronas tradicionales de Java (java.io.File). Esto
    garantiza que las operaciones de entrada/salida (I/O) al disco duro no
    bloqueen el EventLoop del nodo.*/

    /*OBJETIVO 3: REALIZADO
     Modificar addBlock() para que, tras añadir a la memoria, serialice el
     bloque y haga un append seguro al archivo en disco.*/
    
    /* Objetivos realizados hasta 8, mirar el error de appendFile*/

    private Vertx vertx;
    private static final String BLOCKCHAIN_FILE = "data/blockchain.json";


    // CAMBIO 1: La cadena almacena BLOQUES completos (Header + Body), no solo cabeceras.
    private List<Block> chain;
    private Map<String, Block> blockIndex;

    // Dificultad actual de la red (puede ser dinámica)
    private int currentDifficulty = 4;

    // Versión actual del software Bituscoin
    public static final int VERSION = 1;


    /*
    public BlockChain() {
        this.vertx = io.vertx.core.Vertx.vertx();
        this.chain = new ArrayList<>();
        // Creamos el Génesis
        chain.add(createGenesisBlock());
    }
    */
    public BlockChain() {

        // En lugar de requerirlo por parámetro, le preguntamos a Vert.x:
        // "¿En qué entorno me estoy ejecutando ahora mismo?"
        if (io.vertx.core.Vertx.currentContext() != null) {
            this.vertx = io.vertx.core.Vertx.currentContext().owner();
        } else {
            // Fallback: Por si acaso ejecutas esto en un Test de JUnit suelto
            this.vertx = io.vertx.core.Vertx.vertx();
        }
        this.chain = new ArrayList<>();
        this.blockIndex = new HashMap<>();

        // Creamos el Génesis, que lo comentamos por ahora porque el genesis solo debe ir en la posicion 0
       // chain.add(createGenesisBlock());

        // Llamamos al nuevo metodo para cargar el estado del disco
        loadChainFromDisk();

        // PUNTO 5: Si tras leer el disco la cadena sigue vacía, creamos el Génesis.
        if (this.chain.isEmpty()) {
            System.out.println("🌱 Red nueva detectada. Creando el Bloque Génesis inicial...");

            // Usamos tu metodo addBlock() en lugar de chain.add() directamente.
            // ¿Por qué? Porque addBlock() ya se encarga de guardarlo en el disco duro automáticamente.
            // Al ser el primer bloque (getLatestBlock() devuelve null), saltará tus validaciones
            // y se guardará perfectamente.
            addBlock(createGenesisBlock());
        }
    }

    // Punto 4: Crear un metodo loadChainFromDisk() que se ejecute en el constructor para reconstruir la List<Block> si el nodo se reinició.
    private void loadChainFromDisk() {
        // Primero comprobamos si el archivo existe
        if (vertx.fileSystem().existsBlocking(BLOCKCHAIN_FILE)) {
            try {
                // Usamos readFileBlocking porque en el constructor NECESITAMOS que
                // el estado esté cargado antes de que el nodo empiece a funcionar.
                io.vertx.core.buffer.Buffer buffer = vertx.fileSystem().readFileBlocking(BLOCKCHAIN_FILE);
                String fileContent = buffer.toString("UTF-8");

                // Separamos el contenido por saltos de línea
                String[] lines = fileContent.split("\n");

                for (String line : lines) {
                    if (!line.trim().isEmpty()) { // Ignoramos líneas en blanco
                        io.vertx.core.json.JsonObject blockJson = new io.vertx.core.json.JsonObject(line);
                        Block block = new Block(blockJson);

                        // PUNTO 8: VALIDACIÓN DE INTEGRIDAD
                        // Comprobamos si el hash guardado coincide con las matemáticas reales del contenido
                        if (!block.getHash().equals(block.calculateHash())) {
                            System.err.println("🚨 FATAL ERROR: Archivo blockchain.json corrupto o manipulado.");
                            System.err.println("El bloque #" + block.getHeader().getIndex() + " no supera la validación criptográfica.");
                            // Detenemos la ejecución del programa inmediatamente
                            System.exit(1);
                        }
                        this.chain.add(block);
                        this.blockIndex.put(block.getHash(), block);
                    }
                }
                System.out.println("📂 Blockchain recuperada del disco. Total de bloques: " + this.chain.size());

            } catch (Exception e) {
                System.err.println("❌ Error crítico al leer el archivo de la blockchain: " + e.getMessage());
                System.exit(1); // También apagamos si el JSON está mal f
            }
        } else {
            System.out.println("📁 Archivo de blockchain no encontrado. Iniciando una nueva cadena...");
        }
    }

    // 1. OBTENER ÚLTIMO BLOQUE
    public Block getLatestBlock() {
        if (chain.isEmpty()) return null;
        return chain.get(chain.size() - 1);
    }

    //PUNTO 6: Buscar por hash en O(1)
    public Block getBlockByHash(String hash) {
        return this.blockIndex.get(hash);
    }

    // PUNTO 7. OBTENER BLOQUE POR ÍNDICE NUMÉRICO
    public Block getBlockByIndex(long index) {
        // 1. Comprobamos que el índice solicitado es válido y existe en nuestra lista
        if (index < 0 || index >= this.chain.size()) {
            return null; // Si nos piden un bloque del futuro o negativo, devolvemos null
        }

        // 2. Hacemos un "cast" de long a int, porque ArrayList solo acepta int
        return this.chain.get((int) index);
    }

    // 2. AÑADIR NUEVO BLOQUE
    public void addBlock(Block newBlock) {
        String blockJson = newBlock.toJson().encode();
        Block previousBlock = getLatestBlock();

        // CASO ESPECIAL: Si es el primer bloque tras el Génesis
        if (previousBlock != null) {

            // 1. VALIDAR ENLACE (Continuidad)
            // El bloque nuevo YA debe traer puesto el hash del anterior.
            if (newBlock.getHeader().getIndex() > 0 && !newBlock.getHeader().getPreviousHash().equals(previousBlock.getHash())) {
                throw new RuntimeException("❌ Rechazado: El bloque no apunta al último bloque de la cadena");
            }

            // 2. VALIDAR ÍNDICE (Orden)
            if (newBlock.getHeader().getIndex() != previousBlock.getHeader().getIndex() + 1) {
                throw new RuntimeException("❌ Rechazado: El índice del bloque es incorrecto");
            }
        }

        /*
        // SI TODO ESTA BIEN, LO AÑADIMOS
        System.out.println("✅ Bloque #" + newBlock.getHeader().getIndex() + " añadido a la cadena.");
        this.chain.add(newBlock);
        // String blockData = blockJson + "\n";
        String blockData = newBlock.toJson().encode() + "\n";


        vertx.fileSystem().writeFile(
                BLOCKCHAIN_FILE,
                io.vertx.core.buffer.Buffer.buffer(blockData)
        );
        */

        // esta parte de abajo es correjida por Alvaro, comentar con compañera
        // 1. AÑADIMOS A MEMORIA (Tu código)
        this.chain.add(newBlock);
        this.blockIndex.put(newBlock.getHash(), newBlock);
        System.out.println("✅ Bloque #" + newBlock.getHeader().getIndex() + " añadido a la memoria.");

        // 2. AÑADIMOS A DISCO (Cambiado a appendFile)
        // Convertimos el bloque a String y le añadimos el salto de línea para formato JSONL
        String blockData = newBlock.toJson().encode() + "\n";

        // Comprobamos si la carpeta existe, y si no, la creamos
        if (!vertx.fileSystem().existsBlocking("data")) {
            vertx.fileSystem().mkdirsBlocking("data");
        }

        // Usamos appendFile en lugar de writeFile para no borrar la historia anterior
        // DEBERIA SER appendFile

        // Usamos appendFile con la sintaxis de Callback como tercer parámetro (Compatible con Vert.x 3 y 4)
        vertx.fileSystem().appendFile(BLOCKCHAIN_FILE, Buffer.buffer(blockData), res -> {
            if (res.succeeded()) {
                System.out.println("💾 Bloque #" + newBlock.getHeader().getIndex() + " guardado en disco correctamente.");
            } else {
                System.err.println("❌ Error crítico al escribir en disco: " + res.cause().getMessage());
            }
        });
    }

    public Block createNextBlock(Body body) {
        Block previousBlock = getLatestBlock();

        // 1. Preparamos la cabecera con los datos que YA sabemos
        Header nextHeader = new Header();
        nextHeader.setIndex(previousBlock.getHeader().getIndex() + 1);
        nextHeader.setPreviousHash(previousBlock.getHash());
        nextHeader.setTimestamp(System.currentTimeMillis());
        nextHeader.setVersion(VERSION);
        nextHeader.setDifficulty(this.currentDifficulty);
        nextHeader.setNonce(0); // El minero empezará a probar desde aquí

        // 2. Calculamos el Merkle Root de las transacciones
        nextHeader.setMerkleRoot(body.calculateMerkleRoot());

        // 3. Devolvemos el bloque "a medio hacer" para que el Minero lo complete
        return new Block(nextHeader, body);
    }

    // 3. GENERAR GÉNESIS (Adaptado a las nuevas clases)
    public Block createGenesisBlock() {
        // ❌ MAL: Esto crea un hash distinto cada vez que arrancas el programa
        // long timestamp = System.currentTimeMillis();
        // String data = "Genesis " + UUID.randomUUID();

        // ✅ BIEN: Valores FIJOS (Hardcoded)
        // Usamos una fecha congelada en el tiempo
        long index = 0L;
        String previousHash = "0"; // El origen de los tiempos no tiene padre
        long fixedTimestamp = 1700000000000L; // Una fecha congelada (ej: 14/11/2023)
        long nonce = 0L;
        int difficulty = 1; // Dificultad mínima para el génesis

        CoinbaseTransaction coinbaseTransaction = new CoinbaseTransaction("admin", "");
        coinbaseTransaction.setSignature("GENESIS_FIXED_SIGNATURE");
        coinbaseTransaction.setTimestamp(fixedTimestamp);
        coinbaseTransaction.setTransactionId(coinbaseTransaction.calculateHash());

        System.out.println("⛏️ Coinbase values: " + coinbaseTransaction.toString());

        // 2. CREAR EL CUERPO (Body)
        List<Transaction> txs = new ArrayList<>();
        txs.add(coinbaseTransaction);
        Body body = new Body(txs);


        // IMPORTANTE: El nonce y dificultad deben ser fijos también si validas el hash del génesis
        // (Aunque normalmente el génesis se acepta "porque sí" sin validar PoW)
        Header header = new Header(VERSION, index, previousHash, fixedTimestamp, nonce, difficulty);

        // 3. BLOQUE: Construirlo con las partes fijas
        Block genesis = new Block(header, body);

        System.out.println("⛏️ Genesis generado con hash: " + genesis.getHash() + " y merkle root: " + genesis.getHeader().getMerkleRoot());
        System.out.println("⛏️ Coinbase TX ID: " + coinbaseTransaction.getTransactionId());
        return genesis;
    }


    // VALIDACIÓN DE INTEGRIDAD
    public boolean isChainValid() {
        for (int i = 1; i < chain.size(); i++) {
            Block current = chain.get(i);
            Block previous = chain.get(i - 1);



            // 2. CONTINUIDAD DE LA CADENA (¿Apunta al anterior?)
            if (!current.getHeader().getPreviousHash().equals(previous.getHash())) {
                System.out.println("❌ El bloque " + i + " no apunta al bloque anterior.");
                return false;
            }


        }
        return true;
    }

    public List<Block> getChain() {
        return chain;
    }
}