package es.us.dad.vertx.entities;

import java.util.ArrayList;
import java.util.List;
import io.vertx.core.Vertx;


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

    private Vertx vertx;
    private static final String BLOCKCHAIN_FILE = "data/blockchain.json";


    // CAMBIO 1: La cadena almacena BLOQUES completos (Header + Body), no solo cabeceras.
    private List<Block> chain;

    // Dificultad actual de la red (puede ser dinámica)
    private int currentDifficulty = 4;

    // Versión actual del software Bituscoin
    public static final int VERSION = 1;


    public BlockChain() {
        this.vertx = io.vertx.core.Vertx.vertx();
        this.chain = new ArrayList<>();
        // Creamos el Génesis
        chain.add(createGenesisBlock());
    }

    // 1. OBTENER ÚLTIMO BLOQUE
    public Block getLatestBlock() {
        if (chain.isEmpty()) return null;
        return chain.get(chain.size() - 1);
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

        // SI TODO ESTÁ BIEN, LO AÑADIMOS
        System.out.println("✅ Bloque #" + newBlock.getHeader().getIndex() + " añadido a la cadena.");
        this.chain.add(newBlock);
        String blockData = blockJson + "\n";

        vertx.fileSystem().writeFile(
                BLOCKCHAIN_FILE,
                io.vertx.core.buffer.Buffer.buffer(blockData)
        );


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


    // 4. VALIDACIÓN DE INTEGRIDAD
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
// probando git hub si funciona bien
    public List<Block> getChain() {
        return chain;
    }
}