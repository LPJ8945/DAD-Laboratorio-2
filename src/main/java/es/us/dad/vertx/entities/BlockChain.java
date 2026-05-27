package es.us.dad.vertx.entities;

import io.vertx.core.Future;
import io.vertx.core.Promise;
import io.vertx.core.Vertx;
import io.vertx.core.buffer.Buffer;
import io.vertx.core.json.JsonObject;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

public class BlockChain {

    private List<Block> chain;

     // TODO 6: Sustituir las búsquedas secuenciales por índices. Mantener un HashMap en memoria para búsquedas O(1)

    private Map<String, Block> blockByHash;

    public static final int VERSION = 1;
    private int currentDifficulty = 4;

    // TODO 2: Integrar el FileSystem de Vert.x para guardar el estado.

    private Vertx vertx;
    private String storagePath;

    // Constructor privado.

    private BlockChain(Vertx vertx, String storagePath) {
        this.chain = new ArrayList<>();
        this.blockByHash = new HashMap<>(); // Inicialización del TODO 6
        this.vertx = vertx;
        this.storagePath = storagePath;
    }

     // TODO 4: loadChainFromDisk que se ejecuta en el constructor para reconstruir la List<Block> si el nodo se reinició.

    public BlockChain() {
        this.chain = new ArrayList<>();
        this.blockByHash = new HashMap<>();

        if (Vertx.currentContext() != null) {
            this.vertx = Vertx.currentContext().owner();
        } else {
            this.vertx = Vertx.vertx();
        }
        this.storagePath = "data/blockchain.json";

        // Ejecutamos la lectura del disco dentro del constructor
        this.vertx.fileSystem().exists(storagePath).onComplete(existsRes -> {
            if (existsRes.succeeded() && existsRes.result()) {
                this.vertx.fileSystem().readFile(storagePath).onComplete(readRes -> {
                    if (readRes.succeeded()) {
                        loadChainFromDisk(readRes.result());
                    }
                });
            } else {
                System.out.println("⚠️ Archivo no encontrado. Generando Bloque Génesis...");
                createGenesisBlock();
                persistBlockAsync(getLatestBlock());
            }
        });
    }


    public Block createNextBlock(Body body) {
        Block previousBlock = getLatestBlock();
        Header nextHeader = new Header();

        // Pequeño escudo protector: Si el minero es rapidísimo e intenta crear un bloque
        // milisegundos antes de que el disco duro termine de cargar la cadena.
        if (previousBlock == null) {
            throw new RuntimeException("⏳ La blockchain aún se está cargando del disco. Inténtalo de nuevo.");
        }

        nextHeader.setIndex(previousBlock.getHeader().getIndex() + 1);
        nextHeader.setPreviousHash(previousBlock.getHash());
        nextHeader.setTimestamp(System.currentTimeMillis());
        nextHeader.setVersion(VERSION);
        nextHeader.setDifficulty(this.currentDifficulty);
        nextHeader.setNonce(0); // El minero empezará a probar desde aquí
        nextHeader.setMerkleRoot(body.calculateMerkleRoot());

        return new Block(nextHeader, body);
    }

     // TODO 4: Método para cargar y reconstruir la cadena desde disco.
     // TODO 8: Implementar validación de integridad al leer del disco: si un bloque cargado desde archivo tiene el hash corrupto, detener el arranque del nodo.

    private Future<Void> loadChainFromDisk(Buffer buffer) {
        Promise<Void> promise = Promise.promise();
        try {
            String content = buffer.toString().trim();
            if (content.isEmpty()) {
                // Si el archivo está vacío (ej. alguien borró el contenido pero dejó el archivo)
                createGenesisBlock();
                persistBlockAsync(getLatestBlock());
                promise.complete();
                return promise.future();
            }

            // Separamos por líneas (cada línea es un bloque JSON)
            String[] lines = content.split("\n");
            for (String line : lines) {
                if (line.trim().isEmpty()) continue;

                // Reconstruimos el bloque desde JSON
                Block b = new Block(new JsonObject(line));

                // TODO 8: VALIDACIÓN DE INTEGRIDAD ESTRICTA

                // Comprobación A: ¿Han alterado la cabecera o el hash final del bloque?
                boolean isHashValid = b.getHash().equals(b.calculateHash());

                // Comprobación B: ¿Han alterado alguna transacción por dentro (ej. cambiar el amount)?
                boolean isMerkleValid = b.getHeader().getMerkleRoot().equals(b.getBody().calculateMerkleRoot());

                if (!isHashValid || !isMerkleValid) {
                    System.err.println("\n=======================================================");
                    System.err.println("🚨 ERROR CRÍTICO: Hash corrupto en disco detectado.");
                    System.err.println("   Bloque afectado: " + b.getHash());
                    System.err.println("   Motivo: " + (!isHashValid ? "Cabecera/Hash alterado." : "Transacciones alteradas (Fallo de Merkle)."));
                    System.err.println("Deteniendo el arranque del nodo por seguridad.");
                    System.err.println("=======================================================\n");

                    // ¡Esto fuerza el cierre inmediato del servidor y colapsa el nodo!
                    System.exit(1);
                }

                //Si está bien, cargamos en memoria
                this.chain.add(b);
                this.blockByHash.put(b.getHash(), b); // Parte del TODO 6
            }

            System.out.println("📂 Blockchain cargada desde disco con éxito. " + chain.size() + " bloques recuperados.");
            promise.complete();

        } catch (Exception e) {
            // Si el hacker rompió el formato JSON (ej. borró una llave)
            System.err.println("\n🚨 ERROR CRÍTICO: Archivo de blockchain malformado.");
            System.err.println("Detalle: " + e.getMessage());
            System.exit(1); // Colapso forzoso
            promise.fail(e);
        }
        return promise.future();
    }

    // TODO 1: Aislar esta clase. Ya no debe contener la lógica de validación de Proof of Work ni verificación de hashes al añadir un bloque.
    // TODO 3: Modificar addBlock() para que, tras añadir a memoria, serializar y hacer append seguro al archivo en disco.

    public Future<Void> addBlock(Block newBlock) {

        // 1. Añadir a memoria
        this.chain.add(newBlock);
        this.blockByHash.put(newBlock.getHash(), newBlock); // Actualizamos el índice O(1)

        // 2. TODO 3: Serializar y hacer append seguro asíncrono
        return persistBlockAsync(newBlock);
    }

    // Método auxiliar para el TODO 3

    private Future<Void> persistBlockAsync(Block block) {
        Promise<Void> promise = Promise.promise();

        // Convertimos el bloque a JSON
        String jsonLine = block.toJson().encode() + "\n";
        Buffer bufferLine = Buffer.buffer(jsonLine);

        // Leer el archivo actual (si existe)
        vertx.fileSystem().readFile(storagePath)
                .onSuccess(existing -> {
                    // Si existe, concatenamos
                    Buffer updated = existing.appendBuffer(bufferLine);
                    vertx.fileSystem().writeFile(storagePath, updated)
                            .onSuccess(v -> promise.complete())
                            .onFailure(promise::fail);
                })
                .onFailure(err -> {
                    // Si no existe, creamos nuevo
                    vertx.fileSystem().writeFile(storagePath, bufferLine)
                            .onSuccess(v -> promise.complete())
                            .onFailure(promise::fail);
                });

        return promise.future();
    }

    // TODO 5: Refactorizar createGenesisBlock
    private void createGenesisBlock() {
        long index = 0L;
        String previousHash = "0";
        long fixedTimestamp = 1700000000000L;
        long nonce = 0L;
        int difficulty = 1;

        CoinbaseTransaction coinbaseTransaction = new CoinbaseTransaction("admin", "");
        coinbaseTransaction.setSignature("GENESIS_FIXED_SIGNATURE");
        coinbaseTransaction.setTimestamp(fixedTimestamp);
        coinbaseTransaction.setTransactionId(coinbaseTransaction.calculateHash());

        List<Transaction> txs = new ArrayList<>();
        txs.add(coinbaseTransaction);
        Body body = new Body(txs);

        Header header = new Header(VERSION, index, previousHash, fixedTimestamp, nonce, difficulty);
        Block genesis = new Block(header, body);

        // Cargamos el génesis en la memoria
        this.chain.add(genesis);
        this.blockByHash.put(genesis.getHash(), genesis); // Actualizamos el índice O(1)

        System.out.println("⛏️ Genesis generado localmente con hash: " + genesis.getHash());
    }

    public Block getLatestBlock() {
        if (chain.isEmpty()) return null;
        return chain.get(chain.size() - 1);
    }

    // TODO 7: Crear el método getBlockByIndex para futura sincronización

    public Block getBlockByIndex(long index) {
        if (index >= 0 && index < chain.size()) {
            return chain.get((int) index);
        }
        return null;
    }

    // TODO 9: Crear método getBlocksFromIndex para devolver sublista a nodos atrasados

    public List<Block> getBlocksFromIndex(long startIndex) {
        if (startIndex >= 0 && startIndex < chain.size()) {
            return new ArrayList<>(chain.subList((int) startIndex, chain.size()));
        }
        return new ArrayList<>(); // Devuelve lista vacía si el índice no existe
    }

    public Block getBlockByHash(String hash) {
        return this.blockByHash.get(hash);
    }

    public List<Block> getChain() {
        return chain;
    }
}