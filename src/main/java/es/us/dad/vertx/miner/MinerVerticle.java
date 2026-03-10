package es.us.dad.vertx.miner;

import es.us.dad.vertx.entities.Block;
import io.vertx.core.AbstractVerticle;

import es.us.dad.vertx.entities.Body;
import es.us.dad.vertx.entities.Header;
import es.us.dad.vertx.entities.Transaction;
import es.us.dad.vertx.entities.CoinbaseTransaction;

import io.vertx.core.json.JsonObject;
import io.vertx.core.json.JsonArray;

import java.util.ArrayList;
import java.util.List;

public class MinerVerticle extends AbstractVerticle {

    private PoWMiner obrero;
    // 🧠 La "memoria" del Jefe para guardar las transacciones actuales
    private List<Transaction> currentMiningTransactions = new ArrayList<>();

    @Override
    public void start() {
        this.obrero = new PoWMiner();
        System.out.println("👔 [JEFE] MinerVerticle iniciado. Obrero contratado.");

        // =========================================================================
        // PASO 4: Suscripción a la red para cancelar trabajo inútil.
        // =========================================================================
        vertx.eventBus().consumer("INCOMING_BLOCK", msg -> {
            System.out.println("🚨 [JEFE] ¡Alerta de red! Nuevo bloque validado recibido de internet.");

            if (obrero != null) {
                obrero.stopMining();
                System.out.println("👔 [JEFE] Botón rojo pulsado. Trabajo cancelado.");
                // 🛠️ ARREGLADO: Le pasamos la memoria del Jefe al método
                reintegrateTransactionsToMempool(this.currentMiningTransactions);
            }
        });

        // =========================================================================
        // Recibir orden de minar desde la Mempool (Módulo 6)
        // =========================================================================
        vertx.eventBus().consumer("START_MINING", msg -> {
            JsonObject payload = (JsonObject) msg.body();
            List<Transaction> txsToMine = new ArrayList<>();

            // Convertimos el JsonArray que nos manda el Mod 6 a Lista de Transacciones
            JsonArray txArray = payload.getJsonArray("transactions");
            if (txArray != null) {
                for (int i = 0; i < txArray.size(); i++) {
                    txsToMine.add(new Transaction(txArray.getJsonObject(i)));
                }
            }

            System.out.println("📥 [JEFE] Orden de minado recibida con " + txsToMine.size() + " transacciones.");

            // 🧠 Guardamos las transacciones en la memoria antes de arrancar
            this.currentMiningTransactions = new ArrayList<>(txsToMine);

            requestDataAndMine(txsToMine);
        });
    }

    // =========================================================================
    // PASO 9: Aislar la invocación a executeBlocking para no congelar Vert.x
    // =========================================================================
    private void startMiningProcess(Block candidateBlock, int currentDifficulty) {
        System.out.println("👔 [JEFE] Ordenando al obrero que empiece a minar...");

        vertx.executeBlocking(() -> {
            Block minedBlock = obrero.mineBlock(candidateBlock, currentDifficulty);
            if (minedBlock != null) {
                return minedBlock;
            } else {
                throw new RuntimeException("Minado cancelado por la red");
            }
        }).onSuccess(finishedBlock -> {
            System.out.println("👔 [JEFE] ¡Bloque minado con éxito! Hash: " + finishedBlock.getHash());
            System.out.println("📢 [JEFE] Enviando bloque al Validador (Módulo 4) para su revisión...");

            // 🧠 AÑADIDO: Vaciamos la memoria porque ya hemos terminado este trabajo
            this.currentMiningTransactions.clear();

            // Avisamos al Módulo 4 de que hemos triunfado
            vertx.eventBus().publish("MINED_BLOCK", finishedBlock.toJson());

        }).onFailure(err -> {
            System.out.println("⚠️ [JEFE] Fin del trabajo: " + err.getMessage());
            // 🛠️ ARREGLADO: Le pasamos la memoria del Jefe en caso de error
            reintegrateTransactionsToMempool(this.currentMiningTransactions);
        });
    }

    // =========================================================================
    // PASO 5: Bloque candidato garantizando que la Coinbase es la TX 0
    // =========================================================================
    private void requestDataAndMine(List<Transaction> mempoolTxs) {
        System.out.println("👔 [JEFE] Solicitando datos al Módulo 3 (Base de Datos)...");
        vertx.eventBus().request("GET_LATEST_BLOCK_INFO", "")
                .onSuccess(reply -> {
                    JsonObject info = (JsonObject) reply.body();
                    String previousHash = info.getString("hash");
                    int difficulty = info.getInteger("difficulty", 4);
                    long newIndex = info.getLong("index", 0L) + 1;

                    System.out.println("👔 [JEFE] Datos recibidos. Último hash: " + previousHash);

                    Block candidate = prepareCandidateBlock(mempoolTxs, previousHash, difficulty, newIndex);
                    startMiningProcess(candidate, difficulty);
                })
                .onFailure(err -> {
                    System.out.println("⚠️ [JEFE] Error al contactar con la BD: " + err.getMessage());
                });
    }

    private Block prepareCandidateBlock(List<Transaction> mempoolTxs, String previousHash, int difficulty, long newBlockIndex) {
        System.out.println("👔 [JEFE] Preparando nuevo bloque candidato...");

        CoinbaseTransaction coinbaseTx = new CoinbaseTransaction("Wallet-Manuel-Pablo", "Recompensa bloque " + newBlockIndex);

        List<Transaction> transactionsForBlock = new ArrayList<>();
        transactionsForBlock.add(coinbaseTx); // Siempre índice 0

        if (mempoolTxs != null) {
            transactionsForBlock.addAll(mempoolTxs);
        }

        Body body = new Body(transactionsForBlock);
        Header header = new Header(1, newBlockIndex, previousHash, System.currentTimeMillis(), 0, difficulty);

        return new Block(header, body);
    }

    // =========================================================================
    // PASO 10: Exigir al Módulo 6 que reintegre las transacciones a la cola
    // =========================================================================
    private void reintegrateTransactionsToMempool(List<Transaction> transaccionesCanceladas) {
        // 1. Omitimos la transacción 0 (la Coinbase) porque esa es nuestra recompensa inventada
        // y no estaba en la Mempool original de Josemi.
        List<Transaction> txsParaDevolver = new ArrayList<>(transaccionesCanceladas);
        if (!txsParaDevolver.isEmpty() && txsParaDevolver.get(0).isCoinbase()) {
            txsParaDevolver.remove(0);
        }

        // 2. Metemos las transacciones en un array de JSON
        JsonArray arrayTxs = new JsonArray();
        for (Transaction tx : txsParaDevolver) {
            arrayTxs.add(JsonObject.mapFrom(tx)); // Convierte el objeto a JSON mágicamente
        }

        // 3. Preparamos el sobre para Josemi
        JsonObject mensaje = new JsonObject()
                .put("type", "REINTEGRATE")
                .put("transactions", arrayTxs);

        // 4. Lo enviamos por el canal acordado
        vertx.eventBus().publish("MEMPOOL_REINTEGRATE", mensaje);

        System.out.println("♻️ [JEFE] Minado cancelado. Devolviendo " + arrayTxs.size() + " transacciones a la Mempool.");

        // 🧠 Vaciamos la memoria después de devolverlas
        this.currentMiningTransactions.clear();
    }
}