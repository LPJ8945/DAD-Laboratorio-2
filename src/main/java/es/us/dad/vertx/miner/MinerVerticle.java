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
                // Si nos cancelan, devolvemos las TX a la sala de espera (Paso 10)
                reintegrateTransactionsToMempool();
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

            // Avisamos al Módulo 4 de que hemos triunfado
            vertx.eventBus().publish("MINED_BLOCK", finishedBlock.toJson());

        }).onFailure(err -> {
            System.out.println("⚠️ [JEFE] Fin del trabajo: " + err.getMessage());
            // PASO 10 de emergencia: Si falla el worker, salvamos las transacciones
            reintegrateTransactionsToMempool();
        });
    }

    // =========================================================================
    // PASO 5: Bloque candidato garantizando que la Coinbase es la TX 0
    // =========================================================================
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
    // PASO 6: Solicitar dinámicamente el previousHash y difficulty al Módulo 3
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

    // =========================================================================
    // PASO 10: Exigir al Módulo 6 que reintegre las transacciones a la cola
    // =========================================================================
    private void reintegrateTransactionsToMempool() {
        System.out.println("🔙 [JEFE] Avisando al Módulo 6 para reintegrar transacciones a la Mempool...");

        JsonObject aviso = new JsonObject()
                .put("action", "REINTEGRATE")
                .put("reason", "MINING_INTERRUPTED_OR_DESYNC");

        vertx.eventBus().send("MEMPOOL_REINTEGRATE", aviso);
    }
}