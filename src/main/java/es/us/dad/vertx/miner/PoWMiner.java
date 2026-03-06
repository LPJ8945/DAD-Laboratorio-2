package es.us.dad.vertx.miner;

import es.us.dad.vertx.entities.Block;
import java.util.concurrent.atomic.AtomicBoolean;

// =========================================================================
// PASO 1: Aislar el bucle matemático en una clase worker independiente.
// =========================================================================
public class PoWMiner {

    // =========================================================================
    // PASO 2: Interruptor atómico (Thread-Safe) para evitar cuelgues de memoria.
    // =========================================================================
    private final AtomicBoolean isMining = new AtomicBoolean(false);

    public Block mineBlock(Block blockToMine, int difficulty) {
        isMining.set(true);
        System.out.println("👷 [OBRERO] Empezando a picar piedra...");

        String target = new String(new char[difficulty]).replace('\0', '0');
        long nonce = 0;

        blockToMine.getHeader().setNonce(nonce);
        String currentHash = blockToMine.calculateHash();

        // =========================================================================
        // PASO 3: Condición de salida de emergencia (&& isMining.get()).
        // =========================================================================
        while (!currentHash.startsWith(target) && isMining.get()) {
            nonce++;

            // =========================================================================
            // PASO 8: Gestión del valor máximo del Nonce para evitar desbordamiento.
            // =========================================================================
            if(nonce == Long.MAX_VALUE) {
                nonce = 0; // Reset al contador
                // PASO 7 (A): Forzar la actualización del timestamp al resetear el nonce.
                blockToMine.getHeader().setTimestamp(System.currentTimeMillis());
            }

            // =========================================================================
            // PASO 7: Refrescar el timestamp cada 10 millones de hashes.
            // Mantiene el bloque "fresco" para que la red no lo rechace por antiguo.
            // =========================================================================
            if(nonce % 10000000 == 0) {
                blockToMine.getHeader().setTimestamp(System.currentTimeMillis());
            }

            blockToMine.getHeader().setNonce(nonce);
            currentHash = blockToMine.calculateHash();
        }

        if (!isMining.get()) {
            System.out.println("🛑 [OBRERO] Minado abortado. Alguien encontró el bloque antes.");
            return null;
        }

        System.out.println("👷 [OBRERO] ¡EUREKA! Hash dorado encontrado: " + currentHash);
        return blockToMine;
    }

    public void stopMining() {
        this.isMining.set(false);
    }
}