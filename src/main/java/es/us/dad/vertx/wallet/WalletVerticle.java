package es.us.dad.vertx.wallet;

import es.us.dad.vertx.entities.Transaction;
import es.us.dad.vertx.entities.TransactionBuilder;
import es.us.dad.vertx.network.BusAddresses;
import io.vertx.core.AbstractVerticle;
import io.vertx.core.json.JsonObject;
import java.util.Random;
import java.util.UUID;

public class WalletVerticle extends AbstractVerticle {

    private String identity;
    private Wallet myWallet; // ⬅️ Usamos nuestra nueva clase criptográfica

    @Override
    public void start() {
        this.identity = "Wallet-" + UUID.randomUUID().toString().substring(0, 4);

        // Instanciamos la Wallet (generará sus claves automáticamente)
        this.myWallet = new Wallet();

        System.out.println("💰 " + this.identity + " iniciada.");
        System.out.println("🔑 Mi dirección pública: " + myWallet.getAddress().substring(0, 20) + "...");

        vertx.setPeriodic(5000, id -> generateAndBroadcastTransaction());
    }

    private void generateAndBroadcastTransaction() {
        try {
            // Apartado 9: Sustituir la lógica del generador simulado por invocaciones ordenadas al Builder[cite: 1].
            Transaction tx = new TransactionBuilder()
                    .from(this.identity)
                    .to("Bob")
                    .amount(10)
                    .fee(1)
                    .payWith(20) // Simulamos el input para el cálculo del Change
                    // .signWith(...) -> Pendiente de descomentar cuando el Módulo 8 comparta su KeyManager
                    .build();

            System.out.println("💸 " + this.identity + " generando TX: " + tx.getTransactionId().substring(0,8) + "...");

            // Invocamos la serialización estandarizada que creaste en Transaction
            JsonObject transactionData = tx.toNetworkJson();

            // Apartado 8: Sustituir el UUID aleatorio por el hash criptográfico real (transactionId)[cite: 1].
            JsonObject p2pMessage = new JsonObject()
                    .put("type", "TRANSACTION")
                    .put("hash", tx.getTransactionId())
                    .put("data", transactionData);
            // Apartado 10: Pactar el canal de comunicación final emitiendo a una sola dirección de EventBus[cite: 1].
            // Delegamos en el Módulo 6 (Mempool) para que la acepte o la rechace[cite: 1].
            vertx.eventBus().publish(BusAddresses.NEW_TRANSACTION, p2pMessage);

        } catch (IllegalArgumentException e) {
            // Atrapamos las excepciones de validación preventiva del Builder
            System.err.println("❌ Error construyendo la transacción: " + e.getMessage());
        }
    }
}
