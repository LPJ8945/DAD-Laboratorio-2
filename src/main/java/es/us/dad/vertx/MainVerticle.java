package es.us.dad.vertx;

import es.us.dad.vertx.miner.MinerVerticle;

// =========================================================================
// TODO: Descomentar estos imports conforme se integren los módulos de los compañeros
// =========================================================================
// import es.us.dad.vertx.network.P2PConnectionManager;     // Módulo 1 (Telefonista)
// import es.us.dad.vertx.network.PeerManager;              // Módulo 2 (Relaciones Públicas)
// import es.us.dad.vertx.storage.BlockChain;               // Módulo 3 (Bibliotecario)
// import es.us.dad.vertx.validator.BlockValidator;         // Módulo 4 (Agente de Aduanas)
// import es.us.dad.vertx.validator.TransactionValidator;   // Módulo 5 (Notario)
// import es.us.dad.vertx.mempool.MempoolManager;           // Módulo 6 (Sala de Espera)
// import es.us.dad.vertx.wallet.WalletVerticle;            // Módulo 8 y 9 (Cerrajero y Gestor)
// import es.us.dad.vertx.api.ApiDashboardVerticle;         // Módulo 10 (Panel de control)

import io.vertx.core.AbstractVerticle;
import io.vertx.core.DeploymentOptions;
import io.vertx.core.Future;
import io.vertx.core.Promise;
import io.vertx.core.Vertx;

import java.util.ArrayList;
import java.util.List;

public class MainVerticle extends AbstractVerticle {

    public static void main(String[] args) {
        Vertx.vertx().deployVerticle(new MainVerticle());
    }

    @Override
    public void start(Promise<Void> startPromise) {
        DeploymentOptions options = new DeploymentOptions().setConfig(config());
        List<Future<String>> deployments = new ArrayList<>();

        System.out.println("⏳ [MAIN] Iniciando secuencia de despliegue de microservicios...");

        // =========================================================================
        // MÓDULO 7: EL MINERO (Vuestra joya de la corona, siempre activa)
        // =========================================================================
        deployments.add(vertx.deployVerticle(new MinerVerticle(), options));

        // =========================================================================
        // INTEGRACIÓN DE LA ARQUITECTURA COMPLETA BITUSCOIN
        // =========================================================================
        // CAPA 1: LA RED
        // deployments.add(vertx.deployVerticle(new P2PConnectionManager(), options));  // Mod 1
        // deployments.add(vertx.deployVerticle(new PeerManager(), options));           // Mod 2

        // CAPA 2: EL NÚCLEO
        // deployments.add(vertx.deployVerticle(new BlockChain(), options));            // Mod 3
        // deployments.add(vertx.deployVerticle(new BlockValidator(), options));        // Mod 4
        // deployments.add(vertx.deployVerticle(new TransactionValidator(), options));  // Mod 5
        // deployments.add(vertx.deployVerticle(new MempoolManager(), options));        // Mod 6

        // CAPA 4: CLIENTE Y ACCESO
        // deployments.add(vertx.deployVerticle(new WalletVerticle(), options));        // Mod 8 y 9
        // deployments.add(vertx.deployVerticle(new ApiDashboardVerticle(), options));  // Mod 10

        // =========================================================================
        // SINCRONIZADOR MAESTRO
        // =========================================================================
        Future.all(deployments).onComplete(res -> {
            if (res.succeeded()) {
                System.out.println("\n🚀 =======================================");
                System.out.println("   NODO BITUSCOIN INICIADO CORRECTAMENTE");
                System.out.println("   Microservicios activos en red: " + deployments.size());
                System.out.println("=======================================\n");
                startPromise.complete();
            } else {
                System.err.println("❌ Error fatal iniciando el nodo: " + res.cause().getMessage());
                startPromise.fail(res.cause());
            }
        });
    }
}