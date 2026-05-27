package es.us.dad.vertx.utils;



import java.security.KeyPair;

import java.security.PrivateKey;
import java.security.PublicKey;

public class KeyManager {

    public KeyPair keyPair;

    public KeyManager() {
        this.keyPair = SecurityUtils.generateECKeyPair();
    }

    public PublicKey getPublicKey() {
        return keyPair.getPublic();
    }

    public PrivateKey getPrivateKey() {
        return keyPair.getPrivate();
    }

    public KeyPair getKeyPair() {
        return keyPair;
    }

    public void regenerateKeys() {
        this.keyPair = SecurityUtils.generateECKeyPair();
    }

}