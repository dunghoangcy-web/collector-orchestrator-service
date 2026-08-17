package vn.ebs.collector.orchestrator.sourceaccess.infrastructure;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;
import vn.ebs.collector.orchestrator.sourceaccess.application.SecretStore;

import java.security.SecureRandom;
import java.util.Base64;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

@Component
@ConditionalOnProperty(name = "ebs.source-access.secret-store", havingValue = "memory", matchIfMissing = true)
public class InMemorySecretStore implements SecretStore {
    private final Map<String, byte[]> values = new ConcurrentHashMap<>();
    private final Map<String, AtomicInteger> versions = new ConcurrentHashMap<>();
    private final SecureRandom random = new SecureRandom();

    @Override public SecretVersion write(String path, byte[] material) {
        int version = versions.computeIfAbsent(path, ignored -> new AtomicInteger()).incrementAndGet();
        values.put(path + "#" + version, material.clone());
        return new SecretVersion("memory/" + path, version);
    }
    @Override public WrappedSecret wrap(String path, int version, int ttlSeconds) {
        String key = path.replaceFirst("^memory/", "") + "#" + version;
        if (!values.containsKey(key)) throw new IllegalArgumentException("Secret không tồn tại");
        byte[] token = new byte[32]; random.nextBytes(token);
        return new WrappedSecret(Base64.getUrlEncoder().withoutPadding().encodeToString(token), ttlSeconds);
    }
    @Override public void revoke(String path, int version) {
        values.remove(path.replaceFirst("^memory/", "") + "#" + version);
    }
}
