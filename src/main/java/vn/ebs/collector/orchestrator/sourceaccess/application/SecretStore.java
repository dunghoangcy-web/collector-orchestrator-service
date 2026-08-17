package vn.ebs.collector.orchestrator.sourceaccess.application;

public interface SecretStore {
    SecretVersion write(String path, byte[] material);
    WrappedSecret wrap(String path, int version, int ttlSeconds);
    void revoke(String path, int version);

    record SecretVersion(String reference, int version) {}
    record WrappedSecret(String token, int ttlSeconds) {}
}
