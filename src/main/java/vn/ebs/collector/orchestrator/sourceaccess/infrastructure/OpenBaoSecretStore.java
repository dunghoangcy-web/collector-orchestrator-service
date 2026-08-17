package vn.ebs.collector.orchestrator.sourceaccess.infrastructure;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.http.HttpHeaders;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClient;
import vn.ebs.collector.orchestrator.sourceaccess.application.SecretStore;
import vn.ebs.collector.orchestrator.sourceaccess.config.SourceAccessProperties;

import java.util.Base64;
import java.util.Map;

@Component
@ConditionalOnProperty(name = "ebs.source-access.secret-store", havingValue = "openbao")
public class OpenBaoSecretStore implements SecretStore {
    private final RestClient client;
    private final String mount;

    public OpenBaoSecretStore(RestClient.Builder builder, SourceAccessProperties properties) {
        this.client = builder.baseUrl(properties.openBaoUrl())
                .defaultHeader("X-Vault-Token", properties.openBaoToken()).build();
        this.mount = properties.openBaoMount();
    }

    @Override
    @SuppressWarnings("unchecked")
    public SecretVersion write(String path, byte[] material) {
        Map<String,Object> response = client.post().uri("/v1/{mount}/data/{path}", mount, path)
                .body(Map.of("data", Map.of("material", Base64.getEncoder().encodeToString(material))))
                .retrieve().body(Map.class);
        Map<String,Object> data = response == null ? Map.of() : (Map<String,Object>) response.getOrDefault("data", Map.of());
        int version = ((Number) data.getOrDefault("version", 1)).intValue();
        return new SecretVersion(mount + "/data/" + path, version);
    }

    @Override
    @SuppressWarnings("unchecked")
    public WrappedSecret wrap(String path, int version, int ttlSeconds) {
        Map<String,Object> response = client.get().uri("/v1/{ref}?version={version}", path, version)
                .header("X-Vault-Wrap-TTL", ttlSeconds + "s")
                .retrieve().body(Map.class);
        Map<String,Object> wrapInfo = response == null ? Map.of() : (Map<String,Object>) response.get("wrap_info");
        if (wrapInfo == null || wrapInfo.get("token") == null) throw new IllegalStateException("OpenBao không trả wrapped token");
        return new WrappedSecret(String.valueOf(wrapInfo.get("token")), ttlSeconds);
    }

    @Override
    public void revoke(String path, int version) {
        client.post().uri("/v1/{mount}/delete/{path}", mount, stripMount(path))
                .body(Map.of("versions", new int[]{version})).retrieve().toBodilessEntity();
    }

    private String stripMount(String reference) {
        String prefix = mount + "/data/";
        return reference.startsWith(prefix) ? reference.substring(prefix.length()) : reference;
    }
}
