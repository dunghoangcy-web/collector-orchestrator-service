package vn.ebs.collector.orchestrator.sourceaccess.domain;

import org.junit.jupiter.api.Test;
import java.time.Instant;
import java.util.UUID;
import static org.assertj.core.api.Assertions.*;
import static vn.ebs.collector.orchestrator.sourceaccess.domain.AccessTypes.*;

class AccessProfileTest {
    @Test void derivesUsageAndCooldownWithoutPersistedAvailabilityState() {
        Instant now=Instant.parse("2026-08-14T00:00:00Z");
        AccessProfile profile=new AccessProfile(UUID.randomUUID(),UUID.randomUUID(),"api",Provider.HTTP_API,
                AuthType.API_KEY,UUID.randomUUID(),LifecycleStatus.ACTIVE,HealthStatus.DEGRADED,
                now.plusSeconds(30),4,"{}",null,0,now,now);
        assertThat(profile.coolingDown(now)).isTrue();
        assertThat(profile.availableSlots(3)).isEqualTo(1);
        assertThat(profile.draining(5)).isTrue();
    }

    @Test void enforcesCredentialShape() {
        assertThatThrownBy(()->new AccessProfile(UUID.randomUUID(),UUID.randomUUID(),"bad",Provider.FACEBOOK,
                AuthType.BROWSER_SESSION,UUID.randomUUID(),LifecycleStatus.ACTIVE,HealthStatus.HEALTHY,
                null,1,"{}",null,0,Instant.now(),Instant.now()))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
