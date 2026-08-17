package vn.ebs.collector.orchestrator.sourceaccess.application;

import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.simple.JdbcClient;
import vn.ebs.collector.orchestrator.domain.job.CollectorRoute;

import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;
import static vn.ebs.collector.orchestrator.sourceaccess.domain.AccessTypes.AuthType.BROWSER_SESSION;
import static vn.ebs.collector.orchestrator.sourceaccess.domain.AccessTypes.Provider.FACEBOOK;

class SourceAccessRequirementResolverTest {

    @Test
    void facebookUsesTheGlobalProfilePoolWithoutARequiredSourceBinding() {
        JdbcClient jdbc = mock(JdbcClient.class);
        SourceAccessRequirementResolver resolver = new SourceAccessRequirementResolver(jdbc);

        var requirement = resolver.resolve(UUID.randomUUID(), CollectorRoute.FACEBOOK_ADAPTER);

        assertThat(requirement).hasValueSatisfying(value -> {
            assertThat(value.provider()).isEqualTo(FACEBOOK);
            assertThat(value.authType()).isEqualTo(BROWSER_SESSION);
        });
        verifyNoInteractions(jdbc);
    }
}
