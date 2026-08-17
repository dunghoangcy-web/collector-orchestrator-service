package vn.ebs.collector.orchestrator.infrastructure.persistence;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;
import vn.ebs.collector.orchestrator.application.source.FacebookAccessReadinessRepository;

import java.time.Instant;

@Repository
public class JdbcFacebookAccessReadinessRepository implements FacebookAccessReadinessRepository {
    private final JdbcClient jdbc;

    public JdbcFacebookAccessReadinessRepository(JdbcClient jdbc) { this.jdbc = jdbc; }

    @Override
    public Availability availability(Instant now) {
        return jdbc.sql("""
                WITH candidates AS (
                    SELECT p.id AS profile_id, p.max_concurrency, s.id AS session_id,
                           p.lifecycle_status='ACTIVE' AND p.health_status<>'UNHEALTHY'
                             AND (p.cooldown_until IS NULL OR p.cooldown_until<=:now) AS profile_eligible,
                           s.id IS NOT NULL AND s.auth_status='AUTHENTICATED'
                             AND s.health_status<>'UNHEALTHY'
                             AND (s.expires_at IS NULL OR s.expires_at>:now) AS session_usable,
                           (SELECT count(*) FROM collector.access_lease l
                             WHERE l.profile_id=p.id AND l.status IN ('PENDING','ACTIVE')
                               AND l.expires_at>:now) AS profile_leases,
                           (SELECT count(*) FROM collector.access_lease l
                             WHERE l.session_id=s.id AND l.status IN ('PENDING','ACTIVE')
                               AND l.expires_at>:now) AS session_leases
                    FROM collector.access_profile p
                    JOIN collector.access_account a ON a.id=p.account_id AND a.enabled=true
                    LEFT JOIN collector.access_session s ON s.profile_id=p.id AND s.is_current=true
                    WHERE p.provider='FACEBOOK' AND p.auth_type='BROWSER_SESSION'
                )
                SELECT count(*) FILTER (WHERE profile_eligible) AS eligible_profiles,
                       count(*) FILTER (WHERE profile_eligible AND session_usable) AS authenticated_sessions,
                       count(*) FILTER (WHERE profile_eligible AND session_usable
                           AND profile_leases<max_concurrency AND session_leases<1) AS profiles_with_capacity
                FROM candidates
                """)
                .param("now", java.sql.Timestamp.from(now))
                .query((rs, row) -> new Availability(rs.getInt("eligible_profiles"),
                        rs.getInt("authenticated_sessions"), rs.getInt("profiles_with_capacity")))
                .single();
    }
}
