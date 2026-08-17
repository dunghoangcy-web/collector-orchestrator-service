package vn.ebs.collector.orchestrator.application.source;

import org.springframework.stereotype.Service;
import org.springframework.beans.factory.annotation.Autowired;
import vn.ebs.collector.orchestrator.application.port.out.SiteProfileCatalog;
import vn.ebs.collector.orchestrator.application.port.out.SourceRepository;
import vn.ebs.collector.orchestrator.domain.error.OrchestratorErrorCode;
import vn.ebs.collector.orchestrator.domain.error.OrchestratorException;
import vn.ebs.collector.orchestrator.domain.job.CollectorRoute;
import vn.ebs.collector.orchestrator.domain.source.CrawlMethod;
import vn.ebs.collector.orchestrator.domain.source.Source;
import vn.ebs.collector.orchestrator.domain.source.SourceStatus;

import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

@Service
public class SourceReadinessService {
    private final SourceRepository sources;
    private final SiteProfileCatalog siteProfiles;
    private final FacebookAccessReadinessRepository facebookAccess;
    private final Clock clock;

    @Autowired
    public SourceReadinessService(SourceRepository sources, SiteProfileCatalog siteProfiles,
                                  FacebookAccessReadinessRepository facebookAccess) {
        this(sources, siteProfiles, facebookAccess, Clock.systemUTC());
    }

    SourceReadinessService(SourceRepository sources, SiteProfileCatalog siteProfiles,
                           FacebookAccessReadinessRepository facebookAccess, Clock clock) {
        this.sources = sources;
        this.siteProfiles = siteProfiles;
        this.facebookAccess = facebookAccess;
        this.clock = clock;
    }

    public Result check(UUID sourceId) {
        Source source = sources.findById(sourceId).orElseThrow(() -> new OrchestratorException(
                OrchestratorErrorCode.SOURCE_NOT_FOUND, "Không tìm thấy source " + sourceId));
        Instant now = clock.instant();
        List<Check> checks = new ArrayList<>();
        checks.add(check("SOURCE_ACTIVE", source.status() == SourceStatus.ACTIVE,
                source.status() == SourceStatus.ACTIVE ? "Nguồn đang hoạt động" : "Nguồn chưa được kích hoạt"));

        CollectorRoute route = routeFor(source);
        boolean routeSupported = route != CollectorRoute.SPECIALIZED;
        checks.add(check("ROUTE_SUPPORTED", routeSupported,
                routeSupported ? "Bộ thu thập đã sẵn sàng" : "Loại nguồn này chưa có bộ thu thập"));

        if ((source.sourceType().name().equals("NEWSPAPER") || source.sourceType().name().equals("NEWS_SITE"))
                && source.crawlMethod() == CrawlMethod.SITE_PROFILE_RULE) {
            try {
                boolean available = siteProfiles.findActiveProfile(source.id()).isPresent();
                checks.add(check("SITE_PROFILE_AVAILABLE", available,
                        available ? "Đã có cấu hình mẫu trang hoạt động" : "Chưa có cấu hình mẫu trang hoạt động"));
            } catch (OrchestratorException exception) {
                checks.add(check("SITE_PROFILE_AVAILABLE", false,
                        "Không thể kiểm tra cấu hình mẫu trang lúc này"));
            }
        }

        if (route == CollectorRoute.FACEBOOK_ADAPTER) {
            var availability = facebookAccess.availability(now);
            checks.add(check("FACEBOOK_PROFILE_ACTIVE", availability.eligibleProfiles() > 0,
                    availability.eligibleProfiles() > 0 ? "Có profile Facebook hoạt động"
                            : "Không có profile Facebook hoạt động và đủ health"));
            checks.add(check("FACEBOOK_SESSION_AUTHENTICATED", availability.authenticatedSessions() > 0,
                    availability.authenticatedSessions() > 0 ? "Có phiên Facebook đã xác thực"
                            : "Chưa có phiên Facebook đã xác thực còn hiệu lực"));
            checks.add(check("FACEBOOK_CAPACITY_AVAILABLE", availability.profilesWithCapacity() > 0,
                    availability.profilesWithCapacity() > 0 ? "Facebook profile còn năng lực xử lý"
                            : "Các Facebook profile đang hết năng lực xử lý hoặc trong thời gian chờ"));
        }

        return new Result(checks.stream().allMatch(Check::passed), route, now, List.copyOf(checks));
    }

    private static CollectorRoute routeFor(Source source) {
        return switch (source.sourceType()) {
            case NEWSPAPER, NEWS_SITE -> CollectorRoute.CRAWLER_NEWS;
            case SOCIAL_MEDIA -> CollectorRoute.FACEBOOK_ADAPTER;
            case OTHER -> CollectorRoute.SPECIALIZED;
        };
    }

    private static Check check(String code, boolean passed, String message) {
        return new Check(code, passed, message);
    }

    public record Check(String code, boolean passed, String message) {}
    public record Result(boolean ready, CollectorRoute route, Instant checkedAt, List<Check> checks) {}
}
