package vn.ebs.collector.orchestrator.bootstrap;

import org.springframework.context.annotation.Profile;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import vn.ebs.collector.orchestrator.application.topic.FacebookTopicDiscoveryService;
import java.sql.Types;
import java.time.*;
import java.util.*;

@Component @Profile("worker")
public class FacebookTopicDiscoveryScheduler {
    private final JdbcClient jdbc;
    private final FacebookTopicDiscoveryService discovery;
    public FacebookTopicDiscoveryScheduler(JdbcClient jdbc,FacebookTopicDiscoveryService discovery){this.jdbc=jdbc;this.discovery=discovery;}

    @Scheduled(fixedDelayString="${ebs.collector.topic-discovery-poll-delay-ms:30000}")
    public void tick(){
        List<Due> due=jdbc.sql("""
          SELECT m.topic_id,m.interval_minutes,m.next_run_at FROM collector.topic_platform_monitor m
          JOIN collector.monitoring_topic t ON t.id=m.topic_id WHERE m.enabled=true AND t.status='ACTIVE' AND m.next_run_at<=now()
          ORDER BY m.next_run_at LIMIT 5""").query((r,n)->new Due(r.getObject("topic_id",UUID.class),r.getInt("interval_minutes"),r.getTimestamp("next_run_at").toInstant())).list();
        for(Due item:due){
            Instant next=item.scheduledAt.plus(Duration.ofMinutes(item.intervalMinutes));
            int claimed=jdbc.sql("UPDATE collector.topic_platform_monitor SET last_run_at=:slot,next_run_at=:next,updated_at=now() WHERE topic_id=:id AND next_run_at=:slot")
              .param("slot",item.scheduledAt.atOffset(ZoneOffset.UTC),Types.TIMESTAMP_WITH_TIMEZONE)
              .param("next",next.atOffset(ZoneOffset.UTC),Types.TIMESTAMP_WITH_TIMEZONE).param("id",item.topicId).update();
            if(claimed==1) discovery.run(item.topicId,item.scheduledAt);
        }
    }
    private record Due(UUID topicId,int intervalMinutes,Instant scheduledAt){}
}
