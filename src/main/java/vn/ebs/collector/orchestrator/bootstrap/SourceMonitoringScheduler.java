package vn.ebs.collector.orchestrator.bootstrap;

import org.springframework.context.annotation.Profile;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.scheduling.support.CronExpression;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.time.*;
import java.sql.Types;
import java.util.*;

@Component @Profile("worker")
public class SourceMonitoringScheduler {
    private final JdbcClient jdbc;
    public SourceMonitoringScheduler(JdbcClient jdbc){this.jdbc=jdbc;}

    @Scheduled(fixedDelayString="${ebs.collector.schedule-poll-delay-ms:10000}")
    @Transactional public void tick(){
        List<Due> due=jdbc.sql("""
          SELECT ss.source_id,ss.schedule_type,ss.interval_minutes,ss.cron_expression,ss.timezone,ss.next_run_at,s.status,s.source_type,s.default_priority,s.default_max_items
          FROM collector.source_schedule ss JOIN collector.source s ON s.id=ss.source_id WHERE ss.enabled=true AND ss.next_run_at<=now() ORDER BY ss.next_run_at FOR UPDATE OF ss SKIP LOCKED LIMIT 20""")
          .query((r,n)->new Due(r.getObject("source_id",UUID.class),r.getString("schedule_type"),(Integer)r.getObject("interval_minutes"),r.getString("cron_expression"),r.getString("timezone"),r.getTimestamp("next_run_at").toInstant(),r.getString("status"),r.getString("source_type"),r.getInt("default_priority"),r.getInt("default_max_items"))).list();
        for(Due d:due) process(d);
    }
    private void process(Due d){
        Instant next=next(d);String status;UUID job=null;String message=null;
        if(!"ACTIVE".equals(d.sourceStatus)){status="SKIPPED_INACTIVE";message="Nguồn không ở trạng thái hoạt động";}
        else {int active=jdbc.sql("SELECT count(*) FROM collector.crawl_job WHERE source_id=:id AND status IN ('QUEUED','DISPATCHED','RUNNING')").param("id",d.sourceId).query(Integer.class).single();
          if(active>0){status="SKIPPED_OVERLAP";message="Nguồn đang có lần thu thập chưa kết thúc";}else{job=UUID.randomUUID();String route="SOCIAL_MEDIA".equals(d.sourceType)?"FACEBOOK_ADAPTER":"CRAWLER_NEWS";
            jdbc.sql("""
              INSERT INTO collector.crawl_job(job_id,source_id,job_type,route,mode,status,priority,max_items,deadline_seconds,correlation_id,requested_by,max_attempts,scheduled_at)
              VALUES(:job,:source,'SCHEDULED',:route,'INCREMENTAL','QUEUED',:priority,:maxItems,900,:correlation,'source-monitoring-scheduler',3,:scheduled)""")
              .param("job",job).param("source",d.sourceId).param("route",route).param("priority",d.priority).param("maxItems",d.maxItems).param("correlation","schedule-"+d.sourceId+"-"+d.scheduledAt)
              .param("scheduled",d.scheduledAt.atOffset(ZoneOffset.UTC),Types.TIMESTAMP_WITH_TIMEZONE).update();status="JOB_CREATED";}}
        jdbc.sql("INSERT INTO collector.source_schedule_run(source_id,scheduled_at,status,job_id,message) VALUES(:source,:at,:status,:job,:message) ON CONFLICT(source_id,scheduled_at) DO NOTHING")
          .param("source",d.sourceId).param("at",d.scheduledAt.atOffset(ZoneOffset.UTC),Types.TIMESTAMP_WITH_TIMEZONE).param("status",status).param("job",job,Types.OTHER).param("message",message,Types.VARCHAR).update();
        jdbc.sql("UPDATE collector.source_schedule SET last_run_at=:last,next_run_at=:next,updated_at=now() WHERE source_id=:source")
          .param("last",d.scheduledAt.atOffset(ZoneOffset.UTC),Types.TIMESTAMP_WITH_TIMEZONE).param("next",next.atOffset(ZoneOffset.UTC),Types.TIMESTAMP_WITH_TIMEZONE).param("source",d.sourceId).update();
    }
    private static Instant next(Due d){if("INTERVAL".equals(d.type))return d.scheduledAt.plus(Duration.ofMinutes(d.minutes));ZoneId zone=ZoneId.of(d.timezone);return Objects.requireNonNull(CronExpression.parse(d.cron).next(ZonedDateTime.ofInstant(d.scheduledAt,zone))).toInstant();}
    private record Due(UUID sourceId,String type,Integer minutes,String cron,String timezone,Instant scheduledAt,String sourceStatus,String sourceType,int priority,int maxItems){}
}
