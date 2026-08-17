package vn.ebs.collector.orchestrator.api;

import jakarta.validation.Valid;
import jakarta.validation.constraints.*;
import org.springframework.context.annotation.Profile;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.scheduling.support.CronExpression;
import org.springframework.web.bind.annotation.*;

import java.time.*;
import java.sql.Types;
import java.util.*;

@RestController
@RequestMapping("/api/v1/collector/sources/{sourceId}/schedule")
@Profile("api")
public class SourceScheduleController {
    private final JdbcClient jdbc;
    public SourceScheduleController(JdbcClient jdbc){this.jdbc=jdbc;}

    @GetMapping public ScheduleView get(@PathVariable UUID sourceId){return find(sourceId);}
    @PutMapping public ScheduleView upsert(@PathVariable UUID sourceId,@Valid @RequestBody ScheduleRequest body){
        jdbc.sql("SELECT id FROM collector.source WHERE id=:id").param("id",sourceId).query(UUID.class).optional().orElseThrow(()->new NoSuchElementException("Không tìm thấy nguồn"));
        validate(body);Instant next=next(body,Instant.now());
        jdbc.sql("""
          INSERT INTO collector.source_schedule(source_id,schedule_type,interval_minutes,cron_expression,timezone,enabled,next_run_at)
          VALUES(:id,:type,:minutes,:cron,:zone,:enabled,:next) ON CONFLICT(source_id) DO UPDATE SET schedule_type=excluded.schedule_type,
          interval_minutes=excluded.interval_minutes,cron_expression=excluded.cron_expression,timezone=excluded.timezone,enabled=excluded.enabled,next_run_at=excluded.next_run_at,updated_at=now()""")
          .param("id",sourceId).param("type",body.scheduleType()).param("minutes",body.intervalMinutes(),Types.INTEGER).param("cron",body.cronExpression(),Types.VARCHAR)
          .param("zone",body.timezone()==null?"Asia/Ho_Chi_Minh":body.timezone()).param("enabled",body.enabled()==null||body.enabled())
          .param("next",next.atOffset(ZoneOffset.UTC),Types.TIMESTAMP_WITH_TIMEZONE).update();return find(sourceId);
    }
    @DeleteMapping public void disable(@PathVariable UUID sourceId){jdbc.sql("UPDATE collector.source_schedule SET enabled=false,updated_at=now() WHERE source_id=:id").param("id",sourceId).update();}
    @GetMapping("/runs") public List<Map<String,Object>> runs(@PathVariable UUID sourceId,@RequestParam(defaultValue="20") @Max(100) int limit){return jdbc.sql("SELECT id,scheduled_at,status,job_id,message,created_at FROM collector.source_schedule_run WHERE source_id=:id ORDER BY scheduled_at DESC LIMIT :limit").param("id",sourceId).param("limit",limit).query().listOfRows();}
    private ScheduleView find(UUID id){return jdbc.sql("SELECT * FROM collector.source_schedule WHERE source_id=:id").param("id",id).query((r,n)->new ScheduleView(id,r.getString("schedule_type"),(Integer)r.getObject("interval_minutes"),r.getString("cron_expression"),r.getString("timezone"),r.getBoolean("enabled"),r.getTimestamp("last_run_at")==null?null:r.getTimestamp("last_run_at").toInstant(),r.getTimestamp("next_run_at").toInstant())).optional().orElseThrow(()->new NoSuchElementException("Nguồn chưa có lịch theo dõi"));}
    private void validate(ScheduleRequest b){if(!Set.of("INTERVAL","CRON").contains(b.scheduleType()))throw new IllegalArgumentException("Loại lịch không hợp lệ");if("INTERVAL".equals(b.scheduleType())&&b.intervalMinutes()==null)throw new IllegalArgumentException("Lịch chu kỳ cần số phút");if("CRON".equals(b.scheduleType()))CronExpression.parse(b.cronExpression());ZoneId.of(b.timezone()==null?"Asia/Ho_Chi_Minh":b.timezone());}
    static Instant next(ScheduleRequest b,Instant now){ZoneId z=ZoneId.of(b.timezone()==null?"Asia/Ho_Chi_Minh":b.timezone());return "INTERVAL".equals(b.scheduleType())?now.plus(Duration.ofMinutes(b.intervalMinutes())):Objects.requireNonNull(CronExpression.parse(b.cronExpression()).next(ZonedDateTime.ofInstant(now,z))).toInstant();}
    public record ScheduleRequest(@NotBlank String scheduleType,@Min(1) @Max(43200) Integer intervalMinutes,String cronExpression,String timezone,Boolean enabled){}
    public record ScheduleView(UUID sourceId,String scheduleType,Integer intervalMinutes,String cronExpression,String timezone,boolean enabled,Instant lastRunAt,Instant nextRunAt){}
}
