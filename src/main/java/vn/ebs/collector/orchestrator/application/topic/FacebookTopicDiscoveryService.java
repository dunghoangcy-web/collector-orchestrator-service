package vn.ebs.collector.orchestrator.application.topic;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;
import vn.ebs.collector.orchestrator.config.FacebookAdapterProperties;
import vn.ebs.collector.orchestrator.sourceaccess.application.*;
import vn.ebs.collector.orchestrator.sourceaccess.domain.AccessTypes;

import java.sql.Types;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.*;
import java.util.*;

@Service
public class FacebookTopicDiscoveryService {
    private final JdbcClient jdbc;
    private final ObjectMapper json;
    private final AccessAllocationService access;
    private final HttpClient facebook=HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).connectTimeout(Duration.ofSeconds(10)).build();
    private final String facebookBaseUrl;

    public FacebookTopicDiscoveryService(JdbcClient jdbc, ObjectMapper json, AccessAllocationService access,
                                         FacebookAdapterProperties properties) {
        this.jdbc=jdbc; this.json=json; this.access=access;
        this.facebookBaseUrl=properties.baseUrl();
    }

    public Map<String,Object> configure(UUID topicId, boolean enabled, int intervalMinutes, int maxPosts) {
        requireTopic(topicId);
        if(enabled){
            UUID operationalSource=findFacebookSource(topicId);
            jdbc.sql("INSERT INTO collector.topic_source_binding(topic_id,source_id) VALUES(:topic,:source) ON CONFLICT DO NOTHING")
              .param("topic",topicId).param("source",operationalSource).update();
        }
        Instant next=enabled?Instant.now().plus(Duration.ofMinutes(intervalMinutes)):null;
        jdbc.sql("""
          INSERT INTO collector.topic_platform_monitor(topic_id,enabled,interval_minutes,max_posts,next_run_at)
          VALUES(:id,:enabled,:interval,:max,:next) ON CONFLICT(topic_id) DO UPDATE SET enabled=excluded.enabled,
          interval_minutes=excluded.interval_minutes,max_posts=excluded.max_posts,next_run_at=excluded.next_run_at,updated_at=now()""")
          .param("id",topicId).param("enabled",enabled).param("interval",intervalMinutes).param("max",maxPosts)
          .param("next",next==null?null:next.atOffset(ZoneOffset.UTC),Types.TIMESTAMP_WITH_TIMEZONE).update();
        return config(topicId);
    }

    public Map<String,Object> config(UUID topicId) {
        requireTopic(topicId);
        return jdbc.sql("SELECT topic_id,platform,enabled,interval_minutes,max_posts,next_run_at,last_run_at FROM collector.topic_platform_monitor WHERE topic_id=:id")
          .param("id",topicId).query().listOfRows().stream().findFirst().orElseGet(()->Map.of("topic_id",topicId,"platform","FACEBOOK","enabled",false,"interval_minutes",60,"max_posts",50));
    }

    public List<Map<String,Object>> runs(UUID topicId) {
        return jdbc.sql("SELECT * FROM collector.topic_platform_run WHERE topic_id=:id ORDER BY started_at DESC LIMIT 20")
          .param("id",topicId).query().listOfRows();
    }

    public Map<String,Object> run(UUID topicId, Instant scheduledAt) {
        Map<String,Object> topic=requireTopic(topicId);
        UUID sourceId=findFacebookSource(topicId);
        int maxPosts=((Number)config(topicId).get("max_posts")).intValue();
        UUID jobId=UUID.randomUUID(), executionId=UUID.randomUUID(), taskId=UUID.randomUUID();
        Instant slot=scheduledAt==null?Instant.now():scheduledAt;
        jdbc.sql("""
          INSERT INTO collector.topic_platform_run(topic_id,scheduled_at,job_id,execution_id,source_id,status)
          VALUES(:topic,:slot,:job,:execution,:source,'RUNNING') ON CONFLICT(topic_id,platform,scheduled_at) DO NOTHING""")
          .param("topic",topicId).param("slot",slot.atOffset(ZoneOffset.UTC),Types.TIMESTAMP_WITH_TIMEZONE)
          .param("job",jobId).param("execution",executionId).param("source",sourceId).update();
        jdbc.sql("""
          INSERT INTO collector.crawl_job(job_id,source_id,job_type,route,mode,status,priority,max_items,
            deadline_seconds,correlation_id,requested_by,attempt_count,max_attempts,started_at)
          VALUES(:job,:source,'KEYWORD_DISCOVERY','FB_BROWSER_AGENT','INCREMENTAL','RUNNING',5,:max,
            600,:correlation,'topic-monitoring',1,1,now())
          """).param("job",jobId).param("source",sourceId).param("max",maxPosts)
          .param("correlation","topic-discovery-"+topicId+"-"+slot).update();
        AllocationOutcome allocation=access.allocate(new AllocationRequest(sourceId,jobId,executionId,"facebook-adapter-service",
          AccessTypes.Provider.FACEBOOK,AccessTypes.AuthType.BROWSER_SESSION,null,Duration.ofMinutes(10)));
        if(!allocation.allocated()) {
            String message="Không có Facebook profile khả dụng: "+allocation.rejections();
            jdbc.sql("UPDATE collector.crawl_job SET status='FAILED',last_error_code='SOURCE_ACCESS_UNAVAILABLE',last_error_message=:message,finished_at=now(),updated_at=now() WHERE job_id=:job")
              .param("message",message).param("job",jobId).update();
            return fail(topicId,slot,message);
        }
        UUID leaseId=allocation.lease().id();
        try {
            List<List<String>> groups=readGroups(topic.get("keyword_groups"));
            List<String> keywords=groups.stream().flatMap(Collection::stream).distinct().limit(50).toList();
            Map<String,Object> definition=new LinkedHashMap<>();
            definition.put("topic_id",topic.get("code")); definition.put("name",topic.get("name"));
            definition.put("description",topic.get("description")); definition.put("keywords",keywords);
            definition.put("exclude_keywords",readStrings(topic.get("exclude_keywords")));
            Map<String,Object> body=new LinkedHashMap<>();
            body.put("task_id",taskId); body.put("execution_id",executionId); body.put("job_id",jobId); body.put("source_id",sourceId);
            body.put("correlation_id","topic-discovery-"+topicId+"-"+slot); body.put("mode","KEYWORD_DISCOVERY"); body.put("access_lease_id",leaseId);
            body.put("sources",List.of()); body.put("topics",List.of(definition)); body.put("policy",Map.of("max_posts",maxPosts,"max_candidates",Math.min(maxPosts*3,500),"relevance_threshold",topic.get("relevance_threshold"),"search_order","RECENT"));
            HttpRequest httpRequest=HttpRequest.newBuilder(URI.create(facebookBaseUrl+"/internal/v1/facebook-agent/tasks"))
              .header("Content-Type","application/json").header("X-Correlation-Id",String.valueOf(body.get("correlation_id")))
              .timeout(Duration.ofMinutes(10)).POST(HttpRequest.BodyPublishers.ofString(write(body))).build();
            HttpResponse<String> response=facebook.send(httpRequest,HttpResponse.BodyHandlers.ofString());
            if(response.statusCode()<200||response.statusCode()>=300) throw new IllegalStateException("Facebook Adapter trả "+response.statusCode()+": "+response.body());
            Map<String,Object> result=json.readValue(response.body(),new TypeReference<>(){});
            String status=String.valueOf(result.getOrDefault("status","FAILED"));
            jdbc.sql("UPDATE collector.topic_platform_run SET status=:status,result_json=CAST(:result AS jsonb),completed_at=now() WHERE topic_id=:topic AND scheduled_at=:slot")
              .param("status",Set.of("SUCCEEDED","PARTIAL","FAILED").contains(status)?status:"FAILED").param("result",write(result))
              .param("topic",topicId).param("slot",slot.atOffset(ZoneOffset.UTC),Types.TIMESTAMP_WITH_TIMEZONE).update();
            jdbc.sql("UPDATE collector.crawl_job SET status=:status,finished_at=now(),updated_at=now() WHERE job_id=:job")
              .param("status","SUCCEEDED".equals(status)?"COMPLETED":"PARTIAL".equals(status)?"PARTIAL_SUCCESS":"FAILED")
              .param("job",jobId).update();
            return result;
        } catch(Exception e) {
            jdbc.sql("UPDATE collector.crawl_job SET status='FAILED',last_error_code='FACEBOOK_DISCOVERY_FAILED',last_error_message=:message,finished_at=now(),updated_at=now() WHERE job_id=:job")
              .param("message",e.getMessage(),Types.VARCHAR).param("job",jobId).update();
            return fail(topicId,slot,e.getMessage());
        }
        finally { access.release(leaseId,"facebook-adapter-service","TOPIC_DISCOVERY_TERMINAL"); }
    }

    private Map<String,Object> fail(UUID topic,Instant slot,String message){jdbc.sql("UPDATE collector.topic_platform_run SET status='FAILED',error_message=:message,completed_at=now() WHERE topic_id=:topic AND scheduled_at=:slot")
      .param("message",message).param("topic",topic).param("slot",slot.atOffset(ZoneOffset.UTC),Types.TIMESTAMP_WITH_TIMEZONE).update();return Map.of("status","FAILED","error_message",message);}
    private Map<String,Object> requireTopic(UUID id){return jdbc.sql("SELECT id,code,name,description,status,keyword_groups,exclude_keywords,relevance_threshold FROM collector.monitoring_topic WHERE id=:id AND deleted_at IS NULL")
      .param("id",id).query().listOfRows().stream().findFirst().orElseThrow(()->new NoSuchElementException("Không tìm thấy topic"));}
    private UUID findFacebookSource(UUID topicId){return jdbc.sql("""
      SELECT s.id FROM collector.source s LEFT JOIN collector.topic_source_binding b ON b.source_id=s.id AND b.topic_id=:topic
      WHERE s.source_type='SOCIAL_MEDIA' AND s.status='ACTIVE' ORDER BY CASE WHEN b.topic_id IS NULL THEN 1 ELSE 0 END,s.created_at LIMIT 1""")
      .param("topic",topicId).query(UUID.class).optional().orElseThrow(()->new IllegalStateException("Cần ít nhất một nguồn Facebook ACTIVE để cấp session tìm kiếm"));}
    private List<List<String>> readGroups(Object v){try{return json.readValue(String.valueOf(v),new TypeReference<>(){});}catch(Exception e){throw new IllegalArgumentException("Nhóm từ khóa không hợp lệ",e);}}
    private List<String> readStrings(Object v){try{return json.readValue(String.valueOf(v),new TypeReference<>(){});}catch(Exception e){return List.of();}}
    private String write(Object v){try{return json.writeValueAsString(v);}catch(Exception e){throw new IllegalStateException(e);}}
}
