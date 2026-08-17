package vn.ebs.collector.orchestrator.api;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.validation.Valid;
import jakarta.validation.constraints.*;
import org.springframework.context.annotation.Profile;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.bind.annotation.*;

import java.time.Instant;
import java.util.*;

@RestController
@RequestMapping("/api/v1/collector/monitoring-topics")
@Profile("api")
public class MonitoringTopicController {
    private final JdbcClient jdbc;
    private final ObjectMapper json;
    public MonitoringTopicController(JdbcClient jdbc,ObjectMapper json){this.jdbc=jdbc;this.json=json;}

    @GetMapping public List<TopicView> list(@RequestParam(required=false) String status){
        String sql="""
          SELECT t.*,COALESCE(array_agg(b.source_id) FILTER(WHERE b.source_id IS NOT NULL),'{}') source_ids
          FROM collector.monitoring_topic t LEFT JOIN collector.topic_source_binding b ON b.topic_id=t.id
          WHERE t.deleted_at IS NULL AND (CAST(:status AS text) IS NULL OR t.status=CAST(:status AS text)) GROUP BY t.id ORDER BY t.updated_at DESC""";
        return jdbc.sql(sql).param("status",status).query((rs,n)->map(rs)).list();
    }
    @GetMapping("/{id}") public TopicView get(@PathVariable UUID id){return find(id);}

    @PostMapping @ResponseStatus(HttpStatus.CREATED) @Transactional
    public TopicView create(@Valid @RequestBody TopicRequest body){
        validate(body);
        UUID id=UUID.randomUUID();
        jdbc.sql("""
          INSERT INTO collector.monitoring_topic(id,code,name,description,language,keyword_groups,exclude_keywords,relevance_threshold)
          VALUES(:id,:code,:name,:description,:language,CAST(:groups AS jsonb),CAST(:excludes AS jsonb),:threshold)""")
          .param("id",id).param("code",body.code().trim().toUpperCase(Locale.ROOT)).param("name",body.name().trim())
          .param("description",body.description().trim()).param("language",body.language()==null?"vi":body.language())
          .param("groups",write(body.keywordGroups())).param("excludes",write(body.excludeKeywords()==null?List.of():body.excludeKeywords()))
          .param("threshold",body.relevanceThreshold()==null?0.65:body.relevanceThreshold()).update();
        bind(id,body.sourceIds()); publish(id,"CREATED"); return find(id);
    }
    @PutMapping("/{id}") @Transactional public TopicView update(@PathVariable UUID id,@Valid @RequestBody TopicRequest body){
        find(id);validate(body);
        jdbc.sql("""
          UPDATE collector.monitoring_topic SET code=:code,name=:name,description=:description,language=:language,
          keyword_groups=CAST(:groups AS jsonb),exclude_keywords=CAST(:excludes AS jsonb),relevance_threshold=:threshold,
          version=version+1,updated_at=now() WHERE id=:id""").param("id",id)
          .param("code",body.code().trim().toUpperCase(Locale.ROOT)).param("name",body.name().trim()).param("description",body.description().trim())
          .param("language",body.language()==null?"vi":body.language()).param("groups",write(body.keywordGroups()))
          .param("excludes",write(body.excludeKeywords()==null?List.of():body.excludeKeywords())).param("threshold",body.relevanceThreshold()==null?0.65:body.relevanceThreshold()).update();
        jdbc.sql("DELETE FROM collector.topic_source_binding WHERE topic_id=:id").param("id",id).update();bind(id,body.sourceIds());publish(id,"UPDATED");return find(id);
    }
    @PostMapping("/{id}/{action}") @Transactional public TopicView lifecycle(@PathVariable UUID id,@PathVariable String action){
        TopicView current=find(id);String target=switch(action){case "activate"->"ACTIVE";case "pause"->"PAUSED";case "disable"->"DISABLED";default->throw new IllegalArgumentException("Thao tác topic không hợp lệ");};
        if(target.equals("ACTIVE")&&(current.sourceIds().isEmpty()||current.keywordGroups().isEmpty()))throw new IllegalArgumentException("Topic cần từ khóa và ít nhất một nguồn trước khi kích hoạt");
        jdbc.sql("UPDATE collector.monitoring_topic SET status=:status,started_at=CASE WHEN :status='ACTIVE' THEN COALESCE(started_at,now()) ELSE started_at END,updated_at=now() WHERE id=:id")
          .param("status",target).param("id",id).update();publish(id,target);return find(id);
    }
    @DeleteMapping("/{id}") @ResponseStatus(HttpStatus.NO_CONTENT) @Transactional public void delete(@PathVariable UUID id){find(id);jdbc.sql("UPDATE collector.monitoring_topic SET status='DISABLED',deleted_at=now(),updated_at=now() WHERE id=:id").param("id",id).update();publish(id,"DELETED");}

    private void validate(TopicRequest b){if(b.keywordGroups()==null||b.keywordGroups().isEmpty()||b.keywordGroups().stream().anyMatch(g->g==null||g.isEmpty()))throw new IllegalArgumentException("Mỗi nhóm AND phải có ít nhất một từ khóa OR");}
    private void bind(UUID id,List<UUID> sources){if(sources==null)return;for(UUID source:sources)jdbc.sql("INSERT INTO collector.topic_source_binding(topic_id,source_id) VALUES(:topic,:source)").param("topic",id).param("source",source).update();}
    private TopicView find(UUID id){return jdbc.sql("""
        SELECT t.*,COALESCE(array_agg(b.source_id) FILTER(WHERE b.source_id IS NOT NULL),'{}') source_ids
        FROM collector.monitoring_topic t LEFT JOIN collector.topic_source_binding b ON b.topic_id=t.id
        WHERE t.id=:id AND t.deleted_at IS NULL GROUP BY t.id
        """).param("id",id).query((rs,n)->map(rs)).optional().orElseThrow(()->new NoSuchElementException("Không tìm thấy topic"));}
    private TopicView map(java.sql.ResultSet r)throws java.sql.SQLException{return new TopicView(r.getObject("id",UUID.class),r.getString("code"),r.getString("name"),r.getString("description"),r.getString("status"),r.getString("language"),read(r.getString("keyword_groups")),readStrings(r.getString("exclude_keywords")),r.getDouble("relevance_threshold"),r.getInt("version"),Arrays.asList((UUID[])r.getArray("source_ids").getArray()),r.getTimestamp("started_at")==null?null:r.getTimestamp("started_at").toInstant(),r.getTimestamp("created_at").toInstant(),r.getTimestamp("updated_at").toInstant());}
    private List<List<String>> read(String v){try{return json.readValue(v,new TypeReference<>(){});}catch(Exception e){throw new IllegalStateException(e);}}
    private List<String> readStrings(String v){try{return json.readValue(v,new TypeReference<>(){});}catch(Exception e){throw new IllegalStateException(e);}}
    private String write(Object v){try{return json.writeValueAsString(v);}catch(Exception e){throw new IllegalArgumentException(e);}}
    private void publish(UUID id,String change){String payload=write(Map.of("event_id",UUID.randomUUID(),"event_type","monitoring.topic.changed","event_version","1.0","occurred_at",Instant.now(),"producer","collector-orchestrator-service","payload",Map.of("topic_id",id,"change",change)));
      jdbc.sql("INSERT INTO collector.outbox_event(aggregate_type,aggregate_id,topic,partition_key,event_type,payload_json) VALUES('MONITORING_TOPIC',:eventId,'monitoring.topic.changed',:key,'monitoring.topic.changed',CAST(:payload AS jsonb))")
       .param("eventId",UUID.randomUUID()).param("key",id.toString()).param("payload",payload).update();}
    public record TopicRequest(@NotBlank @Pattern(regexp="[A-Za-z0-9_.-]+") String code,@NotBlank String name,@NotBlank String description,String language,@NotEmpty List<@NotEmpty List<@NotBlank String>> keywordGroups,List<@NotBlank String> excludeKeywords,@DecimalMin("0") @DecimalMax("1") Double relevanceThreshold,@NotEmpty List<UUID> sourceIds){}
    public record TopicView(UUID id,String code,String name,String description,String status,String language,List<List<String>> keywordGroups,List<String> excludeKeywords,double relevanceThreshold,int version,List<UUID> sourceIds,Instant startedAt,Instant createdAt,Instant updatedAt){}
}
