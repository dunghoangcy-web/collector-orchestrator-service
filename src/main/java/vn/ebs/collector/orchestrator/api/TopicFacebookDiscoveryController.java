package vn.ebs.collector.orchestrator.api;

import jakarta.validation.Valid;
import jakarta.validation.constraints.*;
import org.springframework.context.annotation.Profile;
import org.springframework.web.bind.annotation.*;
import vn.ebs.collector.orchestrator.application.topic.FacebookTopicDiscoveryService;
import java.util.*;
import java.util.UUID;

@RestController @Profile("api")
@RequestMapping("/api/v1/collector/monitoring-topics/{topicId}/facebook-discovery")
public class TopicFacebookDiscoveryController {
    private final FacebookTopicDiscoveryService service;
    public TopicFacebookDiscoveryController(FacebookTopicDiscoveryService service){this.service=service;}
    @GetMapping public Map<String,Object> get(@PathVariable UUID topicId){return service.config(topicId);}
    @PutMapping public Map<String,Object> configure(@PathVariable UUID topicId,@Valid @RequestBody Config body){return service.configure(topicId,body.enabled(),body.intervalMinutes(),body.maxPosts());}
    @PostMapping("/run") public Map<String,Object> run(@PathVariable UUID topicId){return service.run(topicId,null);}
    @GetMapping("/runs") public List<Map<String,Object>> runs(@PathVariable UUID topicId){return service.runs(topicId);}
    public record Config(boolean enabled,@Min(15) @Max(10080) int intervalMinutes,@Min(1) @Max(500) int maxPosts){}
}
