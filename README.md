# Dịch vụ Collector Orchestrator

**Runtime dự kiến:** Spring Boot

Service này là control plane của EBS Collector Platform. Nó sở hữu source registry,
lịch thu thập, crawl job, ưu tiên, quota, retry toàn job, DLQ và trạng thái rollout
theo collector version.

Orchestrator định tuyến execution sang:

- `crawler-service` cho NEWS/Crawl4AI.
- Graph API connector khi nguồn Facebook có quyền truy cập chính thức.
- `facebook-adapter-service` (endpoint `/internal/v1/facebook/executions`) cho
  Facebook public web đã được phê duyệt.
- `facebook-adapter-service` (endpoint `/internal/v1/facebook-agent/tasks`,
  cùng deployable — xem ADR-007) cho recovery khi Adapter trả lỗi đủ điều kiện
  và cho keyword discovery đã được phê duyệt.
- Specialized collector cho các nguồn khác.

Service không chứa parser, browser/session Facebook, logic Crawl4AI, AI analysis
hoặc dữ liệu nghiệp vụ EBS Core. Collector trả summary/cursor để orchestrator cập
nhật job; item dữ liệu đi qua `UnifiedCollectorEvent`, không đi xuyên orchestrator.

## Policy chuyển sang FB Browser Agent

Orchestrator tạo task `RECOVERY` khi Adapter không trả item và lỗi là
`FACEBOOK_LAYOUT_CHANGED` hoặc `FACEBOOK_CONTENT_UNAVAILABLE`. Không fallback khi
lỗi session/checkpoint, rate limit, invalid target, cancellation hoặc event output;
các lỗi này dùng retry/DLQ hoặc yêu cầu operator xử lý.

Task `KEYWORD_DISCOVERY` được lập lịch trực tiếp từ bộ topic, không cần chạy Adapter
trước. Orchestrator phải giữ cùng `execution_id`, `job_id`, `source_id` và
`correlation_id` khi chuyển tuyến; dedup cuối dựa trên idempotency key của Unified
Collector Event.

