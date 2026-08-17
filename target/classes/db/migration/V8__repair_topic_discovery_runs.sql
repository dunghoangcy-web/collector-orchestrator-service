UPDATE collector.topic_platform_run r
SET status='FAILED', error_message='Lần chạy bị gián đoạn trước khi cấp Source Access', completed_at=now()
WHERE status='RUNNING'
  AND NOT EXISTS (SELECT 1 FROM collector.access_lease l WHERE l.execution_id=r.execution_id);
