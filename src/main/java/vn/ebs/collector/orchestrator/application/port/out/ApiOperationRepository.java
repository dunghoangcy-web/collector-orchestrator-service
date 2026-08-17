package vn.ebs.collector.orchestrator.application.port.out;

import vn.ebs.collector.orchestrator.domain.operation.ApiOperation;

import java.util.Optional;

public interface ApiOperationRepository {

    Optional<ApiOperation> find(String operationType, String idempotencyKey);

    ApiOperation insert(ApiOperation operation);
}
