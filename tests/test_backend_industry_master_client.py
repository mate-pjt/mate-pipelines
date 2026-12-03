import copy
import hashlib
import json
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

import requests
from mate_pipelines.backend import industry_master_client as client

# MAT-267 producer export 전체를 byte 보존한다. HTTP envelope는 MockMvc 결과이며
# compatibility/rejection 배열은 파생 예시다. 최종 source provenance는 plan §15에 기록한다.
MAT267_WIRE_JSON = (
    "{\n"
    "  \"schemaVersion\" : 1,\n"
    "  \"syntheticDataOnly\" : true,\n"
    "  \"backendBaseCommit\" : \"3362b72962a2d8757fafd7565aad48bc3cfcfee6\",\n"
    "  \"verificationTest\" : "
    "\"IndustryMasterSyncWireContractTest.actualPartialHttpSerializationMatchesMat267Fixture\",\n"
    "  \"provenance\" : \"cases are actual MockMvc responses; compatibilityCases and rejectionCases are explicitly "
    "derived examples\",\n"
    "  \"cases\" : [ {\n"
    "    \"id\" : \"full_register\",\n"
    "    \"evidence\" : \"actual_backend_http\",\n"
    "    \"method\" : \"POST\",\n"
    "    \"path\" : \"/internal/v1/nara/industry-master/sync-runs\",\n"
    "    \"auth\" : \"internal\",\n"
    "    \"requestJson\" : {\n"
    "      \"producerRunKey\" : \"synthetic-mat267-full\",\n"
    "      \"scope\" : \"FULL\",\n"
    "      \"firstPageNo\" : 1,\n"
    "      \"numOfRows\" : 1,\n"
    "      \"source\" : \"NARA\",\n"
    "      \"operation\" : \"getIndstrytyBaseLawrgltInfoList\",\n"
    "      \"requestParams\" : {\n"
    "        \"type\" : \"json\"\n"
    "      }\n"
    "    },\n"
    "    \"response\" : {\n"
    "      \"httpStatus\" : 200,\n"
    "      \"envelope\" : {\n"
    "        \"isSuccess\" : true,\n"
    "        \"data\" : {\n"
    "          \"syncRunId\" : 1,\n"
    "          \"producerRunKey\" : \"synthetic-mat267-full\",\n"
    "          \"previousAppliedRunId\" : null\n"
    "        }\n"
    "      }\n"
    "    }\n"
    "  }, {\n"
    "    \"id\" : \"v3_initial\",\n"
    "    \"evidence\" : \"actual_backend_http\",\n"
    "    \"method\" : \"GET\",\n"
    "    \"path\" : \"/internal/v1/nara/industry-master/sync-runs/1\",\n"
    "    \"auth\" : \"internal\",\n"
    "    \"requestJson\" : null,\n"
    "    \"response\" : {\n"
    "      \"httpStatus\" : 200,\n"
    "      \"envelope\" : {\n"
    "        \"isSuccess\" : true,\n"
    "        \"data\" : {\n"
    "          \"syncRunId\" : 1,\n"
    "          \"producerRunKey\" : \"synthetic-mat267-full\",\n"
    "          \"runRevision\" : 0,\n"
    "          \"runStatus\" : \"INCOMPLETE\",\n"
    "          \"relationPublicationStatus\" : \"WAITING_FOR_RUN\",\n"
    "          \"totalCount\" : null,\n"
    "          \"expectedPageCount\" : null,\n"
    "          \"sourcePayloadCount\" : 0,\n"
    "          \"missingPageCount\" : null,\n"
    "          \"pendingPayloadCount\" : 0,\n"
    "          \"processedPayloadCount\" : 0,\n"
    "          \"partiallyProcessedPayloadCount\" : 0,\n"
    "          \"failedPayloadCount\" : 0,\n"
    "          \"finalUnresolvedItemCount\" : null,\n"
    "          \"finalDeferredRelationItemCount\" : null,\n"
    "          \"resolvedNameCount\" : null,\n"
    "          \"addedRelationCount\" : null,\n"
    "          \"updatedRelationCount\" : null,\n"
    "          \"deactivatedRelationCount\" : null,\n"
    "          \"acceptedRelationPairCount\" : null\n"
    "        }\n"
    "      }\n"
    "    }\n"
    "  }, {\n"
    "    \"id\" : \"v3_full\",\n"
    "    \"evidence\" : \"actual_backend_http\",\n"
    "    \"method\" : \"POST\",\n"
    "    \"path\" : \"/internal/v1/nara/industry-master/sync-runs/1/completion\",\n"
    "    \"auth\" : \"internal\",\n"
    "    \"requestJson\" : {\n"
    "      \"expectedRunRevision\" : 8\n"
    "    },\n"
    "    \"response\" : {\n"
    "      \"httpStatus\" : 200,\n"
    "      \"envelope\" : {\n"
    "        \"isSuccess\" : true,\n"
    "        \"data\" : {\n"
    "          \"syncRunId\" : 1,\n"
    "          \"producerRunKey\" : \"synthetic-mat267-full\",\n"
    "          \"runRevision\" : 8,\n"
    "          \"runStatus\" : \"APPLIED\",\n"
    "          \"relationPublicationStatus\" : \"COMMITTED\",\n"
    "          \"totalCount\" : 1,\n"
    "          \"expectedPageCount\" : 1,\n"
    "          \"sourcePayloadCount\" : 1,\n"
    "          \"missingPageCount\" : 0,\n"
    "          \"pendingPayloadCount\" : 0,\n"
    "          \"processedPayloadCount\" : 1,\n"
    "          \"partiallyProcessedPayloadCount\" : 0,\n"
    "          \"failedPayloadCount\" : 0,\n"
    "          \"finalUnresolvedItemCount\" : 0,\n"
    "          \"finalDeferredRelationItemCount\" : 0,\n"
    "          \"resolvedNameCount\" : 0,\n"
    "          \"addedRelationCount\" : 1,\n"
    "          \"updatedRelationCount\" : 0,\n"
    "          \"deactivatedRelationCount\" : 0,\n"
    "          \"acceptedRelationPairCount\" : 1\n"
    "        }\n"
    "      }\n"
    "    }\n"
    "  }, {\n"
    "    \"id\" : \"zero_register\",\n"
    "    \"evidence\" : \"actual_backend_http\",\n"
    "    \"method\" : \"POST\",\n"
    "    \"path\" : \"/internal/v1/nara/industry-master/sync-runs\",\n"
    "    \"auth\" : \"internal\",\n"
    "    \"requestJson\" : {\n"
    "      \"producerRunKey\" : \"synthetic-mat267-zero\",\n"
    "      \"scope\" : \"FULL\",\n"
    "      \"firstPageNo\" : 1,\n"
    "      \"numOfRows\" : 1,\n"
    "      \"source\" : \"NARA\",\n"
    "      \"operation\" : \"getIndstrytyBaseLawrgltInfoList\",\n"
    "      \"requestParams\" : {\n"
    "        \"type\" : \"json\"\n"
    "      }\n"
    "    },\n"
    "    \"response\" : {\n"
    "      \"httpStatus\" : 200,\n"
    "      \"envelope\" : {\n"
    "        \"isSuccess\" : true,\n"
    "        \"data\" : {\n"
    "          \"syncRunId\" : 2,\n"
    "          \"producerRunKey\" : \"synthetic-mat267-zero\",\n"
    "          \"previousAppliedRunId\" : 1\n"
    "        }\n"
    "      }\n"
    "    }\n"
    "  }, {\n"
    "    \"id\" : \"v3_zero_relation_full\",\n"
    "    \"evidence\" : \"actual_backend_http\",\n"
    "    \"method\" : \"POST\",\n"
    "    \"path\" : \"/internal/v1/nara/industry-master/sync-runs/2/completion\",\n"
    "    \"auth\" : \"internal\",\n"
    "    \"requestJson\" : {\n"
    "      \"expectedRunRevision\" : 8\n"
    "    },\n"
    "    \"response\" : {\n"
    "      \"httpStatus\" : 200,\n"
    "      \"envelope\" : {\n"
    "        \"isSuccess\" : true,\n"
    "        \"data\" : {\n"
    "          \"syncRunId\" : 2,\n"
    "          \"producerRunKey\" : \"synthetic-mat267-zero\",\n"
    "          \"runRevision\" : 8,\n"
    "          \"runStatus\" : \"APPLIED\",\n"
    "          \"relationPublicationStatus\" : \"COMMITTED\",\n"
    "          \"totalCount\" : 1,\n"
    "          \"expectedPageCount\" : 1,\n"
    "          \"sourcePayloadCount\" : 1,\n"
    "          \"missingPageCount\" : 0,\n"
    "          \"pendingPayloadCount\" : 0,\n"
    "          \"processedPayloadCount\" : 1,\n"
    "          \"partiallyProcessedPayloadCount\" : 0,\n"
    "          \"failedPayloadCount\" : 0,\n"
    "          \"finalUnresolvedItemCount\" : 0,\n"
    "          \"finalDeferredRelationItemCount\" : 0,\n"
    "          \"resolvedNameCount\" : 0,\n"
    "          \"addedRelationCount\" : 0,\n"
    "          \"updatedRelationCount\" : 0,\n"
    "          \"deactivatedRelationCount\" : 1,\n"
    "          \"acceptedRelationPairCount\" : 0\n"
    "        }\n"
    "      }\n"
    "    }\n"
    "  }, {\n"
    "    \"id\" : \"pending_register\",\n"
    "    \"evidence\" : \"actual_backend_http\",\n"
    "    \"method\" : \"POST\",\n"
    "    \"path\" : \"/internal/v1/nara/industry-master/sync-runs\",\n"
    "    \"auth\" : \"internal\",\n"
    "    \"requestJson\" : {\n"
    "      \"producerRunKey\" : \"synthetic-mat267-pending\",\n"
    "      \"scope\" : \"FULL\",\n"
    "      \"firstPageNo\" : 1,\n"
    "      \"numOfRows\" : 1,\n"
    "      \"source\" : \"NARA\",\n"
    "      \"operation\" : \"getIndstrytyBaseLawrgltInfoList\",\n"
    "      \"requestParams\" : {\n"
    "        \"type\" : \"json\"\n"
    "      }\n"
    "    },\n"
    "    \"response\" : {\n"
    "      \"httpStatus\" : 200,\n"
    "      \"envelope\" : {\n"
    "        \"isSuccess\" : true,\n"
    "        \"data\" : {\n"
    "          \"syncRunId\" : 3,\n"
    "          \"producerRunKey\" : \"synthetic-mat267-pending\",\n"
    "          \"previousAppliedRunId\" : 2\n"
    "        }\n"
    "      }\n"
    "    }\n"
    "  }, {\n"
    "    \"id\" : \"v3_pending\",\n"
    "    \"evidence\" : \"actual_backend_http\",\n"
    "    \"method\" : \"POST\",\n"
    "    \"path\" : \"/internal/v1/nara/industry-master/sync-runs/3/completion\",\n"
    "    \"auth\" : \"internal\",\n"
    "    \"requestJson\" : {\n"
    "      \"expectedRunRevision\" : 1\n"
    "    },\n"
    "    \"response\" : {\n"
    "      \"httpStatus\" : 200,\n"
    "      \"envelope\" : {\n"
    "        \"isSuccess\" : true,\n"
    "        \"data\" : {\n"
    "          \"syncRunId\" : 3,\n"
    "          \"producerRunKey\" : \"synthetic-mat267-pending\",\n"
    "          \"runRevision\" : 1,\n"
    "          \"runStatus\" : \"INCOMPLETE\",\n"
    "          \"relationPublicationStatus\" : \"WAITING_FOR_RUN\",\n"
    "          \"totalCount\" : 1,\n"
    "          \"expectedPageCount\" : 1,\n"
    "          \"sourcePayloadCount\" : 1,\n"
    "          \"missingPageCount\" : 0,\n"
    "          \"pendingPayloadCount\" : 1,\n"
    "          \"processedPayloadCount\" : 0,\n"
    "          \"partiallyProcessedPayloadCount\" : 0,\n"
    "          \"failedPayloadCount\" : 0,\n"
    "          \"finalUnresolvedItemCount\" : null,\n"
    "          \"finalDeferredRelationItemCount\" : null,\n"
    "          \"resolvedNameCount\" : null,\n"
    "          \"addedRelationCount\" : null,\n"
    "          \"updatedRelationCount\" : null,\n"
    "          \"deactivatedRelationCount\" : null,\n"
    "          \"acceptedRelationPairCount\" : null\n"
    "        }\n"
    "      }\n"
    "    }\n"
    "  }, {\n"
    "    \"id\" : \"basic_register\",\n"
    "    \"evidence\" : \"actual_backend_http\",\n"
    "    \"method\" : \"POST\",\n"
    "    \"path\" : \"/internal/v1/nara/industry-master/sync-runs\",\n"
    "    \"auth\" : \"internal\",\n"
    "    \"requestJson\" : {\n"
    "      \"producerRunKey\" : \"synthetic-mat267-basic\",\n"
    "      \"scope\" : \"FULL\",\n"
    "      \"firstPageNo\" : 1,\n"
    "      \"numOfRows\" : 1,\n"
    "      \"source\" : \"NARA\",\n"
    "      \"operation\" : \"getIndstrytyBaseLawrgltInfoList\",\n"
    "      \"requestParams\" : {\n"
    "        \"type\" : \"json\"\n"
    "      }\n"
    "    },\n"
    "    \"response\" : {\n"
    "      \"httpStatus\" : 200,\n"
    "      \"envelope\" : {\n"
    "        \"isSuccess\" : true,\n"
    "        \"data\" : {\n"
    "          \"syncRunId\" : 4,\n"
    "          \"producerRunKey\" : \"synthetic-mat267-basic\",\n"
    "          \"previousAppliedRunId\" : 2\n"
    "        }\n"
    "      }\n"
    "    }\n"
    "  }, {\n"
    "    \"id\" : \"v3_basic_blocked\",\n"
    "    \"evidence\" : \"actual_backend_http\",\n"
    "    \"method\" : \"POST\",\n"
    "    \"path\" : \"/internal/v1/nara/industry-master/sync-runs/4/completion\",\n"
    "    \"auth\" : \"internal\",\n"
    "    \"requestJson\" : {\n"
    "      \"expectedRunRevision\" : 8\n"
    "    },\n"
    "    \"response\" : {\n"
    "      \"httpStatus\" : 200,\n"
    "      \"envelope\" : {\n"
    "        \"isSuccess\" : true,\n"
    "        \"data\" : {\n"
    "          \"syncRunId\" : 4,\n"
    "          \"producerRunKey\" : \"synthetic-mat267-basic\",\n"
    "          \"runRevision\" : 8,\n"
    "          \"runStatus\" : \"BLOCKED\",\n"
    "          \"relationPublicationStatus\" : \"BLOCKED\",\n"
    "          \"totalCount\" : 1,\n"
    "          \"expectedPageCount\" : 1,\n"
    "          \"sourcePayloadCount\" : 1,\n"
    "          \"missingPageCount\" : 0,\n"
    "          \"pendingPayloadCount\" : 0,\n"
    "          \"processedPayloadCount\" : 0,\n"
    "          \"partiallyProcessedPayloadCount\" : 0,\n"
    "          \"failedPayloadCount\" : 1,\n"
    "          \"finalUnresolvedItemCount\" : 1,\n"
    "          \"finalDeferredRelationItemCount\" : 0,\n"
    "          \"resolvedNameCount\" : 0,\n"
    "          \"addedRelationCount\" : null,\n"
    "          \"updatedRelationCount\" : null,\n"
    "          \"deactivatedRelationCount\" : null,\n"
    "          \"acceptedRelationPairCount\" : null\n"
    "        }\n"
    "      }\n"
    "    }\n"
    "  }, {\n"
    "    \"id\" : \"partial_register\",\n"
    "    \"evidence\" : \"actual_backend_http\",\n"
    "    \"method\" : \"POST\",\n"
    "    \"path\" : \"/internal/v1/nara/industry-master/sync-runs\",\n"
    "    \"auth\" : \"internal\",\n"
    "    \"requestJson\" : {\n"
    "      \"producerRunKey\" : \"synthetic-mat267-partial\",\n"
    "      \"scope\" : \"FULL\",\n"
    "      \"firstPageNo\" : 1,\n"
    "      \"numOfRows\" : 1,\n"
    "      \"source\" : \"NARA\",\n"
    "      \"operation\" : \"getIndstrytyBaseLawrgltInfoList\",\n"
    "      \"requestParams\" : {\n"
    "        \"type\" : \"json\"\n"
    "      }\n"
    "    },\n"
    "    \"response\" : {\n"
    "      \"httpStatus\" : 200,\n"
    "      \"envelope\" : {\n"
    "        \"isSuccess\" : true,\n"
    "        \"data\" : {\n"
    "          \"syncRunId\" : 5,\n"
    "          \"producerRunKey\" : \"synthetic-mat267-partial\",\n"
    "          \"previousAppliedRunId\" : 2\n"
    "        }\n"
    "      }\n"
    "    }\n"
    "  }, {\n"
    "    \"id\" : \"partial_ingest\",\n"
    "    \"evidence\" : \"actual_backend_http\",\n"
    "    \"method\" : \"POST\",\n"
    "    \"path\" : \"/internal/v1/nara/industry-master/source-payloads/ingest\",\n"
    "    \"auth\" : \"internal\",\n"
    "    \"requestJson\" : {\n"
    "      \"source\" : \"NARA\",\n"
    "      \"operation\" : \"getIndstrytyBaseLawrgltInfoList\",\n"
    "      \"requestKey\" : \"NARA:getIndstrytyBaseLawrgltInfoList:syncRunId=5:page=1\",\n"
    "      \"fetchedAt\" : \"2030-01-01T00:00Z\",\n"
    "      \"syncRunId\" : 5,\n"
    "      \"pageNo\" : 1,\n"
    "      \"requestParams\" : {\n"
    "        \"pageNo\" : 1,\n"
    "        \"numOfRows\" : 1,\n"
    "        \"type\" : \"json\",\n"
    "        \"snapshotDate\" : \"2030-01-01\"\n"
    "      },\n"
    "      \"payloadJson\" : {\n"
    "        \"response\" : {\n"
    "          \"header\" : {\n"
    "            \"resultCode\" : \"00\"\n"
    "          },\n"
    "          \"body\" : {\n"
    "            \"pageNo\" : 1,\n"
    "            \"numOfRows\" : 1,\n"
    "            \"totalCount\" : 1,\n"
    "            \"items\" : [ {\n"
    "              \"indstrytyCd\" : \"M260A\",\n"
    "              \"indstrytyNm\" : \"A\",\n"
    "              \"inclsnLcns\" : \"[1^M260A^A^M260B^B],[2^M260A^A^M260X^]\"\n"
    "            } ]\n"
    "          }\n"
    "        }\n"
    "      }\n"
    "    },\n"
    "    \"response\" : {\n"
    "      \"httpStatus\" : 200,\n"
    "      \"envelope\" : {\n"
    "        \"isSuccess\" : true,\n"
    "        \"data\" : {\n"
    "          \"sourcePayloadId\" : 5,\n"
    "          \"requestKey\" : \"NARA:getIndstrytyBaseLawrgltInfoList:syncRunId=5:page=1\",\n"
    "          \"status\" : \"RECEIVED\",\n"
    "          \"receivedItemCount\" : 1,\n"
    "          \"processedItemCount\" : 0,\n"
    "          \"failedItemCount\" : 0,\n"
    "          \"insertedCount\" : 0,\n"
    "          \"updatedCount\" : 0,\n"
    "          \"skippedCount\" : 0,\n"
    "          \"duplicate\" : false,\n"
    "          \"processingJobId\" : 5,\n"
    "          \"syncRunId\" : 5,\n"
    "          \"pageNo\" : 1,\n"
    "          \"relationPublicationStatus\" : \"WAITING_FOR_RUN\"\n"
    "        }\n"
    "      }\n"
    "    }\n"
    "  }, {\n"
    "    \"id\" : \"v3_partial\",\n"
    "    \"evidence\" : \"actual_backend_http\",\n"
    "    \"method\" : \"POST\",\n"
    "    \"path\" : \"/internal/v1/nara/industry-master/sync-runs/5/completion\",\n"
    "    \"auth\" : \"internal\",\n"
    "    \"requestJson\" : {\n"
    "      \"expectedRunRevision\" : 8\n"
    "    },\n"
    "    \"response\" : {\n"
    "      \"httpStatus\" : 200,\n"
    "      \"envelope\" : {\n"
    "        \"isSuccess\" : true,\n"
    "        \"data\" : {\n"
    "          \"syncRunId\" : 5,\n"
    "          \"producerRunKey\" : \"synthetic-mat267-partial\",\n"
    "          \"runRevision\" : 8,\n"
    "          \"runStatus\" : \"PARTIALLY_APPLIED\",\n"
    "          \"relationPublicationStatus\" : \"PARTIALLY_COMMITTED\",\n"
    "          \"totalCount\" : 1,\n"
    "          \"expectedPageCount\" : 1,\n"
    "          \"sourcePayloadCount\" : 1,\n"
    "          \"missingPageCount\" : 0,\n"
    "          \"pendingPayloadCount\" : 0,\n"
    "          \"processedPayloadCount\" : 0,\n"
    "          \"partiallyProcessedPayloadCount\" : 1,\n"
    "          \"failedPayloadCount\" : 0,\n"
    "          \"finalUnresolvedItemCount\" : 0,\n"
    "          \"finalDeferredRelationItemCount\" : 1,\n"
    "          \"resolvedNameCount\" : 0,\n"
    "          \"addedRelationCount\" : 1,\n"
    "          \"updatedRelationCount\" : 0,\n"
    "          \"deactivatedRelationCount\" : 0,\n"
    "          \"acceptedRelationPairCount\" : 1\n"
    "        }\n"
    "      }\n"
    "    }\n"
    "  }, {\n"
    "    \"id\" : \"partial_get\",\n"
    "    \"evidence\" : \"actual_backend_http\",\n"
    "    \"method\" : \"GET\",\n"
    "    \"path\" : \"/internal/v1/nara/industry-master/sync-runs/5\",\n"
    "    \"auth\" : \"internal\",\n"
    "    \"requestJson\" : null,\n"
    "    \"response\" : {\n"
    "      \"httpStatus\" : 200,\n"
    "      \"envelope\" : {\n"
    "        \"isSuccess\" : true,\n"
    "        \"data\" : {\n"
    "          \"syncRunId\" : 5,\n"
    "          \"producerRunKey\" : \"synthetic-mat267-partial\",\n"
    "          \"runRevision\" : 8,\n"
    "          \"runStatus\" : \"PARTIALLY_APPLIED\",\n"
    "          \"relationPublicationStatus\" : \"PARTIALLY_COMMITTED\",\n"
    "          \"totalCount\" : 1,\n"
    "          \"expectedPageCount\" : 1,\n"
    "          \"sourcePayloadCount\" : 1,\n"
    "          \"missingPageCount\" : 0,\n"
    "          \"pendingPayloadCount\" : 0,\n"
    "          \"processedPayloadCount\" : 0,\n"
    "          \"partiallyProcessedPayloadCount\" : 1,\n"
    "          \"failedPayloadCount\" : 0,\n"
    "          \"finalUnresolvedItemCount\" : 0,\n"
    "          \"finalDeferredRelationItemCount\" : 1,\n"
    "          \"resolvedNameCount\" : 0,\n"
    "          \"addedRelationCount\" : 1,\n"
    "          \"updatedRelationCount\" : 0,\n"
    "          \"deactivatedRelationCount\" : 0,\n"
    "          \"acceptedRelationPairCount\" : 1\n"
    "        }\n"
    "      }\n"
    "    }\n"
    "  }, {\n"
    "    \"id\" : \"partial_replay\",\n"
    "    \"evidence\" : \"actual_backend_http\",\n"
    "    \"method\" : \"POST\",\n"
    "    \"path\" : \"/internal/v1/nara/industry-master/sync-runs/5/completion\",\n"
    "    \"auth\" : \"internal\",\n"
    "    \"requestJson\" : {\n"
    "      \"expectedRunRevision\" : 0\n"
    "    },\n"
    "    \"response\" : {\n"
    "      \"httpStatus\" : 200,\n"
    "      \"envelope\" : {\n"
    "        \"isSuccess\" : true,\n"
    "        \"data\" : {\n"
    "          \"syncRunId\" : 5,\n"
    "          \"producerRunKey\" : \"synthetic-mat267-partial\",\n"
    "          \"runRevision\" : 8,\n"
    "          \"runStatus\" : \"PARTIALLY_APPLIED\",\n"
    "          \"relationPublicationStatus\" : \"PARTIALLY_COMMITTED\",\n"
    "          \"totalCount\" : 1,\n"
    "          \"expectedPageCount\" : 1,\n"
    "          \"sourcePayloadCount\" : 1,\n"
    "          \"missingPageCount\" : 0,\n"
    "          \"pendingPayloadCount\" : 0,\n"
    "          \"processedPayloadCount\" : 0,\n"
    "          \"partiallyProcessedPayloadCount\" : 1,\n"
    "          \"failedPayloadCount\" : 0,\n"
    "          \"finalUnresolvedItemCount\" : 0,\n"
    "          \"finalDeferredRelationItemCount\" : 1,\n"
    "          \"resolvedNameCount\" : 0,\n"
    "          \"addedRelationCount\" : 1,\n"
    "          \"updatedRelationCount\" : 0,\n"
    "          \"deactivatedRelationCount\" : 0,\n"
    "          \"acceptedRelationPairCount\" : 1\n"
    "        }\n"
    "      }\n"
    "    }\n"
    "  }, {\n"
    "    \"id\" : \"partial_duplicate_ingest\",\n"
    "    \"evidence\" : \"actual_backend_http\",\n"
    "    \"method\" : \"POST\",\n"
    "    \"path\" : \"/internal/v1/nara/industry-master/source-payloads/ingest\",\n"
    "    \"auth\" : \"internal\",\n"
    "    \"requestJson\" : {\n"
    "      \"source\" : \"NARA\",\n"
    "      \"operation\" : \"getIndstrytyBaseLawrgltInfoList\",\n"
    "      \"requestKey\" : \"NARA:getIndstrytyBaseLawrgltInfoList:syncRunId=5:page=1\",\n"
    "      \"fetchedAt\" : \"2030-01-01T00:00Z\",\n"
    "      \"syncRunId\" : 5,\n"
    "      \"pageNo\" : 1,\n"
    "      \"requestParams\" : {\n"
    "        \"pageNo\" : 1,\n"
    "        \"numOfRows\" : 1,\n"
    "        \"type\" : \"json\",\n"
    "        \"snapshotDate\" : \"2030-01-01\"\n"
    "      },\n"
    "      \"payloadJson\" : {\n"
    "        \"response\" : {\n"
    "          \"header\" : {\n"
    "            \"resultCode\" : \"00\"\n"
    "          },\n"
    "          \"body\" : {\n"
    "            \"pageNo\" : 1,\n"
    "            \"numOfRows\" : 1,\n"
    "            \"totalCount\" : 1,\n"
    "            \"items\" : [ {\n"
    "              \"indstrytyCd\" : \"M260A\",\n"
    "              \"indstrytyNm\" : \"A\",\n"
    "              \"inclsnLcns\" : \"[1^M260A^A^M260B^B],[2^M260A^A^M260X^]\"\n"
    "            } ]\n"
    "          }\n"
    "        }\n"
    "      }\n"
    "    },\n"
    "    \"response\" : {\n"
    "      \"httpStatus\" : 200,\n"
    "      \"envelope\" : {\n"
    "        \"isSuccess\" : true,\n"
    "        \"data\" : {\n"
    "          \"sourcePayloadId\" : 5,\n"
    "          \"requestKey\" : \"NARA:getIndstrytyBaseLawrgltInfoList:syncRunId=5:page=1\",\n"
    "          \"status\" : \"PARTIALLY_PROCESSED\",\n"
    "          \"receivedItemCount\" : 1,\n"
    "          \"processedItemCount\" : 0,\n"
    "          \"failedItemCount\" : 1,\n"
    "          \"insertedCount\" : 0,\n"
    "          \"updatedCount\" : 1,\n"
    "          \"skippedCount\" : 0,\n"
    "          \"duplicate\" : true,\n"
    "          \"processingJobId\" : 5,\n"
    "          \"syncRunId\" : 5,\n"
    "          \"pageNo\" : 1,\n"
    "          \"relationPublicationStatus\" : \"PARTIALLY_COMMITTED\"\n"
    "        }\n"
    "      }\n"
    "    }\n"
    "  }, {\n"
    "    \"id\" : \"worker_failures\",\n"
    "    \"evidence\" : \"actual_backend_http\",\n"
    "    \"method\" : \"GET\",\n"
    "    \"path\" : \"/internal/v1/nara/industry-master/source-payloads/5/processing-attempts/5/failures\",\n"
    "    \"auth\" : \"internal\",\n"
    "    \"requestJson\" : null,\n"
    "    \"response\" : {\n"
    "      \"httpStatus\" : 200,\n"
    "      \"envelope\" : {\n"
    "        \"isSuccess\" : true,\n"
    "        \"data\" : {\n"
    "          \"items\" : [ {\n"
    "            \"failureId\" : 2,\n"
    "            \"itemIndex\" : 0,\n"
    "            \"groupIndex\" : 2,\n"
    "            \"scope\" : \"RELATION\",\n"
    "            \"errorCode\" : \"MISSING_RELATION_NAME\",\n"
    "            \"errorField\" : \"includedIndustryName\"\n"
    "          } ],\n"
    "          \"nextCursor\" : null\n"
    "        }\n"
    "      }\n"
    "    }\n"
    "  }, {\n"
    "    \"id\" : \"validation_failures\",\n"
    "    \"evidence\" : \"actual_backend_http\",\n"
    "    \"method\" : \"GET\",\n"
    "    \"path\" : "
    "\"/internal/v1/nara/industry-master/source-payloads/5/processing-attempts/5/failures?validationRevision=8\",\n"
    "    \"auth\" : \"internal\",\n"
    "    \"requestJson\" : null,\n"
    "    \"response\" : {\n"
    "      \"httpStatus\" : 200,\n"
    "      \"envelope\" : {\n"
    "        \"isSuccess\" : true,\n"
    "        \"data\" : {\n"
    "          \"items\" : [ {\n"
    "            \"failureId\" : 3,\n"
    "            \"itemIndex\" : 0,\n"
    "            \"groupIndex\" : 2,\n"
    "            \"scope\" : \"RELATION\",\n"
    "            \"errorCode\" : \"MISSING_RELATION_NAME\",\n"
    "            \"errorField\" : \"includedIndustryName\"\n"
    "          } ],\n"
    "          \"nextCursor\" : null\n"
    "        }\n"
    "      }\n"
    "    }\n"
    "  }, {\n"
    "    \"id\" : \"wrong_validation_revision\",\n"
    "    \"evidence\" : \"actual_backend_http\",\n"
    "    \"method\" : \"GET\",\n"
    "    \"path\" : "
    "\"/internal/v1/nara/industry-master/source-payloads/5/processing-attempts/5/failures?validationRevision=0\",\n"
    "    \"auth\" : \"internal\",\n"
    "    \"requestJson\" : null,\n"
    "    \"response\" : {\n"
    "      \"httpStatus\" : 409,\n"
    "      \"envelope\" : {\n"
    "        \"isSuccess\" : false,\n"
    "        \"code\" : \"I011\",\n"
    "        \"message\" : \"업종 수집 검산 입력이 변경되었습니다.\"\n"
    "      }\n"
    "    }\n"
    "  }, {\n"
    "    \"id\" : \"invalid_validation_revision\",\n"
    "    \"evidence\" : \"actual_backend_http\",\n"
    "    \"method\" : \"GET\",\n"
    "    \"path\" : "
    "\"/internal/v1/nara/industry-master/source-payloads/5/processing-attempts/5/failures?validationRevision=true\",\n"
    "    \"auth\" : \"internal\",\n"
    "    \"requestJson\" : null,\n"
    "    \"response\" : {\n"
    "      \"httpStatus\" : 400,\n"
    "      \"envelope\" : {\n"
    "        \"isSuccess\" : false,\n"
    "        \"code\" : \"I004\",\n"
    "        \"message\" : \"업종 수집 요청 형식이 올바르지 않습니다.\"\n"
    "      }\n"
    "    }\n"
    "  }, {\n"
    "    \"id\" : \"failure_size_limit\",\n"
    "    \"evidence\" : \"actual_backend_http\",\n"
    "    \"method\" : \"GET\",\n"
    "    \"path\" : \"/internal/v1/nara/industry-master/source-payloads/5/processing-attempts/5/failures?"
    "validationRevision=8&"
    "size=201\",\n"
    "    \"auth\" : \"internal\",\n"
    "    \"requestJson\" : null,\n"
    "    \"response\" : {\n"
    "      \"httpStatus\" : 400,\n"
    "      \"envelope\" : {\n"
    "        \"isSuccess\" : false,\n"
    "        \"code\" : \"I004\",\n"
    "        \"message\" : \"업종 수집 요청 형식이 올바르지 않습니다.\"\n"
    "      }\n"
    "    }\n"
    "  }, {\n"
    "    \"id\" : \"invalid_failure_cursor\",\n"
    "    \"evidence\" : \"actual_backend_http\",\n"
    "    \"method\" : \"GET\",\n"
    "    \"path\" : \"/internal/v1/nara/industry-master/source-payloads/5/processing-attempts/5/failures?"
    "validationRevision=8&afterFailureId=0\",\n"
    "    \"auth\" : \"internal\",\n"
    "    \"requestJson\" : null,\n"
    "    \"response\" : {\n"
    "      \"httpStatus\" : 400,\n"
    "      \"envelope\" : {\n"
    "        \"isSuccess\" : false,\n"
    "        \"code\" : \"I004\",\n"
    "        \"message\" : \"업종 수집 요청 형식이 올바르지 않습니다.\"\n"
    "      }\n"
    "    }\n"
    "  }, {\n"
    "    \"id\" : \"validation_requires_internal_auth\",\n"
    "    \"evidence\" : \"actual_backend_http\",\n"
    "    \"method\" : \"GET\",\n"
    "    \"path\" : "
    "\"/internal/v1/nara/industry-master/source-payloads/5/processing-attempts/5/failures?validationRevision=8\",\n"
    "    \"auth\" : \"none\",\n"
    "    \"requestJson\" : null,\n"
    "    \"response\" : {\n"
    "      \"httpStatus\" : 401,\n"
    "      \"envelope\" : {\n"
    "        \"isSuccess\" : false,\n"
    "        \"code\" : \"C004\",\n"
    "        \"message\" : \"인증이 필요합니다.\"\n"
    "      }\n"
    "    }\n"
    "  }, {\n"
    "    \"id\" : \"unchanged_register\",\n"
    "    \"evidence\" : \"actual_backend_http\",\n"
    "    \"method\" : \"POST\",\n"
    "    \"path\" : \"/internal/v1/nara/industry-master/sync-runs\",\n"
    "    \"auth\" : \"internal\",\n"
    "    \"requestJson\" : {\n"
    "      \"producerRunKey\" : \"synthetic-mat267-unchanged\",\n"
    "      \"scope\" : \"FULL\",\n"
    "      \"firstPageNo\" : 1,\n"
    "      \"numOfRows\" : 1,\n"
    "      \"source\" : \"NARA\",\n"
    "      \"operation\" : \"getIndstrytyBaseLawrgltInfoList\",\n"
    "      \"requestParams\" : {\n"
    "        \"type\" : \"json\"\n"
    "      }\n"
    "    },\n"
    "    \"response\" : {\n"
    "      \"httpStatus\" : 200,\n"
    "      \"envelope\" : {\n"
    "        \"isSuccess\" : true,\n"
    "        \"data\" : {\n"
    "          \"syncRunId\" : 6,\n"
    "          \"producerRunKey\" : \"synthetic-mat267-unchanged\",\n"
    "          \"previousAppliedRunId\" : 5\n"
    "        }\n"
    "      }\n"
    "    }\n"
    "  }, {\n"
    "    \"id\" : \"v3_unchanged_partial\",\n"
    "    \"evidence\" : \"actual_backend_http\",\n"
    "    \"method\" : \"POST\",\n"
    "    \"path\" : \"/internal/v1/nara/industry-master/sync-runs/6/completion\",\n"
    "    \"auth\" : \"internal\",\n"
    "    \"requestJson\" : {\n"
    "      \"expectedRunRevision\" : 8\n"
    "    },\n"
    "    \"response\" : {\n"
    "      \"httpStatus\" : 200,\n"
    "      \"envelope\" : {\n"
    "        \"isSuccess\" : true,\n"
    "        \"data\" : {\n"
    "          \"syncRunId\" : 6,\n"
    "          \"producerRunKey\" : \"synthetic-mat267-unchanged\",\n"
    "          \"runRevision\" : 8,\n"
    "          \"runStatus\" : \"PARTIALLY_APPLIED\",\n"
    "          \"relationPublicationStatus\" : \"PARTIALLY_COMMITTED\",\n"
    "          \"totalCount\" : 1,\n"
    "          \"expectedPageCount\" : 1,\n"
    "          \"sourcePayloadCount\" : 1,\n"
    "          \"missingPageCount\" : 0,\n"
    "          \"pendingPayloadCount\" : 0,\n"
    "          \"processedPayloadCount\" : 0,\n"
    "          \"partiallyProcessedPayloadCount\" : 1,\n"
    "          \"failedPayloadCount\" : 0,\n"
    "          \"finalUnresolvedItemCount\" : 0,\n"
    "          \"finalDeferredRelationItemCount\" : 1,\n"
    "          \"resolvedNameCount\" : 0,\n"
    "          \"addedRelationCount\" : 0,\n"
    "          \"updatedRelationCount\" : 0,\n"
    "          \"deactivatedRelationCount\" : 0,\n"
    "          \"acceptedRelationPairCount\" : 1\n"
    "        }\n"
    "      }\n"
    "    }\n"
    "  }, {\n"
    "    \"id\" : \"relations_blocked_register\",\n"
    "    \"evidence\" : \"actual_backend_http\",\n"
    "    \"method\" : \"POST\",\n"
    "    \"path\" : \"/internal/v1/nara/industry-master/sync-runs\",\n"
    "    \"auth\" : \"internal\",\n"
    "    \"requestJson\" : {\n"
    "      \"producerRunKey\" : \"synthetic-mat267-relations_blocked\",\n"
    "      \"scope\" : \"FULL\",\n"
    "      \"firstPageNo\" : 1,\n"
    "      \"numOfRows\" : 1,\n"
    "      \"source\" : \"NARA\",\n"
    "      \"operation\" : \"getIndstrytyBaseLawrgltInfoList\",\n"
    "      \"requestParams\" : {\n"
    "        \"type\" : \"json\"\n"
    "      }\n"
    "    },\n"
    "    \"response\" : {\n"
    "      \"httpStatus\" : 200,\n"
    "      \"envelope\" : {\n"
    "        \"isSuccess\" : true,\n"
    "        \"data\" : {\n"
    "          \"syncRunId\" : 7,\n"
    "          \"producerRunKey\" : \"synthetic-mat267-relations_blocked\",\n"
    "          \"previousAppliedRunId\" : 6\n"
    "        }\n"
    "      }\n"
    "    }\n"
    "  }, {\n"
    "    \"id\" : \"v3_zero_accepted_blocked\",\n"
    "    \"evidence\" : \"actual_backend_http\",\n"
    "    \"method\" : \"POST\",\n"
    "    \"path\" : \"/internal/v1/nara/industry-master/sync-runs/7/completion\",\n"
    "    \"auth\" : \"internal\",\n"
    "    \"requestJson\" : {\n"
    "      \"expectedRunRevision\" : 8\n"
    "    },\n"
    "    \"response\" : {\n"
    "      \"httpStatus\" : 200,\n"
    "      \"envelope\" : {\n"
    "        \"isSuccess\" : true,\n"
    "        \"data\" : {\n"
    "          \"syncRunId\" : 7,\n"
    "          \"producerRunKey\" : \"synthetic-mat267-relations_blocked\",\n"
    "          \"runRevision\" : 8,\n"
    "          \"runStatus\" : \"BLOCKED\",\n"
    "          \"relationPublicationStatus\" : \"BLOCKED\",\n"
    "          \"totalCount\" : 1,\n"
    "          \"expectedPageCount\" : 1,\n"
    "          \"sourcePayloadCount\" : 1,\n"
    "          \"missingPageCount\" : 0,\n"
    "          \"pendingPayloadCount\" : 0,\n"
    "          \"processedPayloadCount\" : 0,\n"
    "          \"partiallyProcessedPayloadCount\" : 1,\n"
    "          \"failedPayloadCount\" : 0,\n"
    "          \"finalUnresolvedItemCount\" : 0,\n"
    "          \"finalDeferredRelationItemCount\" : 1,\n"
    "          \"resolvedNameCount\" : 0,\n"
    "          \"addedRelationCount\" : null,\n"
    "          \"updatedRelationCount\" : null,\n"
    "          \"deactivatedRelationCount\" : null,\n"
    "          \"acceptedRelationPairCount\" : 0\n"
    "        }\n"
    "      }\n"
    "    }\n"
    "  }, {\n"
    "    \"id\" : \"blocked_revision_replay\",\n"
    "    \"evidence\" : \"actual_backend_http\",\n"
    "    \"method\" : \"POST\",\n"
    "    \"path\" : \"/internal/v1/nara/industry-master/sync-runs/7/completion\",\n"
    "    \"auth\" : \"internal\",\n"
    "    \"requestJson\" : {\n"
    "      \"expectedRunRevision\" : 8\n"
    "    },\n"
    "    \"response\" : {\n"
    "      \"httpStatus\" : 200,\n"
    "      \"envelope\" : {\n"
    "        \"isSuccess\" : true,\n"
    "        \"data\" : {\n"
    "          \"syncRunId\" : 7,\n"
    "          \"producerRunKey\" : \"synthetic-mat267-relations_blocked\",\n"
    "          \"runRevision\" : 8,\n"
    "          \"runStatus\" : \"BLOCKED\",\n"
    "          \"relationPublicationStatus\" : \"BLOCKED\",\n"
    "          \"totalCount\" : 1,\n"
    "          \"expectedPageCount\" : 1,\n"
    "          \"sourcePayloadCount\" : 1,\n"
    "          \"missingPageCount\" : 0,\n"
    "          \"pendingPayloadCount\" : 0,\n"
    "          \"processedPayloadCount\" : 0,\n"
    "          \"partiallyProcessedPayloadCount\" : 1,\n"
    "          \"failedPayloadCount\" : 0,\n"
    "          \"finalUnresolvedItemCount\" : 0,\n"
    "          \"finalDeferredRelationItemCount\" : 1,\n"
    "          \"resolvedNameCount\" : 0,\n"
    "          \"addedRelationCount\" : null,\n"
    "          \"updatedRelationCount\" : null,\n"
    "          \"deactivatedRelationCount\" : null,\n"
    "          \"acceptedRelationPairCount\" : 0\n"
    "        }\n"
    "      }\n"
    "    }\n"
    "  }, {\n"
    "    \"id\" : \"conflict_register\",\n"
    "    \"evidence\" : \"actual_backend_http\",\n"
    "    \"method\" : \"POST\",\n"
    "    \"path\" : \"/internal/v1/nara/industry-master/sync-runs\",\n"
    "    \"auth\" : \"internal\",\n"
    "    \"requestJson\" : {\n"
    "      \"producerRunKey\" : \"synthetic-mat267-conflict\",\n"
    "      \"scope\" : \"FULL\",\n"
    "      \"firstPageNo\" : 1,\n"
    "      \"numOfRows\" : 1,\n"
    "      \"source\" : \"NARA\",\n"
    "      \"operation\" : \"getIndstrytyBaseLawrgltInfoList\",\n"
    "      \"requestParams\" : {\n"
    "        \"type\" : \"json\"\n"
    "      }\n"
    "    },\n"
    "    \"response\" : {\n"
    "      \"httpStatus\" : 200,\n"
    "      \"envelope\" : {\n"
    "        \"isSuccess\" : true,\n"
    "        \"data\" : {\n"
    "          \"syncRunId\" : 8,\n"
    "          \"producerRunKey\" : \"synthetic-mat267-conflict\",\n"
    "          \"previousAppliedRunId\" : 6\n"
    "        }\n"
    "      }\n"
    "    }\n"
    "  }, {\n"
    "    \"id\" : \"all_workers_processed_cross_page_conflict\",\n"
    "    \"evidence\" : \"actual_backend_http\",\n"
    "    \"method\" : \"POST\",\n"
    "    \"path\" : \"/internal/v1/nara/industry-master/sync-runs/8/completion\",\n"
    "    \"auth\" : \"internal\",\n"
    "    \"requestJson\" : {\n"
    "      \"expectedRunRevision\" : 16\n"
    "    },\n"
    "    \"response\" : {\n"
    "      \"httpStatus\" : 200,\n"
    "      \"envelope\" : {\n"
    "        \"isSuccess\" : true,\n"
    "        \"data\" : {\n"
    "          \"syncRunId\" : 8,\n"
    "          \"producerRunKey\" : \"synthetic-mat267-conflict\",\n"
    "          \"runRevision\" : 16,\n"
    "          \"runStatus\" : \"PARTIALLY_APPLIED\",\n"
    "          \"relationPublicationStatus\" : \"PARTIALLY_COMMITTED\",\n"
    "          \"totalCount\" : 2,\n"
    "          \"expectedPageCount\" : 2,\n"
    "          \"sourcePayloadCount\" : 2,\n"
    "          \"missingPageCount\" : 0,\n"
    "          \"pendingPayloadCount\" : 0,\n"
    "          \"processedPayloadCount\" : 2,\n"
    "          \"partiallyProcessedPayloadCount\" : 0,\n"
    "          \"failedPayloadCount\" : 0,\n"
    "          \"finalUnresolvedItemCount\" : 0,\n"
    "          \"finalDeferredRelationItemCount\" : 2,\n"
    "          \"resolvedNameCount\" : 0,\n"
    "          \"addedRelationCount\" : 1,\n"
    "          \"updatedRelationCount\" : 0,\n"
    "          \"deactivatedRelationCount\" : 0,\n"
    "          \"acceptedRelationPairCount\" : 1\n"
    "        }\n"
    "      }\n"
    "    }\n"
    "  }, {\n"
    "    \"id\" : \"conflict_failures_first\",\n"
    "    \"evidence\" : \"actual_backend_http\",\n"
    "    \"method\" : \"GET\",\n"
    "    \"path\" : \"/internal/v1/nara/industry-master/source-payloads/8/processing-attempts/8/failures?"
    "validationRevision=16&size=1\",\n"
    "    \"auth\" : \"internal\",\n"
    "    \"requestJson\" : null,\n"
    "    \"response\" : {\n"
    "      \"httpStatus\" : 200,\n"
    "      \"envelope\" : {\n"
    "        \"isSuccess\" : true,\n"
    "        \"data\" : {\n"
    "          \"items\" : [ {\n"
    "            \"failureId\" : 8,\n"
    "            \"itemIndex\" : 0,\n"
    "            \"groupIndex\" : 1,\n"
    "            \"scope\" : \"RELATION\",\n"
    "            \"errorCode\" : \"RELATION_PAIR_NAME_CONFLICT\",\n"
    "            \"errorField\" : \"inclsnLcns\"\n"
    "          } ],\n"
    "          \"nextCursor\" : 8\n"
    "        }\n"
    "      }\n"
    "    }\n"
    "  }, {\n"
    "    \"id\" : \"conflict_failures_next\",\n"
    "    \"evidence\" : \"actual_backend_http\",\n"
    "    \"method\" : \"GET\",\n"
    "    \"path\" : \"/internal/v1/nara/industry-master/source-payloads/8/processing-attempts/8/failures?"
    "validationRevision=16&size=1&afterFailureId=8\",\n"
    "    \"auth\" : \"internal\",\n"
    "    \"requestJson\" : null,\n"
    "    \"response\" : {\n"
    "      \"httpStatus\" : 200,\n"
    "      \"envelope\" : {\n"
    "        \"isSuccess\" : true,\n"
    "        \"data\" : {\n"
    "          \"items\" : [ {\n"
    "            \"failureId\" : 9,\n"
    "            \"itemIndex\" : 0,\n"
    "            \"groupIndex\" : 2,\n"
    "            \"scope\" : \"RELATION\",\n"
    "            \"errorCode\" : \"RELATION_PAIR_NAME_CONFLICT\",\n"
    "            \"errorField\" : \"inclsnLcns\"\n"
    "          } ],\n"
    "          \"nextCursor\" : null\n"
    "        }\n"
    "      }\n"
    "    }\n"
    "  }, {\n"
    "    \"id\" : \"foreign_job_failure_error\",\n"
    "    \"evidence\" : \"actual_backend_http\",\n"
    "    \"method\" : \"GET\",\n"
    "    \"path\" : "
    "\"/internal/v1/nara/industry-master/source-payloads/8/processing-attempts/9/failures?validationRevision=16\",\n"
    "    \"auth\" : \"internal\",\n"
    "    \"requestJson\" : null,\n"
    "    \"response\" : {\n"
    "      \"httpStatus\" : 404,\n"
    "      \"envelope\" : {\n"
    "        \"isSuccess\" : false,\n"
    "        \"code\" : \"I008\",\n"
    "        \"message\" : \"해당 원문의 처리 시도가 없습니다.\"\n"
    "      }\n"
    "    }\n"
    "  }, {\n"
    "    \"id\" : \"next_partial_baseline_register\",\n"
    "    \"evidence\" : \"actual_backend_http\",\n"
    "    \"method\" : \"POST\",\n"
    "    \"path\" : \"/internal/v1/nara/industry-master/sync-runs\",\n"
    "    \"auth\" : \"internal\",\n"
    "    \"requestJson\" : {\n"
    "      \"producerRunKey\" : \"synthetic-mat267-next_partial_baseline\",\n"
    "      \"scope\" : \"FULL\",\n"
    "      \"firstPageNo\" : 1,\n"
    "      \"numOfRows\" : 1,\n"
    "      \"source\" : \"NARA\",\n"
    "      \"operation\" : \"getIndstrytyBaseLawrgltInfoList\",\n"
    "      \"requestParams\" : {\n"
    "        \"type\" : \"json\"\n"
    "      }\n"
    "    },\n"
    "    \"response\" : {\n"
    "      \"httpStatus\" : 200,\n"
    "      \"envelope\" : {\n"
    "        \"isSuccess\" : true,\n"
    "        \"data\" : {\n"
    "          \"syncRunId\" : 9,\n"
    "          \"producerRunKey\" : \"synthetic-mat267-next_partial_baseline\",\n"
    "          \"previousAppliedRunId\" : 8\n"
    "        }\n"
    "      }\n"
    "    }\n"
    "  }, {\n"
    "    \"id\" : \"legacy_blocked_register\",\n"
    "    \"evidence\" : \"actual_backend_http\",\n"
    "    \"method\" : \"POST\",\n"
    "    \"path\" : \"/internal/v1/nara/industry-master/sync-runs\",\n"
    "    \"auth\" : \"internal\",\n"
    "    \"requestJson\" : {\n"
    "      \"producerRunKey\" : \"synthetic-mat267-legacy_blocked\",\n"
    "      \"scope\" : \"FULL\",\n"
    "      \"firstPageNo\" : 1,\n"
    "      \"numOfRows\" : 1,\n"
    "      \"source\" : \"NARA\",\n"
    "      \"operation\" : \"getIndstrytyBaseLawrgltInfoList\",\n"
    "      \"requestParams\" : {\n"
    "        \"type\" : \"json\"\n"
    "      }\n"
    "    },\n"
    "    \"response\" : {\n"
    "      \"httpStatus\" : 200,\n"
    "      \"envelope\" : {\n"
    "        \"isSuccess\" : true,\n"
    "        \"data\" : {\n"
    "          \"syncRunId\" : 10,\n"
    "          \"producerRunKey\" : \"synthetic-mat267-legacy_blocked\",\n"
    "          \"previousAppliedRunId\" : 8\n"
    "        }\n"
    "      }\n"
    "    }\n"
    "  }, {\n"
    "    \"id\" : \"legacy_v2_blocked_null\",\n"
    "    \"evidence\" : \"actual_backend_http\",\n"
    "    \"method\" : \"GET\",\n"
    "    \"path\" : \"/internal/v1/nara/industry-master/sync-runs/10\",\n"
    "    \"auth\" : \"internal\",\n"
    "    \"requestJson\" : null,\n"
    "    \"response\" : {\n"
    "      \"httpStatus\" : 200,\n"
    "      \"envelope\" : {\n"
    "        \"isSuccess\" : true,\n"
    "        \"data\" : {\n"
    "          \"syncRunId\" : 10,\n"
    "          \"producerRunKey\" : \"synthetic-mat267-legacy_blocked\",\n"
    "          \"runRevision\" : 8,\n"
    "          \"runStatus\" : \"BLOCKED\",\n"
    "          \"relationPublicationStatus\" : \"BLOCKED\",\n"
    "          \"totalCount\" : 0,\n"
    "          \"expectedPageCount\" : 1,\n"
    "          \"sourcePayloadCount\" : 1,\n"
    "          \"missingPageCount\" : 0,\n"
    "          \"pendingPayloadCount\" : 0,\n"
    "          \"processedPayloadCount\" : 1,\n"
    "          \"partiallyProcessedPayloadCount\" : 0,\n"
    "          \"failedPayloadCount\" : 0,\n"
    "          \"finalUnresolvedItemCount\" : 0,\n"
    "          \"finalDeferredRelationItemCount\" : 0,\n"
    "          \"resolvedNameCount\" : 0,\n"
    "          \"addedRelationCount\" : null,\n"
    "          \"updatedRelationCount\" : null,\n"
    "          \"deactivatedRelationCount\" : null,\n"
    "          \"acceptedRelationPairCount\" : null\n"
    "        }\n"
    "      }\n"
    "    }\n"
    "  }, {\n"
    "    \"id\" : \"legacy_v2_validation_query_error\",\n"
    "    \"evidence\" : \"actual_backend_http\",\n"
    "    \"method\" : \"GET\",\n"
    "    \"path\" : "
    "\"/internal/v1/nara/industry-master/source-payloads/10/processing-attempts/10/failures?validationRevision=8\",\n"
    "    \"auth\" : \"internal\",\n"
    "    \"requestJson\" : null,\n"
    "    \"response\" : {\n"
    "      \"httpStatus\" : 400,\n"
    "      \"envelope\" : {\n"
    "        \"isSuccess\" : false,\n"
    "        \"code\" : \"I004\",\n"
    "        \"message\" : \"업종 수집 요청 형식이 올바르지 않습니다.\"\n"
    "      }\n"
    "    }\n"
    "  }, {\n"
    "    \"id\" : \"legacy_full_register\",\n"
    "    \"evidence\" : \"actual_backend_http\",\n"
    "    \"method\" : \"POST\",\n"
    "    \"path\" : \"/internal/v1/nara/industry-master/sync-runs\",\n"
    "    \"auth\" : \"internal\",\n"
    "    \"requestJson\" : {\n"
    "      \"producerRunKey\" : \"synthetic-mat267-legacy_full\",\n"
    "      \"scope\" : \"FULL\",\n"
    "      \"firstPageNo\" : 1,\n"
    "      \"numOfRows\" : 1,\n"
    "      \"source\" : \"NARA\",\n"
    "      \"operation\" : \"getIndstrytyBaseLawrgltInfoList\",\n"
    "      \"requestParams\" : {\n"
    "        \"type\" : \"json\"\n"
    "      }\n"
    "    },\n"
    "    \"response\" : {\n"
    "      \"httpStatus\" : 200,\n"
    "      \"envelope\" : {\n"
    "        \"isSuccess\" : true,\n"
    "        \"data\" : {\n"
    "          \"syncRunId\" : 11,\n"
    "          \"producerRunKey\" : \"synthetic-mat267-legacy_full\",\n"
    "          \"previousAppliedRunId\" : 8\n"
    "        }\n"
    "      }\n"
    "    }\n"
    "  }, {\n"
    "    \"id\" : \"legacy_v2_applied_null\",\n"
    "    \"evidence\" : \"actual_backend_http\",\n"
    "    \"method\" : \"GET\",\n"
    "    \"path\" : \"/internal/v1/nara/industry-master/sync-runs/11\",\n"
    "    \"auth\" : \"internal\",\n"
    "    \"requestJson\" : null,\n"
    "    \"response\" : {\n"
    "      \"httpStatus\" : 200,\n"
    "      \"envelope\" : {\n"
    "        \"isSuccess\" : true,\n"
    "        \"data\" : {\n"
    "          \"syncRunId\" : 11,\n"
    "          \"producerRunKey\" : \"synthetic-mat267-legacy_full\",\n"
    "          \"runRevision\" : 8,\n"
    "          \"runStatus\" : \"APPLIED\",\n"
    "          \"relationPublicationStatus\" : \"COMMITTED\",\n"
    "          \"totalCount\" : 1,\n"
    "          \"expectedPageCount\" : 1,\n"
    "          \"sourcePayloadCount\" : 1,\n"
    "          \"missingPageCount\" : 0,\n"
    "          \"pendingPayloadCount\" : 0,\n"
    "          \"processedPayloadCount\" : 1,\n"
    "          \"partiallyProcessedPayloadCount\" : 0,\n"
    "          \"failedPayloadCount\" : 0,\n"
    "          \"finalUnresolvedItemCount\" : 0,\n"
    "          \"finalDeferredRelationItemCount\" : 0,\n"
    "          \"resolvedNameCount\" : 0,\n"
    "          \"addedRelationCount\" : 0,\n"
    "          \"updatedRelationCount\" : 0,\n"
    "          \"deactivatedRelationCount\" : 0,\n"
    "          \"acceptedRelationPairCount\" : null\n"
    "        }\n"
    "      }\n"
    "    }\n"
    "  }, {\n"
    "    \"id\" : \"legacy_v2_applied_replay\",\n"
    "    \"evidence\" : \"actual_backend_http\",\n"
    "    \"method\" : \"POST\",\n"
    "    \"path\" : \"/internal/v1/nara/industry-master/sync-runs/11/completion\",\n"
    "    \"auth\" : \"internal\",\n"
    "    \"requestJson\" : {\n"
    "      \"expectedRunRevision\" : 0\n"
    "    },\n"
    "    \"response\" : {\n"
    "      \"httpStatus\" : 200,\n"
    "      \"envelope\" : {\n"
    "        \"isSuccess\" : true,\n"
    "        \"data\" : {\n"
    "          \"syncRunId\" : 11,\n"
    "          \"producerRunKey\" : \"synthetic-mat267-legacy_full\",\n"
    "          \"runRevision\" : 8,\n"
    "          \"runStatus\" : \"APPLIED\",\n"
    "          \"relationPublicationStatus\" : \"COMMITTED\",\n"
    "          \"totalCount\" : 1,\n"
    "          \"expectedPageCount\" : 1,\n"
    "          \"sourcePayloadCount\" : 1,\n"
    "          \"missingPageCount\" : 0,\n"
    "          \"pendingPayloadCount\" : 0,\n"
    "          \"processedPayloadCount\" : 1,\n"
    "          \"partiallyProcessedPayloadCount\" : 0,\n"
    "          \"failedPayloadCount\" : 0,\n"
    "          \"finalUnresolvedItemCount\" : 0,\n"
    "          \"finalDeferredRelationItemCount\" : 0,\n"
    "          \"resolvedNameCount\" : 0,\n"
    "          \"addedRelationCount\" : 0,\n"
    "          \"updatedRelationCount\" : 0,\n"
    "          \"deactivatedRelationCount\" : 0,\n"
    "          \"acceptedRelationPairCount\" : null\n"
    "        }\n"
    "      }\n"
    "    }\n"
    "  }, {\n"
    "    \"id\" : \"unlinked_validation_query_error\",\n"
    "    \"evidence\" : \"actual_backend_http\",\n"
    "    \"method\" : \"GET\",\n"
    "    \"path\" : "
    "\"/internal/v1/nara/industry-master/source-payloads/12/processing-attempts/12/failures?validationRevision=8\",\n"
    "    \"auth\" : \"internal\",\n"
    "    \"requestJson\" : null,\n"
    "    \"response\" : {\n"
    "      \"httpStatus\" : 400,\n"
    "      \"envelope\" : {\n"
    "        \"isSuccess\" : false,\n"
    "        \"code\" : \"I004\",\n"
    "        \"message\" : \"업종 수집 요청 형식이 올바르지 않습니다.\"\n"
    "      }\n"
    "    }\n"
    "  } ],\n"
    "  \"compatibilityCases\" : [ {\n"
    "    \"id\" : \"legacy_incomplete_absent\",\n"
    "    \"evidence\" : \"derived_legacy_compatibility\",\n"
    "    \"consumerAccept\" : true,\n"
    "    \"data\" : {\n"
    "      \"syncRunId\" : 1,\n"
    "      \"producerRunKey\" : \"synthetic-mat267-full\",\n"
    "      \"runRevision\" : 0,\n"
    "      \"runStatus\" : \"INCOMPLETE\",\n"
    "      \"relationPublicationStatus\" : \"WAITING_FOR_RUN\",\n"
    "      \"totalCount\" : null,\n"
    "      \"expectedPageCount\" : null,\n"
    "      \"sourcePayloadCount\" : 0,\n"
    "      \"missingPageCount\" : null,\n"
    "      \"pendingPayloadCount\" : 0,\n"
    "      \"processedPayloadCount\" : 0,\n"
    "      \"partiallyProcessedPayloadCount\" : 0,\n"
    "      \"failedPayloadCount\" : 0,\n"
    "      \"finalUnresolvedItemCount\" : null,\n"
    "      \"finalDeferredRelationItemCount\" : null,\n"
    "      \"resolvedNameCount\" : null,\n"
    "      \"addedRelationCount\" : null,\n"
    "      \"updatedRelationCount\" : null,\n"
    "      \"deactivatedRelationCount\" : null\n"
    "    }\n"
    "  }, {\n"
    "    \"id\" : \"legacy_incomplete_null\",\n"
    "    \"evidence\" : \"derived_legacy_compatibility\",\n"
    "    \"consumerAccept\" : true,\n"
    "    \"data\" : {\n"
    "      \"syncRunId\" : 1,\n"
    "      \"producerRunKey\" : \"synthetic-mat267-full\",\n"
    "      \"runRevision\" : 0,\n"
    "      \"runStatus\" : \"INCOMPLETE\",\n"
    "      \"relationPublicationStatus\" : \"WAITING_FOR_RUN\",\n"
    "      \"totalCount\" : null,\n"
    "      \"expectedPageCount\" : null,\n"
    "      \"sourcePayloadCount\" : 0,\n"
    "      \"missingPageCount\" : null,\n"
    "      \"pendingPayloadCount\" : 0,\n"
    "      \"processedPayloadCount\" : 0,\n"
    "      \"partiallyProcessedPayloadCount\" : 0,\n"
    "      \"failedPayloadCount\" : 0,\n"
    "      \"finalUnresolvedItemCount\" : null,\n"
    "      \"finalDeferredRelationItemCount\" : null,\n"
    "      \"resolvedNameCount\" : null,\n"
    "      \"addedRelationCount\" : null,\n"
    "      \"updatedRelationCount\" : null,\n"
    "      \"deactivatedRelationCount\" : null,\n"
    "      \"acceptedRelationPairCount\" : null\n"
    "    }\n"
    "  }, {\n"
    "    \"id\" : \"legacy_blocked_absent\",\n"
    "    \"evidence\" : \"derived_legacy_compatibility\",\n"
    "    \"consumerAccept\" : true,\n"
    "    \"data\" : {\n"
    "      \"syncRunId\" : 10,\n"
    "      \"producerRunKey\" : \"synthetic-mat267-legacy_blocked\",\n"
    "      \"runRevision\" : 8,\n"
    "      \"runStatus\" : \"BLOCKED\",\n"
    "      \"relationPublicationStatus\" : \"BLOCKED\",\n"
    "      \"totalCount\" : 0,\n"
    "      \"expectedPageCount\" : 1,\n"
    "      \"sourcePayloadCount\" : 1,\n"
    "      \"missingPageCount\" : 0,\n"
    "      \"pendingPayloadCount\" : 0,\n"
    "      \"processedPayloadCount\" : 1,\n"
    "      \"partiallyProcessedPayloadCount\" : 0,\n"
    "      \"failedPayloadCount\" : 0,\n"
    "      \"finalUnresolvedItemCount\" : 0,\n"
    "      \"finalDeferredRelationItemCount\" : 0,\n"
    "      \"resolvedNameCount\" : 0,\n"
    "      \"addedRelationCount\" : null,\n"
    "      \"updatedRelationCount\" : null,\n"
    "      \"deactivatedRelationCount\" : null\n"
    "    }\n"
    "  }, {\n"
    "    \"id\" : \"legacy_blocked_null\",\n"
    "    \"evidence\" : \"derived_legacy_compatibility\",\n"
    "    \"consumerAccept\" : true,\n"
    "    \"data\" : {\n"
    "      \"syncRunId\" : 10,\n"
    "      \"producerRunKey\" : \"synthetic-mat267-legacy_blocked\",\n"
    "      \"runRevision\" : 8,\n"
    "      \"runStatus\" : \"BLOCKED\",\n"
    "      \"relationPublicationStatus\" : \"BLOCKED\",\n"
    "      \"totalCount\" : 0,\n"
    "      \"expectedPageCount\" : 1,\n"
    "      \"sourcePayloadCount\" : 1,\n"
    "      \"missingPageCount\" : 0,\n"
    "      \"pendingPayloadCount\" : 0,\n"
    "      \"processedPayloadCount\" : 1,\n"
    "      \"partiallyProcessedPayloadCount\" : 0,\n"
    "      \"failedPayloadCount\" : 0,\n"
    "      \"finalUnresolvedItemCount\" : 0,\n"
    "      \"finalDeferredRelationItemCount\" : 0,\n"
    "      \"resolvedNameCount\" : 0,\n"
    "      \"addedRelationCount\" : null,\n"
    "      \"updatedRelationCount\" : null,\n"
    "      \"deactivatedRelationCount\" : null,\n"
    "      \"acceptedRelationPairCount\" : null\n"
    "    }\n"
    "  }, {\n"
    "    \"id\" : \"legacy_applied_absent\",\n"
    "    \"evidence\" : \"derived_legacy_compatibility\",\n"
    "    \"consumerAccept\" : true,\n"
    "    \"data\" : {\n"
    "      \"syncRunId\" : 11,\n"
    "      \"producerRunKey\" : \"synthetic-mat267-legacy_full\",\n"
    "      \"runRevision\" : 8,\n"
    "      \"runStatus\" : \"APPLIED\",\n"
    "      \"relationPublicationStatus\" : \"COMMITTED\",\n"
    "      \"totalCount\" : 1,\n"
    "      \"expectedPageCount\" : 1,\n"
    "      \"sourcePayloadCount\" : 1,\n"
    "      \"missingPageCount\" : 0,\n"
    "      \"pendingPayloadCount\" : 0,\n"
    "      \"processedPayloadCount\" : 1,\n"
    "      \"partiallyProcessedPayloadCount\" : 0,\n"
    "      \"failedPayloadCount\" : 0,\n"
    "      \"finalUnresolvedItemCount\" : 0,\n"
    "      \"finalDeferredRelationItemCount\" : 0,\n"
    "      \"resolvedNameCount\" : 0,\n"
    "      \"addedRelationCount\" : 0,\n"
    "      \"updatedRelationCount\" : 0,\n"
    "      \"deactivatedRelationCount\" : 0\n"
    "    }\n"
    "  }, {\n"
    "    \"id\" : \"legacy_applied_null\",\n"
    "    \"evidence\" : \"derived_legacy_compatibility\",\n"
    "    \"consumerAccept\" : true,\n"
    "    \"data\" : {\n"
    "      \"syncRunId\" : 11,\n"
    "      \"producerRunKey\" : \"synthetic-mat267-legacy_full\",\n"
    "      \"runRevision\" : 8,\n"
    "      \"runStatus\" : \"APPLIED\",\n"
    "      \"relationPublicationStatus\" : \"COMMITTED\",\n"
    "      \"totalCount\" : 1,\n"
    "      \"expectedPageCount\" : 1,\n"
    "      \"sourcePayloadCount\" : 1,\n"
    "      \"missingPageCount\" : 0,\n"
    "      \"pendingPayloadCount\" : 0,\n"
    "      \"processedPayloadCount\" : 1,\n"
    "      \"partiallyProcessedPayloadCount\" : 0,\n"
    "      \"failedPayloadCount\" : 0,\n"
    "      \"finalUnresolvedItemCount\" : 0,\n"
    "      \"finalDeferredRelationItemCount\" : 0,\n"
    "      \"resolvedNameCount\" : 0,\n"
    "      \"addedRelationCount\" : 0,\n"
    "      \"updatedRelationCount\" : 0,\n"
    "      \"deactivatedRelationCount\" : 0,\n"
    "      \"acceptedRelationPairCount\" : null\n"
    "    }\n"
    "  } ],\n"
    "  \"rejectionCases\" : [ {\n"
    "    \"id\" : \"accepted_absent\",\n"
    "    \"evidence\" : \"derived_invalid_consumer_input\",\n"
    "    \"consumerAccept\" : false,\n"
    "    \"derivedFrom\" : \"v3_partial\",\n"
    "    \"data\" : {\n"
    "      \"syncRunId\" : 5,\n"
    "      \"producerRunKey\" : \"synthetic-mat267-partial\",\n"
    "      \"runRevision\" : 8,\n"
    "      \"runStatus\" : \"PARTIALLY_APPLIED\",\n"
    "      \"relationPublicationStatus\" : \"PARTIALLY_COMMITTED\",\n"
    "      \"totalCount\" : 1,\n"
    "      \"expectedPageCount\" : 1,\n"
    "      \"sourcePayloadCount\" : 1,\n"
    "      \"missingPageCount\" : 0,\n"
    "      \"pendingPayloadCount\" : 0,\n"
    "      \"processedPayloadCount\" : 0,\n"
    "      \"partiallyProcessedPayloadCount\" : 1,\n"
    "      \"failedPayloadCount\" : 0,\n"
    "      \"finalUnresolvedItemCount\" : 0,\n"
    "      \"finalDeferredRelationItemCount\" : 1,\n"
    "      \"resolvedNameCount\" : 0,\n"
    "      \"addedRelationCount\" : 1,\n"
    "      \"updatedRelationCount\" : 0,\n"
    "      \"deactivatedRelationCount\" : 0\n"
    "    }\n"
    "  }, {\n"
    "    \"id\" : \"accepted_null\",\n"
    "    \"evidence\" : \"derived_invalid_consumer_input\",\n"
    "    \"consumerAccept\" : false,\n"
    "    \"derivedFrom\" : \"v3_partial\",\n"
    "    \"data\" : {\n"
    "      \"syncRunId\" : 5,\n"
    "      \"producerRunKey\" : \"synthetic-mat267-partial\",\n"
    "      \"runRevision\" : 8,\n"
    "      \"runStatus\" : \"PARTIALLY_APPLIED\",\n"
    "      \"relationPublicationStatus\" : \"PARTIALLY_COMMITTED\",\n"
    "      \"totalCount\" : 1,\n"
    "      \"expectedPageCount\" : 1,\n"
    "      \"sourcePayloadCount\" : 1,\n"
    "      \"missingPageCount\" : 0,\n"
    "      \"pendingPayloadCount\" : 0,\n"
    "      \"processedPayloadCount\" : 0,\n"
    "      \"partiallyProcessedPayloadCount\" : 1,\n"
    "      \"failedPayloadCount\" : 0,\n"
    "      \"finalUnresolvedItemCount\" : 0,\n"
    "      \"finalDeferredRelationItemCount\" : 1,\n"
    "      \"resolvedNameCount\" : 0,\n"
    "      \"addedRelationCount\" : 1,\n"
    "      \"updatedRelationCount\" : 0,\n"
    "      \"deactivatedRelationCount\" : 0,\n"
    "      \"acceptedRelationPairCount\" : null\n"
    "    }\n"
    "  }, {\n"
    "    \"id\" : \"accepted_zero\",\n"
    "    \"evidence\" : \"derived_invalid_consumer_input\",\n"
    "    \"consumerAccept\" : false,\n"
    "    \"derivedFrom\" : \"v3_partial\",\n"
    "    \"data\" : {\n"
    "      \"syncRunId\" : 5,\n"
    "      \"producerRunKey\" : \"synthetic-mat267-partial\",\n"
    "      \"runRevision\" : 8,\n"
    "      \"runStatus\" : \"PARTIALLY_APPLIED\",\n"
    "      \"relationPublicationStatus\" : \"PARTIALLY_COMMITTED\",\n"
    "      \"totalCount\" : 1,\n"
    "      \"expectedPageCount\" : 1,\n"
    "      \"sourcePayloadCount\" : 1,\n"
    "      \"missingPageCount\" : 0,\n"
    "      \"pendingPayloadCount\" : 0,\n"
    "      \"processedPayloadCount\" : 0,\n"
    "      \"partiallyProcessedPayloadCount\" : 1,\n"
    "      \"failedPayloadCount\" : 0,\n"
    "      \"finalUnresolvedItemCount\" : 0,\n"
    "      \"finalDeferredRelationItemCount\" : 1,\n"
    "      \"resolvedNameCount\" : 0,\n"
    "      \"addedRelationCount\" : 1,\n"
    "      \"updatedRelationCount\" : 0,\n"
    "      \"deactivatedRelationCount\" : 0,\n"
    "      \"acceptedRelationPairCount\" : 0\n"
    "    }\n"
    "  }, {\n"
    "    \"id\" : \"accepted_negative\",\n"
    "    \"evidence\" : \"derived_invalid_consumer_input\",\n"
    "    \"consumerAccept\" : false,\n"
    "    \"derivedFrom\" : \"v3_partial\",\n"
    "    \"data\" : {\n"
    "      \"syncRunId\" : 5,\n"
    "      \"producerRunKey\" : \"synthetic-mat267-partial\",\n"
    "      \"runRevision\" : 8,\n"
    "      \"runStatus\" : \"PARTIALLY_APPLIED\",\n"
    "      \"relationPublicationStatus\" : \"PARTIALLY_COMMITTED\",\n"
    "      \"totalCount\" : 1,\n"
    "      \"expectedPageCount\" : 1,\n"
    "      \"sourcePayloadCount\" : 1,\n"
    "      \"missingPageCount\" : 0,\n"
    "      \"pendingPayloadCount\" : 0,\n"
    "      \"processedPayloadCount\" : 0,\n"
    "      \"partiallyProcessedPayloadCount\" : 1,\n"
    "      \"failedPayloadCount\" : 0,\n"
    "      \"finalUnresolvedItemCount\" : 0,\n"
    "      \"finalDeferredRelationItemCount\" : 1,\n"
    "      \"resolvedNameCount\" : 0,\n"
    "      \"addedRelationCount\" : 1,\n"
    "      \"updatedRelationCount\" : 0,\n"
    "      \"deactivatedRelationCount\" : 0,\n"
    "      \"acceptedRelationPairCount\" : -1\n"
    "    }\n"
    "  }, {\n"
    "    \"id\" : \"accepted_boolean\",\n"
    "    \"evidence\" : \"derived_invalid_consumer_input\",\n"
    "    \"consumerAccept\" : false,\n"
    "    \"derivedFrom\" : \"v3_partial\",\n"
    "    \"data\" : {\n"
    "      \"syncRunId\" : 5,\n"
    "      \"producerRunKey\" : \"synthetic-mat267-partial\",\n"
    "      \"runRevision\" : 8,\n"
    "      \"runStatus\" : \"PARTIALLY_APPLIED\",\n"
    "      \"relationPublicationStatus\" : \"PARTIALLY_COMMITTED\",\n"
    "      \"totalCount\" : 1,\n"
    "      \"expectedPageCount\" : 1,\n"
    "      \"sourcePayloadCount\" : 1,\n"
    "      \"missingPageCount\" : 0,\n"
    "      \"pendingPayloadCount\" : 0,\n"
    "      \"processedPayloadCount\" : 0,\n"
    "      \"partiallyProcessedPayloadCount\" : 1,\n"
    "      \"failedPayloadCount\" : 0,\n"
    "      \"finalUnresolvedItemCount\" : 0,\n"
    "      \"finalDeferredRelationItemCount\" : 1,\n"
    "      \"resolvedNameCount\" : 0,\n"
    "      \"addedRelationCount\" : 1,\n"
    "      \"updatedRelationCount\" : 0,\n"
    "      \"deactivatedRelationCount\" : 0,\n"
    "      \"acceptedRelationPairCount\" : true\n"
    "    }\n"
    "  }, {\n"
    "    \"id\" : \"accepted_string\",\n"
    "    \"evidence\" : \"derived_invalid_consumer_input\",\n"
    "    \"consumerAccept\" : false,\n"
    "    \"derivedFrom\" : \"v3_partial\",\n"
    "    \"data\" : {\n"
    "      \"syncRunId\" : 5,\n"
    "      \"producerRunKey\" : \"synthetic-mat267-partial\",\n"
    "      \"runRevision\" : 8,\n"
    "      \"runStatus\" : \"PARTIALLY_APPLIED\",\n"
    "      \"relationPublicationStatus\" : \"PARTIALLY_COMMITTED\",\n"
    "      \"totalCount\" : 1,\n"
    "      \"expectedPageCount\" : 1,\n"
    "      \"sourcePayloadCount\" : 1,\n"
    "      \"missingPageCount\" : 0,\n"
    "      \"pendingPayloadCount\" : 0,\n"
    "      \"processedPayloadCount\" : 0,\n"
    "      \"partiallyProcessedPayloadCount\" : 1,\n"
    "      \"failedPayloadCount\" : 0,\n"
    "      \"finalUnresolvedItemCount\" : 0,\n"
    "      \"finalDeferredRelationItemCount\" : 1,\n"
    "      \"resolvedNameCount\" : 0,\n"
    "      \"addedRelationCount\" : 1,\n"
    "      \"updatedRelationCount\" : 0,\n"
    "      \"deactivatedRelationCount\" : 0,\n"
    "      \"acceptedRelationPairCount\" : \"1\"\n"
    "    }\n"
    "  }, {\n"
    "    \"id\" : \"accepted_fraction\",\n"
    "    \"evidence\" : \"derived_invalid_consumer_input\",\n"
    "    \"consumerAccept\" : false,\n"
    "    \"derivedFrom\" : \"v3_partial\",\n"
    "    \"data\" : {\n"
    "      \"syncRunId\" : 5,\n"
    "      \"producerRunKey\" : \"synthetic-mat267-partial\",\n"
    "      \"runRevision\" : 8,\n"
    "      \"runStatus\" : \"PARTIALLY_APPLIED\",\n"
    "      \"relationPublicationStatus\" : \"PARTIALLY_COMMITTED\",\n"
    "      \"totalCount\" : 1,\n"
    "      \"expectedPageCount\" : 1,\n"
    "      \"sourcePayloadCount\" : 1,\n"
    "      \"missingPageCount\" : 0,\n"
    "      \"pendingPayloadCount\" : 0,\n"
    "      \"processedPayloadCount\" : 0,\n"
    "      \"partiallyProcessedPayloadCount\" : 1,\n"
    "      \"failedPayloadCount\" : 0,\n"
    "      \"finalUnresolvedItemCount\" : 0,\n"
    "      \"finalDeferredRelationItemCount\" : 1,\n"
    "      \"resolvedNameCount\" : 0,\n"
    "      \"addedRelationCount\" : 1,\n"
    "      \"updatedRelationCount\" : 0,\n"
    "      \"deactivatedRelationCount\" : 0,\n"
    "      \"acceptedRelationPairCount\" : 1.5\n"
    "    }\n"
    "  }, {\n"
    "    \"id\" : \"partial_absence_deletion\",\n"
    "    \"evidence\" : \"derived_invalid_consumer_input\",\n"
    "    \"consumerAccept\" : false,\n"
    "    \"derivedFrom\" : \"v3_partial\",\n"
    "    \"data\" : {\n"
    "      \"syncRunId\" : 5,\n"
    "      \"producerRunKey\" : \"synthetic-mat267-partial\",\n"
    "      \"runRevision\" : 8,\n"
    "      \"runStatus\" : \"PARTIALLY_APPLIED\",\n"
    "      \"relationPublicationStatus\" : \"PARTIALLY_COMMITTED\",\n"
    "      \"totalCount\" : 1,\n"
    "      \"expectedPageCount\" : 1,\n"
    "      \"sourcePayloadCount\" : 1,\n"
    "      \"missingPageCount\" : 0,\n"
    "      \"pendingPayloadCount\" : 0,\n"
    "      \"processedPayloadCount\" : 0,\n"
    "      \"partiallyProcessedPayloadCount\" : 1,\n"
    "      \"failedPayloadCount\" : 0,\n"
    "      \"finalUnresolvedItemCount\" : 0,\n"
    "      \"finalDeferredRelationItemCount\" : 1,\n"
    "      \"resolvedNameCount\" : 0,\n"
    "      \"addedRelationCount\" : 1,\n"
    "      \"updatedRelationCount\" : 0,\n"
    "      \"deactivatedRelationCount\" : 1,\n"
    "      \"acceptedRelationPairCount\" : 1\n"
    "    }\n"
    "  }, {\n"
    "    \"id\" : \"partial_no_deferred_item\",\n"
    "    \"evidence\" : \"derived_invalid_consumer_input\",\n"
    "    \"consumerAccept\" : false,\n"
    "    \"derivedFrom\" : \"v3_partial\",\n"
    "    \"data\" : {\n"
    "      \"syncRunId\" : 5,\n"
    "      \"producerRunKey\" : \"synthetic-mat267-partial\",\n"
    "      \"runRevision\" : 8,\n"
    "      \"runStatus\" : \"PARTIALLY_APPLIED\",\n"
    "      \"relationPublicationStatus\" : \"PARTIALLY_COMMITTED\",\n"
    "      \"totalCount\" : 1,\n"
    "      \"expectedPageCount\" : 1,\n"
    "      \"sourcePayloadCount\" : 1,\n"
    "      \"missingPageCount\" : 0,\n"
    "      \"pendingPayloadCount\" : 0,\n"
    "      \"processedPayloadCount\" : 0,\n"
    "      \"partiallyProcessedPayloadCount\" : 1,\n"
    "      \"failedPayloadCount\" : 0,\n"
    "      \"finalUnresolvedItemCount\" : 0,\n"
    "      \"finalDeferredRelationItemCount\" : 0,\n"
    "      \"resolvedNameCount\" : 0,\n"
    "      \"addedRelationCount\" : 1,\n"
    "      \"updatedRelationCount\" : 0,\n"
    "      \"deactivatedRelationCount\" : 0,\n"
    "      \"acceptedRelationPairCount\" : 1\n"
    "    }\n"
    "  }, {\n"
    "    \"id\" : \"partial_missing_page\",\n"
    "    \"evidence\" : \"derived_invalid_consumer_input\",\n"
    "    \"consumerAccept\" : false,\n"
    "    \"derivedFrom\" : \"v3_partial\",\n"
    "    \"data\" : {\n"
    "      \"syncRunId\" : 5,\n"
    "      \"producerRunKey\" : \"synthetic-mat267-partial\",\n"
    "      \"runRevision\" : 8,\n"
    "      \"runStatus\" : \"PARTIALLY_APPLIED\",\n"
    "      \"relationPublicationStatus\" : \"PARTIALLY_COMMITTED\",\n"
    "      \"totalCount\" : 1,\n"
    "      \"expectedPageCount\" : 1,\n"
    "      \"sourcePayloadCount\" : 1,\n"
    "      \"missingPageCount\" : 1,\n"
    "      \"pendingPayloadCount\" : 0,\n"
    "      \"processedPayloadCount\" : 0,\n"
    "      \"partiallyProcessedPayloadCount\" : 1,\n"
    "      \"failedPayloadCount\" : 0,\n"
    "      \"finalUnresolvedItemCount\" : 0,\n"
    "      \"finalDeferredRelationItemCount\" : 1,\n"
    "      \"resolvedNameCount\" : 0,\n"
    "      \"addedRelationCount\" : 1,\n"
    "      \"updatedRelationCount\" : 0,\n"
    "      \"deactivatedRelationCount\" : 0,\n"
    "      \"acceptedRelationPairCount\" : 1\n"
    "    }\n"
    "  }, {\n"
    "    \"id\" : \"partial_failed_page\",\n"
    "    \"evidence\" : \"derived_invalid_consumer_input\",\n"
    "    \"consumerAccept\" : false,\n"
    "    \"derivedFrom\" : \"v3_partial\",\n"
    "    \"data\" : {\n"
    "      \"syncRunId\" : 5,\n"
    "      \"producerRunKey\" : \"synthetic-mat267-partial\",\n"
    "      \"runRevision\" : 8,\n"
    "      \"runStatus\" : \"PARTIALLY_APPLIED\",\n"
    "      \"relationPublicationStatus\" : \"PARTIALLY_COMMITTED\",\n"
    "      \"totalCount\" : 1,\n"
    "      \"expectedPageCount\" : 1,\n"
    "      \"sourcePayloadCount\" : 1,\n"
    "      \"missingPageCount\" : 0,\n"
    "      \"pendingPayloadCount\" : 0,\n"
    "      \"processedPayloadCount\" : 0,\n"
    "      \"partiallyProcessedPayloadCount\" : 1,\n"
    "      \"failedPayloadCount\" : 1,\n"
    "      \"finalUnresolvedItemCount\" : 0,\n"
    "      \"finalDeferredRelationItemCount\" : 1,\n"
    "      \"resolvedNameCount\" : 0,\n"
    "      \"addedRelationCount\" : 1,\n"
    "      \"updatedRelationCount\" : 0,\n"
    "      \"deactivatedRelationCount\" : 0,\n"
    "      \"acceptedRelationPairCount\" : 1\n"
    "    }\n"
    "  }, {\n"
    "    \"id\" : \"partial_unknown_status\",\n"
    "    \"evidence\" : \"derived_invalid_consumer_input\",\n"
    "    \"consumerAccept\" : false,\n"
    "    \"derivedFrom\" : \"v3_partial\",\n"
    "    \"data\" : {\n"
    "      \"syncRunId\" : 5,\n"
    "      \"producerRunKey\" : \"synthetic-mat267-partial\",\n"
    "      \"runRevision\" : 8,\n"
    "      \"runStatus\" : \"UNKNOWN\",\n"
    "      \"relationPublicationStatus\" : \"PARTIALLY_COMMITTED\",\n"
    "      \"totalCount\" : 1,\n"
    "      \"expectedPageCount\" : 1,\n"
    "      \"sourcePayloadCount\" : 1,\n"
    "      \"missingPageCount\" : 0,\n"
    "      \"pendingPayloadCount\" : 0,\n"
    "      \"processedPayloadCount\" : 0,\n"
    "      \"partiallyProcessedPayloadCount\" : 1,\n"
    "      \"failedPayloadCount\" : 0,\n"
    "      \"finalUnresolvedItemCount\" : 0,\n"
    "      \"finalDeferredRelationItemCount\" : 1,\n"
    "      \"resolvedNameCount\" : 0,\n"
    "      \"addedRelationCount\" : 1,\n"
    "      \"updatedRelationCount\" : 0,\n"
    "      \"deactivatedRelationCount\" : 0,\n"
    "      \"acceptedRelationPairCount\" : 1\n"
    "    }\n"
    "  }, {\n"
    "    \"id\" : \"partial_mismatched_publication\",\n"
    "    \"evidence\" : \"derived_invalid_consumer_input\",\n"
    "    \"consumerAccept\" : false,\n"
    "    \"derivedFrom\" : \"v3_partial\",\n"
    "    \"data\" : {\n"
    "      \"syncRunId\" : 5,\n"
    "      \"producerRunKey\" : \"synthetic-mat267-partial\",\n"
    "      \"runRevision\" : 8,\n"
    "      \"runStatus\" : \"PARTIALLY_APPLIED\",\n"
    "      \"relationPublicationStatus\" : \"COMMITTED\",\n"
    "      \"totalCount\" : 1,\n"
    "      \"expectedPageCount\" : 1,\n"
    "      \"sourcePayloadCount\" : 1,\n"
    "      \"missingPageCount\" : 0,\n"
    "      \"pendingPayloadCount\" : 0,\n"
    "      \"processedPayloadCount\" : 0,\n"
    "      \"partiallyProcessedPayloadCount\" : 1,\n"
    "      \"failedPayloadCount\" : 0,\n"
    "      \"finalUnresolvedItemCount\" : 0,\n"
    "      \"finalDeferredRelationItemCount\" : 1,\n"
    "      \"resolvedNameCount\" : 0,\n"
    "      \"addedRelationCount\" : 1,\n"
    "      \"updatedRelationCount\" : 0,\n"
    "      \"deactivatedRelationCount\" : 0,\n"
    "      \"acceptedRelationPairCount\" : 1\n"
    "    }\n"
    "  }, {\n"
    "    \"id\" : \"partial_changes_exceed_accepted\",\n"
    "    \"evidence\" : \"derived_invalid_consumer_input\",\n"
    "    \"consumerAccept\" : false,\n"
    "    \"derivedFrom\" : \"v3_partial\",\n"
    "    \"data\" : {\n"
    "      \"syncRunId\" : 5,\n"
    "      \"producerRunKey\" : \"synthetic-mat267-partial\",\n"
    "      \"runRevision\" : 8,\n"
    "      \"runStatus\" : \"PARTIALLY_APPLIED\",\n"
    "      \"relationPublicationStatus\" : \"PARTIALLY_COMMITTED\",\n"
    "      \"totalCount\" : 1,\n"
    "      \"expectedPageCount\" : 1,\n"
    "      \"sourcePayloadCount\" : 1,\n"
    "      \"missingPageCount\" : 0,\n"
    "      \"pendingPayloadCount\" : 0,\n"
    "      \"processedPayloadCount\" : 0,\n"
    "      \"partiallyProcessedPayloadCount\" : 1,\n"
    "      \"failedPayloadCount\" : 0,\n"
    "      \"finalUnresolvedItemCount\" : 0,\n"
    "      \"finalDeferredRelationItemCount\" : 1,\n"
    "      \"resolvedNameCount\" : 0,\n"
    "      \"addedRelationCount\" : 2,\n"
    "      \"updatedRelationCount\" : 0,\n"
    "      \"deactivatedRelationCount\" : 0,\n"
    "      \"acceptedRelationPairCount\" : 1\n"
    "    }\n"
    "  } ]\n"
    "}\n"
)


class Mat267BackendWireFixtureTests(unittest.TestCase):
    """실제 producer export와 파생 소비자 반례를 구분해 승인된 API만 검증한다."""

    NOT_CONSUMED = {
        "worker_failures", "validation_failures", "wrong_validation_revision",
        "invalid_validation_revision", "failure_size_limit", "invalid_failure_cursor",
        "validation_requires_internal_auth", "conflict_failures_first", "conflict_failures_next",
        "foreign_job_failure_error", "legacy_v2_validation_query_error", "unlinked_validation_query_error",
    }
    COMPLETIONS = {
        "v3_full", "v3_zero_relation_full", "v3_pending", "v3_basic_blocked", "v3_partial",
        "partial_replay", "v3_unchanged_partial", "v3_zero_accepted_blocked",
        "blocked_revision_replay", "all_workers_processed_cross_page_conflict", "legacy_v2_applied_replay",
    }

    @classmethod
    def setUpClass(cls):
        cls.fixture_bytes = MAT267_WIRE_JSON.encode("utf-8")
        cls.fixture = json.loads(cls.fixture_bytes)
        cls.cases = {case["id"]: case for case in cls.fixture["cases"]}
        cls.producers = {
            case["response"]["envelope"]["data"]["syncRunId"]: case["requestJson"]["producerRunKey"]
            for case in cls.cases.values() if case["path"] == client.SYNC_RUN_PATH
        }

    def test_export_bytes_provenance_and_explicit_endpoint_partition(self):
        self.assertEqual(len(self.fixture_bytes), 54038)
        self.assertEqual(hashlib.sha256(self.fixture_bytes).hexdigest(),
            "e6b0318b9c47fce24c1816b0d002546c6710977874d38bfc7bde780f1aa0e834")
        self.assertIs(self.fixture["syntheticDataOnly"], True)
        self.assertEqual(self.fixture["schemaVersion"], 1)
        self.assertEqual(self.fixture["backendBaseCommit"], "3362b72962a2d8757fafd7565aad48bc3cfcfee6")
        self.assertEqual(self.fixture["verificationTest"],
            "IndustryMasterSyncWireContractTest.actualPartialHttpSerializationMatchesMat267Fixture")
        self.assertEqual(self.fixture["provenance"],
            "cases are actual MockMvc responses; compatibilityCases and rejectionCases are explicitly derived examples")
        self.assertEqual(len(self.fixture["cases"]), 40)
        self.assertEqual(len(self.cases), 40)
        self.assertEqual({case["evidence"] for case in self.cases.values()}, {"actual_backend_http"})
        self.assertEqual({case["id"] for case in self.cases.values() if "/processing-attempts/" in case["path"]},
            self.NOT_CONSUMED)
        self.assertEqual({case["id"] for case in self.cases.values() if case["path"].endswith("/completion")},
            self.COMPLETIONS)
        self.assertEqual(sum(case["path"] == client.SYNC_RUN_PATH for case in self.cases.values()), 11)
        self.assertEqual({case["id"] for case in self.cases.values()
            if case["method"] == "GET" and case["id"] not in self.NOT_CONSUMED},
            {"v3_initial", "partial_get", "legacy_v2_blocked_null", "legacy_v2_applied_null"})
        self.assertEqual({case["id"] for case in self.cases.values() if case["path"].endswith("/ingest")},
            {"partial_ingest", "partial_duplicate_ingest"})

    def _consume(self, case):
        """요청 URI의 회차와 등록 key를 사용하며 관측 전용 실패 조회는 호출하지 않는다."""
        body = case["requestJson"]
        url = "http://backend.test" + case["path"]
        options = {"auth_token": "synthetic-wire-internal-token"}
        if case["path"] == client.SYNC_RUN_PATH:
            return client.register_sync_run(url, body["producerRunKey"], body["numOfRows"], **options)
        if case["path"].endswith("/source-payloads/ingest"):
            return client.ingest_page(url, body, **options)
        self.assertTrue(case["path"].startswith(client.SYNC_RUN_PATH + "/"))
        suffix = case["path"][len(client.SYNC_RUN_PATH) + 1:].split("/")
        run_id = int(suffix[0])
        if case["method"] == "GET":
            self.assertEqual(len(suffix), 1)
            return client.fetch_sync_run(url, run_id, self.producers[run_id], **options)
        self.assertEqual(suffix[1:], ["completion"])
        return client.complete_sync_run(url, run_id, self.producers[run_id], body["expectedRunRevision"], **options)

    def test_actual_28_responses_use_matching_client_handlers_and_exact_requests(self):
        consumed = set()
        original = copy.deepcopy(self.fixture)
        for case in self.cases.values():
            if case["id"] in self.NOT_CONSUMED:
                continue  # 실패 목록 12개는 Backend 관측 API이며 Pipelines 소비 기능이 아니다.
            wire = case["response"]
            self.assertEqual(wire["httpStatus"], 200)
            self.assertEqual(case["auth"], "internal")
            res = response(wire["envelope"], wire["httpStatus"], envelope=False)
            with (
                self.subTest(case=case["id"]),
                patch.object(requests, case["method"].lower(), return_value=res) as request,
            ):
                self.assertEqual(self._consume(case), wire["envelope"]["data"])
            request.assert_called_once()
            self.assertEqual(request.call_args.args, ("http://backend.test" + case["path"],))
            self.assertEqual(request.call_args.kwargs.get("json"), case["requestJson"])
            self.assertEqual(request.call_args.kwargs["timeout"], 10)
            self.assertTrue(request.call_args.kwargs["stream"])
            self.assertEqual(
                request.call_args.kwargs["headers"]["Authorization"], "Bearer synthetic-wire-internal-token"
            )
            if case["path"].endswith("/ingest"):
                self.assertIs(request.call_args.kwargs["json"], case["requestJson"])
            res.close.assert_called_once()
            consumed.add(case["id"])
        self.assertEqual(len(consumed), 28)
        self.assertEqual(consumed | self.NOT_CONSUMED, set(self.cases))
        self.assertEqual(self.fixture, original)

    def test_actual_boundary_evidence_preserves_partial_replay_and_baseline(self):
        data = {key: case["response"]["envelope"]["data"] for key, case in self.cases.items()
            if key not in self.NOT_CONSUMED}
        for case_id in ("partial_get", "partial_replay"):
            self.assertEqual(data[case_id], data["v3_partial"])
        self.assertNotEqual(self.cases["v3_partial"]["requestJson"], self.cases["partial_replay"]["requestJson"])
        self.assertEqual(self.cases["partial_replay"]["requestJson"], {"expectedRunRevision": 0})
        self.assertEqual(data["blocked_revision_replay"], data["v3_zero_accepted_blocked"])
        self.assertEqual(data["legacy_v2_applied_replay"], data["legacy_v2_applied_null"])
        self.assertEqual(data["v3_zero_relation_full"]["acceptedRelationPairCount"], 0)
        self.assertEqual(data["v3_zero_relation_full"]["deactivatedRelationCount"], 1)
        self.assertEqual(
            data["v3_unchanged_partial"]["addedRelationCount"] + data["v3_unchanged_partial"]["updatedRelationCount"], 0
        )
        self.assertEqual(data["v3_unchanged_partial"]["acceptedRelationPairCount"], 1)
        self.assertEqual(data["v3_zero_accepted_blocked"]["acceptedRelationPairCount"], 0)
        self.assertIsNone(data["v3_basic_blocked"]["acceptedRelationPairCount"])
        conflict = data["all_workers_processed_cross_page_conflict"]
        self.assertEqual((conflict["processedPayloadCount"], conflict["partiallyProcessedPayloadCount"],
            conflict["finalDeferredRelationItemCount"], conflict["runStatus"]), (2, 0, 2, "PARTIALLY_APPLIED"))
        self.assertEqual(data["next_partial_baseline_register"]["previousAppliedRunId"], conflict["syncRunId"])
        self.assertTrue(data["partial_duplicate_ingest"]["duplicate"])
        self.assertEqual(data["partial_duplicate_ingest"]["relationPublicationStatus"], "PARTIALLY_COMMITTED")

    def test_derived_legacy_examples_preserve_absent_and_null(self):
        cases = self.fixture["compatibilityCases"]
        self.assertEqual(len(cases), 6)
        self.assertEqual(
            {case["id"] for case in cases},
            {
                f"legacy_{status}_{form}"
                for status in ("incomplete", "blocked", "applied")
                for form in ("absent", "null")
            },
        )
        for case in cases:
            with self.subTest(case=case["id"]):
                self.assertEqual(case["evidence"], "derived_legacy_compatibility")
                self.assertIs(case["consumerAccept"], True)
                data = case["data"]
                self.assertEqual(client.validate_run_state(data, data["syncRunId"], data["producerRunKey"]), data)
                if case["id"].endswith("_absent"):
                    self.assertNotIn("acceptedRelationPairCount", data)
                else:
                    self.assertIn("acceptedRelationPairCount", data)
                    self.assertIsNone(data["acceptedRelationPairCount"])

    def test_derived_invalid_examples_are_rejected_without_relabeling_as_actual_http(self):
        cases = self.fixture["rejectionCases"]
        self.assertEqual(len(cases), 14)
        self.assertEqual({case["id"] for case in cases}, {
            "accepted_absent", "accepted_null", "accepted_zero", "accepted_negative", "accepted_boolean",
            "accepted_string", "accepted_fraction", "partial_absence_deletion", "partial_no_deferred_item",
            "partial_missing_page", "partial_failed_page", "partial_unknown_status",
            "partial_mismatched_publication", "partial_changes_exceed_accepted",
        })
        for case in cases:
            with self.subTest(case=case["id"]):
                self.assertEqual(case["evidence"], "derived_invalid_consumer_input")
                self.assertIs(case["consumerAccept"], False)
                self.assertEqual(case["derivedFrom"], "v3_partial")
                data = case["data"]
                original = copy.deepcopy(data)
                with self.assertRaises(client.IndustrySyncContractError):
                    client.validate_run_state(data, data["syncRunId"], data["producerRunKey"])
                self.assertEqual(data, original)



class BackendWireFixtureTests(unittest.TestCase):
    """Backend DB 상태 전이·HTTP 직렬화로 검증된 fixture를 실제 client에서 소비한다."""

    @classmethod
    def setUpClass(cls):
        cls.fixture_bytes = (Path(__file__).parent / "fixtures" / "mat262-wire-contract.json").read_bytes()
        cls.fixture = json.loads(cls.fixture_bytes)
        cls.cases = {case["id"]: case for case in cls.fixture["cases"]}
        cls.producer_key = cls.cases["register"]["requestJson"]["producerRunKey"]
        cls.run_id = cls.cases["register"]["response"]["envelope"]["data"]["syncRunId"]

    def test_fixture_provenance_and_coverage(self):
        self.assertEqual(hashlib.sha256(self.fixture_bytes).hexdigest(),
            "45209ba637a8d48b474cbfc76164af9ecfb119971fa65ab051de16dbaa56abde")
        self.assertEqual(self.fixture["backendBaseCommit"], "e9f2d94918a9c1cbcdba64c89941e5023284463c")
        self.assertEqual(self.fixture["verificationTest"],
            "IndustryMasterSyncWireContractTest.actualHttpSerializationMatchesSharedFixture")
        self.assertIs(self.fixture["syntheticDataOnly"], True)
        self.assertEqual(self.fixture["schemaVersion"], 1)
        self.assertEqual(len(self.fixture["cases"]), 19)
        self.assertEqual(set(self.cases), {
            "register", "initial_get", "page1_ingest", "processing_get", "processing_duplicate_ingest",
            "payload_processing_get", "partial_get", "partial_duplicate_ingest", "payload_partial_get",
            "page2_ingest", "ready_get", "stale_completion_error", "completion", "applied_get",
            "completion_replay", "committed_duplicate_ingest", "unknown_completion_field_error",
            "unauthorized_completion_error", "page_content_conflict_error",
        })
        # 개별 payload 조회 2건은 MAT-262가 호출하지 않는 Backend 관측 API다.
        self.assertEqual({c["id"] for c in self.cases.values() if c["kind"] == "payload"},
            {"payload_processing_get", "payload_partial_get"})
        self.assertEqual(sum(c["kind"] == "error" for c in self.cases.values()), 4)

    def _consume(self, case):
        url = "http://backend.test" + case["path"]
        body = case["requestJson"]
        options = {"auth_token": "synthetic"} if case["auth"] == "internal" else {}
        if case["kind"] == "register":
            return client.register_sync_run(url, body["producerRunKey"], body["numOfRows"], **options)
        if case["path"].endswith("/ingest"):
            return client.ingest_page(url, body, **options)
        if case["method"] == "GET":
            return client.fetch_sync_run(url, self.run_id, self.producer_key, **options)
        if case["id"] == "unknown_completion_field_error":
            # 공개 completion 함수는 force를 만들지 않는다. 실제 오류 응답은 공통 client transport로 검증한다.
            return client._request(requests.post, url, body=body, **options)
        return client.complete_sync_run(url, self.run_id, self.producer_key, body["expectedRunRevision"], **options)

    def _assert_request(self, request, case):
        self.assertEqual(request.call_count, 1)
        self.assertEqual(request.call_args.args, ("http://backend.test" + case["path"],))
        self.assertEqual(request.call_args.kwargs.get("json"), case["requestJson"])
        self.assertEqual(request.call_args.kwargs["timeout"], 10)
        self.assertTrue(request.call_args.kwargs["stream"])
        expected_auth = "Bearer synthetic" if case["auth"] == "internal" else None
        self.assertEqual(request.call_args.kwargs["headers"].get("Authorization"), expected_auth)

    def test_actual_success_responses_preserve_backend_state(self):
        cases = [c for c in self.cases.values() if c["kind"] not in {"payload", "error"}]
        self.assertEqual(len(cases), 13)
        for case in cases:
            with self.subTest(case=case["id"]):
                wire = case["response"]
                res = response(wire["envelope"], wire["httpStatus"], envelope=False)
                original = copy.deepcopy(case)
                with patch.object(requests, case["method"].lower(), return_value=res) as request:
                    self.assertEqual(self._consume(case), wire["envelope"]["data"])
                self._assert_request(request, case)
                self.assertEqual(case, original)
                res.close.assert_called_once()
        self.assertEqual(self.cases["completion"]["response"], self.cases["completion_replay"]["response"])
        self.assertNotEqual(self.cases["completion"]["requestJson"], self.cases["completion_replay"]["requestJson"])

    def test_actual_error_responses_are_permanent_failures(self):
        for case in (c for c in self.cases.values() if c["kind"] == "error"):
            with self.subTest(case=case["id"]):
                wire = case["response"]
                res = response(wire["envelope"], wire["httpStatus"], envelope=False)
                with patch.object(requests, case["method"].lower(), return_value=res) as request:
                    with self.assertRaises(client.IndustrySyncContractError) as raised:
                        self._consume(case)
                self._assert_request(request, case)
                self.assertEqual(raised.exception.http_status, wire["httpStatus"])
                self.assertFalse(raised.exception.retryable)
                self.assertNotIn(wire["envelope"]["message"], str(raised.exception))
                res.close.assert_called_once()


def state(**changes):
    result = {
        "syncRunId": 12, "producerRunKey": "producer", "runRevision": 7,
        "runStatus": "INCOMPLETE", "relationPublicationStatus": "WAITING_FOR_RUN",
        "totalCount": 3, "expectedPageCount": 2, "sourcePayloadCount": 2,
        "missingPageCount": 0, "pendingPayloadCount": 0, "processedPayloadCount": 1,
        "partiallyProcessedPayloadCount": 1, "failedPayloadCount": 0,
        **dict.fromkeys(client.FINAL_COUNTS),
    }
    result.update(changes)
    return result


def applied(**changes):
    return state(**{
        "runStatus": "APPLIED", "relationPublicationStatus": "COMMITTED",
        **dict.fromkeys(client.FINAL_COUNTS, 0), **changes,
    })


def partially_applied(**changes):
    """승인 계약의 합성 예시이며 실제 MAT-267 직렬화 fixture 증거는 아니다."""
    return applied(**{
        "runStatus": "PARTIALLY_APPLIED", "relationPublicationStatus": "PARTIALLY_COMMITTED",
        "acceptedRelationPairCount": 2, "finalDeferredRelationItemCount": 1, **changes,
    })


def response(data, status=200, envelope=True):
    result = Mock(status_code=status)
    result.iter_content.return_value = [json.dumps({"isSuccess": True, "data": data} if envelope else data).encode()]
    return result


class IndustryClientTests(unittest.TestCase):
    def test_independent_partial_numeric_types_and_blocked_accepted_types(self):
        blocked = state(runStatus="BLOCKED", relationPublicationStatus="BLOCKED")
        for example in (state(), applied(), partially_applied(), blocked):
            for invalid in (True, False, -1, 1.0, "1", [], {}):
                with (
                    self.subTest(status=example["runStatus"], accepted=invalid),
                    self.assertRaises(client.IndustrySyncContractError),
                ):
                    client.validate_run_state({**example, "acceptedRelationPairCount": invalid}, 12, "producer")
        numeric_fields = (
            "syncRunId", "runRevision", "totalCount", "expectedPageCount", "sourcePayloadCount",
            "missingPageCount", "pendingPayloadCount", "processedPayloadCount", "partiallyProcessedPayloadCount",
            "failedPayloadCount", "finalUnresolvedItemCount", "finalDeferredRelationItemCount",
            "resolvedNameCount", "addedRelationCount", "updatedRelationCount", "deactivatedRelationCount",
        )
        for field in numeric_fields:
            for invalid in (False, 0.0, [], {}):
                with self.subTest(field=field, invalid=invalid), self.assertRaises(client.IndustrySyncContractError):
                    client.validate_run_state(partially_applied(**{field: invalid}), 12, "producer")

    def test_partial_get_and_completion_reject_false_proof_without_leaking_or_mutating(self):
        changes = (
            {"syncRunId": 13}, {"producerRunKey": "synthetic-private-producer"},
            {"sourcePayloadCount": 3}, {"processedPayloadCount": 2},
            {"expectedPageCount": 3}, {"missingPageCount": None}, {"totalCount": None},
            {"runStatus": "APPLIED"}, {"relationPublicationStatus": "COMMITTED"},
            {"runStatus": "APPLIED", "relationPublicationStatus": "COMMITTED"},
        )
        for change in changes:
            for method in ("get", "post"):
                data = partially_applied(
                    **change, message="synthetic-private-message", payloadJson="synthetic-private-raw"
                )
                original = copy.deepcopy(data)
                res = response(data)
                with (
                    self.subTest(change=change, method=method),
                    patch.object(requests, method, return_value=res) as request,
                    self.assertRaises(client.IndustrySyncContractError) as caught,
                ):
                    if method == "get":
                        client.fetch_sync_run("http://backend.test/12", 12, "producer")
                    else:
                        client.complete_sync_run("http://backend.test/12/completion", 12, "producer", 7)
                request.assert_called_once()
                res.close.assert_called_once()
                self.assertFalse(caught.exception.retryable)
                self.assertNotIn("synthetic-private", str(caught.exception))
                self.assertEqual(data, original)

    def test_partial_duplicate_publication_never_overrides_ingest_rejection(self):
        body = {"syncRunId": 12, "pageNo": 1, "requestKey": "fixed", "payloadJson": {"synthetic": "raw"}}
        valid = {"syncRunId": 12, "pageNo": 1, "requestKey": "fixed", "sourcePayloadId": 5,
            "processingJobId": 6, "status": "PROCESSED", "relationPublicationStatus": "PARTIALLY_COMMITTED",
            "duplicate": True, **dict.fromkeys(client.INGEST_COUNTS, 0)}
        for change in ({"status": "FAILED"}, {"status": "UNKNOWN"}, {"pageNo": 2}, {"syncRunId": 13},
            {"requestKey": "wrong"}, {"sourcePayloadId": False}, {"processingJobId": 0}, {"duplicate": 1}):
            with (
                self.subTest(change=change),
                patch.object(requests, "post", return_value=response({**valid, **change})),
                self.assertRaises(client.IndustrySyncContractError),
            ):
                client.ingest_page("http://backend.test/ingest", body)

    def test_only_four_run_publication_pairs_are_valid(self):
        examples = [state(), state(runStatus="BLOCKED", relationPublicationStatus="BLOCKED"),
            partially_applied(), applied()]
        for example in examples:
            self.assertEqual(client.validate_run_state(example, 12, "producer"), example)
            for publication in ("WAITING_FOR_RUN", "BLOCKED", "PARTIALLY_COMMITTED", "COMMITTED", "UNKNOWN", None, []):
                if publication == example["relationPublicationStatus"]:
                    continue
                with self.subTest(status=example["runStatus"], publication=publication), \
                     self.assertRaises(client.IndustrySyncContractError):
                    client.validate_run_state({**example, "relationPublicationStatus": publication}, 12, "producer")

    def test_accepted_pair_legacy_absence_null_and_strict_types(self):
        for example in (state(), applied(), state(runStatus="BLOCKED", relationPublicationStatus="BLOCKED")):
            self.assertNotIn("acceptedRelationPairCount", client.validate_run_state(example, 12, "producer"))
            explicit_null = {**example, "acceptedRelationPairCount": None}
            self.assertIsNone(client.validate_run_state(explicit_null, 12, "producer")["acceptedRelationPairCount"])
        for factory in (state, applied, partially_applied):
            for invalid in (-1, True, False, "1", 1.0, [], {}):
                with (
                    self.subTest(factory=factory.__name__, invalid=invalid),
                    self.assertRaises(client.IndustrySyncContractError),
                ):
                    client.validate_run_state(factory(acceptedRelationPairCount=invalid), 12, "producer")
        for accepted in (None, 0):
            with self.subTest(accepted=accepted), self.assertRaises(client.IndustrySyncContractError):
                client.validate_run_state(partially_applied(acceptedRelationPairCount=accepted), 12, "producer")
        missing = partially_applied()
        del missing["acceptedRelationPairCount"]
        with self.assertRaises(client.IndustrySyncContractError):
            client.validate_run_state(missing, 12, "producer")

    def test_unpublished_counts_keep_null_semantics(self):
        for field in (*client.FINAL_COUNTS, "acceptedRelationPairCount"):
            with self.subTest(field=field), self.assertRaises(client.IndustrySyncContractError):
                client.validate_run_state(state(**{field: 0}), 12, "producer")
        blocked = state(runStatus="BLOCKED", relationPublicationStatus="BLOCKED", acceptedRelationPairCount=0,
            finalDeferredRelationItemCount=3, finalUnresolvedItemCount=0, resolvedNameCount=0)
        self.assertEqual(client.validate_run_state(blocked, 12, "producer"), blocked)
        for field in ("addedRelationCount", "updatedRelationCount", "deactivatedRelationCount"):
            with self.subTest(field=field), self.assertRaises(client.IndustrySyncContractError):
                client.validate_run_state({**blocked, field: 0}, 12, "producer")

    def test_blocked_preserves_deferred_count_above_reported_total_for_old_and_new_wire(self):
        # 원천 총수 불일치의 합성 반례다. 실제 producer export 사례로 세지 않는다.
        for total, deferred in ((0, 1), (1, 2)):
            for accepted_field in ({}, {"acceptedRelationPairCount": None}, {"acceptedRelationPairCount": 0}):
                data = state(runStatus="BLOCKED", relationPublicationStatus="BLOCKED",
                    totalCount=total, expectedPageCount=1, sourcePayloadCount=1,
                    processedPayloadCount=0, partiallyProcessedPayloadCount=1,
                    finalUnresolvedItemCount=0, finalDeferredRelationItemCount=deferred,
                    resolvedNameCount=0, **accepted_field)
                original = copy.deepcopy(data)
                for method in ("get", "post"):
                    res = response(data)
                    with self.subTest(total=total, accepted=accepted_field, method=method), \
                         patch.object(requests, method, return_value=res) as request:
                        if method == "get":
                            result = client.fetch_sync_run("http://backend.test/12", 12, "producer")
                        else:
                            result = client.complete_sync_run("http://backend.test/12/completion", 12, "producer", 7)
                            self.assertEqual(request.call_args.kwargs["json"], {"expectedRunRevision": 7})
                    self.assertEqual(result, original)
                    self.assertEqual(result["finalDeferredRelationItemCount"], deferred)
                    request.assert_called_once()
                    res.close.assert_called_once()
                self.assertEqual(data, original)

    def test_blocked_count_exception_does_not_relax_types_page_counts_or_published_proof(self):
        blocked = state(runStatus="BLOCKED", relationPublicationStatus="BLOCKED",
            totalCount=1, expectedPageCount=1, sourcePayloadCount=1,
            processedPayloadCount=0, partiallyProcessedPayloadCount=1,
            finalDeferredRelationItemCount=2, acceptedRelationPairCount=None)
        invalid_changes = [{"finalDeferredRelationItemCount": value} for value in (-1, True, "2", 2.0)]
        invalid_changes += [
            {"sourcePayloadCount": 2}, {"expectedPageCount": 2},
            {"relationPublicationStatus": "COMMITTED"}, {"deactivatedRelationCount": 0},
        ]
        for change in invalid_changes:
            with self.subTest(change=change), self.assertRaises(client.IndustrySyncContractError):
                client.validate_run_state({**blocked, **change}, 12, "producer")
        for factory in (applied, partially_applied):
            terminal = factory(totalCount=1, expectedPageCount=1, sourcePayloadCount=1,
                processedPayloadCount=0, partiallyProcessedPayloadCount=1,
                finalDeferredRelationItemCount=2, acceptedRelationPairCount=1)
            with self.subTest(status=terminal["runStatus"]), self.assertRaises(client.IndustrySyncContractError):
                client.validate_run_state(terminal, 12, "producer")

    def test_partial_terminal_requires_delivery_and_publication_proof(self):
        bad_changes = [
            {"finalDeferredRelationItemCount": 0}, {"finalDeferredRelationItemCount": 4},
            {"deactivatedRelationCount": 1}, {"finalUnresolvedItemCount": 1},
            {"pendingPayloadCount": 1, "processedPayloadCount": 0},
            {"failedPayloadCount": 1, "processedPayloadCount": 0},
            {"missingPageCount": 1, "sourcePayloadCount": 1, "processedPayloadCount": 0},
            {"totalCount": 0}, {"addedRelationCount": 2, "updatedRelationCount": 1},
        ]
        for field in client.FINAL_COUNTS:
            for invalid in (None, -1, True, "1", 1.0):
                bad_changes.append({field: invalid})
            missing = partially_applied()
            del missing[field]
            with self.subTest(missing=field), self.assertRaises(client.IndustrySyncContractError):
                client.validate_run_state(missing, 12, "producer")
        for change in bad_changes:
            with self.subTest(change=change), self.assertRaises(client.IndustrySyncContractError):
                client.validate_run_state(partially_applied(**change), 12, "producer")

    def test_pair_item_token_and_worker_history_units_are_independent(self):
        for example in (
            partially_applied(),  # 정상 pair가 이미 동일하면 변경 수 0도 부분 게시다.
            partially_applied(acceptedRelationPairCount=8, addedRelationCount=3, updatedRelationCount=5,
                resolvedNameCount=20, processedPayloadCount=2, partiallyProcessedPayloadCount=0),
            partially_applied(finalDeferredRelationItemCount=3),
            applied(acceptedRelationPairCount=0),  # item이 있어도 관계는 0개일 수 있다.
            applied(addedRelationCount=5),  # legacy full에는 accepted 상한 증거가 없다.
        ):
            with self.subTest(example=example):
                self.assertEqual(client.validate_run_state(example, 12, "producer"), example)
        with self.assertRaises(client.IndustrySyncContractError):
            client.validate_run_state(
                applied(acceptedRelationPairCount=2, addedRelationCount=2, updatedRelationCount=1), 12, "producer"
            )

    def test_partial_completion_replay_and_get_preserve_wire_state(self):
        expected = partially_applied(runRevision=9)
        with (
            patch.object(
                requests, "post", side_effect=[requests.Timeout(), response(expected), response(expected)]
            ) as post,
            patch.object(requests, "get", return_value=response(expected)) as get,
        ):
            with self.assertRaises(client.IndustrySyncContractError):
                client.complete_sync_run("http://backend.test/completion", 12, "producer", 7)
            self.assertEqual(client.complete_sync_run("http://backend.test/completion", 12, "producer", 7), expected)
            self.assertEqual(client.complete_sync_run("http://backend.test/completion", 12, "producer", 7), expected)
            get.assert_not_called()
            self.assertEqual(client.fetch_sync_run("http://backend.test/12", 12, "producer"), expected)
        self.assertEqual([call.kwargs["json"] for call in post.call_args_list], [{"expectedRunRevision": 7}] * 3)

    def test_partial_duplicate_ingest_and_previous_published_baseline(self):
        payload = {"syncRunId": 12, "pageNo": 1, "requestKey": "key", "payloadJson": {"raw": "original"}}
        data = {"syncRunId": 12, "pageNo": 1, "requestKey": "key", "sourcePayloadId": 5, "processingJobId": 6,
            "status": "PARTIALLY_PROCESSED", "relationPublicationStatus": "PARTIALLY_COMMITTED", "duplicate": True,
            **dict.fromkeys(client.INGEST_COUNTS, 0)}
        with patch.object(requests, "post", return_value=response(data)) as post:
            self.assertEqual(client.ingest_page("http://backend.test/ingest", payload), data)
        self.assertIs(post.call_args.kwargs["json"], payload)
        with patch.object(requests, "post", return_value=response({
            "syncRunId": 13, "producerRunKey": "next-producer", "previousAppliedRunId": 12,
        })), patch.object(requests, "get") as get:
            self.assertEqual(
                client.register_sync_run("http://backend.test", "next-producer", 2)["previousAppliedRunId"], 12
            )
            get.assert_not_called()

    def test_registration_fixed_full_contract_and_compact_response(self):
        with patch.object(requests, "post", return_value=response({
            "syncRunId": 12, "producerRunKey": "producer", "previousAppliedRunId": None,
        })) as post:
            result = client.register_sync_run("http://backend.test/sync-runs", "producer", 999, auth_token="synthetic")  # noqa: S106 - 테스트용 가짜 토큰
        self.assertEqual(result["syncRunId"], 12)
        body = post.call_args.kwargs["json"]
        self.assertEqual(
            body,
            {
                "producerRunKey": "producer",
                "scope": "FULL",
                "firstPageNo": 1,
                "numOfRows": 999,
                "source": "NARA",
                "operation": "getIndstrytyBaseLawrgltInfoList",
                "requestParams": {"type": "json"},
            },
        )
        self.assertTrue(post.call_args.kwargs["stream"])
        self.assertEqual(post.call_args.kwargs["headers"]["Authorization"], "Bearer synthetic")

    def test_strict_envelope_registration_ids_and_timeout(self):
        valid = {"syncRunId": 12, "producerRunKey": "producer", "previousAppliedRunId": None}
        bad = [valid, {"success": True, "data": valid}, {"isSuccess": False, "data": valid},
            {"isSuccess": True, "data": {**valid, "syncRunId": True}},
            {"isSuccess": True, "data": {**valid, "producerRunKey": "raw-secret"}},
            {"isSuccess": True, "data": {"syncRunId": 12, "producerRunKey": "producer"}}]
        for body in bad:
            with self.subTest(body=body), patch.object(requests, "post", return_value=response(body, envelope=False)):
                with self.assertRaises(client.IndustrySyncContractError) as error:
                    client.register_sync_run("http://backend.test", "producer", 999)
                self.assertNotIn("raw-secret", str(error.exception))
        for timeout in (0, 31, True, "10"):
            with patch.object(requests, "post") as post, self.assertRaises(client.IndustrySyncContractError):
                client.register_sync_run("http://backend.test", "producer", 999, timeout_seconds=timeout)
            post.assert_not_called()

    def test_bounded_transport_and_safe_error_classification(self):
        for status in (400, 401, 403, 404, 409, 408, 429, 500, 503, 201):
            res = response({"raw": "sensitive"}, status)
            with (
                patch.object(requests, "get", return_value=res),
                self.assertRaises(client.IndustrySyncContractError) as error,
            ):
                client.fetch_sync_run("http://backend.test", 12, "producer")
            self.assertEqual(error.exception.retryable, status in (408, 429, 500, 503))
            self.assertNotIn("sensitive", str(error.exception))
            res.close.assert_called_once()
        for exc in (requests.Timeout("sensitive"), requests.ConnectionError("sensitive")):
            with (
                patch.object(requests, "get", side_effect=exc),
                self.assertRaises(client.IndustrySyncContractError) as error,
            ):
                client.fetch_sync_run("http://backend.test", 12, "producer")
            self.assertTrue(error.exception.retryable)
            self.assertNotIn("sensitive", str(error.exception))
        res = response({})
        res.iter_content.return_value = [b"x" * (1024 * 1024 + 1)]
        with patch.object(requests, "get", return_value=res), self.assertRaises(client.IndustrySyncContractError):
            client.fetch_sync_run("http://backend.test", 12, "producer")
        res.close.assert_called_once()

    def test_run_counts_states_and_applied_proof(self):
        self.assertEqual(client.validate_run_state(state(), 12, "producer")["partiallyProcessedPayloadCount"], 1)
        self.assertEqual(client.validate_run_state(applied(), 12, "producer")["runStatus"], "APPLIED")
        for name in ("runRevision", "totalCount", "expectedPageCount", *client.PAGE_COUNTS, *client.FINAL_COUNTS):
            for bad in (-1, True, "0"):
                with self.subTest(field=name, bad=bad), self.assertRaises(client.IndustrySyncContractError):
                    client.validate_run_state(applied(**{name: bad}), 12, "producer")
            missing = applied()
            del missing[name]
            with self.assertRaises(client.IndustrySyncContractError):
                client.validate_run_state(missing, 12, "producer")
        for change in ({"runStatus": []}, {"runStatus": "UNKNOWN"}, {"syncRunId": 13},
            {"totalCount": 0}, {"finalDeferredRelationItemCount": 1}, {"finalUnresolvedItemCount": 1},
            {"resolvedNameCount": None}, {"pendingPayloadCount": 1}, {"relationPublicationStatus": "WAITING_FOR_RUN"}):
            with self.subTest(change=change), self.assertRaises(client.IndustrySyncContractError):
                client.validate_run_state(applied(**change), 12, "producer")
        initial = state(totalCount=None, expectedPageCount=None, missingPageCount=None,
            sourcePayloadCount=0, processedPayloadCount=0, partiallyProcessedPayloadCount=0)
        self.assertIsNone(client.validate_run_state(initial, 12, "producer")["totalCount"])

    def test_completion_retry_repeats_revision_body(self):
        with patch.object(requests, "post", side_effect=[requests.Timeout(), response(applied())]) as post:
            with self.assertRaises(client.IndustrySyncContractError):
                client.complete_sync_run("http://backend.test/completion", 12, "producer", 6)
            client.complete_sync_run("http://backend.test/completion", 12, "producer", 6)
        self.assertEqual([call.kwargs["json"] for call in post.call_args_list], [{"expectedRunRevision": 6}] * 2)

    def test_ingest_preserves_body_and_rejects_wrong_membership(self):
        payload = {
            "syncRunId": 12,
            "pageNo": 1,
            "requestKey": "key",
            "payloadJson": {"raw": "original"},
            "fetchedAt": "fixed",
        }
        data = {"syncRunId": 12, "pageNo": 1, "requestKey": "key", "sourcePayloadId": 5, "processingJobId": 6,
            "status": "PARTIALLY_PROCESSED", "relationPublicationStatus": "WAITING_FOR_RUN", "duplicate": False,
            **dict.fromkeys(client.INGEST_COUNTS, 0)}
        original = copy.deepcopy(payload)
        with patch.object(requests, "post", return_value=response(data)) as post:
            self.assertEqual(client.ingest_page("http://backend.test", payload)["status"], "PARTIALLY_PROCESSED")
        self.assertIs(post.call_args.kwargs["json"], payload)
        self.assertEqual(payload, original)
        for change in ({"pageNo": 2}, {"syncRunId": 13}, {"processingJobId": None}, {"status": "FAILED"},
            {"status": "PARTIAL"}, {"status": "PROCESSING"}, {"status": "UNKNOWN"},
            {"relationPublicationStatus": "UNKNOWN"}, {"relationPublicationStatus": "LEGACY_OBSERVATION_ONLY"},
            {"relationPublicationStatus": "BLOCKED"}, {"requestKey": "raw"}, {"duplicate": 1}):
            with (
                patch.object(requests, "post", return_value=response({**data, **change})),
                self.assertRaises(client.IndustrySyncContractError),
            ):
                client.ingest_page("http://backend.test", payload)
        for field in ("syncRunId", "pageNo", "sourcePayloadId", "processingJobId", *client.INGEST_COUNTS):
            for invalid in (True, "1", -1, None):
                with self.subTest(field=field, invalid=invalid), \
                     patch.object(requests, "post", return_value=response({**data, field: invalid})), \
                     self.assertRaises(client.IndustrySyncContractError):
                    client.ingest_page("http://backend.test", payload)
        for field in data:
            missing = {name: value for name, value in data.items() if name != field}
            with self.subTest(missing=field), patch.object(requests, "post", return_value=response(missing)), \
                 self.assertRaises(client.IndustrySyncContractError):
                client.ingest_page("http://backend.test", payload)
