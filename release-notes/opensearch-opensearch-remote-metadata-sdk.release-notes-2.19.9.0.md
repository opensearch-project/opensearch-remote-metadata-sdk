## Version 2.19.9 Release Notes

Compatible with OpenSearch and OpenSearch Dashboards version 2.19.9

### Bug Fixes

* Preserve explicit null values in remote cluster update and bulk update documents by serializing with XContent instead of the Jackson mapper ([#504](https://github.com/opensearch-project/opensearch-remote-metadata-sdk/pull/504))
* Use a consistent read for the DynamoDB update pre-read to prevent stale reads and NullPointerExceptions after recent puts ([#509](https://github.com/opensearch-project/opensearch-remote-metadata-sdk/pull/509))
* Reuse `buildGetItemRequest` in DynamoDB retry-update path and reject updates to items whose stored `_source` is not a map (e.g., encrypted items) ([#513](https://github.com/opensearch-project/opensearch-remote-metadata-sdk/pull/513))
