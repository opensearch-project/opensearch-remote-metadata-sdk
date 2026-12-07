# OpenSearch Remote Metadata SDK for Java

This repository hosts the OpenSearch Remote Metadata SDK for Java.

The purpose of this SDK is to enable the creation of wrapper clients abstracting the storage of metadata which has historically been put in system indices.

Current implementations include a default (matching existing NodeClient system indices), remote OpenSearch cluster, and DynamoDB.  Additional client implementations are welcome!

For usage instructions, see the [DEVELOPER_GUIDE](DEVELOPER_GUIDE.md).

## Configuring a plugin that uses the SDK

Plugins that integrate the SDK expose its configuration as plugin settings. The ML Commons plugin uses the `plugins.ml_commons.` prefix, and the Flow Framework plugin uses the `plugins.flow_framework.` prefix. All of the following settings are static: add them to `opensearch.yml` on every node and restart the node to apply them.

| Setting | Description |
| :--- | :--- |
| `<prefix>multi_tenancy_enabled` | Boolean. Default is `false`. When `true`, the plugin stores a tenant ID in the `tenant_id` field of each document and checks that a request's tenant ID matches the document's tenant ID. The ML Commons and Flow Framework plugins read the tenant ID from the `x-tenant-id` request header and reject requests that don't include it with `403 Forbidden`. |
| `<prefix>remote_metadata_type` | The metadata store. Valid values are `RemoteOpenSearch` (a remote OpenSearch cluster), `AWSOpenSearchService` (Amazon OpenSearch Service or Amazon OpenSearch Serverless), and `AWSDynamoDB` (DynamoDB for create, read, update, and delete operations and Amazon OpenSearch Service or Amazon OpenSearch Serverless for search, using [zero-ETL replication](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/OpenSearchIngestionForDynamoDB.html)). If not set, the plugin stores metadata in system indexes on the local cluster. |
| `<prefix>remote_metadata_endpoint` | The endpoint of the remote cluster, for example, `https://127.0.0.1:9200`. For `AWSOpenSearchService` and `AWSDynamoDB`, the endpoint of the Amazon OpenSearch Service domain or Amazon OpenSearch Serverless collection. Required for all remote types. |
| `<prefix>remote_metadata_region` | The AWS Region of the remote store. Required for `AWSOpenSearchService` and `AWSDynamoDB`. |
| `<prefix>remote_metadata_service_name` | The service name used to sign requests: `es` for Amazon OpenSearch Service or `aoss` for Amazon OpenSearch Serverless. Required for `AWSOpenSearchService` and `AWSDynamoDB`. |

The `AWSOpenSearchService` and `AWSDynamoDB` clients get AWS credentials from environment variables, the container credentials provider, or the instance profile, in that order.

The `RemoteOpenSearch` client is intended for testing. It authenticates using the `user` and `password` environment variables (default `admin`/`admin`) and doesn't verify TLS certificates.

For remote metadata types, the SDK doesn't create indexes or DynamoDB tables. Create them before you start the cluster.

The following example configures the ML Commons plugin to use DynamoDB with multi-tenancy enabled:

```yaml
plugins.ml_commons.multi_tenancy_enabled: true
plugins.ml_commons.remote_metadata_type: AWSDynamoDB
plugins.ml_commons.remote_metadata_endpoint: https://search-my-domain.us-west-2.es.amazonaws.com
plugins.ml_commons.remote_metadata_region: us-west-2
plugins.ml_commons.remote_metadata_service_name: es
```

## License
This code is licensed under the Apache 2.0 License. See [LICENSE.txt](LICENSE.txt).

## Copyright
Copyright OpenSearch Contributors. See [NOTICE](NOTICE.txt) for details.
