# Custom Build for Smaitic Labs

This project contains the changes required by Smaitic Labs to 
run it's connectors for their internal use cases. The changes are not intended to be merged into the main repository, but rather to be used as a custom build for Smaitic Labs.

## MongoDB CDC Connector
The connector has been modified to support the following features:
1. Expose `seatunnel_full_document` as a new field in the output schema.
The original connector required the schema to be defined in advance, which made it difficult to handle dynamic schemas. 
By exposing `seatunnel_full_document`, the connector can now output the entire document as a JSON object, allowing for more flexibility in handling dynamic schemas.
1. Expose `seatunnel_operation_identifier` as a new field in the output schema.
The original connector did not provide a way to identify the type of operation (insert, update, delete) that triggered the change event.
The identifiers are as follows:
- `I` for insert
- `U` for update
- `D` for delete
1. Handle `__mongodb_heartbeat` events by ignoring them.
The original implementation of the connector did not handle `__mongodb_heartbeat` events, which are sent by MongoDB to indicate that the connection is still alive. 
These events do not contain any meaningful data and can be safely ignored. The modified connector now ignores these events, preventing them from being processed and sent to downstream systems.

### Building the connector
To build the connector, you can use the following command:

```bash
mvn spotless:apply -pl seatunnel-connectors-v2/connector-cdc/connector-cdc-mongodb -am -DskipTests
mvn clean package -pl seatunnel-connectors-v2/connector-cdc/connector-cdc-mongodb -am -DskipTests
docker build -t nexus-dockprod.infra.smaitic.in/seatunnel:2.3.12 .
docker push nexus-dockprod.infra.smaitic.in/seatunnel:2.3.12
```

