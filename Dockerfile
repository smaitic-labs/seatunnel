FROM apache/seatunnel:2.3.12
COPY seatunnel-connectors-v2/connector-cdc/connector-cdc-mongodb/target/connector-cdc-mongodb-2.3.12-2.12.15.jar /opt/seatunnel/connectors/connector-cdc-mongodb-2.3.12.jar