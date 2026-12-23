-- Run as a role that can create databases, roles and users. Safe to run again.
-- Replace <PUBLIC_KEY> first (see README.md in this folder).

CREATE DATABASE IF NOT EXISTS EVENTS;
CREATE SCHEMA IF NOT EXISTS EVENTS.ORDERS;
USE SCHEMA EVENTS.ORDERS;

-- One row per Kafka offset. The underscore columns answer "is anything missing?"
CREATE TABLE IF NOT EXISTS ORDERS_EVENTS (
    EVENT_ID          VARCHAR(128)  NOT NULL,
    EVENT_TYPE        VARCHAR(64)   NOT NULL,
    ORDER_ID          VARCHAR(128)  NOT NULL,
    CUSTOMER_ID       VARCHAR(128)  NOT NULL,
    AMOUNT_CENTS      NUMBER(19, 0) NOT NULL,
    CURRENCY          VARCHAR(3)    NOT NULL,
    EVENT_TS          TIMESTAMP_TZ  NOT NULL,
    PRODUCED_AT       TIMESTAMP_TZ  NOT NULL,
    SCHEMA_VERSION    NUMBER(10, 0) NOT NULL,
    PAYMENT_METHOD    VARCHAR(64),
    REGION            VARCHAR(32)   NOT NULL,
    _KAFKA_PARTITION  NUMBER(10, 0) NOT NULL,
    _KAFKA_OFFSET     NUMBER(19, 0) NOT NULL,
    _INGESTED_AT      TIMESTAMP_TZ  NOT NULL
);

-- One row per event. The channel removes repeats of an offset, but a producer that sends the
-- same event twice creates two offsets. Newest version wins, as in the Postgres sink.
CREATE OR REPLACE VIEW ORDERS_EVENTS_UNIQUE AS
SELECT *
FROM ORDERS_EVENTS
QUALIFY ROW_NUMBER() OVER (
    PARTITION BY EVENT_ID ORDER BY EVENT_TS DESC, _KAFKA_PARTITION, _KAFKA_OFFSET
) = 1;

-- The sink can add rows to this one table and do nothing else. The default streaming pipe
-- needs no grant of its own.
CREATE ROLE IF NOT EXISTS ORDERS_SINK;
GRANT USAGE ON DATABASE EVENTS TO ROLE ORDERS_SINK;
GRANT USAGE ON SCHEMA EVENTS.ORDERS TO ROLE ORDERS_SINK;
GRANT INSERT ON TABLE EVENTS.ORDERS.ORDERS_EVENTS TO ROLE ORDERS_SINK;

-- TYPE = SERVICE: no password and no browser login, only the key pair
CREATE USER IF NOT EXISTS ORDERS_SINK_SVC
    TYPE = SERVICE
    DEFAULT_ROLE = ORDERS_SINK
    RSA_PUBLIC_KEY = '<PUBLIC_KEY>';
GRANT ROLE ORDERS_SINK TO USER ORDERS_SINK_SVC;
