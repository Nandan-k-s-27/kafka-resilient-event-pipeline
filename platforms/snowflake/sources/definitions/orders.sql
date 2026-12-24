-- Removing a DEFINE drops the object at the next deployment. The production job refuses to drop
-- a database, schema or table.

DEFINE DATABASE EVENTS{{env_suffix}};
DEFINE SCHEMA EVENTS{{env_suffix}}.ORDERS;

-- One row per Kafka offset. The underscore columns answer "is anything missing?"
DEFINE TABLE EVENTS{{env_suffix}}.ORDERS.ORDERS_EVENTS (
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
-- Columns are listed because a view on SELECT * breaks when the table gains a column.
DEFINE VIEW EVENTS{{env_suffix}}.ORDERS.ORDERS_EVENTS_UNIQUE AS
SELECT
    EVENT_ID, EVENT_TYPE, ORDER_ID, CUSTOMER_ID, AMOUNT_CENTS, CURRENCY, EVENT_TS, PRODUCED_AT,
    SCHEMA_VERSION, PAYMENT_METHOD, REGION, _KAFKA_PARTITION, _KAFKA_OFFSET, _INGESTED_AT
FROM EVENTS{{env_suffix}}.ORDERS.ORDERS_EVENTS
QUALIFY ROW_NUMBER() OVER (
    PARTITION BY EVENT_ID ORDER BY EVENT_TS DESC, _KAFKA_PARTITION, _KAFKA_OFFSET
) = 1;

-- The sink can add rows to this one table and do nothing else. The default streaming pipe
-- needs no grant of its own.
DEFINE ROLE ORDERS_SINK{{env_suffix}};
GRANT USAGE ON DATABASE EVENTS{{env_suffix}} TO ROLE ORDERS_SINK{{env_suffix}};
GRANT USAGE ON SCHEMA EVENTS{{env_suffix}}.ORDERS TO ROLE ORDERS_SINK{{env_suffix}};
GRANT INSERT ON TABLE EVENTS{{env_suffix}}.ORDERS.ORDERS_EVENTS TO ROLE ORDERS_SINK{{env_suffix}};
GRANT ROLE ORDERS_SINK{{env_suffix}} TO USER {{sink_user}};
