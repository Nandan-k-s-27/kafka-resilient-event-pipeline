-- What the pipeline itself needs. scripts/setup_cicd.py runs this once, as ACCOUNTADMIN.
-- Safe to run again. Everything else is in sources/definitions and is deployed by the pipeline.
USE ROLE ACCOUNTADMIN;

CREATE WAREHOUSE IF NOT EXISTS ORDERS_DEPLOY_WH
    WAREHOUSE_SIZE = XSMALL AUTO_SUSPEND = 60 INITIALLY_SUSPENDED = TRUE;
CREATE DATABASE IF NOT EXISTS ORDERS_DEPLOY;

{% for env, sink_key in [("STAGING", staging_key), ("PRODUCTION", production_key)] %}
CREATE SCHEMA IF NOT EXISTS ORDERS_DEPLOY.{{ env }};
CREATE ROLE IF NOT EXISTS ORDERS_DEPLOY_{{ env }};
GRANT ROLE ORDERS_DEPLOY_{{ env }} TO ROLE SYSADMIN;
GRANT CREATE DATABASE, CREATE ROLE ON ACCOUNT TO ROLE ORDERS_DEPLOY_{{ env }};
GRANT USAGE ON WAREHOUSE ORDERS_DEPLOY_WH TO ROLE ORDERS_DEPLOY_{{ env }};
GRANT USAGE ON DATABASE ORDERS_DEPLOY TO ROLE ORDERS_DEPLOY_{{ env }};
GRANT USAGE, CREATE DCM PROJECT, CREATE STAGE ON SCHEMA ORDERS_DEPLOY.{{ env }} TO ROLE ORDERS_DEPLOY_{{ env }};

-- Trusts jobs of this one GitHub environment. There is no password or key to leak.
CREATE USER IF NOT EXISTS ORDERS_DEPLOYER_{{ env }} TYPE = SERVICE;
ALTER USER ORDERS_DEPLOYER_{{ env }} SET
    DEFAULT_ROLE = ORDERS_DEPLOY_{{ env }}
    WORKLOAD_IDENTITY = (
        TYPE = OIDC
        ISSUER = 'https://token.actions.githubusercontent.com'
        SUBJECT = '{{ subject }}:environment:{{ env | lower }}'
    );
GRANT ROLE ORDERS_DEPLOY_{{ env }} TO USER ORDERS_DEPLOYER_{{ env }};

-- The sink writes with a key pair. The deployment gives it the role that may insert.
CREATE USER IF NOT EXISTS ORDERS_SINK_SVC_{{ env }} TYPE = SERVICE;
ALTER USER ORDERS_SINK_SVC_{{ env }} SET RSA_PUBLIC_KEY = '{{ sink_key }}';
{% endfor %}
