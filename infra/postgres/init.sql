-- Synthetic, local-only passwords. The official entrypoint runs this on a fresh volume.
CREATE ROLE flowpilot_app LOGIN PASSWORD 'local-app-only';
CREATE ROLE flowpilot_temporal LOGIN PASSWORD 'local-temporal-only';

CREATE DATABASE flowpilot OWNER flowpilot_app;
CREATE DATABASE temporal OWNER flowpilot_temporal;
CREATE DATABASE temporal_visibility OWNER flowpilot_temporal;

REVOKE CONNECT ON DATABASE flowpilot FROM PUBLIC;
REVOKE CONNECT ON DATABASE temporal FROM PUBLIC;
REVOKE CONNECT ON DATABASE temporal_visibility FROM PUBLIC;
REVOKE CONNECT ON DATABASE postgres FROM PUBLIC;
REVOKE CONNECT ON DATABASE template1 FROM PUBLIC;
