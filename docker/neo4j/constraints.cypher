// Neo4j 5.x Constraints and Indexes for AML Account Transfer Graph

CREATE CONSTRAINT account_id_unique IF NOT EXISTS
FOR (a:Account) REQUIRE a.account_id IS UNIQUE;

CREATE CONSTRAINT customer_id_unique IF NOT EXISTS
FOR (c:Customer) REQUIRE c.customer_id IS UNIQUE;

CREATE CONSTRAINT aml_ring_id_unique IF NOT EXISTS
FOR (r:AmlRing) REQUIRE r.ring_id IS UNIQUE;

CREATE INDEX account_country_idx IF NOT EXISTS
FOR (a:Account) ON (a.country_code);

CREATE INDEX account_risk_idx IF NOT EXISTS
FOR (a:Account) ON (a.risk_rating);

CREATE INDEX transfer_tx_id_idx IF NOT EXISTS
FOR ()-[t:TRANSFERRED_TO]-() ON (t.transaction_id);

CREATE INDEX transfer_timestamp_idx IF NOT EXISTS
FOR ()-[t:TRANSFERRED_TO]-() ON (t.event_timestamp);

CREATE INDEX transfer_amount_idx IF NOT EXISTS
FOR ()-[t:TRANSFERRED_TO]-() ON (t.amount);
