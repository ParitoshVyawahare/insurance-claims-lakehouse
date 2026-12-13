"""
Per-table settings for the silver pipeline.
The pipeline code is generic: it reads these settings and does whatever they say.
"""

TABLE_CONFIG = {
    # ---------------------------------------------------------------- oracle
    "customers": {
        "keys": ["customer_id"],
        "types": {"customer_id": "INT", "date_of_birth": "DATE",
                  "created_at": "TIMESTAMP", "updated_at": "TIMESTAMP"},
        "text_cols": ["state"],
        "email_col": "email",
        "rules": [
            {"name": "dob_not_in_future", "condition": "date_of_birth <= current_date()"},
        ],
    },
    "agents": {
        "keys": ["agent_id"],
        "types": {"agent_id": "INT", "hire_date": "DATE", "updated_at": "TIMESTAMP"},
        "text_cols": ["region"],
    },
    "coverage_types": {
        "keys": ["coverage_code"],
        "types": {"updated_at": "TIMESTAMP"},
        "text_cols": ["coverage_code", "line_of_business"],
    },
    "policies": {
        "keys": ["policy_id"],
        "types": {"policy_id": "INT", "customer_id": "INT", "agent_id": "INT",
                  "start_date": "DATE", "end_date": "DATE",
                  "annual_premium": "DECIMAL(12,2)", "updated_at": "TIMESTAMP"},
        "text_cols": ["line_of_business", "policy_status"],
        "rules": [
            {"name": "end_after_start", "condition": "end_date > start_date"},
            {"name": "premium_positive", "condition": "annual_premium > 0"},
        ],
        "foreign_keys": [
            {"column": "customer_id", "parent": "customers", "parent_key": "customer_id", "rule": "customer_exists"},
            {"column": "agent_id", "parent": "agents", "parent_key": "agent_id", "rule": "agent_exists"},
        ],
    },
    "policy_coverages": {
        "keys": ["policy_coverage_id"],
        "types": {"policy_coverage_id": "INT", "policy_id": "INT",
                  "coverage_limit": "DECIMAL(14,2)", "deductible": "DECIMAL(12,2)",
                  "updated_at": "TIMESTAMP"},
        "text_cols": ["coverage_code"],
        "rules": [
            {"name": "limit_positive", "condition": "coverage_limit > 0"},
            {"name": "deductible_not_negative", "condition": "deductible >= 0"},
        ],
        "foreign_keys": [
            {"column": "policy_id", "parent": "policies", "parent_key": "policy_id", "rule": "policy_exists"},
            {"column": "coverage_code", "parent": "coverage_types", "parent_key": "coverage_code", "rule": "coverage_type_exists"},
        ],
    },
    "premium_payments": {
        "keys": ["premium_payment_id"],
        "types": {"premium_payment_id": "INT", "policy_id": "INT", "payment_date": "DATE",
                  "amount": "DECIMAL(12,2)", "updated_at": "TIMESTAMP"},
        "text_cols": ["payment_method"],
        "rules": [
            {"name": "amount_positive", "condition": "amount > 0"},
        ],
        "foreign_keys": [
            {"column": "policy_id", "parent": "policies", "parent_key": "policy_id", "rule": "policy_exists"},
        ],
    },

    # ------------------------------------------------------------- sqlserver
    "providers": {
        "keys": ["provider_id"],
        "types": {"provider_id": "INT", "updated_at": "TIMESTAMP"},
        "text_cols": ["provider_type", "state"],
    },
    "adjusters": {
        "keys": ["adjuster_id"],
        "types": {"adjuster_id": "INT", "updated_at": "TIMESTAMP"},
        "text_cols": ["team"],
    },
    "claims": {
        "keys": ["claim_id"],
        "types": {"claim_id": "INT", "policy_id": "INT", "provider_id": "INT", "adjuster_id": "INT",
                  "claim_date": "DATE", "reported_date": "DATE",
                  "claim_amount": "DECIMAL(14,2)", "updated_at": "TIMESTAMP"},
        "text_cols": ["claim_type", "claim_status"],
        "rules": [
            {"name": "claim_amount_not_negative", "condition": "claim_amount >= 0"},
            {"name": "reported_on_or_after_claim", "condition": "reported_date >= claim_date"},
        ],
        "foreign_keys": [
            {"column": "policy_id", "parent": "policies", "parent_key": "policy_id", "rule": "policy_exists"},
            {"column": "provider_id", "parent": "providers", "parent_key": "provider_id", "rule": "provider_exists"},
            {"column": "adjuster_id", "parent": "adjusters", "parent_key": "adjuster_id", "rule": "adjuster_exists"},
        ],
        "parent_checks": [
            {"column": "policy_id", "parent": "policies", "parent_key": "policy_id",
             "parent_cols": ["start_date"], "condition": "claim_date >= parent_start_date",
             "rule": "claim_after_policy_start"},
        ],
    },
    "claim_payments": {
        "keys": ["claim_payment_id"],
        "types": {"claim_payment_id": "INT", "claim_id": "INT", "payment_date": "DATE",
                  "paid_amount": "DECIMAL(14,2)", "updated_at": "TIMESTAMP"},
        "rules": [
            {"name": "paid_amount_not_negative", "condition": "paid_amount >= 0"},
        ],
        "foreign_keys": [
            {"column": "claim_id", "parent": "claims", "parent_key": "claim_id", "rule": "claim_exists"},
        ],
    },
    "claim_status_history": {
        "keys": ["status_event_id"],
        "types": {"status_event_id": "INT", "claim_id": "INT",
                  "status_ts": "TIMESTAMP", "updated_at": "TIMESTAMP"},
        "text_cols": ["status"],
        "foreign_keys": [
            {"column": "claim_id", "parent": "claims", "parent_key": "claim_id", "rule": "claim_exists"},
        ],
    },
}

# Parents before children, so foreign-key checks find their parent tables in silver
LOAD_ORDER = [
    "customers", "agents", "coverage_types", "providers", "adjusters",   # no parents
    "policies",                                                         # needs customers, agents
    "policy_coverages", "premium_payments",                             # need policies
    "claims",                                                           # needs policies, providers, adjusters
    "claim_payments", "claim_status_history",                           # need claims
]