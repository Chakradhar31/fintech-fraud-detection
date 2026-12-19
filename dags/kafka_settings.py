# ---- Kafka connection settings (Azure Event Hubs by default; local Kafka optional) ----
# Shared logic, duplicated in producer/, dags/ and inference/ because each runs in its own image.
import re as _re


def resolve_kafka_settings(env, defaults=None):
    """Build Kafka connection settings from environment variables.

    Azure Event Hubs: set KAFKA_EVENTHUBS_CONNECTION_STRING to a *namespace-level* connection
    string. Bootstrap server, SASL_SSL/PLAIN and the "$ConnectionString" username are derived
    from it, which also avoids putting a literal "$" in .env (docker compose would expand it).
    """
    s = dict(defaults or {})
    keys = {
        "bootstrap_servers": "KAFKA_BOOTSTRAP_SERVERS",
        "topic": "KAFKA_TOPIC",
        "output_topic": "KAFKA_OUTPUT_TOPIC",
        "username": "KAFKA_USERNAME",
        "password": "KAFKA_PASSWORD",
        "security_protocol": "KAFKA_SECURITY_PROTOCOL",
        "sasl_mechanism": "KAFKA_SASL_MECHANISM",
        "compression": "KAFKA_COMPRESSION",
    }
    for key, var in keys.items():
        if env.get(var):
            s[key] = env[var]

    conn = (env.get("KAFKA_EVENTHUBS_CONNECTION_STRING") or "").strip().strip('"')
    # Simpler alternative: namespace + key name + key (only the key is secret)
    ns = (env.get("EVENTHUBS_NAMESPACE") or "").strip().strip('"')
    key = (env.get("EVENTHUBS_SAS_KEY") or "").strip().strip('"')
    if not conn and ns and key:
        if "PASTE" in key.upper() or "<" in key:
            raise ValueError("EVENTHUBS_SAS_KEY in .env is still the placeholder. Paste the Primary key from "
                             "Azure portal > fraud-detection-eh > Shared access policies > RootManageSharedAccessKey")
        ns = ns.replace(".servicebus.windows.net", "")
        key_name = (env.get("EVENTHUBS_SAS_KEY_NAME") or "RootManageSharedAccessKey").strip()
        conn = (f"Endpoint=sb://{ns}.servicebus.windows.net/;"
                f"SharedAccessKeyName={key_name};SharedAccessKey={key}")
    if conn and ("<your" in conn or "PASTE" in conn.upper()):
        raise ValueError("KAFKA_EVENTHUBS_CONNECTION_STRING in .env is still the placeholder")
    s["event_hubs"] = bool(conn)
    if conn:
        if "EntityPath=" in conn:
            raise ValueError("KAFKA_EVENTHUBS_CONNECTION_STRING must be the NAMESPACE connection string "
                             "(Namespace > Shared access policies), not an event hub's (it has EntityPath=)")
        m = _re.search(r"Endpoint=sb://([^/;]+)", conn)
        if not m:
            raise ValueError("Could not find 'Endpoint=sb://<namespace>.servicebus.windows.net/' "
                             "in KAFKA_EVENTHUBS_CONNECTION_STRING")
        if not env.get("KAFKA_BOOTSTRAP_SERVERS") or env.get("KAFKA_BOOTSTRAP_SERVERS") == "kafka:9092":
            s["bootstrap_servers"] = f"{m.group(1)}:9093"
        s.update(security_protocol="SASL_SSL", sasl_mechanism="PLAIN",
                 username="$ConnectionString", password=conn)
        # Kafka compression on Event Hubs is only documented for Premium/Dedicated tiers
        s.setdefault("compression", "none")

    s.setdefault("bootstrap_servers", "kafka:9092")
    s.setdefault("topic", "transactions")
    s.setdefault("output_topic", "fraud_predictions")
    s.setdefault("sasl_mechanism", "PLAIN")
    s.setdefault("compression", "gzip")
    if not s.get("security_protocol"):
        s["security_protocol"] = "SASL_SSL" if s.get("username") else "PLAINTEXT"
    return s
