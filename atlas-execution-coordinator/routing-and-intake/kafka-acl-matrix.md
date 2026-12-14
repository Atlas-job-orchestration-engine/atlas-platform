# Kafka service ACL mapping

| Principal | Grant | Scope |
| --- | --- | --- |
| Atlas command publisher | Write, Describe | Registered worker command topics |
| Atlas observation intake | Read, Describe | Registered observation topics and intake group |
| Worker service identity | Read, Describe | Its own command topic and consumer group |
| Worker service identity | Write, Describe | Its own observation topic |
| Platform operator | Administrative access | Approved topic creation and authorized replay |

Apply the matrix separately per environment. Source topics come from Kafka metadata. Provision Kafka ACLs through the broker platform, verify explicit deny for cross-worker access, and keep worker credentials and groups distinct.
