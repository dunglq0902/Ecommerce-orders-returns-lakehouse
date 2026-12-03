# Production application bundle

See the [rearchitecture plan](../../REARCHITECTURE_PLAN.md) for rollout and recovery criteria.
`deployment.example.json` deliberately contains unresolved image/warehouse values
and documentation-only endpoint addresses; it is not deployable as-is.

`production.py` renders a suspended CronJob, monitor Deployment/Service, restricted
service accounts and default-deny network policies. Persistent platform services
are prerequisites. No cloud resources or public ingress are created.

`production_preflight.py` validates actual dependency capabilities using a private
production env file. `alerts.yaml` is a Prometheus rule file, not a Kubernetes CRD.
The consumer must configure a Prometheus scrape job named `shoplake` and a real
Alertmanager receiver; this repository never sends a message itself.
