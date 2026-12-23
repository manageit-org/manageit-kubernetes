# ManageIT Cloud for Kubernetes

Lets a Kubernetes cluster that runs on ManageIT Cloud servers, installed with
Kubespray, kubeadm or anything else, use ManageIT volumes and load balancers
through the public API.

- `manageit-cloud-controller-manager` labels and addresses the nodes, removes
  the nodes of deleted servers, and gives Services of type `LoadBalancer` a load
  balancer.
- `manageit-csi` is the CSI driver `csi.manageit.dev`: volumes for
  PersistentVolumeClaims, expansion, snapshots and raw block volumes.

**The API token has full access to your account.** Anyone who can read the
Secret that holds it, or run a pod that mounts it, controls the account. Read
[the security notes](docs/install.md#the-token).

## Install

See [docs/install.md](docs/install.md). In short, with kubelets started with
`--cloud-provider=external`:

```sh
helm install manageit deploy/helm/manageit-kubernetes --namespace kube-system \
  --set token="$MANAGEIT_TOKEN" --set projectId="$MANAGEIT_PROJECT" \
  --set clusterName=my-cluster \
  --set images.ccm.repository=registry.example.com/manageit-cloud-controller-manager \
  --set images.csi.repository=registry.example.com/manageit-csi
```

No images are published from this repository. Build them and push them to a
registry of your own (`make images`) and name it as above.

## Development

The API client is a sibling checkout, `../manageit-cloud-go`.

```sh
make test       # unit tests, the CSI conformance suite, race detector
make lint
make manifests  # renders deploy/manifests from the chart (needs helm)
make host-test  # formats and mounts loop devices in a privileged container
```

The tests run against an in-process fake of the API (`internal/fakeapi`); none
needs an account or a cluster.

## License

MIT
