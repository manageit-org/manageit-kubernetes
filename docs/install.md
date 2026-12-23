# Installing

## What you need

- Servers on ManageIT Cloud as nodes, all in one project. Put them on a private
  network: it is needed for internal load balancers.
- Kubernetes 1.30 or later.
- A project ID and an API token, created under your profile in the console.

The driver finds its machine by the system UUID
(`/sys/class/dmi/id/product_uuid`), which the API reports as the server's
`system_uuid`. Volumes are found on the node by their `serial`. Both fields
must be present in the API's answers.
The controller manager also needs a load balancer's `vip_subnet`; without it
every Service with a subnet or network annotation is refused. A failed detach
can only be retried if the API keeps the volume's server.

## The token

A token has **full access to the account**: it can create and delete servers,
spend credit, and read what the API shows about your servers. It cannot be
limited to a project or to volumes and load balancers.

- Use an account that owns only what this cluster needs.
- Only the two controllers get the token. The node plugin, which runs on every
  node, does not.
- The Secret is in `kube-system`. Limit who can read Secrets there and who can
  create pods there, and turn on encryption of Secrets at rest.
- Revoke the token if a control plane node or a backup of etcd is exposed.

## 1. Prepare the cluster

Every kubelet must start with `--cloud-provider=external`. With Kubespray, set
in `group_vars/all/all.yml`:

```yaml
cloud_provider: external
external_cloud_provider: manual
```

and, if you want snapshots, in `group_vars/k8s_cluster/addons.yml`:

```yaml
csi_snapshot_controller_enabled: true
```

Until the controller manager has run, new nodes carry the taint
`node.cloudprovider.kubernetes.io/uninitialized`, and Pods that do not tolerate
it (CoreDNS among them) stay Pending. Install it right after the cluster.

With kubeadm, set `cloud-provider: external` in `kubeletExtraArgs`.

### A cluster that already runs

Nodes that joined without the flag have no taint and are never initialised.
After changing and restarting the kubelets, taint each node once and let the
controller manager set it up:

```sh
kubectl taint node <name> node.cloudprovider.kubernetes.io/uninitialized=true:NoSchedule
```

A node that already has a `providerID` from elsewhere cannot be changed; delete
the Node object and let it register again.

## 2. Install

Build the images and push them to your registry:

```sh
make images PLATFORMS=linux/amd64     # one platform, into the local Docker
docker tag manageit-csi:0.1.0 registry.example.com/manageit-csi:0.1.0
docker push registry.example.com/manageit-csi:0.1.0
# and the same for manageit-cloud-controller-manager
```

With Helm:

```sh
helm install manageit deploy/helm/manageit-kubernetes --namespace kube-system \
  --set token="$MANAGEIT_TOKEN" --set projectId="$MANAGEIT_PROJECT" \
  --set clusterName=my-cluster \
  --set images.ccm.repository=registry.example.com/manageit-cloud-controller-manager \
  --set images.csi.repository=registry.example.com/manageit-csi
```

The storage driver's helper images come from `registry.k8s.io`, which answers
servers in Iran with 403. Name a registry that carries them, in a values file:

```yaml
images:
  provisioner: REGISTRY/sig-storage/csi-provisioner:v6.4.1
  attacher: REGISTRY/sig-storage/csi-attacher:v4.13.1
  resizer: REGISTRY/sig-storage/csi-resizer:v2.3.1
  snapshotter: REGISTRY/sig-storage/csi-snapshotter:v8.7.1
  registrar: REGISTRY/sig-storage/csi-node-driver-registrar:v2.18.1
  livenessProbe: REGISTRY/sig-storage/livenessprobe:v2.20.1
```

Use your own mirror if you can: these containers get access to your volumes.

A token given with `--set` stays in your shell history and in the Helm release.
To avoid that, make the Secret yourself (see
`deploy/manifests/secret.example.yaml`) and pass `--set existingSecret=manageit`.

Without Helm: create the Secret, then apply
`deploy/manifests/manageit.yaml`, or `manageit-with-snapshots.yaml` if the
snapshot CRDs are installed. Replace `REGISTRY` in the image names first.

`clusterName` goes into the names of load balancers. Give every cluster in a
project its own.

Check that every node has a `providerID` and no `uninitialized` taint:

```sh
kubectl get nodes -o custom-columns=NAME:.metadata.name,ID:.spec.providerID,TAINTS:.spec.taints
```

## Firewall

A load balancer opens its own connections to the nodes. Traffic reaches a node
**from the load balancer's address on the node's subnet, not from the client**.

A node whose server has only the default security group needs nothing: that
group allows everything. With your own security groups, allow on the nodes:

| Protocol | Ports       | Source                                          |
| -------- | ----------- | ----------------------------------------------- |
| TCP      | 30000-32767 | the private subnet of the nodes (health checks) |
| UDP      | 30000-32767 | the private subnet of the nodes, for UDP        |

If the nodes have no private network, the source is the network their addresses
are on, which other customers share: prefer a private network. Use your own
range if you changed the API server's `service-node-port-range`.

## Load balancers

A Service of type `LoadBalancer` gets one load balancer with a listener and a
pool for each port. The members are the nodes' internal IPv4 addresses and the
node port. Deleting the Service deletes the load balancer and its public
address. Both are billed while they exist.

Where its own address goes:

- **Public, default.** On the nodes' private subnet if a router with an external
  gateway connects it, otherwise on the shared network. A public address is
  added in both cases.
- **Internal.** On the nodes' private subnet, with no public address. Traffic
  from inside the cluster goes through the load balancer too (`ipMode: Proxy`).

| Annotation (`service.beta.kubernetes.io/...`) | Meaning |
| --- | --- |
| `manageit-internal-only: "true"` | No public address. |
| `manageit-plan` | Load balancer plan, name or ID. Default: the cheapest, or `ccm.defaultPlan`. Cannot be changed later. |
| `manageit-subnet-id` or `manageit-network-id` | Where the load balancer's own address goes. |
| `manageit-member-subnet-id` | The subnet of the node addresses, when subnets overlap. |
| `manageit-proxy-protocol` | `true` or `v1` for PROXY protocol 1, `v2` for 2, on TCP ports. The application must expect it. |
| `manageit-algorithm` | `round-robin` (default), `least-connections`, `source-ip`. `sessionAffinity: ClientIP` also selects `source-ip`. |

`manageit-internal-only` and the subnet cannot be changed on a load balancer
that exists: the change is refused with an event. Delete and recreate the
Service; its address changes.

The controller replaces a load balancer itself only if it never came up: its
address was never given to the Service, and it is less than an hour old. One
that has served is never deleted while its Service exists.

What is not supported, and is refused with an event rather than ignored:

- `loadBalancerSourceRanges`: a load balancer cannot restrict clients. Use a
  NetworkPolicy together with the PROXY protocol, or filter in the application.
- `loadBalancerIP`, SCTP, IPv6-only Services.
- `externalTrafficPolicy: Local` for UDP.

The application sees the load balancer's address, not the client's, unless you
turn on the PROXY protocol.

### externalTrafficPolicy: Local

Prefer `externalTrafficPolicy: Cluster` (the default) with the PROXY protocol if
the application needs the client's address.

With `Local`, the health check is a TCP connection to the node port: the API
cannot probe the Service's `healthCheckNodePort`. A node is therefore not
drained early. When its last pod exits, connections sent to it can fail for
about 10 to 20 seconds, until the checks take it out. A `preStop` hook does not
help, as the node keeps passing the check until the pod is no longer an
endpoint, and then fails at once.

If two load balancers claim one Service and the spare one already has its
address, neither is deleted: delete the spare in the console.

Load balancers, listeners and pools you make yourself are left alone. Do not
rename the load balancer the controller made or its listeners and pools, and do
not edit its description: the names say which port they serve, and the name and
description say whose the load balancer is. One that has lost both is not taken
over, and the Service reports an error until it has its name back or is deleted.

## Volumes

The chart creates the default StorageClass `manageit-ssd`
(`WaitForFirstConsumer`, `Delete`, expansion allowed). Parameters:

- `type`: the volume type, such as `ssd` or `nvme`.
- `csi.storage.k8s.io/fstype`: `ext4` (default) or `xfs`. XFS needs Linux 5.10
  or later on the nodes.

Things to know:

- Volumes must be virtio disks, which is what the platform attaches: a disk
  that tells no serial is not used.
- A volume is on one node at a time: `ReadWriteOnce` and `ReadWriteOncePod`.
- Sizes are whole GB, up to 1024. A volume only grows; this works while it is in
  use.
- The driver formats a disk only when it created the volume empty, the disk has
  the expected serial and size, it holds no file system or partition table, and
  the places it looks at read as zeros. A volume restored from a snapshot is
  never formatted.
- If staging fails with "holds data that is no known file system" (a format that
  was cut off, for example), check that the volume holds nothing you need, then
  delete the claim and create it again. The driver will not overwrite it.
- A volume restored from a snapshot may not be expandable.
- A node takes `csi.maxVolumesPerNode` (20) volumes besides its system disk.
  Lower it if your nodes have other disks attached by hand.
- The project's limits apply. Server system disks count towards the volume
  limit.

### Snapshots

Snapshots need the CRDs and the snapshot controller of
[external-snapshotter](https://github.com/kubernetes-csi/external-snapshotter),
then `--set snapshots.enabled=true`. A snapshot is crash consistent; stop or
flush the application for more. A snapshot becomes ready only when the whole
volume has been copied, which can take hours for a large one: give backup tools
long timeouts. A project has a limit of 10 snapshots.

## Removing

Delete the Services of type `LoadBalancer` and the PersistentVolumeClaims
**before** uninstalling, or the load balancers, addresses and volumes stay and
are billed.

## Troubleshooting

```sh
kubectl -n kube-system logs deployment/manageit-cloud-controller-manager
kubectl -n kube-system logs deployment/manageit-csi-controller -c csi
kubectl -n kube-system logs daemonset/manageit-csi-node -c csi
kubectl describe service <name>   # events explain a refused setting
```

- A controller that stops at once with "checking access to project" has a wrong
  token, project ID or API address.
- A volume that stays in use after its server has released it, or a detach that
  never finishes, needs support: the driver will not guess.
- "too many requests": the account allows 120 a minute, shared with your other
  tools. Each controller keeps to `requestsPerMinute` (40), after a short burst
  at start. On a private network without a router, members are added one at a
  time, so a load balancer for many nodes and ports takes minutes to settle.
