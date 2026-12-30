# Kolombo

A terminal UI for exploring a Kubernetes cluster, in the spirit of k9s. Written in Rust with
[kube-rs](https://kube.rs) and [ratatui](https://ratatui.rs).

Kolombo reads your kubeconfig the same way `kubectl` does and uses its current context.

> **Status:** early and under active development. It has only been developed step by step as a
> learning project; expect rough edges. Several actions change the cluster (edit, delete, cordon,
> drain, apply, rollback and more), so try it on a test cluster first.

## Features

- **Dashboard** as the start screen: cluster facts, CPU / memory / pod totals (used and requested),
  ready/total for pods, deployments, statefulsets and daemonsets, and the latest events. `:dash` returns to it.
- **Namespaces and pods**, kept live by watchers. `Enter` on a namespace opens its pods.
- **Any resource type, CRDs included**, through `:` (see below). Pods and namespaces have dedicated
  views; everything else opens in a generic list.
- **Networking and Gateway API** panes (Ingress, IngressClass, NetworkPolicy, GatewayClass, Gateway,
  ListenerSet, HTTPRoute and the other routes, ReferenceGrant, BackendTLSPolicy). `Enter` walks down
  the hierarchy: GatewayClass → Gateway → ListenerSet → HTTPRoute → Service → Pods (`r` on a Gateway
  or ListenerSet jumps straight to its routes; if it has several types of them, HTTPRoutes). `Esc` climbs back one level at a time.
- **Argo CD** (Application, ApplicationSet, AppProject): `Enter` goes AppProject → ApplicationSets →
  Applications (`r` on a project lists its Applications directly); `Enter` on an Application opens its
  **resource tree** (managed resources, and under workloads the ReplicaSets, Jobs and Pods they own).
- **Helm releases** (`:helm`): read from Helm's release Secrets, newest revision of each. `Enter` shows
  the release's resource tree, `y` its user-supplied values.
- **Port forwarding** (`Ctrl+f` on a pod or Service): listens on `127.0.0.1` only. Forwarded rows are
  marked `⇄` after the name; `:pf` lists the forwards and `Ctrl+d` stops one. A Service forward goes to
  one of its ready pods. Forwards end when you quit or switch context.
  Trust model: the listener has no authentication, so any local user or process (and a web page, via
  DNS rebinding, when the target speaks HTTP) can reach the forwarded port. Do not forward admin
  endpoints on a shared host.
- **Autoscaling, disruption budgets, CRDs and RBAC**: HorizontalPodAutoscalers (target, replicas, metrics
  as current/target), PodDisruptionBudgets (allowed disruptions; `Blocking` when zero allowed would stall
  a drain), CustomResourceDefinitions (`Enter` opens the objects of that type), Roles and ClusterRoles
  (rule summary, wildcards in yellow) and their bindings (`Enter` opens the role).
- **Cluster API** (cluster.x-k8s.io): Clusters, Machines, MachineSets, MachineDeployments, MachinePools,
  MachineHealthChecks, ClusterClasses, KubeadmControlPlanes and KubeadmConfigs, listed from the CRDs the
  cluster serves (any API version). `Enter` walks down: Cluster to its Machines, Machine to its Node,
  MachineDeployment to its MachineSets, MachineSet to its Machines, ClusterClass to the Clusters built from it.
- **Jobs and CronJobs** (batch/v1): `Enter` on a CronJob lists its Jobs, on a Job its pods. `t`
  runs a CronJob now (asks first), `S` suspends or resumes it.
- **Resource tree** (`T`) of a Deployment, StatefulSet, DaemonSet, ReplicaSet, Job, CronJob, Service
  or Ingress: what it owns or selects, down to the pods, refreshed every 5 seconds.
- **Rollout history** (`H`) of a Deployment, StatefulSet or DaemonSet: revisions with their images and
  change cause. `Enter` on an older one rolls back to it (asks first), like `kubectl rollout undo`.
- **Nodes** with gauges for CPU, memory and pod count, roles, version, IP and OS image.
  `Enter` shows the pods running on that node, `f` on a pod goes to its node. On a wide enough terminal
  pods, and PersistentVolumes tied to one node, get a `NODE` column; `/` finds them by node at any width.
- **Problems** (`:issues`): pods, Deployments, StatefulSets, DaemonSets, Jobs and nodes that look
  broken, with the reason. It covers all namespaces, or the namespace of the list you open it from.
  Starting and stopping objects get two minutes before they count. `Enter` opens the object. If a
  type cannot be listed, the view says which one.
- **Details of any object** (`d`): its info, `status.conditions` and events. `j` `k` scroll the
  events. Listing events needs RBAC permission; without it the section says so.
- **Pod details**: containers with state and last termination, conditions, events, labels and
  annotations. `Enter` on a container shows its full spec (command, args, env sources, ports,
  mounts, probes, resources, security context) and, with metrics-server, CPU and memory graphs.
- **Logs** for one or all containers of a pod, merged by timestamp, with time ranges, autoscroll,
  wrapping and a bare fullscreen mode for copy and paste. `l` on a Deployment, StatefulSet,
  DaemonSet, ReplicaSet, Job, Service or NetworkPolicy merges the logs of all its pods; pods that
  start later (a rollout) join automatically. `p` shows the previous (crashed) instance, `/` searches.
- **Shell** (`Ctrl+s` on a pod or container): `bash`, or `sh` when the container has no `bash`. Runs
  `kubectl exec`; exit the shell to come back.
- **Debug container** (`D` on a pod or container), for images with no shell: runs `kubectl debug` with
  the image you name (default `busybox`), sharing the chosen container's processes. An ephemeral
  container cannot be removed again until the pod is deleted.
- **YAML pane** with highlighting, folding, vim keys, visual selection and copy. On a Secret, `x` decodes
  `data`; copying then puts the plain value on the clipboard.
- **Helm history** (`H` in `:helm`): the revisions Helm keeps; Enter on an older one rolls back with
  `helm rollback` (needs `helm` in `PATH`).
- **Flux**: in the list of any `*.toolkit.fluxcd.io` type, `r` asks for a reconcile now and `S` suspends or
  resumes. `:hr` also names Kolombo's own Helm view; the Flux HelmRelease is the next row in the picker.
- **Your own aliases and commands**, in `~/.config/kolombo/config.yaml`. An alias is another name to type
  after `:` or on the command line. `!` on a highlighted namespace, pod or listed object offers the
  commands configured for that kind; the terminal is theirs until you press Enter. `{context}`,
  `{namespace}`, `{name}` and `{kind}` are filled in, each argument stays one argument (no shell), and
  nothing is run under `--readonly`.

  ```yaml
  aliases:
    dp: deployments
  plugins:
    - name: stern logs
      scopes: [pods]        # plural resource names, or "*"
      command: stern
      args: ["--context", "{context}", "-n", "{namespace}", "{name}"]
  ```
- **Apply a YAML file** (`:apply`, then the path): first a server-side dry run with a diff per object,
  then, after a yes, the apply itself with the text that was previewed. Fields owned by others are
  reported as conflicts; `F` takes them over. Secret values are hidden in the diff. A document without
  a namespace goes to the namespace of the open list, else the one of the kubeconfig context.
- **Edit in `$EDITOR`**, delete with confirmation, create namespaces. If an edit cannot be saved (bad YAML,
  a conflict, a rejected field), the file is kept and the message says where it is.
- **Cordon, uncordon and drain** (with the usual `kubectl drain` options).
- **Search** (`/`: fuzzy on the name, substring on status, roles, IPs, hosts and other columns; `/-l app=web,tier!=db` filters by label selector, written as for `kubectl get -l`), sorting by name, status or age, and a namespace picker.
- **Remembers** the open resource, namespace and sort order between runs.

## Requirements

- A recent stable Rust toolchain (edition 2024) to build from source.
- A reachable cluster and a kubeconfig.
- `kubectl` in `PATH` for the pod shell and debug containers.
- [metrics-server](https://github.com/kubernetes-sigs/metrics-server) is optional. Without it the
  usage columns and graphs stay empty and the list says `metrics n/a`.
- A system clipboard for copying from the YAML pane (`arboard`).

## Install

Homebrew (macOS, and Linux on x86_64):

```sh
brew install 0x0BSoD/tap/kolombo
```

Nix, without installing:

```sh
nix run github:0x0BSoD/kolombo
```

Home Manager, as a flake input:

```nix
# flake.nix
inputs.kolombo.url = "github:0x0BSoD/kolombo";

# Home Manager configuration
imports = [ inputs.kolombo.homeManagerModules.default ];
programs.kolombo = {
  enable = true;
  settings.aliases.dp = "deployments"; # written to ~/.config/kolombo/config.yaml
};
```

Release tarballs are on the [releases page](https://github.com/0x0BSoD/kolombo/releases). Neither
package brings `kubectl` or `helm`; install them yourself if you want the actions that need them.

## Build and run

```sh
git clone git@github.com:0x0BSoD/kolombo.git
cd kolombo
cargo run --release
```

Run the tests with `cargo test`.

Options: `-n NAMESPACE` starts on the pods of a namespace, a resource name or alias starts on that list, and
`--readonly` refuses every action that changes the cluster (delete, create, scale, restart, edit,
cordon, drain, shell, debug, apply, rollback, plugins, Flux). The header shows a `READ-ONLY` badge. Port forwards still work.
`--debug` prints the connection steps (context, server, auth plugin, server version) to stderr before
the UI opens; if startup hangs, the last line shows where.

## Keys

Press `?` in any view for the keys of that view. The main ones:

| Key | Action |
| --- | --- |
| `j` `k` / arrows | Move |
| `Enter` | Open: namespace → pods, pod → logs, node → its pods |
| `/` | Search name (fuzzy) and columns (substring); `Esc` clears it |
| `:` | Switch resource type by name or alias (`po`, `svc`, `deploy`, `no`, `ns`, CRDs…) |
| `Ctrl+n` | Namespace picker in the pod list (first row is all namespaces); create namespace in the namespace list |
| `< >` / `A` | Sort column / ascending or descending |
| `d` | Describe |
| `y` | YAML |
| `e` | Edit in `$EDITOR` |
| `Space` | Mark the highlighted row and move down; `Ctrl+a` marks every visible row, `Esc` clears the marks. `Ctrl+d` then deletes the marked rows, `c`/`u` cordon or uncordon marked nodes |
| `Ctrl+d` | Delete (asks first); in `:pf`: stop the forward |
| `Ctrl+f` | Port forward a pod or Service |
| `f` | Pod: go to the node it runs on; `Esc` returns |
| `Ctrl+s` | Shell into a pod or container (`bash`, else `sh`) |
| `s` `R` | Deployment, StatefulSet, ReplicaSet, ReplicationController: scale; Deployment, StatefulSet, DaemonSet: rolling restart (asks first) |
| `Ctrl+x` | Switch kubeconfig context without restarting; the current one stays usable while it connects, `Esc` cancels |
| `l` | Logs of the pod (in a container view: that container); on a workload or Service: logs of all its pods |
| `c` `u` `C` | Node: cordon, uncordon, drain (Shift+c opens the options) |
| `Esc` | Back (namespace list → dashboard, dashboard: quit) |
| `q` | Back one level, like `Esc`; on the dashboard and the namespace list it quits |
| `Ctrl+c` | Quit from anywhere. Asks first while port forwards or changes to the cluster (a drain) are running |

Log view: `1` `2` `3` show the last 1, 5 or 15 minutes, `0` shows everything (up to 20000 lines),
`s` toggles autoscroll, `w` toggles wrapping, `f` toggles fullscreen without timestamps or
container names, `h` `l` pan sideways when not wrapping. `/` searches (ASCII case ignored) and shows only
matching lines, `m` switches between matches and all lines, `n` `N` jump between matches, `Esc` clears.
`p` switches to the previous instance of each container and back; time ranges do not apply there.
`Ctrl+s` saves the lines held (only the matches while only they are shown) to a file.

YAML view: `Space` folds, `s` shows service fields (managed fields, UID and so on), `v` starts a
selection, `y` copies the selection or line, `Y` copies everything, `Ctrl+s` saves it to a file.

## State file

Kolombo keeps its state in `$HOME/.config/kolombo/state` (YAML) and creates it on first run:

```yaml
open: dashboard           # dashboard | namespaces | resource
resource:                 # the open type, as API discovery described it
  name: pods
  kind: Pod
  group: ''
  version: v1
  namespaced: true
namespace: kube-system    # omitted = all namespaces
sort:
  namespaces: { column: name, ascending: true }
  resource:   { column: age,  ascending: false }
```

Missing fields fall back to defaults and a damaged file is ignored, so it is safe to edit or delete.

## Things to know

- Pod edits often fail with `422` (immutable fields) or `409` (the kubelet changed the object);
  that is the API server, not a bug in the editor round trip.
- Drain deletes pods. `Force` together with `Disable eviction` bypasses every safety check.
- `:issues` watches every pod, workload and Job it covers, which is heavy on large clusters. It only
  runs while the view is open.
- The dashboard lists every pod, workload, node and event again every 10 seconds, in pages of 500.
  On a large cluster, leave another view open instead.
- A node's pod count needs a watch on every pod in the cluster, which is heavy on very large
  clusters. It only runs while the node list is open.
- A type without a view of its own shows the server's printer columns, as `kubectl get` does. They
  are fetched as a second list: at most every 5 seconds after objects change, else once a minute. If the server
  does not send them, the list shows name, a guessed status, age and labels.
- Saved files go to `~/.config/kolombo/saved/`, readable only by you. Logs and decoded Secrets saved
  there can hold secrets; delete them when you are done.
- A kept edit file is mode `0600` in the temp directory. After a failed Secret edit it holds the secret; delete
  it when you are done.
- A drain or other change keeps running when you switch context, and stops half done if you quit.
- Without RBAC permission to list a resource, the list stays empty and the status line shows the
  watch error.

## License

[MIT](LICENSE)
