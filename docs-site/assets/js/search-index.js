/* Auto-generated search index for Vessi Documentation. */
window.VESSI_SEARCH_INDEX = [
  {
    "isPage": true,
    "title": "Overview",
    "section": "",
    "category": "Overview",
    "branch": "",
    "url": "./index.html",
    "keywords": "vessi virtax microvm cri kubernetes snapshot checkpoint restore overview cold start warm",
    "text": "Rust-based Kubernetes CRI v1 container runtime built on Virtax microVMs, enabling sub-second warm Pod restoration from in-memory snapshots—plus experimental live migration on feat/live-migration ."
  },
  {
    "isPage": false,
    "title": "Overview",
    "section": "What is Vessi?",
    "category": "Overview",
    "branch": "",
    "url": "./index.html#what-is-vessi",
    "keywords": "vessi virtax microvm cri kubernetes snapshot checkpoint restore overview cold start warm What is Vessi?",
    "text": "Vessi is a Rust-based Kubernetes CRI v1 container runtime that runs single-container Kubernetes Pods inside Virtax microVMs. Instead of booting every Pod from scratch, Vessi can capture a running microVM to a Virtax point (memory snapshot + frozen boot disk) a"
  },
  {
    "isPage": false,
    "title": "Overview",
    "section": "Why Vessi Exists",
    "category": "Overview",
    "branch": "",
    "url": "./index.html#why-vessi-exists",
    "keywords": "vessi virtax microvm cri kubernetes snapshot checkpoint restore overview cold start warm Why Vessi Exists",
    "text": "Conventional container startups repeat the same initialization work on every Pod creation: booting the runtime, loading shared libraries, warming JIT compilers, reading configuration, and populating in-memory lookup tables or caches. When a service spends 2–30"
  },
  {
    "isPage": false,
    "title": "Overview",
    "section": "Key Concepts & Terminology",
    "category": "Overview",
    "branch": "",
    "url": "./index.html#key-concepts",
    "keywords": "vessi virtax microvm cri kubernetes snapshot checkpoint restore overview cold start warm Key Concepts & Terminology",
    "text": "Term Identifier / Artifact Meaning in Vessi Pod Sandbox sbx-<uuid> Logical Kubernetes Pod record in state.json . Vessi does not boot a separate pause container or pause microVM; the single workload VM owns the Pod IP. Base Image Disk dsk_* + vessi.dev/image-re"
  },
  {
    "isPage": false,
    "title": "Overview",
    "section": "How Vessi Differs from Conventional Runtimes",
    "category": "Overview",
    "branch": "",
    "url": "./index.html#how-vessi-differs",
    "keywords": "vessi virtax microvm cri kubernetes snapshot checkpoint restore overview cold start warm How Vessi Differs from Conventional Runtimes",
    "text": "Dimension Conventional (runc / containerd) Vessi (Virtax microVMs) Isolation boundary Host kernel namespaces, cgroups, seccomp, AppArmor Hardware KVM microVM boundary managed by Virtax Warm startup Cold-boot process & re-run warmup every Pod Native CRI Checkpo"
  },
  {
    "isPage": false,
    "title": "Overview",
    "section": "Project Status & Maturity",
    "category": "Overview",
    "branch": "",
    "url": "./index.html#project-status",
    "keywords": "vessi virtax microvm cri kubernetes snapshot checkpoint restore overview cold start warm Project Status & Maturity",
    "text": "Every capability in this documentation is labeled with one of five explicit statuses: Implemented and tested , Implemented but not fully tested , Partially implemented , Planned or under investigation , or Not supported . Features available only on the experim"
  },
  {
    "isPage": false,
    "title": "Overview",
    "section": "Where to Go Next",
    "category": "Overview",
    "branch": "",
    "url": "./index.html#explore-docs",
    "keywords": "vessi virtax microvm cri kubernetes snapshot checkpoint restore overview cold start warm Where to Go Next",
    "text": "Getting Started → Install Vessi, start vessid , configure stock kubelet v1.38.0, and run your first cold → checkpoint → warm restore cycle. Architecture → Workspace crates, CRI-to-Virtax lifecycle, disk/point lineage, networking, and startup reconciliation. Ch"
  },
  {
    "isPage": true,
    "title": "Quick Start & Install",
    "section": "",
    "category": "Getting Started",
    "branch": "",
    "url": "./getting-started/index.html",
    "keywords": "install build rust kubelet runtimeclass docker iptables cgroupsPerQOS vessid vessictl quickstart",
    "text": "Step-by-step instructions to build Vessi, connect it to Virtax and stock Kubernetes v1.38.0 , and complete a full cold-start → checkpoint → warm-restore workflow."
  },
  {
    "isPage": false,
    "title": "Quick Start & Install",
    "section": "Prerequisites & Supported Environments",
    "category": "Getting Started",
    "branch": "",
    "url": "./getting-started/index.html#prerequisites",
    "keywords": "install build rust kubelet runtimeclass docker iptables cgroupsPerQOS vessid vessictl quickstart Prerequisites & Supported Environments",
    "text": "Vessi splits cleanly between your build machine (any Linux or WSL environment) and your worker node (KVM-capable Linux host running Virtax and stock Kubernetes). Component Requirement / Verified Version Notes Build toolchain Rust 1.101.0 ( rust-toolchain.toml "
  },
  {
    "isPage": false,
    "title": "Quick Start & Install",
    "section": "1. Clone, Verify, Build & Install",
    "category": "Getting Started",
    "branch": "",
    "url": "./getting-started/index.html#build-and-install",
    "keywords": "install build rust kubelet runtimeclass docker iptables cgroupsPerQOS vessid vessictl quickstart 1. Clone, Verify, Build & Install",
    "text": "Run on your Linux/WSL build machine. On feat/live-migration , make build produces three binaries: vessid , vessictl , and vessi-migrator . sh Copy git clone https://github.com/Emmo00/vessi.git cd vessi # Optional: switch to main if you do not want experimental"
  },
  {
    "isPage": false,
    "title": "Quick Start & Install",
    "section": "2. Verify Virtax Connectivity",
    "category": "Getting Started",
    "branch": "",
    "url": "./getting-started/index.html#configure-virtax",
    "keywords": "install build rust kubelet runtimeclass docker iptables cgroupsPerQOS vessid vessictl quickstart 2. Verify Virtax Connectivity",
    "text": "Follow the official Virtax documentation ( docs.virtax.dev ) to deploy a cluster and obtain your control API endpoint and operator API key. Confirm the cluster has an alive worker and pool capacity before starting vessid : sh Copy # Replace placeholders with v"
  },
  {
    "isPage": false,
    "title": "Quick Start & Install",
    "section": "3. Start vessid",
    "category": "Getting Started",
    "branch": "",
    "url": "./getting-started/index.html#start-vessid",
    "keywords": "install build rust kubelet runtimeclass docker iptables cgroupsPerQOS vessid vessictl quickstart 3. Start vessid",
    "text": "Run vessid as root on the Kubernetes worker node so it can bind /run/vessi/vessid.sock and write state under /var/lib/vessi : sh Copy sudo env VIRTAX_API = \"<virtax-api-ip>\" VIRTAX_API_KEY = \"<virtax-api-key>\" \\ vessid \\ --socket /run/vessi/vessid.sock \\ --sta"
  },
  {
    "isPage": false,
    "title": "Quick Start & Install",
    "section": "4. Configure Stock kubelet v1.38.0",
    "category": "Getting Started",
    "branch": "",
    "url": "./getting-started/index.html#configure-kubelet",
    "keywords": "install build rust kubelet runtimeclass docker iptables cgroupsPerQOS vessid vessictl quickstart 4. Configure Stock kubelet v1.38.0",
    "text": "Virtax microVMs run outside host systemd pod slices. On systemd hosts, you must set cgroupsPerQOS: false and enforceNodeAllocatable: [] in kubelet-config.yaml ; otherwise kubelet kills every running Vessi Pod within milliseconds of ContainerStarted (see Kubern"
  },
  {
    "isPage": false,
    "title": "Quick Start & Install",
    "section": "5. Create the vessi RuntimeClass",
    "category": "Getting Started",
    "branch": "",
    "url": "./getting-started/index.html#create-runtimeclass",
    "keywords": "install build rust kubelet runtimeclass docker iptables cgroupsPerQOS vessid vessictl quickstart 5. Create the vessi RuntimeClass",
    "text": "Register the vessi handler with Kubernetes and confirm the node reports Ready and vessi://0.1.0 : sh Copy kubectl apply -f - << 'EOF' apiVersion: node.k8s.io/v1 kind: RuntimeClass metadata: name: vessi handler: vessi EOF kubectl get node vessi-node -o wide # E"
  },
  {
    "isPage": false,
    "title": "Quick Start & Install",
    "section": "6. Deploy, Checkpoint & Warm-Restore Your First Workload",
    "category": "Getting Started",
    "branch": "",
    "url": "./getting-started/index.html#first-workload",
    "keywords": "install build rust kubelet runtimeclass docker iptables cgroupsPerQOS vessid vessictl quickstart 6. Deploy, Checkpoint & Warm-Restore Your First Workload",
    "text": "The demo manifests deploy a docker.io/library/python:3.13-alpine HTTP server that populates an in-memory lookup table over 5 seconds, generates a random 128-bit token strictly in RAM (never logged or written to disk), and serves /healthz and /state on port 808"
  },
  {
    "isPage": false,
    "title": "Quick Start & Install",
    "section": "7. Verify & Clean Up",
    "category": "Getting Started",
    "branch": "",
    "url": "./getting-started/index.html#verify-cleanup",
    "keywords": "install build rust kubelet runtimeclass docker iptables cgroupsPerQOS vessid vessictl quickstart 7. Verify & Clean Up",
    "text": "Delete both Pods and clean up stopped CRI sandboxes (kubelet calls StopPodSandbox immediately on deletion and defers RemovePodSandbox garbage collection for ~60 s+): sh Copy kubectl delete pod vessi-demo-restore vessi-demo-cold --wait =true # Optional: remove "
  },
  {
    "isPage": true,
    "title": "Architecture",
    "section": "",
    "category": "Concepts",
    "branch": "",
    "url": "./concepts/architecture.html",
    "keywords": "architecture crates vessi-cri vessi-backend vessi-core vessi-daemon vessi-ctl vessi-migrator state.json reconcile networking disks points",
    "text": "How Vessi's six Rust crates connect stock Kubernetes CRI v1 to Virtax disks, microVMs, memory points, and cross-node ownership recovery."
  },
  {
    "isPage": false,
    "title": "Architecture",
    "section": "Overall System Architecture",
    "category": "Concepts",
    "branch": "",
    "url": "./concepts/architecture.html#overall-architecture",
    "keywords": "architecture crates vessi-cri vessi-backend vessi-core vessi-daemon vessi-ctl vessi-migrator state.json reconcile networking disks points Overall System Architecture",
    "text": "Vessi follows a clean separation between CRI lifecycle management, Virtax API integration, durable state persistence, and cluster-wide live migration orchestration. Neither Kubernetes nor Virtax is forked or patched. Figure 2: Workspace crate layout (Rust edit"
  },
  {
    "isPage": false,
    "title": "Architecture",
    "section": "Component Responsibilities",
    "category": "Concepts",
    "branch": "",
    "url": "./concepts/architecture.html#component-responsibilities",
    "keywords": "architecture crates vessi-cri vessi-backend vessi-core vessi-daemon vessi-ctl vessi-migrator state.json reconcile networking disks points Component Responsibilities",
    "text": "Crate / Binary Branch Key Modules Responsibility vessi-cri Both build.rs , lib.rs Compiles vendored Kubernetes v1.38.0 proto/cri/v1/api.proto unchanged and internal proto/vessi/v1/ownership.proto . Provides format_cri_log_line . vessi-backend Both lib.rs , rea"
  },
  {
    "isPage": false,
    "title": "Architecture",
    "section": "Kubernetes-to-CRI Communication",
    "category": "Concepts",
    "branch": "",
    "url": "./concepts/architecture.html#k8s-cri-communication",
    "keywords": "architecture crates vessi-cri vessi-backend vessi-core vessi-daemon vessi-ctl vessi-migrator state.json reconcile networking disks points Kubernetes-to-CRI Communication",
    "text": "vessid listens on a Unix domain socket (default /run/vessi/vessid.sock ) serving standard gRPC over HTTP/2. When configured with containerRuntimeEndpoint: unix:///run/vessi/vessid.sock , stock kubelet v1.38.0 dispatches image and Pod/container lifecycle RPCs t"
  },
  {
    "isPage": false,
    "title": "Architecture",
    "section": "Backend Abstraction & Fake Backend",
    "category": "Concepts",
    "branch": "",
    "url": "./concepts/architecture.html#backend-abstraction",
    "keywords": "architecture crates vessi-cri vessi-backend vessi-core vessi-daemon vessi-ctl vessi-migrator state.json reconcile networking disks points Backend Abstraction & Fake Backend",
    "text": "VirtaxBackend ( crates/vessi-backend/src/lib.rs ) abstracts every external operation against Virtax: network provisioning, OCI image disk pulling/copying/removal, microVM creation (cold OCI or warm from point), lifecycle control ( stop , remove , watch ), poin"
  },
  {
    "isPage": false,
    "title": "Architecture",
    "section": "Core State Management ( state.json )",
    "category": "Concepts",
    "branch": "",
    "url": "./concepts/architecture.html#core-state-management",
    "keywords": "architecture crates vessi-cri vessi-backend vessi-core vessi-daemon vessi-ctl vessi-migrator state.json reconcile networking disks points Core State Management ( state.json )",
    "text": "StateStore persists a single JSON document at <state_dir>/state.json (default /var/lib/vessi/state.json ) containing four maps: network_id — cached Virtax network ID for --network (default vessi-pods ). images — pulled OCI base disks keyed by Virtax disk ID ( "
  },
  {
    "isPage": false,
    "title": "Architecture",
    "section": "Machine, Disk, and Point Relationships",
    "category": "Concepts",
    "branch": "",
    "url": "./concepts/architecture.html#storage-lineage",
    "keywords": "architecture crates vessi-cri vessi-backend vessi-core vessi-daemon vessi-ctl vessi-migrator state.json reconcile networking disks points Machine, Disk, and Point Relationships",
    "text": "Virtax represents OCI images, writable root filesystems, and saved snapshots using three linked primitives: disks ( dsk_* ), machines ( mch_* ), and points ( pnt_* ). Vessi strictly avoids mutating base image disks or frozen point disks: Figure 3: Storage and "
  },
  {
    "isPage": false,
    "title": "Architecture",
    "section": "Networking Architecture",
    "category": "Concepts",
    "branch": "",
    "url": "./concepts/architecture.html#networking-architecture",
    "keywords": "architecture crates vessi-cri vessi-backend vessi-core vessi-daemon vessi-ctl vessi-migrator state.json reconcile networking disks points Networking Architecture",
    "text": "Vessi does not invoke CNI binaries. Instead, ensure_network creates or reuses a Virtax network (default vessi-pods ) and attaches every microVM via Net::new(\"eth0\", &net_id) . On the host, Virtax exposes the overlay subnet (e.g. 10.64.0.0/16 ) through the virt"
  },
  {
    "isPage": false,
    "title": "Architecture",
    "section": "Startup Reconciliation & Resource Cleanup",
    "category": "Concepts",
    "branch": "",
    "url": "./concepts/architecture.html#startup-reconciliation",
    "keywords": "architecture crates vessi-cri vessi-backend vessi-core vessi-daemon vessi-ctl vessi-migrator state.json reconcile networking disks points Startup Reconciliation & Resource Cleanup",
    "text": "On every startup, vessid runs reconcile_on_startup_with_worker ( crates/vessi-daemon/src/reconcile.rs ) holding all sorted per-container locks before binding its gRPC socket: Ensure network ID: Refreshes state.network_id from Virtax. Scan cluster machines: Spl"
  },
  {
    "isPage": true,
    "title": "Core Capabilities",
    "section": "",
    "category": "Capabilities",
    "branch": "",
    "url": "./capabilities/index.html",
    "keywords": "capabilities runtimeservice imageservice sandbox container pullimage logs reopen execsync readiness exit code cleanup reconcile",
    "text": "Implementation details, interfaces, status badges, limitations, and examples for every runtime capability built into vessid and vessictl ."
  },
  {
    "isPage": false,
    "title": "Core Capabilities",
    "section": "1. CRI v1 RuntimeService",
    "category": "Capabilities",
    "branch": "",
    "url": "./capabilities/index.html#runtime-service",
    "keywords": "capabilities runtimeservice imageservice sandbox container pullimage logs reopen execsync readiness exit code cleanup reconcile 1. CRI v1 RuntimeService",
    "text": "Partially implemented (22 / 37 RPCs) What it does Implements the core Kubernetes CRI v1 RuntimeService RPCs required by stock kubelet v1.38.0 to report readiness, manage Pod sandboxes and single-container lifecycles, read logs, run ExecSync probes, and perform"
  },
  {
    "isPage": false,
    "title": "Core Capabilities",
    "section": "2. CRI v1 ImageService",
    "category": "Capabilities",
    "branch": "",
    "url": "./capabilities/index.html#image-service",
    "keywords": "capabilities runtimeservice imageservice sandbox container pullimage logs reopen execsync readiness exit code cleanup reconcile 2. CRI v1 ImageService",
    "text": "Partially implemented (5 / 9 RPCs) What it does Pulls OCI container images into Virtax base disks, lists pulled images, queries image status, removes unused image disks, and reports stub filesystem usage. Why it exists Decouples image fetching and caching from"
  },
  {
    "isPage": false,
    "title": "Core Capabilities",
    "section": "3. Pod Sandbox Creation & Management",
    "category": "Capabilities",
    "branch": "",
    "url": "./capabilities/index.html#pod-sandboxes",
    "keywords": "capabilities runtimeservice imageservice sandbox container pullimage logs reopen execsync readiness exit code cleanup reconcile 3. Pod Sandbox Creation & Management",
    "text": "Implemented and tested What it does Creates, tracks, lists, stops, and removes Pod sandbox records with upfront validation of runtime handler, host networking, host ports, metadata uniqueness, and restore/adoption annotations. Why it exists Provides the CRI pa"
  },
  {
    "isPage": false,
    "title": "Core Capabilities",
    "section": "4. Container Lifecycle (Create / Start / Stop / Remove)",
    "category": "Capabilities",
    "branch": "",
    "url": "./capabilities/index.html#container-lifecycle",
    "keywords": "capabilities runtimeservice imageservice sandbox container pullimage logs reopen execsync readiness exit code cleanup reconcile 4. Container Lifecycle (Create / Start / Stop / Remove)",
    "text": "Implemented and tested What it does Implements the full single-container state machine ( Created → Running → Exited ) backed by one Virtax microVM per container. Why it exists Maps Kubernetes container operations cleanly onto Virtax boot disks and microVM life"
  },
  {
    "isPage": false,
    "title": "Core Capabilities",
    "section": "5. Virtax MicroVM Creation & Resource Configuration",
    "category": "Capabilities",
    "branch": "",
    "url": "./capabilities/index.html#microvm-resources",
    "keywords": "capabilities runtimeservice imageservice sandbox container pullimage logs reopen execsync readiness exit code cleanup reconcile 5. Virtax MicroVM Creation & Resource Configuration",
    "text": "Implemented and tested What it does Translates Kubernetes CPU, memory, command, args, working directory, environment variables, and user ID/username into Virtax OCI microVM specs. Why it exists Virtax allocates real vCPUs and guest RAM in discrete steps; Kuber"
  },
  {
    "isPage": false,
    "title": "Core Capabilities",
    "section": "6. Networking & Pod IP Handling",
    "category": "Capabilities",
    "branch": "",
    "url": "./capabilities/index.html#networking-pod-ip",
    "keywords": "capabilities runtimeservice imageservice sandbox container pullimage logs reopen execsync readiness exit code cleanup reconcile 6. Networking & Pod IP Handling",
    "text": "Implemented and tested (single-node & direct IP) What it does Provisions a shared Virtax overlay network (default vessi-pods ), attaches eth0 to each microVM, and publishes the assigned IP via CRI PodSandboxStatus.network.ip . Why it exists Provides routable P"
  },
  {
    "isPage": false,
    "title": "Core Capabilities",
    "section": "7. Container Logs & ReopenContainerLog",
    "category": "Capabilities",
    "branch": "",
    "url": "./capabilities/index.html#logs-reopen",
    "keywords": "capabilities runtimeservice imageservice sandbox container pullimage logs reopen execsync readiness exit code cleanup reconcile 7. Container Logs & ReopenContainerLog",
    "text": "Implemented and tested (live kubelet R4) What it does Streams stdout and stderr lines from Virtax microVMs into kubelet's container log file in Kubernetes CRI log format and supports log rotation via ReopenContainerLog . Why it exists Powers kubectl logs and k"
  },
  {
    "isPage": false,
    "title": "Core Capabilities",
    "section": "8. ExecSync , Readiness Probes & Exit-Code Reporting",
    "category": "Capabilities",
    "branch": "",
    "url": "./capabilities/index.html#exec-probes-exit",
    "keywords": "capabilities runtimeservice imageservice sandbox container pullimage logs reopen execsync readiness exit code cleanup reconcile 8. ExecSync , Readiness Probes & Exit-Code Reporting",
    "text": "Implemented and tested (live kubelet R4/R5) What it does Runs synchronous commands inside a running microVM (capturing stdout, stderr, and exit code) and watches for main-process termination to report exact container exit codes. Why it exists Drives Kubernetes"
  },
  {
    "isPage": false,
    "title": "Core Capabilities",
    "section": "9. Resource Cleanup & Daemon Restart Recovery",
    "category": "Capabilities",
    "branch": "",
    "url": "./capabilities/index.html#cleanup-recovery",
    "keywords": "capabilities runtimeservice imageservice sandbox container pullimage logs reopen execsync readiness exit code cleanup reconcile 9. Resource Cleanup & Daemon Restart Recovery",
    "text": "Implemented and tested (live kill -9 R6) What it does Ensures stopped/removed Pods leave zero orphaned Virtax machines or container boot disks, and reconciles local state seamlessly across vessid crashes ( kill -9 ). Why it exists MicroVM crashes or abrupt dae"
  },
  {
    "isPage": true,
    "title": "Checkpoint & Restore",
    "section": "",
    "category": "Capabilities",
    "branch": "",
    "url": "./capabilities/checkpoint-restore.html",
    "keywords": "checkpoint restore point pnt_ CheckpointPod RestorePod manifest.json env_hashes sha256 vessi.dev/restore-from R7 R8 R9 R10 R11 R12 R13 clone safety enableServiceLinks",
    "text": "How Vessi captures live microVM memory into Virtax points, validates restore compatibility with SHA-256 env_hashes , and boots warm Pods in ~0.48 s without stopping the source."
  },
  {
    "isPage": false,
    "title": "Checkpoint & Restore",
    "section": "What a Virtax Point Represents",
    "category": "Capabilities",
    "branch": "",
    "url": "./capabilities/checkpoint-restore.html#virtax-points",
    "keywords": "checkpoint restore point pnt_ CheckpointPod RestorePod manifest.json env_hashes sha256 vessi.dev/restore-from R7 R8 R9 R10 R11 R12 R13 clone safety enableServiceLinks What a Virtax Point Represents",
    "text": "A Virtax point ( pnt_* ) is an immutable snapshot captured from a running microVM. It holds: Guest RAM pages & vCPU state: The live heap, loaded libraries, warmed JIT caches, Python tables, and running threads. Frozen boot disk ( point.disk(\"boot\") ): Point-in"
  },
  {
    "isPage": false,
    "title": "Checkpoint & Restore",
    "section": "How CheckpointPod Works",
    "category": "Capabilities",
    "branch": "",
    "url": "./capabilities/checkpoint-restore.html#checkpoint-pod",
    "keywords": "checkpoint restore point pnt_ CheckpointPod RestorePod manifest.json env_hashes sha256 vessi.dev/restore-from R7 R8 R9 R10 R11 R12 R13 clone safety enableServiceLinks How CheckpointPod Works",
    "text": "Vessi implements CRI CheckpointPod (and explicitly rejects CheckpointContainer with Unimplemented ). Internally ( crates/vessi-daemon/src/service.rs ), every call enforces strict proto preconditions: Caller deadline required: Parses the standard gRPC grpc-time"
  },
  {
    "isPage": false,
    "title": "Checkpoint & Restore",
    "section": "Checkpoint Metadata ( manifest.json )",
    "category": "Capabilities",
    "branch": "",
    "url": "./capabilities/checkpoint-restore.html#manifest-schema",
    "keywords": "checkpoint restore point pnt_ CheckpointPod RestorePod manifest.json env_hashes sha256 vessi.dev/restore-from R7 R8 R9 R10 R11 R12 R13 clone safety enableServiceLinks Checkpoint Metadata ( manifest.json )",
    "text": "A checkpoint directory on disk contains a single JSON file, manifest.json (version 1 ). Here is the exact schema written by vessi_core::checkpoint::CheckpointManifest : manifest.json schema Copy { \"version\" : 1, \"point_id\" : \"pnt_bc6809312130e96a0f8c\", \"contai"
  },
  {
    "isPage": false,
    "title": "Checkpoint & Restore",
    "section": "Two Restoration Entry Points",
    "category": "Capabilities",
    "branch": "",
    "url": "./capabilities/checkpoint-restore.html#restore-flows",
    "keywords": "checkpoint restore point pnt_ CheckpointPod RestorePod manifest.json env_hashes sha256 vessi.dev/restore-from R7 R8 R9 R10 R11 R12 R13 clone safety enableServiceLinks Two Restoration Entry Points",
    "text": "Stock Kubernetes v1.38.0 kubelet does not implement KEP-5823 ( Pod.spec.restoreFrom , CheckpointPod , or RestorePod ). Vessi therefore exposes two working restore paths that share the exact same validate_restore_compat() gate: 1. Kubernetes Pod Annotation ( ve"
  },
  {
    "isPage": false,
    "title": "Checkpoint & Restore",
    "section": "Preserved State vs Fresh Identity",
    "category": "Capabilities",
    "branch": "",
    "url": "./capabilities/checkpoint-restore.html#preserved-vs-fresh",
    "keywords": "checkpoint restore point pnt_ CheckpointPod RestorePod manifest.json env_hashes sha256 vessi.dev/restore-from R7 R8 R9 R10 R11 R12 R13 clone safety enableServiceLinks Preserved State vs Fresh Identity",
    "text": "Item After Warm Restore Verified By Application heap, lookup tables, RAM tokens Preserved verbatim from capture moment R9, R16 (20/20 token match) Process state & writable disk contents Preserved (on a fresh cloned boot disk) Spike S1, R9 Virtax MachineId New "
  },
  {
    "isPage": false,
    "title": "Checkpoint & Restore",
    "section": "Restore Compatibility Validation ( validate_restore_compat )",
    "category": "Capabilities",
    "branch": "",
    "url": "./capabilities/checkpoint-restore.html#compatibility-matrix",
    "keywords": "checkpoint restore point pnt_ CheckpointPod RestorePod manifest.json env_hashes sha256 vessi.dev/restore-from R7 R8 R9 R10 R11 R12 R13 clone safety enableServiceLinks Restore Compatibility Validation ( validate_restore_compat )",
    "text": "Both annotation restore and RestorePod reject a restore if any of the following fields diverge from manifest.json : Field Rule Common Gotcha version Must equal 1 Unsupported manifest version error container_name Exact match Container must be named identically "
  },
  {
    "isPage": false,
    "title": "Checkpoint & Restore",
    "section": "Clone-Safety Operational Considerations",
    "category": "Capabilities",
    "branch": "",
    "url": "./capabilities/checkpoint-restore.html#clone-safety",
    "keywords": "checkpoint restore point pnt_ CheckpointPod RestorePod manifest.json env_hashes sha256 vessi.dev/restore-from R7 R8 R9 R10 R11 R12 R13 clone safety enableServiceLinks Clone-Safety Operational Considerations",
    "text": "Because warm restore duplicates running process memory byte-for-byte, applications must be designed with snapshot cloning in mind: Secrets & per-instance identity: Capture checkpoints before generating per-instance API tokens, TLS session keys, or tenant crede"
  },
  {
    "isPage": false,
    "title": "Checkpoint & Restore",
    "section": "Working Examples",
    "category": "Capabilities",
    "branch": "",
    "url": "./capabilities/checkpoint-restore.html#working-examples",
    "keywords": "checkpoint restore point pnt_ CheckpointPod RestorePod manifest.json env_hashes sha256 vessi.dev/restore-from R7 R8 R9 R10 R11 R12 R13 clone safety enableServiceLinks Working Examples",
    "text": "Checkpoint & Inspect sh Copy SBX =$(sudo crictl --runtime-endpoint unix:///run/vessi/vessid.sock pods --name vessi-demo-cold -q ) sudo mkdir -p /var/lib/vessi/checkpoints/warm-demo sudo vessictl checkpoint \"$SBX\" --output /var/lib/vessi/checkpoints/warm-demo -"
  },
  {
    "isPage": true,
    "title": "Live Migration & Drain",
    "section": "",
    "category": "Capabilities",
    "branch": "feat/live-migration",
    "url": "./capabilities/live-migration.html",
    "keywords": "live migration kubectl drain vessi-migrator VessiMigration CRD VessiOwnershipService ownership epoch FrozenForMove Adopting Relinquished webhook ClusterIP MASQUERADE kube-proxy",
    "text": "Cross-node live microVM migration using Virtax pre-copy move_() , durable CRI ownership fencing, VessiMigration CRD reconciliation, and stock kubectl drain support."
  },
  {
    "isPage": false,
    "title": "Live Migration & Drain",
    "section": "Architecture & Separation of Concerns",
    "category": "Capabilities",
    "branch": "feat/live-migration",
    "url": "./capabilities/live-migration.html#overview-architecture",
    "keywords": "live migration kubectl drain vessi-migrator VessiMigration CRD VessiOwnershipService ownership epoch FrozenForMove Adopting Relinquished webhook ClusterIP MASQUERADE kube-proxy Architecture & Separation of Concerns",
    "text": "Rather than emulating migration with stop-and-restore, Vessi uses Virtax's native pre-copy live move ( machine().move_() ) to transfer a running microVM across workers while preserving guest RAM and open direct TCP sockets. Kubernetes's proto/cri/v1/api.proto "
  },
  {
    "isPage": false,
    "title": "Live Migration & Drain",
    "section": "CRI Ownership Protocol & Fencing",
    "category": "Capabilities",
    "branch": "feat/live-migration",
    "url": "./capabilities/live-migration.html#ownership-fencing",
    "keywords": "live migration kubectl drain vessi-migrator VessiMigration CRD VessiOwnershipService ownership epoch FrozenForMove Adopting Relinquished webhook ClusterIP MASQUERADE kube-proxy CRI Ownership Protocol & Fencing",
    "text": "Two daemons must never treat the same migrated microVM as theirs simultaneously. Vessi enforces strict ownership ordering persisted to state.json and mirrored onto Virtax machine labels ( vessi.dev/owner-epoch , vessi.dev/migration-token , vessi.dev/node ): Fi"
  },
  {
    "isPage": false,
    "title": "Live Migration & Drain",
    "section": "Standalone & Deployment / ReplicaSet Migration",
    "category": "Capabilities",
    "branch": "feat/live-migration",
    "url": "./capabilities/live-migration.html#standalone-vs-deployment",
    "keywords": "live migration kubectl drain vessi-migrator VessiMigration CRD VessiOwnershipService ownership epoch FrozenForMove Adopting Relinquished webhook ClusterIP MASQUERADE kube-proxy Standalone & Deployment / ReplicaSet Migration",
    "text": "Standalone Pods ( Move-Before-Create-Pod-B ) vessi-migrator freezes Pod A, finishes the Virtax pre-copy move to the destination worker, and only then creates destination Pod B with adoption annotations ( vessi.dev/adopt-machine , vessi.dev/migration-token , ve"
  },
  {
    "isPage": false,
    "title": "Live Migration & Drain",
    "section": "kubectl drain Integration",
    "category": "Capabilities",
    "branch": "feat/live-migration",
    "url": "./capabilities/live-migration.html#kubectl-drain",
    "keywords": "live migration kubectl drain vessi-migrator VessiMigration CRD VessiOwnershipService ownership epoch FrozenForMove Adopting Relinquished webhook ClusterIP MASQUERADE kube-proxy kubectl drain Integration",
    "text": "The controller watches cordoned Vessi nodes ( spec.unschedulable: true and vessi.dev/runtime: \"true\" ) and deterministically creates drain-<pod>-<uid8> VessiMigration CRs labeled vessi.dev/trigger=node-drain , serialized one active migration per source node. I"
  },
  {
    "isPage": false,
    "title": "Live Migration & Drain",
    "section": "Pod Identity Compatibility Contract",
    "category": "Capabilities",
    "branch": "feat/live-migration",
    "url": "./capabilities/live-migration.html#identity-contract",
    "keywords": "live migration kubectl drain vessi-migrator VessiMigration CRD VessiOwnershipService ownership epoch FrozenForMove Adopting Relinquished webhook ClusterIP MASQUERADE kube-proxy Pod Identity Compatibility Contract",
    "text": "Destination Pod B gets a new Kubernetes name, UID, and container ID, while the migrated guest process keeps executing uninterrupted with its startup hostname, PID ( 1 ), and startup environment variables (including any Pod UID injected at initial boot). Applic"
  },
  {
    "isPage": false,
    "title": "Live Migration & Drain",
    "section": "Empirical Networking Matrix (Measured Live)",
    "category": "Capabilities",
    "branch": "feat/live-migration",
    "url": "./capabilities/live-migration.html#networking-matrix",
    "keywords": "live migration kubectl drain vessi-migrator VessiMigration CRD VessiOwnershipService ownership epoch FrozenForMove Adopting Relinquished webhook ClusterIP MASQUERADE kube-proxy Empirical Networking Matrix (Measured Live)",
    "text": "Measured 2 Jan 2027 on two EC2 nodes ( node-a 172.31.28.86 / worker-0 → node-b 172.31.19.22 / worker-1 , Virtax 0.1.30 , shared NVMe-oF TCP pool, stock Kubernetes v1.38.0 + kube-proxy --proxy-mode=iptables ): Network Path Result Measured Detail Pre-existing di"
  },
  {
    "isPage": false,
    "title": "Live Migration & Drain",
    "section": "Measured Live Migration Results & Failure Recovery",
    "category": "Capabilities",
    "branch": "feat/live-migration",
    "url": "./capabilities/live-migration.html#live-migration-results",
    "keywords": "live migration kubectl drain vessi-migrator VessiMigration CRD VessiOwnershipService ownership epoch FrozenForMove Adopting Relinquished webhook ClusterIP MASQUERADE kube-proxy Measured Live Migration Results & Failure Recovery",
    "text": "Live Scenario Move / Wall Direct TCP Continuity Outcome Virtax S6 ( worker-0 → worker-1 ) held_still=32 ms / 298.9 ms 63 replies, max_gap=60.79 ms token_match=true Virtax S6 call-off ( --max-downtime-ms 1 ) Aborted in 78.8 ms 131 replies, max_gap=25.54 ms Stay"
  },
  {
    "isPage": false,
    "title": "Live Migration & Drain",
    "section": "Usage",
    "category": "Capabilities",
    "branch": "feat/live-migration",
    "url": "./capabilities/live-migration.html#usage-live-migration",
    "keywords": "live migration kubectl drain vessi-migrator VessiMigration CRD VessiOwnershipService ownership epoch FrozenForMove Adopting Relinquished webhook ClusterIP MASQUERADE kube-proxy Usage",
    "text": "sh Copy # 1. Install the VessiMigration CRD and reference webhooks # (edit deploy/webhooks/webhooks.yaml with your URL base and CA bundle first) kubectl apply -f deploy/crd/vessimigrations.yaml kubectl apply -f deploy/webhooks/webhooks.yaml # 2. Start vessid w"
  },
  {
    "isPage": true,
    "title": "Kubernetes Integration",
    "section": "",
    "category": "Operational Guides",
    "branch": "",
    "url": "./guides/kubernetes-integration.html",
    "keywords": "kubernetes kubelet runtimeclass cgroupsPerQOS enforceNodeAllocatable taints nodeSelector automountServiceAccountToken enableServiceLinks system mounts",
    "text": "How to configure stock Kubernetes v1.38.0 to run Vessi workloads reliably, including the mandatory systemd cgroup settings and Pod spec rules."
  },
  {
    "isPage": false,
    "title": "Kubernetes Integration",
    "section": "RuntimeClass Registration",
    "category": "Operational Guides",
    "branch": "",
    "url": "./guides/kubernetes-integration.html#runtime-class",
    "keywords": "kubernetes kubelet runtimeclass cgroupsPerQOS enforceNodeAllocatable taints nodeSelector automountServiceAccountToken enableServiceLinks system mounts RuntimeClass Registration",
    "text": "Vessi registers under the standard Kubernetes RuntimeClass API ( node.k8s.io/v1 ). Any Pod setting spec.runtimeClassName: vessi instructs kubelet to pass runtime_handler: \"vessi\" in RunPodSandbox and RestorePod . runtimeclass.yaml Copy apiVersion : node.k8s.io"
  },
  {
    "isPage": false,
    "title": "Kubernetes Integration",
    "section": "Kubelet Configuration ( cgroupsPerQOS: false )",
    "category": "Operational Guides",
    "branch": "",
    "url": "./guides/kubernetes-integration.html#systemd-cgroups",
    "keywords": "kubernetes kubelet runtimeclass cgroupsPerQOS enforceNodeAllocatable taints nodeSelector automountServiceAccountToken enableServiceLinks system mounts Kubelet Configuration ( cgroupsPerQOS: false )",
    "text": "When running stock kubelet v1.38.0 on systemd-based Linux hosts, the following four settings are required in KubeletConfiguration : kubelet-config.yaml Copy apiVersion : kubelet.config.k8s.io/v1beta1 kind : KubeletConfiguration cgroupDriver : systemd container"
  },
  {
    "isPage": false,
    "title": "Kubernetes Integration",
    "section": "Required Node Labels, Annotations & Taints",
    "category": "Operational Guides",
    "branch": "",
    "url": "./guides/kubernetes-integration.html#node-labels-taints",
    "keywords": "kubernetes kubelet runtimeclass cgroupsPerQOS enforceNodeAllocatable taints nodeSelector automountServiceAccountToken enableServiceLinks system mounts Required Node Labels, Annotations & Taints",
    "text": "Key Kind Value / Example Purpose vessi.dev/runtime=true:NoSchedule Taint NoSchedule Prevents standard container Pods from scheduling onto Vessi nodes vessi.dev/runtime Label \"true\" Used by Pod nodeSelector and vessi-migrator drain/destination selection vessi.d"
  },
  {
    "isPage": false,
    "title": "Kubernetes Integration",
    "section": "Pod Spec Requirements & Best Practices",
    "category": "Operational Guides",
    "branch": "",
    "url": "./guides/kubernetes-integration.html#pod-deployment",
    "keywords": "kubernetes kubelet runtimeclass cgroupsPerQOS enforceNodeAllocatable taints nodeSelector automountServiceAccountToken enableServiceLinks system mounts Pod Spec Requirements & Best Practices",
    "text": "Every Pod scheduled onto a Vessi node should include: runtimeClassName: vessi automountServiceAccountToken: false — mandatory today because projected service account token mounts are rejected as user volumes. enableServiceLinks: false — strongly recommended so"
  },
  {
    "isPage": false,
    "title": "Kubernetes Integration",
    "section": "Kubelet Lifecycle Interactions",
    "category": "Operational Guides",
    "branch": "",
    "url": "./guides/kubernetes-integration.html#lifecycle-interactions",
    "keywords": "kubernetes kubelet runtimeclass cgroupsPerQOS enforceNodeAllocatable taints nodeSelector automountServiceAccountToken enableServiceLinks system mounts Kubelet Lifecycle Interactions",
    "text": "4 built-in kubelet mounts: Stock kubelet v1.38.0 injects /dev/termination-log , /etc/hosts , /etc/hostname , and /etc/resolv.conf even on zero-volume Pods. is_kubelet_system_mount() allowlists these four paths without bind-mounting them into the microVM (Virta"
  },
  {
    "isPage": false,
    "title": "Kubernetes Integration",
    "section": "Supported vs Unsupported Kubernetes Features",
    "category": "Operational Guides",
    "branch": "",
    "url": "./guides/kubernetes-integration.html#feature-matrix",
    "keywords": "kubernetes kubelet runtimeclass cgroupsPerQOS enforceNodeAllocatable taints nodeSelector automountServiceAccountToken enableServiceLinks system mounts Supported vs Unsupported Kubernetes Features",
    "text": "Kubernetes Feature Status Notes Single-container Pods & RuntimeClass Implemented and tested Verified on stock Kubernetes v1.38.0 kubectl logs & log rotation Implemented and tested CRI log format + ReopenContainerLog exec readiness probes & exit codes Implement"
  },
  {
    "isPage": true,
    "title": "Performance & Benchmarks",
    "section": "",
    "category": "Operational Guides",
    "branch": "",
    "url": "./guides/benchmarks.html",
    "keywords": "benchmark r16 latency cold start warm restore median p95 6.9015 0.4759 speedup token match held_still",
    "text": "Measured latency and state-preservation results with full hardware context, methodology, warmup accounting, and explicit boundaries on what the numbers do—and do not—prove."
  },
  {
    "isPage": false,
    "title": "Performance & Benchmarks",
    "section": "R16 Cold Start vs Warm Restore Summary",
    "category": "Operational Guides",
    "branch": "",
    "url": "./guides/benchmarks.html#r16-summary",
    "keywords": "benchmark r16 latency cold start warm restore median p95 6.9015 0.4759 speedup token match held_still R16 Cold Start vs Warm Restore Summary",
    "text": "Measured 30 Dec 2026 on AWS EC2 (commit b25239a287d5bcd280cf0391bf93b69d8107f08a ) using tests/e2e/bench_r16.py . Full raw dataset: docs/evidence/r16_benchmark.json . Cold start (incl. 5 s warmup) 6.9015 s Cold runtime (excl. 5 s warmup) ~1.90 s Warm restore ("
  },
  {
    "isPage": false,
    "title": "Performance & Benchmarks",
    "section": "Hardware & Software Environment",
    "category": "Operational Guides",
    "branch": "",
    "url": "./guides/benchmarks.html#environment",
    "keywords": "benchmark r16 latency cold start warm restore median p95 6.9015 0.4759 speedup token match held_still Hardware & Software Environment",
    "text": "Parameter Value (from <code>r16_benchmark.json</code>) Host CPU Intel(R) Xeon(R) Platinum 8488C (2 vCPUs, 1 core / 2 threads, VT-x nested KVM) Memory & Swap 7.6 GiB RAM ( 5.6 GiB available), 0 B swap OS & Kernel Ubuntu 26.04.1 LTS , 7.0.0-1021-aws (x86_64) Vir"
  },
  {
    "isPage": false,
    "title": "Performance & Benchmarks",
    "section": "Measurement Methodology",
    "category": "Operational Guides",
    "branch": "",
    "url": "./guides/benchmarks.html#methodology",
    "keywords": "benchmark r16 latency cold start warm restore median p95 6.9015 0.4759 speedup token match held_still Measurement Methodology",
    "text": "The benchmark script ( bench_r16.py ) executes 20 serial cold iterations followed by 20 serial warm restore iterations: Pre-cleans any prior Pod and runs crictl rmp on NotReady sandboxes so deferred kubelet GC does not pollute timing. Starts a monotonic clock "
  },
  {
    "isPage": false,
    "title": "Performance & Benchmarks",
    "section": "What These Results Demonstrate — and What They Do Not",
    "category": "Operational Guides",
    "branch": "",
    "url": "./guides/benchmarks.html#what-it-proves",
    "keywords": "benchmark r16 latency cold start warm restore median p95 6.9015 0.4759 speedup token match held_still What These Results Demonstrate — and What They Do Not",
    "text": "Demonstrated Not Demonstrated Restoring a warmed 512 MiB Python microVM end-to-end through stock Kubernetes kubectl apply takes ~0.48 s median (p95 0.51 s ). Multi-GiB heap restore latency (larger memory footprints transfer more state). In-memory application s"
  },
  {
    "isPage": false,
    "title": "Performance & Benchmarks",
    "section": "Live Migration Latencies feat/live-migration",
    "category": "Operational Guides",
    "branch": "",
    "url": "./guides/benchmarks.html#live-migration-benchmarks",
    "keywords": "benchmark r16 latency cold start warm restore median p95 6.9015 0.4759 speedup token match held_still Live Migration Latencies feat/live-migration",
    "text": "Measured separately on 1–2 Jan 2027 across two EC2 hosts (identical Xeon 8488C 2 vCPU / 7.6 GiB RAM nodes, private RTT 0.20–0.35 ms , Virtax 0.1.30 , shared kernel NVMe-oF TCP pool): Benchmark Freeze Virtax Move Total Wall TCP Max Gap Virtax S6 ( worker-0 → wo"
  },
  {
    "isPage": false,
    "title": "Performance & Benchmarks",
    "section": "Raw Evidence Files",
    "category": "Operational Guides",
    "branch": "",
    "url": "./guides/benchmarks.html#evidence-links",
    "keywords": "benchmark r16 latency cold start warm restore median p95 6.9015 0.4759 speedup token match held_still Raw Evidence Files",
    "text": "docs/evidence/r16_benchmark.json — all 40 raw R16 timings + lscpu / free / uname e2e-20261230T174415Z.log , 175027Z , 175639Z — 3 consecutive clean R1–R14 + S3 live passes ( 1f1db11 ) docs/evidence/critest.log — raw critest v1.38.0 output ( b25239a ) docs/spik"
  },
  {
    "isPage": true,
    "title": "Security & Operations",
    "section": "",
    "category": "Operational Guides",
    "branch": "",
    "url": "./guides/security-operations.html",
    "keywords": "security mtls VIRTAX_API_KEY socket permissions state.json manifest.json env_hashes secrets PRNG isolation networkpolicy webhook tls hot reload",
    "text": "Implemented security controls vs recommended operator practices for running vessid , managing checkpoints, and securing live-migration endpoints."
  },
  {
    "isPage": false,
    "title": "Security & Operations",
    "section": "Implemented Controls vs Recommended Practices",
    "category": "Operational Guides",
    "branch": "",
    "url": "./guides/security-operations.html#implemented-vs-recommended",
    "keywords": "security mtls VIRTAX_API_KEY socket permissions state.json manifest.json env_hashes secrets PRNG isolation networkpolicy webhook tls hot reload Implemented Controls vs Recommended Practices",
    "text": "This page strictly distinguishes security controls enforced by Vessi's code today from operational deployment practices you must apply when running Vessi. Area Implemented in Vessi Code Recommended Operator Practice VIRTAX_API_KEY Read strictly from env via Cl"
  },
  {
    "isPage": false,
    "title": "Security & Operations",
    "section": "Secrets & State Inherited in Memory Snapshots",
    "category": "Operational Guides",
    "branch": "",
    "url": "./guides/security-operations.html#memory-snapshot-secrets",
    "keywords": "security mtls VIRTAX_API_KEY socket permissions state.json manifest.json env_hashes secrets PRNG isolation networkpolicy webhook tls hot reload Secrets & State Inherited in Memory Snapshots",
    "text": "Although manifest.json hashes environment variables with SHA-256, a Virtax point captures the full contents of guest RAM and the writable boot disk. Any secret already loaded into memory—decrypted config files, database passwords, API tokens, or TLS private ke"
  },
  {
    "isPage": false,
    "title": "Security & Operations",
    "section": "Isolation & Network Assumptions",
    "category": "Operational Guides",
    "branch": "",
    "url": "./guides/security-operations.html#isolation-assumptions",
    "keywords": "security mtls VIRTAX_API_KEY socket permissions state.json manifest.json env_hashes secrets PRNG isolation networkpolicy webhook tls hot reload Isolation & Network Assumptions",
    "text": "MicroVM boundary vs Linux security contexts: Workloads are isolated by KVM microVMs managed by Virtax. Vessi does not implement container-level AppArmor, Seccomp, sysctls, Linux capabilities, MaskedPaths , ReadonlyPaths , NoNewPrivs , or ReadOnlyRootfs inside "
  },
  {
    "isPage": false,
    "title": "Security & Operations",
    "section": "Operational Hygiene & Resource Cleanup",
    "category": "Operational Guides",
    "branch": "",
    "url": "./guides/security-operations.html#operational-cleanup",
    "keywords": "security mtls VIRTAX_API_KEY socket permissions state.json manifest.json env_hashes secrets PRNG isolation networkpolicy webhook tls hot reload Operational Hygiene & Resource Cleanup",
    "text": "Audit orphaned resources periodically: Run vx machine list , vx disk list , and vx point list alongside crictl pods --state NotReady . Graceful shutdown: Stop vessid with SIGINT (Ctrl+C) or SIGTERM via systemd; abrupt kill -9 is handled safely by startup recon"
  },
  {
    "isPage": true,
    "title": "Troubleshooting",
    "section": "",
    "category": "Operational Guides",
    "branch": "",
    "url": "./guides/troubleshooting.html",
    "keywords": "troubleshooting errors fix FailedPrecondition MountUnsupported cgroupsPerQOS FORWARD DROP environment mismatch enableServiceLinks ClusterIP conntrack orphan",
    "text": "Diagnostic commands, root causes, and verified fixes for the twelve most common failure scenarios in Vessi and Virtax."
  },
  {
    "isPage": false,
    "title": "Troubleshooting",
    "section": "1. vessid Fails to Start",
    "category": "Operational Guides",
    "branch": "",
    "url": "./guides/troubleshooting.html#vessid-startup",
    "keywords": "troubleshooting errors fix FailedPrecondition MountUnsupported cgroupsPerQOS FORWARD DROP environment mismatch enableServiceLinks ClusterIP conntrack orphan 1. vessid Fails to Start",
    "text": "Symptom: Exits immediately with missing env var, TLS error, or bind error. Likely causes: Missing VIRTAX_API / VIRTAX_API_KEY (without --fake ); partial --ownership-tls-* flags; non-loopback --ownership-listen without all three mTLS flags; insufficient permiss"
  },
  {
    "isPage": false,
    "title": "Troubleshooting",
    "section": "2. Virtax Connection or Worker Placement Failures",
    "category": "Operational Guides",
    "branch": "",
    "url": "./guides/troubleshooting.html#virtax-connectivity",
    "keywords": "troubleshooting errors fix FailedPrecondition MountUnsupported cgroupsPerQOS FORWARD DROP environment mismatch enableServiceLinks ClusterIP conntrack orphan 2. Virtax Connection or Worker Placement Failures",
    "text": "Symptom: Unavailable , worker ... not found , or conflict: worker ... is not eligible for placement . Diagnostic: sh Copy vx node list vx cluster totals Fix: Confirm ctl-0 and target workers report MEMBERSHIP=Serving , PLACEMENT=Included , HEALTH=Alive , and s"
  },
  {
    "isPage": false,
    "title": "Troubleshooting",
    "section": "3. kubelet Fails to Connect to CRI Socket",
    "category": "Operational Guides",
    "branch": "",
    "url": "./guides/troubleshooting.html#kubelet-socket",
    "keywords": "troubleshooting errors fix FailedPrecondition MountUnsupported cgroupsPerQOS FORWARD DROP environment mismatch enableServiceLinks ClusterIP conntrack orphan 3. kubelet Fails to Connect to CRI Socket",
    "text": "Symptom: Node remains NotReady ; kubelet logs no such file or directory or connection refused on the runtime endpoint. Diagnostic: sh Copy ls -l /run/vessi/vessid.sock sudo crictl --runtime-endpoint unix:///run/vessi/vessid.sock info Fix: Ensure containerRunti"
  },
  {
    "isPage": false,
    "title": "Troubleshooting",
    "section": "4. Pods Stuck in Pending ( RuntimeClass / Taints)",
    "category": "Operational Guides",
    "branch": "",
    "url": "./guides/troubleshooting.html#runtimeclass-scheduling",
    "keywords": "troubleshooting errors fix FailedPrecondition MountUnsupported cgroupsPerQOS FORWARD DROP environment mismatch enableServiceLinks ClusterIP conntrack orphan 4. Pods Stuck in Pending ( RuntimeClass / Taints)",
    "text": "Symptom: Pod never schedules or fails sandbox creation with unsupported runtime handler . Diagnostic: sh Copy kubectl get runtimeclass kubectl describe pod <pod-name> | tail -n 25 Fix: Apply the RuntimeClass named vessi with handler: vessi . Add both nodeSelec"
  },
  {
    "isPage": false,
    "title": "Troubleshooting",
    "section": "5. Pods Killed 0.3–2 ms After ContainerStarted",
    "category": "Operational Guides",
    "branch": "",
    "url": "./guides/troubleshooting.html#premature-pod-kill",
    "keywords": "troubleshooting errors fix FailedPrecondition MountUnsupported cgroupsPerQOS FORWARD DROP environment mismatch enableServiceLinks ClusterIP conntrack orphan 5. Pods Killed 0.3–2 ms After ContainerStarted",
    "text": "Symptom: Container starts, briefly enters Running , and is immediately stopped/killed by kubelet on a systemd host. Cause: Default cgroupsPerQOS: true causes systemd to auto-reap the empty host pod slice, triggering kubelet's !pcm.Exists(pod) kill path. Fix: S"
  },
  {
    "isPage": false,
    "title": "Troubleshooting",
    "section": "6. Image Pull & Disk Errors",
    "category": "Operational Guides",
    "branch": "",
    "url": "./guides/troubleshooting.html#image-disk-errors",
    "keywords": "troubleshooting errors fix FailedPrecondition MountUnsupported cgroupsPerQOS FORWARD DROP environment mismatch enableServiceLinks ClusterIP conntrack orphan 6. Image Pull & Disk Errors",
    "text": "Symptom: image '<ref>' has not been pulled on this node , timeout pulling from registry, or out-of-space errors in Virtax. Diagnostic: sh Copy sudo crictl --runtime-endpoint unix:///run/vessi/vessid.sock images vx disk list sudo iptables -S FORWARD Fix: Verify"
  },
  {
    "isPage": false,
    "title": "Troubleshooting",
    "section": "7. Out-of-Scope Pod Startup Failures",
    "category": "Operational Guides",
    "branch": "",
    "url": "./guides/troubleshooting.html#scope-rejections",
    "keywords": "troubleshooting errors fix FailedPrecondition MountUnsupported cgroupsPerQOS FORWARD DROP environment mismatch enableServiceLinks ClusterIP conntrack orphan 7. Out-of-Scope Pod Startup Failures",
    "text": "Symptom: FailedCreatePodSandBox or Failed with MountUnsupported , MultiContainerUnsupported , HostNetworkUnsupported , or HostPortUnsupported . Common cause: Omitting automountServiceAccountToken: false causes Kubernetes to inject a projected token mount at /v"
  },
  {
    "isPage": false,
    "title": "Troubleshooting",
    "section": "8. CheckpointPod Failures",
    "category": "Operational Guides",
    "branch": "",
    "url": "./guides/troubleshooting.html#checkpoint-failures",
    "keywords": "troubleshooting errors fix FailedPrecondition MountUnsupported cgroupsPerQOS FORWARD DROP environment mismatch enableServiceLinks ClusterIP conntrack orphan 8. CheckpointPod Failures",
    "text": "Symptom: caller deadline (grpc-timeout) is required , output_path must be empty , must already exist , or container must be running to checkpoint . Fix: Always pass a positive --timeout in vessictl checkpoint (or gRPC grpc-timeout metadata). Ensure the output "
  },
  {
    "isPage": false,
    "title": "Troubleshooting",
    "section": "9. Restore Incompatibility ( vessi.dev/restore-from )",
    "category": "Operational Guides",
    "branch": "",
    "url": "./guides/troubleshooting.html#restore-incompatibility",
    "keywords": "troubleshooting errors fix FailedPrecondition MountUnsupported cgroupsPerQOS FORWARD DROP environment mismatch enableServiceLinks ClusterIP conntrack orphan 9. Restore Incompatibility ( vessi.dev/restore-from )",
    "text": "Symptom: FailedCreatePodSandBox or CreateContainer returns FailedPrecondition (e.g. No such file or directory on manifest.json or environment mismatch: variable names or value hashes differ from checkpoint ). Note: This is intentional R12 fail-safety—Vessi ref"
  },
  {
    "isPage": false,
    "title": "Troubleshooting",
    "section": "10. Networking & Post-Migration ClusterIP Timeouts",
    "category": "Operational Guides",
    "branch": "",
    "url": "./guides/troubleshooting.html#networking-issues",
    "keywords": "troubleshooting errors fix FailedPrecondition MountUnsupported cgroupsPerQOS FORWARD DROP environment mismatch enableServiceLinks ClusterIP conntrack orphan 10. Networking & Post-Migration ClusterIP Timeouts",
    "text": "Symptom: Pod IP unreachable from host, or (on feat/live-migration ) ClusterIP times out from a remote node after live migration while working locally. Diagnostic: sh Copy ip route get <pod-ip> sudo conntrack -L | grep <pod-ip> || true sudo iptables -t nat -S K"
  },
  {
    "isPage": false,
    "title": "Troubleshooting",
    "section": "11. Deferred Cleanup & Orphaned Resources",
    "category": "Operational Guides",
    "branch": "",
    "url": "./guides/troubleshooting.html#cleanup-orphans",
    "keywords": "troubleshooting errors fix FailedPrecondition MountUnsupported cgroupsPerQOS FORWARD DROP environment mismatch enableServiceLinks ClusterIP conntrack orphan 11. Deferred Cleanup & Orphaned Resources",
    "text": "Symptom: crictl pods still shows NotReady sandboxes after kubectl delete pod , or vx machine list shows unexpected machines. Fix: Remember kubelet defers RemovePodSandbox GC for ~60 s+. Run crictl rmp <sandbox-id> to clean up immediately, or restart vessid to "
  },
  {
    "isPage": false,
    "title": "Troubleshooting",
    "section": "12. Daemon Crashes & Stuck Live Migrations feat/live-migration",
    "category": "Operational Guides",
    "branch": "",
    "url": "./guides/troubleshooting.html#daemon-crashes",
    "keywords": "troubleshooting errors fix FailedPrecondition MountUnsupported cgroupsPerQOS FORWARD DROP environment mismatch enableServiceLinks ClusterIP conntrack orphan 12. Daemon Crashes & Stuck Live Migrations feat/live-migration",
    "text": "kill -9 vessid : Restarting vessid runs reconcile_on_startup_with_worker() , re-attaches log pumps/exit watchers for Owned running containers, and self-heals any FrozenForMove source record whose VM was already adopted on another node. VM stuck in arriving pha"
  },
  {
    "isPage": true,
    "title": "CLI Reference",
    "section": "",
    "category": "Reference",
    "branch": "",
    "url": "./reference/cli.html",
    "keywords": "cli reference vessid vessictl vessi-migrator flags inspect checkpoint restore spike s1s2 s4 s6 live-move controller migrate --fake --virtax-worker --ownership-listen --json",
    "text": "Every implemented command, flag, default value, permission requirement, and example across vessid , vessictl , and vessi-migrator ."
  },
  {
    "isPage": false,
    "title": "CLI Reference",
    "section": "vessid — CRI Runtime Daemon",
    "category": "Reference",
    "branch": "",
    "url": "./reference/cli.html#vessid",
    "keywords": "cli reference vessid vessictl vessi-migrator flags inspect checkpoint restore spike s1s2 s4 s6 live-move controller migrate --fake --virtax-worker --ownership-listen --json vessid — CRI Runtime Daemon",
    "text": "Permissions: Typically run as root to bind /run/vessi/vessid.sock and persist state in /var/lib/vessi . Flag Default Branch Description --socket <PATH> /run/vessi/vessid.sock Both Unix domain socket path serving CRI v1 & VessiOwnershipService --state-dir <PATH"
  },
  {
    "isPage": false,
    "title": "CLI Reference",
    "section": "vessictl — Checkpoint, Restore & Spike CLI",
    "category": "Reference",
    "branch": "",
    "url": "./reference/cli.html#vessictl",
    "keywords": "cli reference vessid vessictl vessi-migrator flags inspect checkpoint restore spike s1s2 s4 s6 live-move controller migrate --fake --virtax-worker --ownership-listen --json vessictl — Checkpoint, Restore & Spike CLI",
    "text": "Global flag: --socket <PATH> (default /run/vessi/vessid.sock )."
  },
  {
    "isPage": false,
    "title": "CLI Reference",
    "section": "vessictl inspect <CHECKPOINT_PATH>",
    "category": "Reference",
    "branch": "",
    "url": "./reference/cli.html#vessictl-inspect",
    "keywords": "cli reference vessid vessictl vessi-migrator flags inspect checkpoint restore spike s1s2 s4 s6 live-move controller migrate --fake --virtax-worker --ownership-listen --json vessictl inspect <CHECKPOINT_PATH>",
    "text": "Reads <CHECKPOINT_PATH>/manifest.json locally and prints pretty-formatted JSON. Does not require vessid socket access (only read access to the directory). sh Copy sudo vessictl inspect /var/lib/vessi/checkpoints/warm-demo"
  },
  {
    "isPage": false,
    "title": "CLI Reference",
    "section": "vessictl checkpoint <POD_SANDBOX_ID> --output <DIR> [--timeout 60]",
    "category": "Reference",
    "branch": "",
    "url": "./reference/cli.html#vessictl-checkpoint",
    "keywords": "cli reference vessid vessictl vessi-migrator flags inspect checkpoint restore spike s1s2 s4 s6 live-move controller migrate --fake --virtax-worker --ownership-listen --json vessictl checkpoint <POD_SANDBOX_ID> --output <DIR> [--timeout 60]",
    "text": "Creates <DIR> if missing (resolving relative paths against cwd), queries ListContainers for running containers in <POD_SANDBOX_ID> , and invokes CRI CheckpointPod with gRPC timeout --timeout seconds. Requires write access to --socket . sh Copy sudo vessictl ch"
  },
  {
    "isPage": false,
    "title": "CLI Reference",
    "section": "vessictl restore <CHECKPOINT_PATH> [OPTIONS]",
    "category": "Reference",
    "branch": "",
    "url": "./reference/cli.html#vessictl-restore",
    "keywords": "cli reference vessid vessictl vessi-migrator flags inspect checkpoint restore spike s1s2 s4 s6 live-move controller migrate --fake --virtax-worker --ownership-listen --json vessictl restore <CHECKPOINT_PATH> [OPTIONS]",
    "text": "Reads manifest.json from <CHECKPOINT_PATH> , constructs a matching CRI RestorePodRequest , and optionally calls StartContainer . Flag Default Description --name <NAME> restored-pod Restored Pod sandbox name --namespace <NS> default Restored Pod namespace --env"
  },
  {
    "isPage": false,
    "title": "CLI Reference",
    "section": "vessictl spike <s1s2|s4|s6>",
    "category": "Reference",
    "branch": "",
    "url": "./reference/cli.html#vessictl-spike",
    "keywords": "cli reference vessid vessictl vessi-migrator flags inspect checkpoint restore spike s1s2 s4 s6 live-move controller migrate --fake --virtax-worker --ownership-listen --json vessictl spike <s1s2|s4|s6>",
    "text": "Runs direct Virtax SDK verification spikes (requires VIRTAX_API and VIRTAX_API_KEY ; does not require vessid ): Subcommand Flags &amp; Defaults Purpose spike s1s2 --image python:3.13-alpine , --network vessi-spike Boots OCI VM, captures point, forks, verifies "
  },
  {
    "isPage": false,
    "title": "CLI Reference",
    "section": "vessi-migrator — Live Migration Controller & CLI feat/live-migration",
    "category": "Reference",
    "branch": "",
    "url": "./reference/cli.html#vessi-migrator",
    "keywords": "cli reference vessid vessictl vessi-migrator flags inspect checkpoint restore spike s1s2 s4 s6 live-move controller migrate --fake --virtax-worker --ownership-listen --json vessi-migrator — Live Migration Controller & CLI feat/live-migration",
    "text": "Uses kubectl subprocess calls (optional --kubeconfig ) and connects directly to Virtax via VIRTAX_API / VIRTAX_API_KEY . Logs go to stderr so --json stdout stays clean."
  },
  {
    "isPage": false,
    "title": "CLI Reference",
    "section": "vessi-migrator controller",
    "category": "Reference",
    "branch": "",
    "url": "./reference/cli.html#migrator-controller",
    "keywords": "cli reference vessid vessictl vessi-migrator flags inspect checkpoint restore spike s1s2 s4 s6 live-move controller migrate --fake --virtax-worker --ownership-listen --json vessi-migrator controller",
    "text": "Flag Default Description -n, --namespace <NS> all namespaces Restrict controller watching to one namespace --lease-namespace <NS> default Namespace storing leader-election Lease --lease-name <NAME> vessi-migrator-leader Name of the coordination.k8s.io/v1 Lease"
  },
  {
    "isPage": false,
    "title": "CLI Reference",
    "section": "vessi-migrator migrate <POD>",
    "category": "Reference",
    "branch": "",
    "url": "./reference/cli.html#migrator-migrate",
    "keywords": "cli reference vessid vessictl vessi-migrator flags inspect checkpoint restore spike s1s2 s4 s6 live-move controller migrate --fake --virtax-worker --ownership-listen --json vessi-migrator migrate <POD>",
    "text": "Flag Default Description -n, --namespace <NS> default Namespace of the source Pod --to-node <NODE> auto-selected Target Kubernetes node name --max-downtime-ms <MS> none Max Virtax switch-over pause budget (ms) --delete-source true Delete source Pod after adopt"
  },
  {
    "isPage": true,
    "title": "Configuration Reference",
    "section": "",
    "category": "Reference",
    "branch": "",
    "url": "./reference/configuration.html",
    "keywords": "configuration reference annotations labels vessi.dev/restore-from vessi.dev/adopt-machine vessi.dev/owner-epoch VIRTAX_API VessiMigration vmig state.json manifest.json virtax 0.1.24",
    "text": "Single-page lookup for every verified environment variable, annotation, label, CRD schema, state path, and pinned dependency."
  },
  {
    "isPage": false,
    "title": "Configuration Reference",
    "section": "Environment Variables",
    "category": "Reference",
    "branch": "",
    "url": "./reference/configuration.html#env-vars",
    "keywords": "configuration reference annotations labels vessi.dev/restore-from vessi.dev/adopt-machine vessi.dev/owner-epoch VIRTAX_API VessiMigration vmig state.json manifest.json virtax 0.1.24 Environment Variables",
    "text": "Variable Used By Required Description VIRTAX_API vessid , vessictl spike , vessi-migrator Yes (unless --fake ) Virtax control API endpoint (e.g. 172.31.13.148 ) VIRTAX_API_KEY vessid , vessictl spike , vessi-migrator Yes (unless --fake ) Operator API key passe"
  },
  {
    "isPage": false,
    "title": "Configuration Reference",
    "section": "Pod Annotations",
    "category": "Reference",
    "branch": "",
    "url": "./reference/configuration.html#pod-annotations",
    "keywords": "configuration reference annotations labels vessi.dev/restore-from vessi.dev/adopt-machine vessi.dev/owner-epoch VIRTAX_API VessiMigration vmig state.json manifest.json virtax 0.1.24 Pod Annotations",
    "text": "Annotation Branch Example Value Behavior vessi.dev/restore-from Both warm-demo Restores Pod from <state_dir>/checkpoints/warm-demo/manifest.json . Cannot be combined with adoption annotations. vessi.dev/adopt-machine feat/live-migration mch_cfeebfc8... Existin"
  },
  {
    "isPage": false,
    "title": "Configuration Reference",
    "section": "Node Labels & Annotations",
    "category": "Reference",
    "branch": "",
    "url": "./reference/configuration.html#node-labels-annotations",
    "keywords": "configuration reference annotations labels vessi.dev/restore-from vessi.dev/adopt-machine vessi.dev/owner-epoch VIRTAX_API VessiMigration vmig state.json manifest.json virtax 0.1.24 Node Labels & Annotations",
    "text": "Key Kind Branch Purpose vessi.dev/runtime Label Both Set to \"true\" on Vessi worker nodes (matches Pod nodeSelector and drain watcher) vessi.dev/virtax-worker Label feat/live-migration 1:1 mapping from Kubernetes node name to Virtax worker name (e.g. worker-0 )"
  },
  {
    "isPage": false,
    "title": "Configuration Reference",
    "section": "Virtax Resource Labels",
    "category": "Reference",
    "branch": "",
    "url": "./reference/configuration.html#virtax-labels",
    "keywords": "configuration reference annotations labels vessi.dev/restore-from vessi.dev/adopt-machine vessi.dev/owner-epoch VIRTAX_API VessiMigration vmig state.json manifest.json virtax 0.1.24 Virtax Resource Labels",
    "text": "Label Applied To Branch Purpose vessi.dev/managed Machines, disks, points Both Always \"true\" for resources created by Vessi vessi.dev/node Machines, disks, points Both Owning vessid --node-name (scoped during orphan reaping) vessi.dev/sandbox-id Machines, boot"
  },
  {
    "isPage": false,
    "title": "Configuration Reference",
    "section": "VessiMigration CRD ( vessi.dev/v1alpha1 ) feat/live-migration",
    "category": "Reference",
    "branch": "",
    "url": "./reference/configuration.html#crd-schema",
    "keywords": "configuration reference annotations labels vessi.dev/restore-from vessi.dev/adopt-machine vessi.dev/owner-epoch VIRTAX_API VessiMigration vmig state.json manifest.json virtax 0.1.24 VessiMigration CRD ( vessi.dev/v1alpha1 ) feat/live-migration",
    "text": "Namespaced custom resource (shortName: vmig ) defined in deploy/crd/vessimigrations.yaml : Example VessiMigration CR Copy apiVersion : vessi.dev/v1alpha1 kind : VessiMigration metadata : name : mig-demo-manual namespace : default spec : podName : mig-demo # re"
  },
  {
    "isPage": false,
    "title": "Configuration Reference",
    "section": "State Paths & Dependency Versions",
    "category": "Reference",
    "branch": "",
    "url": "./reference/configuration.html#paths-and-dependencies",
    "keywords": "configuration reference annotations labels vessi.dev/restore-from vessi.dev/adopt-machine vessi.dev/owner-epoch VIRTAX_API VessiMigration vmig state.json manifest.json virtax 0.1.24 State Paths & Dependency Versions",
    "text": "Path / Dependency Value / Version Notes CRI Unix socket /run/vessi/vessid.sock Default vessid --socket Daemon state file /var/lib/vessi/state.json Written atomically via state.json.tmp + sync_all + rename Checkpoint directory /var/lib/vessi/checkpoints/<name>/"
  },
  {
    "isPage": true,
    "title": "CRI Compatibility",
    "section": "",
    "category": "Reference",
    "branch": "",
    "url": "./reference/cri-compatibility.html",
    "keywords": "cri compatibility critest 41 75 53 RuntimeService ImageService KEP-5823 api.proto ownership.proto VessiOwnershipService conformance",
    "text": "Transparent status of all 46 CRI v1.38.0 RPCs, the critest failure breakdown ( 41 / 75 / 53 ), and the separate internal ownership gRPC contract."
  },
  {
    "isPage": false,
    "title": "CRI Compatibility",
    "section": "critest v1.38.0 Summary",
    "category": "Reference",
    "branch": "",
    "url": "./reference/cri-compatibility.html#critest-results",
    "keywords": "cri compatibility critest 41 75 53 RuntimeService ImageService KEP-5823 api.proto ownership.proto VessiOwnershipService conformance critest v1.38.0 Summary",
    "text": "Executed on EC2 (Virtax 0.1.26 , commit b25239a287d5bcd280cf0391bf93b69d8107f08a ) in 372.202 s . Raw log: docs/evidence/critest.log . (Note: omit --parallel=1 on cri-tools v1.38.0 because it triggers a Ginkgo flag error.) 41 Passed 75 Failed 53 Skipped (featu"
  },
  {
    "isPage": false,
    "title": "CRI Compatibility",
    "section": "Breakdown of All 75 Failures",
    "category": "Reference",
    "branch": "",
    "url": "./reference/cri-compatibility.html#failure-breakdown",
    "keywords": "cri compatibility critest 41 75 53 RuntimeService ImageService KEP-5823 api.proto ownership.proto VessiOwnershipService conformance Breakdown of All 75 Failures",
    "text": "Count Category Explanation 33 Linux security context / AppArmor / Seccomp / sysctls / OOM MicroVM boundary: host-container AppArmor, Seccomp, sysctls, MaskedPaths , ReadonlyPaths , NoNewPrivs , capabilities, HostPID / HostIPC , SupplementalGroups , ReadOnlyRoo"
  },
  {
    "isPage": false,
    "title": "CRI Compatibility",
    "section": "RuntimeService Matrix (37 RPCs)",
    "category": "Reference",
    "branch": "",
    "url": "./reference/cri-compatibility.html#runtime-service-rpcs",
    "keywords": "cri compatibility critest 41 75 53 RuntimeService ImageService KEP-5823 api.proto ownership.proto VessiOwnershipService conformance RuntimeService Matrix (37 RPCs)",
    "text": "RPC Status Notes Version Implemented and tested Returns vessi / v1 / 0.1.0 RunPodSandbox Implemented and tested Validates handler, hostNet/hostPort, restore/adoption, uniqueness StopPodSandbox Implemented and tested Idempotent; fenced during move; stops machin"
  },
  {
    "isPage": false,
    "title": "CRI Compatibility",
    "section": "ImageService Matrix (9 RPCs)",
    "category": "Reference",
    "branch": "",
    "url": "./reference/cri-compatibility.html#image-service-rpcs",
    "keywords": "cri compatibility critest 41 75 53 RuntimeService ImageService KEP-5823 api.proto ownership.proto VessiOwnershipService conformance ImageService Matrix (9 RPCs)",
    "text": "RPC Status Notes PullImage Implemented and tested Deduplicates by vessi.dev/image-ref ; returns Virtax disk.id ListImages Implemented and tested Filters by id or image_ref ImageStatus Implemented and tested Matches by disk.id or image_ref RemoveImage Implement"
  },
  {
    "isPage": false,
    "title": "CRI Compatibility",
    "section": "CheckpointPod & RestorePod Proto Checklist",
    "category": "Reference",
    "branch": "",
    "url": "./reference/cri-compatibility.html#checkpoint-must-checklist",
    "keywords": "cri compatibility critest 41 75 53 RuntimeService ImageService KEP-5823 api.proto ownership.proto VessiOwnershipService conformance CheckpointPod & RestorePod Proto Checklist",
    "text": "All 15 key “must” rules from proto/cri/v1/api.proto are covered by contract tests ( phase3_contract.rs ): CheckpointPod : requires grpc-timeout deadline; requires absolute existing empty output_path (never removes dir); cleans up partial artifacts on error; re"
  },
  {
    "isPage": false,
    "title": "CRI Compatibility",
    "section": "Internal VessiOwnershipService API feat/live-migration",
    "category": "Reference",
    "branch": "",
    "url": "./reference/cri-compatibility.html#ownership-proto",
    "keywords": "cri compatibility critest 41 75 53 RuntimeService ImageService KEP-5823 api.proto ownership.proto VessiOwnershipService conformance Internal VessiOwnershipService API feat/live-migration",
    "text": "Defined separately in proto/vessi/v1/ownership.proto ( package vessi.ownership.v1 ) without modifying proto/cri/v1/api.proto : proto/vessi/v1/ownership.proto Copy service VessiOwnershipService { rpc FreezeForMove(FreezeForMoveRequest) returns (FreezeForMoveRes"
  },
  {
    "isPage": true,
    "title": "Limitations & Roadmap",
    "section": "",
    "category": "Reference",
    "branch": "",
    "url": "./reference/limitations-roadmap.html",
    "keywords": "limitations roadmap unsupported multi-container volumes hostNetwork streaming ClusterIP NetworkPolicy KEP-5823 KEP-4563 main feat/live-migration",
    "text": "What Vessi deliberately does not support today, how main differs from feat/live-migration , and which items remain future roadmap work."
  },
  {
    "isPage": false,
    "title": "Limitations & Roadmap",
    "section": "Current Limitations (Implemented Baseline)",
    "category": "Reference",
    "branch": "",
    "url": "./reference/limitations-roadmap.html#current-limitations",
    "keywords": "limitations roadmap unsupported multi-container volumes hostNetwork streaming ClusterIP NetworkPolicy KEP-5823 KEP-4563 main feat/live-migration Current Limitations (Implemented Baseline)",
    "text": "Limitation Status Detail Multi-container & init Pods Not supported Rejected with MultiContainerUnsupported ; 1 container = 1 Virtax microVM User volumes, ConfigMaps, Secrets, PVCs, ServiceAccount mounts Not supported Rejected with MountUnsupported ; only 4 kub"
  },
  {
    "isPage": false,
    "title": "Limitations & Roadmap",
    "section": "Branch Availability Matrix ( main vs feat/live-migration )",
    "category": "Reference",
    "branch": "",
    "url": "./reference/limitations-roadmap.html#branch-matrix",
    "keywords": "limitations roadmap unsupported multi-container volumes hostNetwork streaming ClusterIP NetworkPolicy KEP-5823 KEP-4563 main feat/live-migration Branch Availability Matrix ( main vs feat/live-migration )",
    "text": "Capability <code>main</code> (<code>fe28477</code>) <code>feat/live-migration</code> (<code>b805dd3</code>) CRI v1 single-container lifecycle, logs, ExecSync , exit codes, R6 recovery Implemented and tested Implemented and tested CheckpointPod , RestorePod , v"
  },
  {
    "isPage": false,
    "title": "Limitations & Roadmap",
    "section": "Future Roadmap (Not Yet Implemented)",
    "category": "Reference",
    "branch": "",
    "url": "./reference/limitations-roadmap.html#roadmap",
    "keywords": "limitations roadmap unsupported multi-container volumes hostNetwork streaming ClusterIP NetworkPolicy KEP-5823 KEP-4563 main feat/live-migration Future Roadmap (Not Yet Implemented)",
    "text": "Items below are planned or under investigation and do not exist in the current repository: Item Status Problem It Solves ClusterIP continuity across live moves Planned or under investigation Replace host-local 10.64.0.1 MASQUERADE with a unique transit IP, IPV"
  },
  {
    "isPage": true,
    "title": "Development & Contributing",
    "section": "",
    "category": "Development",
    "branch": "",
    "url": "./contributing/index.html",
    "keywords": "contributing development makefile cargo fmt clippy test FakeVirtaxBackend FaultConfig github pages workflow deploy preview",
    "text": "How to build, test with FakeVirtaxBackend , run live cluster suites, contribute changes, and deploy this documentation site to GitHub Pages."
  },
  {
    "isPage": false,
    "title": "Development & Contributing",
    "section": "Repository Layout",
    "category": "Development",
    "branch": "",
    "url": "./contributing/index.html#repo-layout",
    "keywords": "contributing development makefile cargo fmt clippy test FakeVirtaxBackend FaultConfig github pages workflow deploy preview Repository Layout",
    "text": "text Copy vessi/ ├── Cargo.toml # Workspace (6 crates, edition 2024, virtax = \"=0.1.24\") ├── Makefile # check, build, test, fmt, clippy, e2e, bench, critest ├── rust-toolchain.toml # Pinned Rust 1.101.0 (minimal + clippy + rustfmt) ├── proto/ │ ├── cri/v1/api."
  },
  {
    "isPage": false,
    "title": "Development & Contributing",
    "section": "Build, Lint & Test Commands",
    "category": "Development",
    "branch": "",
    "url": "./contributing/index.html#build-and-check",
    "keywords": "contributing development makefile cargo fmt clippy test FakeVirtaxBackend FaultConfig github pages workflow deploy preview Build, Lint & Test Commands",
    "text": "The workspace enforces unsafe_op_in_unsafe_fn = \"deny\" , deprecated = \"deny\" , and clippy::all = \"warn\" / unwrap_used = \"warn\" . No host protoc install is required ( protoc-bin-vendored = \"3\" ). sh Copy make check # cargo fmt --all -- --check && clippy -D warn"
  },
  {
    "isPage": false,
    "title": "Development & Contributing",
    "section": "Offline Testing with FakeVirtaxBackend",
    "category": "Development",
    "branch": "",
    "url": "./contributing/index.html#testing-fake-backend",
    "keywords": "contributing development makefile cargo fmt clippy test FakeVirtaxBackend FaultConfig github pages workflow deploy preview Offline Testing with FakeVirtaxBackend",
    "text": "All 48 unit and contract tests run without KVM or a Virtax cluster using FakeVirtaxBackend and its fault-injection struct FaultConfig ( crates/vessi-backend/src/fake.rs ): Suite File What It Covers Unit tests vessi-cri , vessi-core , vessi-backend CRI log form"
  },
  {
    "isPage": false,
    "title": "Development & Contributing",
    "section": "Running Live Cluster Tests & Benchmarks",
    "category": "Development",
    "branch": "",
    "url": "./contributing/index.html#live-tests",
    "keywords": "contributing development makefile cargo fmt clippy test FakeVirtaxBackend FaultConfig github pages workflow deploy preview Running Live Cluster Tests & Benchmarks",
    "text": "sh Copy # Full live E2E suite (R1–R14 + S3 pod-to-pod) VIRTAX_API = \"<virtax-api-ip>\" VIRTAX_API_KEY = \"<api-key>\" KUBECONFIG =~/.kube/config \\ bash tests/e2e/run_e2e.sh # R16 benchmark (20 runs each; requires warm-demo checkpoint from run_e2e.sh or Quick Star"
  },
  {
    "isPage": false,
    "title": "Development & Contributing",
    "section": "Documentation & GitHub Pages Deployment",
    "category": "Development",
    "branch": "",
    "url": "./contributing/index.html#docs-and-pages",
    "keywords": "contributing development makefile cargo fmt clippy test FakeVirtaxBackend FaultConfig github pages workflow deploy preview Documentation & GitHub Pages Deployment",
    "text": "This documentation website lives in docs-site/ as pure static HTML5, CSS, and vanilla JavaScript (no framework, no Node build step, no external CDNs). Every internal link uses relative paths ( ./ on root pages, ../ on nested pages) so it works identically unde"
  }
];
