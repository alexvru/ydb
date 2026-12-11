# bridge_config

This section describes cluster [piles](../../concepts/glossary.md#pile) and storage modes for [bridge mode](../../concepts/bridge.md). Each host must specify its pile in the `hosts` section with the `location.bridge_pile_name` field. See [Bridge mode specifics](hosts.md#hosts-bridge). A node reads its own location at startup. Changes to an existing node’s pile assignment require a restart. You can update the S3 settings of a backup pile while the cluster is running.

## Syntax

```yaml
bridge_config:
  piles:
  - name: <pile_name_1>
  - name: <pile_name_2>
  ...
  - name: <pile_name_n>
  enable_non_uniform_storage: <true_or_false>
```

## Parameters {#parameters}

| Parameter | Default value | Description |
| --- | --- | --- |
| `piles` | `[]` | Lists piles configured in the cluster. A listed pile without allocated storage resources is `NOT_PROVISIONED`. |
| `enable_non_uniform_storage` | `false` | Allows [bridged and ordinary databases](../../concepts/bridge.md#storage-pools) to coexist in one cluster. This setting cannot be disabled in an active bridge cluster; when [returning to ordinary mode](../../devops/deployment-options/manual/bridge-management.md#rollback), it is removed together with `bridge_config`. |

During default conversion of a non-bridged cluster, leave `enable_non_uniform_storage` unset until conversion completes. Conversion with `--skip-storage-pool-conversion` requires it to be `true` before conversion starts. For the procedure, see [Converting a cluster](../../devops/deployment-options/manual/bridge-management.md#convert).

## Backup piles {#backup-piles}

Omitting `type` selects `REGULAR`. Set `type: BACKUP` to use a BlobDepot virtual group for each dynamic bridged group in this pile. Static groups and StateStorage replicas use local disks and nodes. A new cluster needs at least one regular pile. The first regular pile becomes primary. The CLI shows backup piles as `NOT_PROVISIONED` until their storage is provisioned.

```yaml
bridge_config:
  piles:
    - name: pile-a
    - name: pile-b
    - name: archive
      type: BACKUP
      backup:
        channel_profiles:
          - storage_pool_name: archive-local
            channel_kind: System
            count: 2
          - storage_pool_name: archive-local
            channel_kind: Data
            count: 2
        s3:
          settings:
            endpoint: s3.example.com
            scheme: HTTPS
            bucket: ydb-archive
            object_key_pattern: production/cluster-a
          async_mode: {}
```

Each channel profile names an operator-defined physical storage pool dedicated to this pile. Bind the first two channels as `System` and include at least one `Data` channel. The `count` field defaults to one. The pile type and channel bindings can be changed while the pile is `NOT_PROVISIONED`.

The `s3` section uses BlobDepot S3 settings and requires `async_mode`. BlobDepot acknowledges a write after recording it on pile-local storage, then uploads eligible data to S3 in the background. Each BlobDepot appends its assigned name to `object_key_pattern` to form its key prefix in the bucket. The S3 bucket holds payloads. The local tablet metadata and static groups are also needed to serve the pile. If the S3 service uses path-style addressing, set `use_virtual_addressing: false` under `settings`. Include the port in `endpoint` when the service uses a non-default port.

Supply S3 keys separately through `admin cluster bridge set-s3-keys`. The `backup.s3.settings` section holds the initial S3 route, bucket, and key prefix. Use `ydb-dstool group update-s3` for subsequent route changes on a provisioned pile.

For pool creation, credential rotation, and promotion, see [Manage a backup pile](../../devops/deployment-options/manual/bridge-management.md#backup-pile).
